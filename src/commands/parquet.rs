use std::borrow::Cow;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::{Duration, Instant};

use arrow_array::{RecordBatch, RecordBatchReader};
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use arrow_schema::Schema;
use bytes::Bytes;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::arrow_writer::ArrowWriter;

use super::expiry::schedule_expiry;
use super::{MAX_STRING_SIZE, check_oom, cleanup_expired_key, parse_ns_key};
use crate::resp::{
    append_array_header, append_bulk, append_int, append_null, resp_bulk, resp_err,
    resp_err_invalid_expire_time, resp_err_oom, resp_err_syntax, resp_int, resp_null, resp_ok,
    resp_wrongtype, wrong_args,
};
use crate::store::{
    Entry, Store, Value, ValueCell, checked_deadline_after, checked_deadline_from_unix,
};

enum SetExpiry {
    Deadline(Instant),
    AlreadyExpired,
    KeepTtl,
}

enum SelectFormat {
    Resp,
    Parquet,
}

fn parse_positive_u64(raw: &[u8]) -> Result<u64, Cow<'static, [u8]>> {
    match std::str::from_utf8(raw)
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
    {
        Some(v) if v > 0 => Ok(v),
        _ => Err(resp_err_invalid_expire_time()),
    }
}

fn validate_parquet(bytes: &[u8]) -> Result<(), String> {
    ParquetRecordBatchReaderBuilder::try_new(Bytes::copy_from_slice(bytes))
        .map(|_| ())
        .map_err(|e| e.to_string())
}

enum ParquetRead {
    Missing,
    WrongType,
    Found(Vec<u8>),
}

async fn load_parquet(store: &Store, ns: &str, key: &str) -> ParquetRead {
    enum State {
        Missing,
        Expired,
        WrongType,
        Value(Vec<u8>, bool),
    }

    let state = {
        let db = store.read_shard(ns, key);
        match db.entries.get::<str>(ns).and_then(|m| m.get::<str>(key)) {
            None => State::Missing,
            Some(entry) if entry.is_expired() => State::Expired,
            Some(entry) => match entry.value.as_parquet() {
                None => State::WrongType,
                Some(bytes) => {
                    if db.tracks_hits(ns) {
                        entry
                            .hits
                            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    }
                    State::Value(bytes.to_vec(), db.is_ear_namespace(ns))
                }
            },
        }
    };

    match state {
        State::Missing => {
            let metric_ns = store.metric_namespace(ns);
            metrics::counter!(
                "kvns_keyspace_lookups_total",
                "namespace" => metric_ns,
                "result" => "miss"
            )
            .increment(1);
            ParquetRead::Missing
        }
        State::Expired => {
            cleanup_expired_key(store, ns, key).await;
            let metric_ns = store.metric_namespace(ns);
            metrics::counter!(
                "kvns_keyspace_lookups_total",
                "namespace" => metric_ns,
                "result" => "miss"
            )
            .increment(1);
            ParquetRead::Missing
        }
        State::WrongType => ParquetRead::WrongType,
        State::Value(bytes, is_ear) => {
            if is_ear {
                let mut db = store.write_shard(ns, key);
                db.mark_ear(ns, key);
            }
            let metric_ns = store.metric_namespace(ns);
            metrics::counter!(
                "kvns_keyspace_lookups_total",
                "namespace" => metric_ns,
                "result" => "hit"
            )
            .increment(1);
            ParquetRead::Found(bytes)
        }
    }
}

fn new_parquet_entry(bytes: Vec<u8>, expiry: Option<Instant>) -> Entry {
    Entry {
        value: ValueCell::new(Value::Parquet(bytes)),
        hits: AtomicU64::new(0),
        expiry,
    }
}

pub(super) async fn cmd_pq_set(args: &[Vec<u8>], store: &Store) -> Cow<'static, [u8]> {
    if args.len() < 3 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    let value = args[2].clone();
    if value.len() > MAX_STRING_SIZE {
        return resp_err("parquet value exceeds maximum allowed size");
    }

    let mut nx = false;
    let mut xx = false;
    let mut expiry_opt: Option<SetExpiry> = None;

    let mut i = 3;
    while i < args.len() {
        let opt = &args[i];
        if opt.eq_ignore_ascii_case(b"NX") {
            if nx || xx {
                return resp_err_syntax();
            }
            nx = true;
            i += 1;
        } else if opt.eq_ignore_ascii_case(b"XX") {
            if nx || xx {
                return resp_err_syntax();
            }
            xx = true;
            i += 1;
        } else if opt.eq_ignore_ascii_case(b"KEEPTTL") {
            if expiry_opt.is_some() {
                return resp_err_syntax();
            }
            expiry_opt = Some(SetExpiry::KeepTtl);
            i += 1;
        } else if opt.eq_ignore_ascii_case(b"EX")
            || opt.eq_ignore_ascii_case(b"PX")
            || opt.eq_ignore_ascii_case(b"EXAT")
            || opt.eq_ignore_ascii_case(b"PXAT")
        {
            if expiry_opt.is_some() || i + 1 >= args.len() {
                return resp_err_syntax();
            }
            let amount = match parse_positive_u64(&args[i + 1]) {
                Ok(v) => v,
                Err(err) => return err,
            };
            let parsed = if opt.eq_ignore_ascii_case(b"EX") {
                match checked_deadline_after(Instant::now(), Duration::from_secs(amount)) {
                    Some(d) => SetExpiry::Deadline(d),
                    None => return resp_err_invalid_expire_time(),
                }
            } else if opt.eq_ignore_ascii_case(b"PX") {
                match checked_deadline_after(Instant::now(), Duration::from_millis(amount)) {
                    Some(d) => SetExpiry::Deadline(d),
                    None => return resp_err_invalid_expire_time(),
                }
            } else {
                let dur = if opt.eq_ignore_ascii_case(b"EXAT") {
                    Duration::from_secs(amount)
                } else {
                    Duration::from_millis(amount)
                };
                let now = Instant::now();
                match checked_deadline_from_unix(dur) {
                    Some(d) if d <= now => SetExpiry::AlreadyExpired,
                    Some(d) => SetExpiry::Deadline(d),
                    None => return resp_err_invalid_expire_time(),
                }
            };
            expiry_opt = Some(parsed);
            i += 2;
        } else {
            return resp_err_syntax();
        }
    }

    if let Err(err) = validate_parquet(&value) {
        return resp_err(&format!("invalid parquet data: {err}"));
    }

    let value_len = value.len();
    let mut db = store.write_shard(&ns, &key);

    let (exists, prev_expiry, had_expired) = match db
        .entries
        .get::<str>(ns.as_ref())
        .and_then(|m| m.get::<str>(key.as_ref()))
    {
        Some(existing) if !existing.is_expired() => (true, existing.expiry, false),
        Some(_) => (false, None, true),
        None => (false, None, false),
    };

    if had_expired {
        let (_, m) = db.delete_any_deferred(ns.as_ref(), key.as_ref());
        m.emit();
    }

    if (nx && exists) || (xx && !exists) {
        return resp_null();
    }

    if matches!(expiry_opt, Some(SetExpiry::AlreadyExpired)) {
        if exists {
            let (_, m) = db.delete_any_deferred(ns.as_ref(), key.as_ref());
            drop(db);
            m.emit();
        }
        return resp_ok();
    }

    let expiry = match expiry_opt {
        None => None,
        Some(SetExpiry::Deadline(d)) => Some(d),
        Some(SetExpiry::KeepTtl) => prev_expiry,
        Some(SetExpiry::AlreadyExpired) => unreachable!(),
    };

    if !check_oom(&mut db, &ns, &key, value_len) {
        let net = db.net_delta(&ns, &key, value_len);
        drop(db);
        if !store.evict_across_shards(&ns, net) {
            return resp_err_oom();
        }
        db = store.write_shard(&ns, &key);
        if !check_oom(&mut db, &ns, &key, value_len) {
            return resp_err_oom();
        }
    }

    let entry = new_parquet_entry(value, expiry);
    let m = db.put_deferred(ns.as_ref(), key.as_ref(), entry);
    drop(db);
    m.emit();

    if let Some(deadline) = expiry {
        schedule_expiry(store, ns.as_ref(), key.as_ref(), deadline);
    }

    resp_ok()
}

pub(super) async fn cmd_pq_get(args: &[Vec<u8>], store: &Store) -> Cow<'static, [u8]> {
    if args.len() != 2 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    match load_parquet(store, &ns, &key).await {
        ParquetRead::Missing => resp_null(),
        ParquetRead::WrongType => resp_wrongtype(),
        ParquetRead::Found(bytes) => resp_bulk(&bytes),
    }
}

pub(super) async fn cmd_pq_schema(args: &[Vec<u8>], store: &Store) -> Cow<'static, [u8]> {
    if args.len() != 2 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    let bytes = match load_parquet(store, &ns, &key).await {
        ParquetRead::Missing => return resp_null(),
        ParquetRead::WrongType => return resp_wrongtype(),
        ParquetRead::Found(bytes) => bytes,
    };
    let builder = match ParquetRecordBatchReaderBuilder::try_new(Bytes::from(bytes)) {
        Ok(b) => b,
        Err(e) => return resp_err(&format!("invalid parquet data: {e}")),
    };
    let schema = builder.schema();
    let mut out = Vec::new();
    append_array_header(&mut out, schema.fields().len());
    for field in schema.fields() {
        append_array_header(&mut out, 3);
        append_bulk(&mut out, field.name().as_bytes());
        append_bulk(&mut out, field.data_type().to_string().as_bytes());
        append_int(&mut out, i64::from(field.is_nullable()));
    }
    Cow::Owned(out)
}

pub(super) async fn cmd_pq_meta(args: &[Vec<u8>], store: &Store) -> Cow<'static, [u8]> {
    if args.len() != 2 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    let bytes = match load_parquet(store, &ns, &key).await {
        ParquetRead::Missing => return resp_null(),
        ParquetRead::WrongType => return resp_wrongtype(),
        ParquetRead::Found(bytes) => bytes,
    };
    let byte_len = bytes.len() as i64;
    let builder = match ParquetRecordBatchReaderBuilder::try_new(Bytes::from(bytes)) {
        Ok(b) => b,
        Err(e) => return resp_err(&format!("invalid parquet data: {e}")),
    };
    let metadata = builder.metadata();
    let file_meta = metadata.file_metadata();
    let num_rows = file_meta.num_rows();
    let num_row_groups = metadata.num_row_groups() as i64;
    let num_columns = builder.schema().fields().len() as i64;
    let created_by = file_meta.created_by().unwrap_or("");

    let mut out = Vec::new();
    append_array_header(&mut out, 10);
    append_bulk(&mut out, b"bytes");
    append_int(&mut out, byte_len);
    append_bulk(&mut out, b"rows");
    append_int(&mut out, num_rows);
    append_bulk(&mut out, b"row_groups");
    append_int(&mut out, num_row_groups);
    append_bulk(&mut out, b"columns");
    append_int(&mut out, num_columns);
    append_bulk(&mut out, b"created_by");
    append_bulk(&mut out, created_by.as_bytes());
    Cow::Owned(out)
}

fn is_select_keyword(arg: &[u8]) -> bool {
    arg.eq_ignore_ascii_case(b"COLUMNS")
        || arg.eq_ignore_ascii_case(b"OFFSET")
        || arg.eq_ignore_ascii_case(b"LIMIT")
        || arg.eq_ignore_ascii_case(b"FORMAT")
}

pub(super) async fn cmd_pq_select(args: &[Vec<u8>], store: &Store) -> Cow<'static, [u8]> {
    if args.len() < 2 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    let mut columns: Option<Vec<String>> = None;
    let mut offset: usize = 0;
    let mut limit: Option<usize> = None;
    let mut format = SelectFormat::Resp;

    let mut i = 2;
    while i < args.len() {
        if args[i].eq_ignore_ascii_case(b"COLUMNS") {
            if columns.is_some() {
                return resp_err_syntax();
            }
            i += 1;
            let mut cols = Vec::new();
            while i < args.len() && !is_select_keyword(&args[i]) {
                let Ok(name) = std::str::from_utf8(&args[i]) else {
                    return resp_err("invalid UTF-8 column name");
                };
                cols.push(name.to_string());
                i += 1;
            }
            if cols.is_empty() {
                return resp_err_syntax();
            }
            columns = Some(cols);
        } else if args[i].eq_ignore_ascii_case(b"OFFSET") {
            if i + 1 >= args.len() {
                return resp_err_syntax();
            }
            let Some(v) = std::str::from_utf8(&args[i + 1])
                .ok()
                .and_then(|s| s.parse::<usize>().ok())
            else {
                return resp_err("invalid OFFSET value");
            };
            offset = v;
            i += 2;
        } else if args[i].eq_ignore_ascii_case(b"LIMIT") {
            if i + 1 >= args.len() {
                return resp_err_syntax();
            }
            let Some(v) = std::str::from_utf8(&args[i + 1])
                .ok()
                .and_then(|s| s.parse::<usize>().ok())
            else {
                return resp_err("invalid LIMIT value");
            };
            limit = Some(v);
            i += 2;
        } else if args[i].eq_ignore_ascii_case(b"FORMAT") {
            if i + 1 >= args.len() {
                return resp_err_syntax();
            }
            if args[i + 1].eq_ignore_ascii_case(b"RESP") {
                format = SelectFormat::Resp;
            } else if args[i + 1].eq_ignore_ascii_case(b"PARQUET") {
                format = SelectFormat::Parquet;
            } else {
                return resp_err("unsupported FORMAT; expected RESP or PARQUET");
            }
            i += 2;
        } else {
            return resp_err_syntax();
        }
    }

    let bytes = match load_parquet(store, &ns, &key).await {
        ParquetRead::Missing => return resp_null(),
        ParquetRead::WrongType => return resp_wrongtype(),
        ParquetRead::Found(bytes) => bytes,
    };

    let mut builder = match ParquetRecordBatchReaderBuilder::try_new(Bytes::from(bytes)) {
        Ok(b) => b,
        Err(e) => return resp_err(&format!("invalid parquet data: {e}")),
    };

    let arrow_schema = Arc::clone(builder.schema());
    if let Some(ref cols) = columns {
        let mut indices = Vec::with_capacity(cols.len());
        for col in cols {
            match arrow_schema.index_of(col) {
                Ok(idx) => indices.push(idx),
                Err(_) => return resp_err(&format!("unknown column '{col}'")),
            }
        }
        let mask = ProjectionMask::roots(builder.parquet_schema(), indices);
        builder = builder.with_projection(mask);
    }
    if offset > 0 {
        builder = builder.with_offset(offset);
    }
    if let Some(lim) = limit {
        builder = builder.with_limit(lim);
    }

    let reader = match builder.build() {
        Ok(r) => r,
        Err(e) => return resp_err(&format!("parquet read error: {e}")),
    };

    let projected_schema = if let Some(ref cols) = columns {
        let fields = cols
            .iter()
            .map(|name| {
                let idx = reader.schema().index_of(name).expect("validated column");
                reader.schema().field(idx).clone()
            })
            .collect::<Vec<_>>();
        Arc::new(Schema::new(fields))
    } else {
        reader.schema()
    };

    let mut batches: Vec<RecordBatch> = Vec::new();
    for batch in reader {
        match batch {
            Ok(b) => {
                if b.num_rows() > 0 {
                    let reordered = if let Some(ref cols) = columns {
                        let arrays = cols
                            .iter()
                            .map(|name| {
                                let idx = b.schema().index_of(name).expect("validated column");
                                Arc::clone(b.column(idx))
                            })
                            .collect();
                        match RecordBatch::try_new(Arc::clone(&projected_schema), arrays) {
                            Ok(rb) => rb,
                            Err(e) => return resp_err(&format!("parquet projection error: {e}")),
                        }
                    } else {
                        b
                    };
                    batches.push(reordered);
                }
            }
            Err(e) => return resp_err(&format!("parquet decode error: {e}")),
        }
    }

    match format {
        SelectFormat::Parquet => {
            let mut buf = Vec::new();
            let mut writer = match ArrowWriter::try_new(&mut buf, projected_schema, None) {
                Ok(w) => w,
                Err(e) => return resp_err(&format!("parquet encode error: {e}")),
            };
            for batch in &batches {
                if let Err(e) = writer.write(batch) {
                    return resp_err(&format!("parquet encode error: {e}"));
                }
            }
            if let Err(e) = writer.close() {
                return resp_err(&format!("parquet encode error: {e}"));
            }
            resp_bulk(&buf)
        }
        SelectFormat::Resp => {
            let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
            let num_cols = projected_schema.fields().len();
            let mut out = Vec::new();
            append_array_header(&mut out, 2);
            append_array_header(&mut out, num_cols);
            for field in projected_schema.fields() {
                append_bulk(&mut out, field.name().as_bytes());
            }
            append_array_header(&mut out, total_rows);
            let options = FormatOptions::default();
            for batch in &batches {
                let mut formatters = Vec::with_capacity(num_cols);
                for col_idx in 0..num_cols {
                    match ArrayFormatter::try_new(batch.column(col_idx).as_ref(), &options) {
                        Ok(f) => formatters.push(f),
                        Err(e) => return resp_err(&format!("parquet format error: {e}")),
                    }
                }
                for row_idx in 0..batch.num_rows() {
                    append_array_header(&mut out, num_cols);
                    for (col_idx, formatter) in formatters.iter().enumerate() {
                        if batch.column(col_idx).is_null(row_idx) {
                            append_null(&mut out);
                        } else {
                            let cell = formatter.value(row_idx).to_string();
                            append_bulk(&mut out, cell.as_bytes());
                        }
                    }
                }
            }
            Cow::Owned(out)
        }
    }
}

pub(super) async fn cmd_pq_append(args: &[Vec<u8>], store: &Store) -> Cow<'static, [u8]> {
    if args.len() != 3 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    let incoming = &args[2];
    if incoming.len() > MAX_STRING_SIZE {
        return resp_err("parquet value exceeds maximum allowed size");
    }

    let incoming_builder =
        match ParquetRecordBatchReaderBuilder::try_new(Bytes::copy_from_slice(incoming)) {
            Ok(b) => b,
            Err(e) => return resp_err(&format!("invalid parquet data: {e}")),
        };
    let incoming_schema = Arc::clone(incoming_builder.schema());
    let incoming_rows = incoming_builder.metadata().file_metadata().num_rows();

    let mut db = store.write_shard(&ns, &key);
    let (existing_bytes, prev_expiry, had_expired) = match db
        .entries
        .get::<str>(ns.as_ref())
        .and_then(|m| m.get::<str>(key.as_ref()))
    {
        Some(existing) if !existing.is_expired() => match existing.value.as_parquet() {
            Some(bytes) => (Some(bytes.to_vec()), existing.expiry, false),
            None => return resp_wrongtype(),
        },
        Some(_) => (None, None, true),
        None => (None, None, false),
    };

    if had_expired {
        let (_, m) = db.delete_any_deferred(ns.as_ref(), key.as_ref());
        m.emit();
    }

    let (merged, total_rows) = match existing_bytes {
        None => (incoming.clone(), incoming_rows),
        Some(existing) => {
            let existing_builder =
                match ParquetRecordBatchReaderBuilder::try_new(Bytes::from(existing)) {
                    Ok(b) => b,
                    Err(e) => return resp_err(&format!("invalid parquet data: {e}")),
                };
            let existing_schema = Arc::clone(existing_builder.schema());
            if existing_schema != incoming_schema {
                return resp_err("parquet schema mismatch on PQ.APPEND");
            }
            let existing_rows = existing_builder.metadata().file_metadata().num_rows();
            let existing_reader = match existing_builder.build() {
                Ok(r) => r,
                Err(e) => return resp_err(&format!("parquet read error: {e}")),
            };
            let incoming_reader = match incoming_builder.build() {
                Ok(r) => r,
                Err(e) => return resp_err(&format!("parquet read error: {e}")),
            };
            let mut out = Vec::new();
            let mut writer = match ArrowWriter::try_new(&mut out, existing_schema, None) {
                Ok(w) => w,
                Err(e) => return resp_err(&format!("parquet encode error: {e}")),
            };
            for batch in existing_reader.chain(incoming_reader) {
                let batch = match batch {
                    Ok(b) => b,
                    Err(e) => return resp_err(&format!("parquet decode error: {e}")),
                };
                if let Err(e) = writer.write(&batch) {
                    return resp_err(&format!("parquet encode error: {e}"));
                }
            }
            if let Err(e) = writer.close() {
                return resp_err(&format!("parquet encode error: {e}"));
            }
            if out.len() > MAX_STRING_SIZE {
                return resp_err("parquet value exceeds maximum allowed size");
            }
            (out, existing_rows + incoming_rows)
        }
    };

    let value_len = merged.len();
    if !check_oom(&mut db, &ns, &key, value_len) {
        let net = db.net_delta(&ns, &key, value_len);
        drop(db);
        if !store.evict_across_shards(&ns, net) {
            return resp_err_oom();
        }
        db = store.write_shard(&ns, &key);
        if !check_oom(&mut db, &ns, &key, value_len) {
            return resp_err_oom();
        }
    }

    let entry = new_parquet_entry(merged, prev_expiry);
    let m = db.put_deferred(ns.as_ref(), key.as_ref(), entry);
    drop(db);
    m.emit();

    resp_int(total_rows)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{Float64Array, Int64Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use bytes::Bytes;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use parquet::arrow::arrow_writer::ArrowWriter;

    use super::*;
    use crate::commands::{ConnState, dispatch};
    use crate::config;
    use crate::persist;
    use crate::pubsub;
    use crate::store::StoreShards;

    fn make_store() -> Store {
        Arc::new(StoreShards::new(config::DEFAULT_MEMORY_LIMIT, 4))
    }

    fn sample_parquet(ids: &[i64], names: &[Option<&str>], scores: &[f64]) -> Vec<u8> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
            Field::new("score", DataType::Float64, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(ids.to_vec())),
                Arc::new(StringArray::from(names.to_vec())),
                Arc::new(Float64Array::from(scores.to_vec())),
            ],
        )
        .unwrap();
        let mut buf = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut buf, schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        buf
    }

    fn other_schema_parquet() -> Vec<u8> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "flag",
            DataType::Int64,
            false,
        )]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![1, 2]))],
        )
        .unwrap();
        let mut buf = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut buf, schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        buf
    }

    fn parse_bulk(resp: &[u8]) -> Vec<u8> {
        assert_eq!(resp[0], b'$', "expected bulk string, got {resp:?}");
        let crlf = resp.windows(2).position(|w| w == b"\r\n").unwrap();
        let len: usize = std::str::from_utf8(&resp[1..crlf])
            .unwrap()
            .parse()
            .unwrap();
        let start = crlf + 2;
        assert_eq!(&resp[start + len..], b"\r\n");
        resp[start..start + len].to_vec()
    }

    async fn run(store: &Store, args: Vec<Vec<u8>>) -> Vec<u8> {
        let mut conn = ConnState::new(0);
        let hub = pubsub::new_hub();
        dispatch(&args, store, &mut conn, &hub).await.0.into_owned()
    }

    #[tokio::test]
    async fn pq_set_get_validation_options_and_type_semantics() {
        let store = make_store();
        let pq = sample_parquet(&[1, 2], &[Some("alice"), None], &[10.5, 20.0]);

        let err = run(
            &store,
            vec![
                b"PQ.SET".to_vec(),
                b"analytics/bad".to_vec(),
                b"not-a-parquet".to_vec(),
            ],
        )
        .await;
        assert!(err.starts_with(b"-ERR invalid parquet data:"));

        assert_eq!(
            run(
                &store,
                vec![
                    b"PQ.SET".to_vec(),
                    b"analytics/table".to_vec(),
                    pq.clone(),
                    b"XX".to_vec(),
                ],
            )
            .await,
            b"$-1\r\n"
        );

        assert_eq!(
            run(
                &store,
                vec![
                    b"PQ.SET".to_vec(),
                    b"analytics/table".to_vec(),
                    pq.clone(),
                    b"NX".to_vec(),
                    b"EX".to_vec(),
                    b"60".to_vec(),
                ],
            )
            .await,
            b"+OK\r\n"
        );

        assert_eq!(
            run(
                &store,
                vec![
                    b"PQ.SET".to_vec(),
                    b"analytics/table".to_vec(),
                    pq.clone(),
                    b"NX".to_vec(),
                ],
            )
            .await,
            b"$-1\r\n"
        );

        let raw = run(
            &store,
            vec![b"PQ.GET".to_vec(), b"analytics/table".to_vec()],
        )
        .await;
        assert_eq!(parse_bulk(&raw), pq);

        assert_eq!(
            run(&store, vec![b"TYPE".to_vec(), b"analytics/table".to_vec()]).await,
            b"+parquet\r\n"
        );
        assert_eq!(
            run(
                &store,
                vec![
                    b"OBJECT".to_vec(),
                    b"ENCODING".to_vec(),
                    b"analytics/table".to_vec(),
                ],
            )
            .await,
            b"$7\r\nparquet\r\n"
        );

        let wrong = run(&store, vec![b"GET".to_vec(), b"analytics/table".to_vec()]).await;
        assert!(wrong.starts_with(b"-WRONGTYPE"));

        run(
            &store,
            vec![
                b"SET".to_vec(),
                b"analytics/plain".to_vec(),
                b"hello".to_vec(),
            ],
        )
        .await;
        let wrong_pq = run(
            &store,
            vec![b"PQ.GET".to_vec(), b"analytics/plain".to_vec()],
        )
        .await;
        assert!(wrong_pq.starts_with(b"-WRONGTYPE"));

        let scan = run(
            &store,
            vec![
                b"SCAN".to_vec(),
                b"0".to_vec(),
                b"MATCH".to_vec(),
                b"analytics/*".to_vec(),
                b"TYPE".to_vec(),
                b"parquet".to_vec(),
            ],
        )
        .await;
        let scan_str = String::from_utf8(scan).unwrap();
        assert!(scan_str.contains("analytics/table"));
        assert!(!scan_str.contains("analytics/plain"));
    }

    #[tokio::test]
    async fn pq_schema_meta_and_select_resp_and_parquet() {
        let store = make_store();
        let pq = sample_parquet(
            &[1, 2, 3, 4],
            &[Some("alice"), None, Some("carol"), Some("dave")],
            &[1.5, 2.5, 3.5, 4.5],
        );

        assert_eq!(
            run(
                &store,
                vec![b"PQ.SET".to_vec(), b"ds/users".to_vec(), pq.clone()],
            )
            .await,
            b"+OK\r\n"
        );

        let schema =
            String::from_utf8(run(&store, vec![b"PQ.SCHEMA".to_vec(), b"ds/users".to_vec()]).await)
                .unwrap();
        assert_eq!(
            schema,
            "*3\r\n*3\r\n$2\r\nid\r\n$5\r\nInt64\r\n:0\r\n*3\r\n$4\r\nname\r\n$4\r\nUtf8\r\n:1\r\n*3\r\n$5\r\nscore\r\n$7\r\nFloat64\r\n:0\r\n"
        );

        let meta =
            String::from_utf8(run(&store, vec![b"PQ.META".to_vec(), b"ds/users".to_vec()]).await)
                .unwrap();
        assert!(meta.contains("$4\r\nrows\r\n:4\r\n"), "{meta:?}");
        assert!(meta.contains("$10\r\nrow_groups\r\n:1\r\n"), "{meta:?}");
        assert!(meta.contains("$7\r\ncolumns\r\n:3\r\n"), "{meta:?}");

        let selected_resp = String::from_utf8(
            run(
                &store,
                vec![
                    b"PQ.SELECT".to_vec(),
                    b"ds/users".to_vec(),
                    b"COLUMNS".to_vec(),
                    b"score".to_vec(),
                    b"name".to_vec(),
                    b"OFFSET".to_vec(),
                    b"1".to_vec(),
                    b"LIMIT".to_vec(),
                    b"2".to_vec(),
                ],
            )
            .await,
        )
        .unwrap();
        assert_eq!(
            selected_resp,
            "*2\r\n*2\r\n$5\r\nscore\r\n$4\r\nname\r\n*2\r\n*2\r\n$3\r\n2.5\r\n$-1\r\n*2\r\n$3\r\n3.5\r\n$5\r\ncarol\r\n"
        );

        let selected_pq = run(
            &store,
            vec![
                b"PQ.SELECT".to_vec(),
                b"ds/users".to_vec(),
                b"COLUMNS".to_vec(),
                b"score".to_vec(),
                b"id".to_vec(),
                b"OFFSET".to_vec(),
                b"2".to_vec(),
                b"LIMIT".to_vec(),
                b"2".to_vec(),
                b"FORMAT".to_vec(),
                b"PARQUET".to_vec(),
            ],
        )
        .await;
        let sub_bytes = parse_bulk(&selected_pq);
        let builder = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(sub_bytes)).unwrap();
        assert_eq!(builder.metadata().file_metadata().num_rows(), 2);
        let field_names: Vec<&str> = builder
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect();
        assert_eq!(field_names, vec!["score", "id"]);

        let unknown = run(
            &store,
            vec![
                b"PQ.SELECT".to_vec(),
                b"ds/users".to_vec(),
                b"COLUMNS".to_vec(),
                b"nope".to_vec(),
            ],
        )
        .await;
        assert!(unknown.starts_with(b"-ERR unknown column 'nope'"));
    }

    #[tokio::test]
    async fn pq_append_merges_matching_schemas_and_rejects_mismatches() {
        let store = make_store();
        let part1 = sample_parquet(&[1, 2], &[Some("a"), Some("b")], &[1.0, 2.0]);
        let part2 = sample_parquet(&[3], &[Some("c")], &[3.0]);
        let bad = other_schema_parquet();

        assert_eq!(
            run(
                &store,
                vec![b"PQ.APPEND".to_vec(), b"events/log".to_vec(), part1],
            )
            .await,
            b":2\r\n"
        );
        assert_eq!(
            run(
                &store,
                vec![b"PQ.APPEND".to_vec(), b"events/log".to_vec(), part2],
            )
            .await,
            b":3\r\n"
        );

        let mismatch = run(
            &store,
            vec![b"PQ.APPEND".to_vec(), b"events/log".to_vec(), bad],
        )
        .await;
        assert!(mismatch.starts_with(b"-ERR parquet schema mismatch"));

        let rows = String::from_utf8(
            run(
                &store,
                vec![
                    b"PQ.SELECT".to_vec(),
                    b"events/log".to_vec(),
                    b"COLUMNS".to_vec(),
                    b"id".to_vec(),
                ],
            )
            .await,
        )
        .unwrap();
        assert_eq!(
            rows,
            "*2\r\n*1\r\n$2\r\nid\r\n*3\r\n*1\r\n$1\r\n1\r\n*1\r\n$1\r\n2\r\n*1\r\n$1\r\n3\r\n"
        );
    }

    #[tokio::test]
    async fn pq_persists_and_reloads_cleanly() {
        let store = make_store();
        let pq = sample_parquet(&[42], &[Some("persisted")], &[9.9]);
        assert_eq!(
            run(
                &store,
                vec![b"PQ.SET".to_vec(), b"snap/data".to_vec(), pq.clone()],
            )
            .await,
            b"+OK\r\n"
        );

        let snapshot = store.snapshot_entries();
        let encoded = persist::encode_snapshot(&snapshot).unwrap();
        let decoded = persist::decode_snapshot(&encoded).unwrap();
        let entry = &decoded["snap"]["data"];
        assert_eq!(entry.value.as_parquet(), Some(pq.as_slice()));
    }
}
