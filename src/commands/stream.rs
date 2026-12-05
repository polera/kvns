use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::AtomicU64;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use super::list::wait_any_notified;
use super::{check_oom_net, parse_ns_key};
use crate::resp::{
    append_array_header, append_bulk, resp_bulk, resp_err, resp_err_not_integer, resp_err_oom,
    resp_err_syntax, resp_int, resp_null, resp_ok, resp_usize, resp_wrongtype, wrong_args,
};
use crate::store::{
    Entry, Store, StreamConsumerGroup, StreamData, StreamEntry, StreamId, StreamPendingEntry,
    Value, ValueCell,
};

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn parse_exact_id(raw: &[u8]) -> Option<StreamId> {
    let s = std::str::from_utf8(raw).ok()?;
    let (ms_s, seq_s) = s.split_once('-')?;
    Some(StreamId {
        ms: ms_s.parse().ok()?,
        seq: seq_s.parse().ok()?,
    })
}

fn parse_range_bound(raw: &[u8], is_start: bool) -> Option<(StreamId, bool)> {
    if raw == b"-" {
        return Some((StreamId { ms: 0, seq: 0 }, true));
    }
    if raw == b"+" {
        return Some((
            StreamId {
                ms: u64::MAX,
                seq: u64::MAX,
            },
            true,
        ));
    }
    let (inclusive, slice) = if raw.starts_with(b"(") {
        (false, &raw[1..])
    } else {
        (true, raw)
    };
    let s = std::str::from_utf8(slice).ok()?;
    if let Some((ms_s, seq_s)) = s.split_once('-') {
        let id = StreamId {
            ms: ms_s.parse().ok()?,
            seq: seq_s.parse().ok()?,
        };
        Some((id, inclusive))
    } else {
        let ms: u64 = s.parse().ok()?;
        let seq = if is_start { 0 } else { u64::MAX };
        Some((StreamId { ms, seq }, inclusive))
    }
}

fn generate_stream_id(raw: &[u8], last: StreamId) -> Result<StreamId, Cow<'static, [u8]>> {
    if raw == b"*" {
        let ms = now_ms();
        let next = if ms > last.ms {
            StreamId { ms, seq: 0 }
        } else {
            StreamId {
                ms: last.ms,
                seq: last.seq.saturating_add(1),
            }
        };
        return Ok(next);
    }
    if let Ok(s) = std::str::from_utf8(raw)
        && let Some((ms_s, "*")) = s.split_once('-')
        && let Ok(ms) = ms_s.parse::<u64>()
    {
        if ms < last.ms {
            return Err(resp_err(
                "The ID specified in XADD is equal or smaller than the target stream top item",
            ));
        }
        let seq = if ms == last.ms {
            last.seq.saturating_add(1)
        } else if ms == 0 {
            1
        } else {
            0
        };
        return Ok(StreamId { ms, seq });
    }
    let Some(id) = parse_exact_id(raw) else {
        return Err(resp_err(
            "Invalid stream ID specified as stream command argument",
        ));
    };
    if id.ms == 0 && id.seq == 0 {
        return Err(resp_err(
            "The ID specified in XADD must be greater than 0-0",
        ));
    }
    if id <= last {
        return Err(resp_err(
            "The ID specified in XADD is equal or smaller than the target stream top item",
        ));
    }
    Ok(id)
}

fn append_stream_entry(out: &mut Vec<u8>, entry: &StreamEntry) {
    append_array_header(out, 2);
    append_bulk(out, &entry.id.format_bytes());
    append_array_header(out, entry.fields.len() * 2);
    for (k, v) in &entry.fields {
        append_bulk(out, k);
        append_bulk(out, v);
    }
}

pub(super) async fn cmd_xadd(args: &[Vec<u8>], store: &Store) -> Cow<'static, [u8]> {
    if args.len() < 5 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    let mut i = 2;
    let mut maxlen: Option<usize> = None;

    if i < args.len() && args[i].eq_ignore_ascii_case(b"MAXLEN") {
        i += 1;
        if i < args.len() && (args[i] == b"~" || args[i] == b"=") {
            i += 1;
        }
        if i >= args.len() {
            return resp_err_syntax();
        }
        maxlen = match std::str::from_utf8(&args[i])
            .ok()
            .and_then(|s| s.parse::<usize>().ok())
        {
            Some(n) => Some(n),
            None => return resp_err_not_integer(),
        };
        i += 1;
    }

    if i >= args.len() {
        return wrong_args(&args[0]);
    }
    let id_arg = &args[i];
    i += 1;
    let field_args = &args[i..];
    if field_args.is_empty() || !field_args.len().is_multiple_of(2) {
        return wrong_args(&args[0]);
    }

    let mut fields = Vec::with_capacity(field_args.len() / 2);
    let mut entry_bytes = 16usize;
    for pair in field_args.as_chunks::<2>().0 {
        entry_bytes = entry_bytes.saturating_add(pair[0].len() + pair[1].len());
        fields.push((pair[0].clone(), pair[1].clone()));
    }

    let mut db = store.write_shard(&ns, &key);
    db.purge_if_expired(&ns, &key);

    let (old_val_len, last_id) = match db
        .entries
        .get::<str>(ns.as_ref())
        .and_then(|m| m.get::<str>(key.as_ref()))
    {
        None => (None, StreamId::default()),
        Some(e) => match e.value.as_stream() {
            Some(s) => (Some(e.value.byte_len()), s.last_id),
            None => return resp_wrongtype(),
        },
    };

    let new_id = match generate_stream_id(id_arg, last_id) {
        Ok(id) => id,
        Err(e) => return e,
    };

    let net = if old_val_len.is_none() {
        ns.len() + key.len() + entry_bytes
    } else {
        entry_bytes
    };
    if !check_oom_net(&mut db, &ns, net) {
        return resp_err_oom();
    }

    let new_entry = StreamEntry { id: new_id, fields };
    if old_val_len.is_none() {
        let mut data = StreamData {
            entries: vec![new_entry],
            last_id: new_id,
            groups: HashMap::new(),
        };
        if let Some(max) = maxlen
            && data.entries.len() > max
        {
            let excess = data.entries.len() - max;
            data.entries.drain(..excess);
        }
        let entry = Entry {
            value: ValueCell::new(Value::Stream(data)),
            hits: AtomicU64::new(0),
            expiry: None,
        };
        let m = db.put_deferred(&ns, &key, entry);
        drop(db);
        m.emit();
        store.notify_key(&ns, &key);
        return resp_bulk(&new_id.format_bytes());
    }

    let new_len = {
        let entry = db
            .entries
            .get_mut::<str>(ns.as_ref())
            .and_then(|m| m.get_mut::<str>(key.as_ref()))
            .expect("entry checked");
        let stream = entry.value_mut().as_stream_mut().expect("stream checked");
        stream.entries.push(new_entry);
        stream.last_id = new_id;
        if let Some(max) = maxlen
            && stream.entries.len() > max
        {
            let excess = stream.entries.len() - max;
            stream.entries.drain(..excess);
        }
        entry.value.byte_len()
    };

    let m = db.record_entry_mutation(&ns, &key, old_val_len, Some(new_len));
    drop(db);
    m.emit();
    store.notify_key(&ns, &key);
    resp_bulk(&new_id.format_bytes())
}

pub(super) async fn cmd_xlen(args: &[Vec<u8>], store: &Store) -> Cow<'static, [u8]> {
    if args.len() != 2 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    let db = store.read_shard(&ns, &key);
    match db
        .entries
        .get::<str>(ns.as_ref())
        .and_then(|m| m.get::<str>(key.as_ref()))
    {
        None => resp_int(0),
        Some(e) if e.is_expired() => resp_int(0),
        Some(e) => match e.value.as_stream() {
            Some(s) => resp_usize(s.entries.len()),
            None => resp_wrongtype(),
        },
    }
}

async fn cmd_xrange_common(args: &[Vec<u8>], store: &Store, reverse: bool) -> Cow<'static, [u8]> {
    if args.len() != 4 && args.len() != 6 {
        return wrong_args(&args[0]);
    }
    let count = if args.len() == 6 {
        if !args[4].eq_ignore_ascii_case(b"COUNT") {
            return resp_err_syntax();
        }
        match std::str::from_utf8(&args[5])
            .ok()
            .and_then(|s| s.parse::<usize>().ok())
        {
            Some(n) => Some(n),
            None => return resp_err_not_integer(),
        }
    } else {
        None
    };

    let (start_raw, end_raw) = if reverse {
        (&args[3], &args[2])
    } else {
        (&args[2], &args[3])
    };
    let Some((start_id, start_inc)) = parse_range_bound(start_raw, true) else {
        return resp_err("Invalid stream ID specified as stream command argument");
    };
    let Some((end_id, end_inc)) = parse_range_bound(end_raw, false) else {
        return resp_err("Invalid stream ID specified as stream command argument");
    };

    let (ns, key) = parse_ns_key(&args[1]);
    let db = store.read_shard(&ns, &key);
    let stream = match db
        .entries
        .get::<str>(ns.as_ref())
        .and_then(|m| m.get::<str>(key.as_ref()))
    {
        None => return Cow::Borrowed(b"*0\r\n"),
        Some(e) if e.is_expired() => return Cow::Borrowed(b"*0\r\n"),
        Some(e) => match e.value.as_stream() {
            Some(s) => s,
            None => return resp_wrongtype(),
        },
    };

    let mut matched: Vec<&StreamEntry> = stream
        .entries
        .iter()
        .filter(|e| {
            let ge_start = if start_inc {
                e.id >= start_id
            } else {
                e.id > start_id
            };
            let le_end = if end_inc {
                e.id <= end_id
            } else {
                e.id < end_id
            };
            ge_start && le_end
        })
        .collect();

    if reverse {
        matched.reverse();
    }
    if let Some(limit) = count {
        matched.truncate(limit);
    }

    let mut out = Vec::new();
    append_array_header(&mut out, matched.len());
    for entry in matched {
        append_stream_entry(&mut out, entry);
    }
    Cow::Owned(out)
}

pub(super) async fn cmd_xrange(args: &[Vec<u8>], store: &Store) -> Cow<'static, [u8]> {
    cmd_xrange_common(args, store, false).await
}

pub(super) async fn cmd_xrevrange(args: &[Vec<u8>], store: &Store) -> Cow<'static, [u8]> {
    cmd_xrange_common(args, store, true).await
}

pub(super) async fn cmd_xdel(args: &[Vec<u8>], store: &Store) -> Cow<'static, [u8]> {
    if args.len() < 3 {
        return wrong_args(&args[0]);
    }
    let mut ids = Vec::with_capacity(args.len() - 2);
    for raw in &args[2..] {
        match parse_exact_id(raw) {
            Some(id) => ids.push(id),
            None => return resp_err("Invalid stream ID specified as stream command argument"),
        }
    }

    let (ns, key) = parse_ns_key(&args[1]);
    let mut db = store.write_shard(&ns, &key);
    db.purge_if_expired(&ns, &key);

    let old_len = match db
        .entries
        .get::<str>(ns.as_ref())
        .and_then(|m| m.get::<str>(key.as_ref()))
    {
        None => return resp_int(0),
        Some(e) => match e.value.as_stream() {
            Some(_) => e.value.byte_len(),
            None => return resp_wrongtype(),
        },
    };

    let (removed, new_len) = {
        let entry = db
            .entries
            .get_mut::<str>(ns.as_ref())
            .and_then(|m| m.get_mut::<str>(key.as_ref()))
            .expect("entry checked");
        let stream = entry.value_mut().as_stream_mut().expect("stream checked");
        let before = stream.entries.len();
        stream.entries.retain(|e| !ids.contains(&e.id));
        (before - stream.entries.len(), entry.value.byte_len())
    };

    if removed > 0 {
        let m = db.record_entry_mutation(&ns, &key, Some(old_len), Some(new_len));
        drop(db);
        m.emit();
    }
    resp_usize(removed)
}

pub(super) async fn cmd_xtrim(args: &[Vec<u8>], store: &Store) -> Cow<'static, [u8]> {
    if args.len() < 4 || !args[2].eq_ignore_ascii_case(b"MAXLEN") {
        return wrong_args(&args[0]);
    }
    let mut i = 3;
    if i < args.len() && (args[i] == b"~" || args[i] == b"=") {
        i += 1;
    }
    if i + 1 != args.len() {
        return resp_err_syntax();
    }
    let maxlen: usize = match std::str::from_utf8(&args[i])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(n) => n,
        None => return resp_err_not_integer(),
    };

    let (ns, key) = parse_ns_key(&args[1]);
    let mut db = store.write_shard(&ns, &key);
    db.purge_if_expired(&ns, &key);

    let old_len = match db
        .entries
        .get::<str>(ns.as_ref())
        .and_then(|m| m.get::<str>(key.as_ref()))
    {
        None => return resp_int(0),
        Some(e) => match e.value.as_stream() {
            Some(_) => e.value.byte_len(),
            None => return resp_wrongtype(),
        },
    };

    let (removed, new_len) = {
        let entry = db
            .entries
            .get_mut::<str>(ns.as_ref())
            .and_then(|m| m.get_mut::<str>(key.as_ref()))
            .expect("entry checked");
        let stream = entry.value_mut().as_stream_mut().expect("stream checked");
        if stream.entries.len() > maxlen {
            let excess = stream.entries.len() - maxlen;
            stream.entries.drain(..excess);
            (excess, entry.value.byte_len())
        } else {
            (0, old_len)
        }
    };

    if removed > 0 {
        let m = db.record_entry_mutation(&ns, &key, Some(old_len), Some(new_len));
        drop(db);
        m.emit();
    }
    resp_usize(removed)
}

fn parse_stream_cursor(raw_id: &[u8]) -> Option<StreamId> {
    if raw_id == b"0" || raw_id == b"0-0" {
        Some(StreamId { ms: 0, seq: 0 })
    } else if let Some(id) = parse_exact_id(raw_id) {
        Some(id)
    } else {
        let ms = std::str::from_utf8(raw_id).ok()?.parse::<u64>().ok()?;
        Some(StreamId { ms, seq: 0 })
    }
}

fn encode_xread_results(results: &[(&[u8], Vec<StreamEntry>)]) -> Cow<'static, [u8]> {
    if results.is_empty() {
        return resp_null();
    }
    let mut out = Vec::new();
    append_array_header(&mut out, results.len());
    for (display_key, entries) in results {
        append_array_header(&mut out, 2);
        append_bulk(&mut out, display_key);
        append_array_header(&mut out, entries.len());
        for e in entries {
            append_stream_entry(&mut out, e);
        }
    }
    Cow::Owned(out)
}

type StreamReadResult<'a> = Result<Vec<(&'a [u8], Vec<StreamEntry>)>, Cow<'static, [u8]>>;

fn try_xread_once<'a>(
    targets: &'a [(&'a [u8], String, String, StreamId)],
    store: &Store,
    count: Option<usize>,
    strip_prefix: Option<&[u8]>,
) -> StreamReadResult<'a> {
    let guards = store.read_all();
    let mut results: Vec<(&'a [u8], Vec<StreamEntry>)> = Vec::new();

    for (raw_key, ns, key, after_id) in targets {
        let db = &guards[store.shard_index(ns, key)];
        let Some(entry) = db
            .entries
            .get::<str>(ns.as_str())
            .and_then(|m| m.get::<str>(key.as_str()))
        else {
            continue;
        };
        if entry.is_expired() {
            continue;
        }
        let Some(stream) = entry.value.as_stream() else {
            return Err(resp_wrongtype());
        };
        let mut matched: Vec<StreamEntry> = stream
            .entries
            .iter()
            .filter(|e| e.id > *after_id)
            .cloned()
            .collect();
        if let Some(limit) = count {
            matched.truncate(limit);
        }
        if !matched.is_empty() {
            let display_key = match strip_prefix {
                Some(prefix) if raw_key.starts_with(prefix) => &raw_key[prefix.len()..],
                _ => *raw_key,
            };
            results.push((display_key, matched));
        }
    }
    Ok(results)
}

pub(super) async fn cmd_xread(
    args: &[Vec<u8>],
    store: &Store,
    pinned_ns: Option<&str>,
    in_tx: bool,
) -> Cow<'static, [u8]> {
    if args.len() < 4 {
        return wrong_args(&args[0]);
    }
    let mut i = 1;
    let mut count: Option<usize> = None;
    let mut block_ms: Option<u64> = None;
    while i < args.len() {
        if args[i].eq_ignore_ascii_case(b"COUNT") {
            if i + 1 >= args.len() {
                return resp_err_syntax();
            }
            count = match std::str::from_utf8(&args[i + 1])
                .ok()
                .and_then(|s| s.parse::<usize>().ok())
            {
                Some(n) => Some(n),
                None => return resp_err_not_integer(),
            };
            i += 2;
        } else if args[i].eq_ignore_ascii_case(b"BLOCK") {
            if i + 1 >= args.len() {
                return resp_err_syntax();
            }
            block_ms = match std::str::from_utf8(&args[i + 1])
                .ok()
                .and_then(|s| s.parse::<u64>().ok())
            {
                Some(n) => Some(n),
                None => return resp_err_not_integer(),
            };
            i += 2;
        } else if args[i].eq_ignore_ascii_case(b"STREAMS") {
            i += 1;
            break;
        } else {
            return resp_err_syntax();
        }
    }

    let rem = &args[i..];
    if rem.is_empty() || !rem.len().is_multiple_of(2) {
        return resp_err(
            "Unbalanced 'xread' list of streams: for each stream key an ID or '$' must be specified.",
        );
    }
    let half = rem.len() / 2;
    let keys = &rem[..half];
    let ids = &rem[half..];
    let strip_prefix = pinned_ns.map(|ns| format!("{ns}/").into_bytes());

    let mut targets: Vec<(&[u8], String, String, StreamId)> = Vec::with_capacity(half);
    {
        let _guard = if in_tx {
            None
        } else {
            Some(store.enter_command().await)
        };
        let guards = store.read_all();
        for (raw_key, raw_id) in keys.iter().zip(ids) {
            let (ns, key) = parse_ns_key(raw_key);
            let after_id = if raw_id == b"$" {
                let db = &guards[store.shard_index(&ns, &key)];
                match db
                    .entries
                    .get::<str>(ns.as_ref())
                    .and_then(|m| m.get::<str>(key.as_ref()))
                {
                    Some(e) if !e.is_expired() => match e.value.as_stream() {
                        Some(s) => s.last_id,
                        None => return resp_wrongtype(),
                    },
                    _ => StreamId::default(),
                }
            } else {
                match parse_stream_cursor(raw_id) {
                    Some(id) => id,
                    None => {
                        return resp_err("Invalid stream ID specified as stream command argument");
                    }
                }
            };
            targets.push((
                raw_key.as_slice(),
                ns.into_owned(),
                key.into_owned(),
                after_id,
            ));
        }
    }

    let Some(ms) = block_ms.filter(|_| !in_tx) else {
        let _guard = if in_tx {
            None
        } else {
            Some(store.enter_command().await)
        };
        return match try_xread_once(&targets, store, count, strip_prefix.as_deref()) {
            Ok(results) => encode_xread_results(&results),
            Err(err) => err,
        };
    };

    let deadline = if ms == 0 {
        None
    } else {
        Some(tokio::time::Instant::now() + Duration::from_millis(ms))
    };

    let waiters: Vec<std::sync::Arc<tokio::sync::Notify>> = targets
        .iter()
        .map(|(_, ns, key, _)| store.subscribe_key(ns, key))
        .collect();

    let resp = loop {
        let mut futs: Vec<_> = waiters
            .iter()
            .map(|n| {
                let mut f = Box::pin(n.notified());
                f.as_mut().enable();
                f
            })
            .collect();

        let attempt = {
            let _guard = store.enter_command().await;
            try_xread_once(&targets, store, count, strip_prefix.as_deref())
        };
        match attempt {
            Err(err) => break err,
            Ok(results) if !results.is_empty() => break encode_xread_results(&results),
            Ok(_) => {}
        }

        match deadline {
            Some(dl) => {
                if tokio::time::Instant::now() >= dl {
                    break resp_null();
                }
                if tokio::time::timeout_at(dl, wait_any_notified(&mut futs))
                    .await
                    .is_err()
                {
                    break resp_null();
                }
            }
            None => {
                wait_any_notified(&mut futs).await;
            }
        }
    };

    for ((_, ns, key, _), notify) in targets.iter().zip(waiters) {
        store.unsubscribe_key(ns, key, notify);
    }
    resp
}

pub(super) async fn cmd_xgroup(args: &[Vec<u8>], store: &Store) -> Cow<'static, [u8]> {
    if args.len() < 4 {
        return wrong_args(&args[0]);
    }
    if args[1].eq_ignore_ascii_case(b"CREATE") {
        if args.len() != 5 && args.len() != 6 {
            return wrong_args(&args[0]);
        }
        let mkstream = if args.len() == 6 {
            if args[5].eq_ignore_ascii_case(b"MKSTREAM") {
                true
            } else {
                return resp_err_syntax();
            }
        } else {
            false
        };
        let (ns, key) = parse_ns_key(&args[2]);
        let group_name = args[3].clone();
        let id_arg = &args[4];

        let mut db = store.write_shard(&ns, &key);
        db.purge_if_expired(&ns, &key);

        let exists = db
            .entries
            .get::<str>(ns.as_ref())
            .and_then(|m| m.get::<str>(key.as_ref()))
            .is_some();

        if !exists {
            if !mkstream {
                return resp_err(
                    "The XGROUP subcommand requires the key to exist. Note that for CREATE you may want to use the MKSTREAM option to create an empty stream automatically.",
                );
            }
            let last_delivered_id = if id_arg == b"$" {
                StreamId::default()
            } else {
                match parse_stream_cursor(id_arg) {
                    Some(id) => id,
                    None => {
                        return resp_err("Invalid stream ID specified as stream command argument");
                    }
                }
            };
            let mut groups = HashMap::new();
            groups.insert(
                group_name,
                StreamConsumerGroup {
                    last_delivered_id,
                    pending: BTreeMap::new(),
                },
            );
            let entry = Entry {
                value: ValueCell::new(Value::Stream(StreamData {
                    entries: Vec::new(),
                    last_id: StreamId::default(),
                    groups,
                })),
                hits: AtomicU64::new(0),
                expiry: None,
            };
            let m = db.put_deferred(&ns, &key, entry);
            drop(db);
            m.emit();
            return resp_ok();
        }

        let old_len = match db
            .entries
            .get::<str>(ns.as_ref())
            .and_then(|m| m.get::<str>(key.as_ref()))
        {
            Some(e) => match e.value.as_stream() {
                Some(_) => e.value.byte_len(),
                None => return resp_wrongtype(),
            },
            None => unreachable!(),
        };

        let new_len = {
            let entry = db
                .entries
                .get_mut::<str>(ns.as_ref())
                .and_then(|m| m.get_mut::<str>(key.as_ref()))
                .expect("checked");
            let stream = entry.value_mut().as_stream_mut().expect("stream checked");
            if stream.groups.contains_key(&group_name) {
                return Cow::Borrowed(b"-BUSYGROUP Consumer Group name already exists\r\n");
            }
            let last_delivered_id = if id_arg == b"$" {
                stream.last_id
            } else {
                match parse_stream_cursor(id_arg) {
                    Some(id) => id,
                    None => {
                        return resp_err("Invalid stream ID specified as stream command argument");
                    }
                }
            };
            stream.groups.insert(
                group_name,
                StreamConsumerGroup {
                    last_delivered_id,
                    pending: BTreeMap::new(),
                },
            );
            entry.value.byte_len()
        };

        let m = db.record_entry_mutation(&ns, &key, Some(old_len), Some(new_len));
        drop(db);
        m.emit();
        resp_ok()
    } else if args[1].eq_ignore_ascii_case(b"DESTROY") {
        if args.len() != 4 {
            return wrong_args(&args[0]);
        }
        let (ns, key) = parse_ns_key(&args[2]);
        let group_name = &args[3];
        let mut db = store.write_shard(&ns, &key);
        db.purge_if_expired(&ns, &key);

        let old_len = match db
            .entries
            .get::<str>(ns.as_ref())
            .and_then(|m| m.get::<str>(key.as_ref()))
        {
            None => return resp_int(0),
            Some(e) => match e.value.as_stream() {
                Some(_) => e.value.byte_len(),
                None => return resp_wrongtype(),
            },
        };

        let (removed, new_len) = {
            let entry = db
                .entries
                .get_mut::<str>(ns.as_ref())
                .and_then(|m| m.get_mut::<str>(key.as_ref()))
                .expect("checked");
            let stream = entry.value_mut().as_stream_mut().expect("stream checked");
            let removed = stream.groups.remove(group_name).is_some();
            (removed, entry.value.byte_len())
        };
        if removed {
            let m = db.record_entry_mutation(&ns, &key, Some(old_len), Some(new_len));
            drop(db);
            m.emit();
            resp_int(1)
        } else {
            resp_int(0)
        }
    } else {
        resp_err("unknown XGROUP subcommand")
    }
}

enum GroupReadId {
    Undelivered,
    After(StreamId),
}

fn try_xreadgroup_once<'a>(
    targets: &'a [(&'a [u8], String, String, GroupReadId)],
    store: &Store,
    group_name: &[u8],
    consumer: &[u8],
    count: Option<usize>,
    noack: bool,
    strip_prefix: Option<&[u8]>,
) -> StreamReadResult<'a> {
    let mut results: Vec<(&'a [u8], Vec<StreamEntry>)> = Vec::new();
    let delivered_at = now_ms();

    for (raw_key, ns, key, read_id) in targets {
        let mut db = store.write_shard(ns, key);
        db.purge_if_expired(ns, key);
        let old_len = match db
            .entries
            .get::<str>(ns.as_str())
            .and_then(|m| m.get::<str>(key.as_str()))
        {
            None => {
                return Err(Cow::Owned(format!(
                    "-NOGROUP No such key '{}' or consumer group '{}' in XREADGROUP with GROUP option\r\n",
                    String::from_utf8_lossy(raw_key),
                    String::from_utf8_lossy(group_name)
                ).into_bytes()));
            }
            Some(e) => match e.value.as_stream() {
                Some(s) => {
                    if !s.groups.contains_key(group_name) {
                        return Err(Cow::Owned(format!(
                            "-NOGROUP No such key '{}' or consumer group '{}' in XREADGROUP with GROUP option\r\n",
                            String::from_utf8_lossy(raw_key),
                            String::from_utf8_lossy(group_name)
                        ).into_bytes()));
                    }
                    e.value.byte_len()
                }
                None => return Err(resp_wrongtype()),
            },
        };

        let (matched, mutated, new_len) = {
            let entry = db
                .entries
                .get_mut::<str>(ns.as_str())
                .and_then(|m| m.get_mut::<str>(key.as_str()))
                .expect("checked");
            let stream = entry.value_mut().as_stream_mut().expect("stream checked");
            let group = stream.groups.get_mut(group_name).expect("group checked");
            match read_id {
                GroupReadId::Undelivered => {
                    let mut out: Vec<StreamEntry> = stream
                        .entries
                        .iter()
                        .filter(|e| e.id > group.last_delivered_id)
                        .cloned()
                        .collect();
                    if let Some(limit) = count {
                        out.truncate(limit);
                    }
                    let mutated = !out.is_empty();
                    if let Some(last) = out.last() {
                        group.last_delivered_id = last.id;
                    }
                    if !noack {
                        for e in &out {
                            group.pending.insert(
                                e.id,
                                StreamPendingEntry {
                                    consumer: consumer.to_vec(),
                                    delivered_at_ms: delivered_at,
                                    delivery_count: 1,
                                },
                            );
                        }
                    }
                    (out, mutated, entry.value.byte_len())
                }
                GroupReadId::After(after_id) => {
                    let pending_ids: Vec<StreamId> = group
                        .pending
                        .iter()
                        .filter(|(id, p)| **id > *after_id && p.consumer.as_slice() == consumer)
                        .map(|(id, _)| *id)
                        .collect();
                    let mut out = Vec::new();
                    for pid in pending_ids {
                        if let Some(limit) = count
                            && out.len() >= limit
                        {
                            break;
                        }
                        if let Some(se) = stream.entries.iter().find(|e| e.id == pid) {
                            out.push(se.clone());
                        }
                    }
                    (out, false, old_len)
                }
            }
        };

        if mutated {
            let m = db.record_entry_mutation(ns, key, Some(old_len), Some(new_len));
            drop(db);
            m.emit();
        } else {
            drop(db);
        }

        let display_key = match strip_prefix {
            Some(prefix) if raw_key.starts_with(prefix) => &raw_key[prefix.len()..],
            _ => *raw_key,
        };
        if !matched.is_empty() || matches!(read_id, GroupReadId::After(_)) {
            results.push((display_key, matched));
        }
    }

    Ok(results)
}

pub(super) async fn cmd_xreadgroup(
    args: &[Vec<u8>],
    store: &Store,
    pinned_ns: Option<&str>,
    in_tx: bool,
) -> Cow<'static, [u8]> {
    if args.len() < 7 || !args[1].eq_ignore_ascii_case(b"GROUP") {
        return wrong_args(&args[0]);
    }
    let group_name = &args[2];
    let consumer = &args[3];
    let mut i = 4;
    let mut count: Option<usize> = None;
    let mut block_ms: Option<u64> = None;
    let mut noack = false;

    while i < args.len() {
        if args[i].eq_ignore_ascii_case(b"COUNT") {
            if i + 1 >= args.len() {
                return resp_err_syntax();
            }
            count = match std::str::from_utf8(&args[i + 1])
                .ok()
                .and_then(|s| s.parse::<usize>().ok())
            {
                Some(n) => Some(n),
                None => return resp_err_not_integer(),
            };
            i += 2;
        } else if args[i].eq_ignore_ascii_case(b"BLOCK") {
            if i + 1 >= args.len() {
                return resp_err_syntax();
            }
            block_ms = match std::str::from_utf8(&args[i + 1])
                .ok()
                .and_then(|s| s.parse::<u64>().ok())
            {
                Some(n) => Some(n),
                None => return resp_err_not_integer(),
            };
            i += 2;
        } else if args[i].eq_ignore_ascii_case(b"NOACK") {
            noack = true;
            i += 1;
        } else if args[i].eq_ignore_ascii_case(b"STREAMS") {
            i += 1;
            break;
        } else {
            return resp_err_syntax();
        }
    }

    let rem = &args[i..];
    if rem.is_empty() || !rem.len().is_multiple_of(2) {
        return resp_err(
            "Unbalanced 'xreadgroup' list of streams: for each stream key an ID or '>' must be specified.",
        );
    }
    let half = rem.len() / 2;
    let keys = &rem[..half];
    let ids = &rem[half..];
    let strip_prefix = pinned_ns.map(|ns| format!("{ns}/").into_bytes());

    let mut targets: Vec<(&[u8], String, String, GroupReadId)> = Vec::with_capacity(half);
    let mut all_undelivered = true;
    for (raw_key, raw_id) in keys.iter().zip(ids) {
        let (ns, key) = parse_ns_key(raw_key);
        let read_id = if raw_id == b">" {
            GroupReadId::Undelivered
        } else {
            all_undelivered = false;
            match parse_stream_cursor(raw_id) {
                Some(id) => GroupReadId::After(id),
                None => return resp_err("Invalid stream ID specified as stream command argument"),
            }
        };
        targets.push((
            raw_key.as_slice(),
            ns.into_owned(),
            key.into_owned(),
            read_id,
        ));
    }

    let Some(ms) = block_ms.filter(|_| !in_tx && all_undelivered) else {
        let _guard = if in_tx {
            None
        } else {
            Some(store.enter_command().await)
        };
        return match try_xreadgroup_once(
            &targets,
            store,
            group_name,
            consumer,
            count,
            noack,
            strip_prefix.as_deref(),
        ) {
            Ok(results) => encode_xread_results(&results),
            Err(err) => err,
        };
    };

    let deadline = if ms == 0 {
        None
    } else {
        Some(tokio::time::Instant::now() + Duration::from_millis(ms))
    };

    let waiters: Vec<std::sync::Arc<tokio::sync::Notify>> = targets
        .iter()
        .map(|(_, ns, key, _)| store.subscribe_key(ns, key))
        .collect();

    let resp = loop {
        let mut futs: Vec<_> = waiters
            .iter()
            .map(|n| {
                let mut f = Box::pin(n.notified());
                f.as_mut().enable();
                f
            })
            .collect();

        let attempt = {
            let _guard = store.enter_command().await;
            try_xreadgroup_once(
                &targets,
                store,
                group_name,
                consumer,
                count,
                noack,
                strip_prefix.as_deref(),
            )
        };
        match attempt {
            Err(err) => break err,
            Ok(results) if !results.is_empty() => break encode_xread_results(&results),
            Ok(_) => {}
        }

        match deadline {
            Some(dl) => {
                if tokio::time::Instant::now() >= dl {
                    break resp_null();
                }
                if tokio::time::timeout_at(dl, wait_any_notified(&mut futs))
                    .await
                    .is_err()
                {
                    break resp_null();
                }
            }
            None => {
                wait_any_notified(&mut futs).await;
            }
        }
    };

    for ((_, ns, key, _), notify) in targets.iter().zip(waiters) {
        store.unsubscribe_key(ns, key, notify);
    }
    resp
}

pub(super) async fn cmd_xack(args: &[Vec<u8>], store: &Store) -> Cow<'static, [u8]> {
    if args.len() < 4 {
        return wrong_args(&args[0]);
    }
    let mut ids = Vec::with_capacity(args.len() - 3);
    for raw in &args[3..] {
        match parse_exact_id(raw) {
            Some(id) => ids.push(id),
            None => return resp_err("Invalid stream ID specified as stream command argument"),
        }
    }

    let (ns, key) = parse_ns_key(&args[1]);
    let group_name = &args[2];
    let mut db = store.write_shard(&ns, &key);
    db.purge_if_expired(&ns, &key);

    let old_len = match db
        .entries
        .get::<str>(ns.as_ref())
        .and_then(|m| m.get::<str>(key.as_ref()))
    {
        None => return resp_int(0),
        Some(e) => match e.value.as_stream() {
            Some(_) => e.value.byte_len(),
            None => return resp_wrongtype(),
        },
    };

    let (acked, new_len) = {
        let entry = db
            .entries
            .get_mut::<str>(ns.as_ref())
            .and_then(|m| m.get_mut::<str>(key.as_ref()))
            .expect("checked");
        let stream = entry.value_mut().as_stream_mut().expect("stream checked");
        let Some(group) = stream.groups.get_mut(group_name) else {
            return resp_int(0);
        };
        let mut acked = 0usize;
        for id in ids {
            if group.pending.remove(&id).is_some() {
                acked += 1;
            }
        }
        (acked, entry.value.byte_len())
    };

    if acked > 0 {
        let m = db.record_entry_mutation(&ns, &key, Some(old_len), Some(new_len));
        drop(db);
        m.emit();
    }
    resp_usize(acked)
}

pub(super) async fn cmd_xpending(args: &[Vec<u8>], store: &Store) -> Cow<'static, [u8]> {
    if args.len() != 3 && args.len() != 6 && args.len() != 7 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    let group_name = &args[2];

    let db = store.read_shard(&ns, &key);
    let stream = match db
        .entries
        .get::<str>(ns.as_ref())
        .and_then(|m| m.get::<str>(key.as_ref()))
    {
        None => {
            return Cow::Owned(
                format!(
                    "-NOGROUP No such key '{}' or consumer group '{}'\r\n",
                    String::from_utf8_lossy(&args[1]),
                    String::from_utf8_lossy(group_name)
                )
                .into_bytes(),
            );
        }
        Some(e) if e.is_expired() => {
            return Cow::Owned(
                format!(
                    "-NOGROUP No such key '{}' or consumer group '{}'\r\n",
                    String::from_utf8_lossy(&args[1]),
                    String::from_utf8_lossy(group_name)
                )
                .into_bytes(),
            );
        }
        Some(e) => match e.value.as_stream() {
            Some(s) => s,
            None => return resp_wrongtype(),
        },
    };
    let Some(group) = stream.groups.get(group_name) else {
        return Cow::Owned(
            format!(
                "-NOGROUP No such key '{}' or consumer group '{}'\r\n",
                String::from_utf8_lossy(&args[1]),
                String::from_utf8_lossy(group_name)
            )
            .into_bytes(),
        );
    };

    if args.len() == 3 {
        let mut out = Vec::new();
        append_array_header(&mut out, 4);
        out.extend_from_slice(format!(":{}\r\n", group.pending.len()).as_bytes());
        if let Some((min_id, _)) = group.pending.first_key_value() {
            append_bulk(&mut out, &min_id.format_bytes());
        } else {
            out.extend_from_slice(b"$-1\r\n");
        }
        if let Some((max_id, _)) = group.pending.last_key_value() {
            append_bulk(&mut out, &max_id.format_bytes());
        } else {
            out.extend_from_slice(b"$-1\r\n");
        }
        let mut by_consumer: BTreeMap<&[u8], usize> = BTreeMap::new();
        for p in group.pending.values() {
            *by_consumer.entry(p.consumer.as_slice()).or_insert(0) += 1;
        }
        if by_consumer.is_empty() {
            out.extend_from_slice(b"*-1\r\n");
        } else {
            append_array_header(&mut out, by_consumer.len());
            for (cname, cnt) in by_consumer {
                append_array_header(&mut out, 2);
                append_bulk(&mut out, cname);
                append_bulk(&mut out, cnt.to_string().as_bytes());
            }
        }
        return Cow::Owned(out);
    }

    let Some((start_id, start_inc)) = parse_range_bound(&args[3], true) else {
        return resp_err("Invalid stream ID specified as stream command argument");
    };
    let Some((end_id, end_inc)) = parse_range_bound(&args[4], false) else {
        return resp_err("Invalid stream ID specified as stream command argument");
    };
    let count: usize = match std::str::from_utf8(&args[5])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(n) => n,
        None => return resp_err_not_integer(),
    };
    let filter_consumer = args.get(6).map(|c| c.as_slice());
    let now = now_ms();

    let mut matched = Vec::new();
    for (id, p) in &group.pending {
        let ge_start = if start_inc {
            *id >= start_id
        } else {
            *id > start_id
        };
        let le_end = if end_inc { *id <= end_id } else { *id < end_id };
        if !ge_start || !le_end {
            continue;
        }
        if let Some(fc) = filter_consumer
            && p.consumer.as_slice() != fc
        {
            continue;
        }
        matched.push((*id, p));
        if matched.len() >= count {
            break;
        }
    }

    let mut out = Vec::new();
    append_array_header(&mut out, matched.len());
    for (id, p) in matched {
        append_array_header(&mut out, 4);
        append_bulk(&mut out, &id.format_bytes());
        append_bulk(&mut out, &p.consumer);
        let idle = now.saturating_sub(p.delivered_at_ms);
        out.extend_from_slice(format!(":{idle}\r\n").as_bytes());
        out.extend_from_slice(format!(":{}\r\n", p.delivery_count).as_bytes());
    }
    Cow::Owned(out)
}
