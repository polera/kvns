use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

use tracing::debug;

use super::expiry::schedule_expiry;
use super::{
    MAX_STRING_SIZE, check_oom, check_oom_net, cleanup_expired_key, cleanup_expired_keys,
    i64_to_bytes, normalize_range, parse_ns_key,
};
use crate::resp::{
    append_array_header, append_bulk, append_null, resp_bulk, resp_err,
    resp_err_invalid_expire_time, resp_err_not_float, resp_err_not_integer, resp_err_oom,
    resp_err_syntax, resp_int, resp_null, resp_ok, resp_usize, resp_wrongtype, wrong_args,
};
use crate::store::{
    Db, Entry, Store, StoreMetrics, checked_deadline_after, checked_deadline_from_unix,
};

enum SetExpiry {
    Deadline(Instant),
    AlreadyExpired,
    KeepTtl,
}

fn parse_positive_u64(raw: &[u8]) -> Result<u64, std::borrow::Cow<'static, [u8]>> {
    match std::str::from_utf8(raw)
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
    {
        Some(v) if v > 0 => Ok(v),
        _ => Err(resp_err_invalid_expire_time()),
    }
}

pub(crate) async fn cmd_set(args: &[Vec<u8>], store: &Store) -> std::borrow::Cow<'static, [u8]> {
    if args.len() < 3 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    let value = args[2].clone();
    if value.len() > MAX_STRING_SIZE {
        return resp_err("string exceeds maximum allowed size");
    }

    let mut nx = false;
    let mut xx = false;
    let mut get = false;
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
        } else if opt.eq_ignore_ascii_case(b"GET") {
            get = true;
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

    let value_len = value.len();
    let mut db = store.write_shard(&ns, &key);

    let (exists, prev_bytes, prev_expiry, had_expired) = match db
        .entries
        .get::<str>(ns.as_ref())
        .and_then(|m| m.get::<str>(key.as_ref()))
    {
        Some(existing) if !existing.is_expired() => {
            let prev = if get {
                match existing.value.as_string() {
                    Some(b) => Some(b.to_vec()),
                    None => return resp_wrongtype(),
                }
            } else {
                None
            };
            (true, prev, existing.expiry, false)
        }
        Some(_) => (false, None, None, true),
        None => (false, None, None, false),
    };

    if had_expired {
        let (_, m) = db.delete_any_deferred(ns.as_ref(), key.as_ref());
        m.emit();
    }

    if (nx && exists) || (xx && !exists) {
        return match prev_bytes {
            Some(bytes) => resp_bulk(&bytes),
            None => resp_null(),
        };
    }

    if matches!(expiry_opt, Some(SetExpiry::AlreadyExpired)) {
        if exists {
            let (_, m) = db.delete_any_deferred(ns.as_ref(), key.as_ref());
            drop(db);
            m.emit();
        }
        return if get {
            match prev_bytes {
                Some(bytes) => resp_bulk(&bytes),
                None => resp_null(),
            }
        } else {
            resp_ok()
        };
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

    let entry = Entry::with_expiry(value, expiry);
    let m = db.put_deferred(ns.as_ref(), key.as_ref(), entry);
    drop(db);
    m.emit();
    debug!(namespace = %ns, key = %key, "SET");

    if let Some(deadline) = expiry {
        schedule_expiry(store, ns.as_ref(), key.as_ref(), deadline);
    }

    if get {
        match prev_bytes {
            Some(bytes) => resp_bulk(&bytes),
            None => resp_null(),
        }
    } else {
        resp_ok()
    }
}

pub(super) async fn cmd_get(args: &[Vec<u8>], store: &Store) -> std::borrow::Cow<'static, [u8]> {
    if args.len() != 2 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    enum ReadGet {
        Missing,
        Expired,
        WrongType,
        Value(std::borrow::Cow<'static, [u8]>, bool), // resp-encoded value, is_ear
    }

    let read_state = {
        let db = store.read_shard(&ns, &key);
        match db
            .entries
            .get::<str>(ns.as_ref())
            .and_then(|m| m.get::<str>(key.as_ref()))
        {
            None => ReadGet::Missing,
            Some(entry) if entry.is_expired() => ReadGet::Expired,
            Some(entry) => match entry.value.as_string() {
                None => ReadGet::WrongType,
                Some(bytes) => {
                    // Atomic increment: no write lock needed for hit tracking.
                    if db.tracks_hits(&ns) {
                        entry
                            .hits
                            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    }
                    // Build the RESP response while still holding the read lock so
                    // we copy the value bytes exactly once (into the response buffer)
                    // rather than first into an intermediate Vec and then again into
                    // the response.
                    ReadGet::Value(resp_bulk(bytes), db.is_ear_namespace(&ns))
                }
            },
        }
    };

    match read_state {
        ReadGet::Missing => {
            let metric_ns = store.metric_namespace(&ns);
            metrics::counter!(
                "kvns_keyspace_lookups_total",
                "namespace" => metric_ns,
                "result" => "miss"
            )
            .increment(1);
            resp_null()
        }
        ReadGet::Expired => {
            cleanup_expired_key(store, &ns, &key).await;
            let metric_ns = store.metric_namespace(&ns);
            metrics::counter!(
                "kvns_keyspace_lookups_total",
                "namespace" => metric_ns,
                "result" => "miss"
            )
            .increment(1);
            resp_null()
        }
        ReadGet::WrongType => resp_wrongtype(),
        ReadGet::Value(resp, is_ear) => {
            if is_ear {
                let mut db = store.write_shard(&ns, &key);
                db.mark_ear(&ns, &key);
            }
            let metric_ns = store.metric_namespace(&ns);
            metrics::counter!(
                "kvns_keyspace_lookups_total",
                "namespace" => metric_ns,
                "result" => "hit"
            )
            .increment(1);
            resp
        }
    }
}

pub(super) async fn cmd_mget(args: &[Vec<u8>], store: &Store) -> std::borrow::Cow<'static, [u8]> {
    if args.len() < 2 {
        return wrong_args(&args[0]);
    }
    if args.len() == 2 {
        let (ns, key) = parse_ns_key(&args[1]);
        let (out, expired, found_ear) = {
            let db = store.read_shard(&ns, &key);
            let mut out = Vec::with_capacity(32);
            append_array_header(&mut out, 1);
            match db
                .entries
                .get::<str>(ns.as_ref())
                .and_then(|m| m.get::<str>(key.as_ref()))
            {
                None => {
                    append_null(&mut out);
                    (out, false, false)
                }
                Some(entry) if entry.is_expired() => {
                    append_null(&mut out);
                    (out, true, false)
                }
                Some(entry) => match entry.value.as_string() {
                    None => {
                        append_null(&mut out);
                        (out, false, false)
                    }
                    Some(bytes) => {
                        append_bulk(&mut out, bytes);
                        (out, false, db.is_ear_namespace(&ns))
                    }
                },
            }
        };
        if expired {
            cleanup_expired_key(store, &ns, &key).await;
        } else if found_ear {
            store.write_shard(&ns, &key).mark_ear(&ns, &key);
        }
        return out.into();
    }
    let keys: Vec<(std::borrow::Cow<'_, str>, std::borrow::Cow<'_, str>)> =
        args[1..].iter().map(|a| parse_ns_key(a)).collect();
    let (out, expired_keys, found_keys, ear_ns) = {
        let guards = store.read_all();
        let mut out = Vec::new();
        append_array_header(&mut out, keys.len());
        let mut expired_keys: Vec<(String, String)> = Vec::new();
        let mut found_keys: Vec<(String, String)> = Vec::new();
        let mut ear_ns: HashSet<String> = HashSet::new();
        for (ns, key) in &keys {
            let db = &guards[store.shard_index(ns, key)];
            match db
                .entries
                .get::<str>(ns.as_ref())
                .and_then(|m| m.get::<str>(key.as_ref()))
            {
                None => append_null(&mut out),
                Some(entry) if entry.is_expired() => {
                    expired_keys.push((ns.as_ref().to_owned(), key.as_ref().to_owned()));
                    append_null(&mut out);
                }
                Some(entry) => match entry.value.as_string() {
                    None => append_null(&mut out),
                    Some(bytes) => {
                        append_bulk(&mut out, bytes);
                        found_keys.push((ns.as_ref().to_owned(), key.as_ref().to_owned()));
                        if db.is_ear_namespace(ns) {
                            ear_ns.insert(ns.as_ref().to_owned());
                        }
                    }
                },
            }
        }
        (out, expired_keys, found_keys, ear_ns)
    };
    cleanup_expired_keys(store, &expired_keys).await;
    if !ear_ns.is_empty() {
        for (ns, key) in &found_keys {
            if ear_ns.contains::<str>(ns.as_ref()) {
                store.write_shard(ns, key).mark_ear(ns, key);
            }
        }
    }
    out.into()
}

pub(super) async fn cmd_mset(args: &[Vec<u8>], store: &Store) -> std::borrow::Cow<'static, [u8]> {
    if args.len() < 3 || !(args.len() - 1).is_multiple_of(2) {
        return wrong_args(&args[0]);
    }
    let mut deduped: Vec<(
        std::borrow::Cow<'_, str>,
        std::borrow::Cow<'_, str>,
        Vec<u8>,
    )> = Vec::with_capacity((args.len() - 1) / 2);
    let mut positions: HashMap<(String, String), usize> = HashMap::new();
    for c in args[1..].chunks(2) {
        let (ns, key) = parse_ns_key(&c[0]);
        let lookup = (ns.as_ref().to_owned(), key.as_ref().to_owned());
        if let Some(&idx) = positions.get(&lookup) {
            deduped[idx].2 = c[1].clone();
        } else {
            positions.insert(lookup, deduped.len());
            deduped.push((ns, key, c[1].clone()));
        }
    }

    let mut guards = store.write_all();
    let mut total_net = 0usize;
    let mut last_shard_ns: Option<(usize, String)> = None;
    for (ns, key, value) in &deduped {
        let idx = store.shard_index(ns, key);
        guards[idx].purge_if_expired(ns, key);
        total_net = total_net.saturating_add(guards[idx].net_delta(ns, key, value.len()));
        last_shard_ns = Some((idx, ns.as_ref().to_owned()));
    }
    if let Some((idx, ns_name)) = last_shard_ns
        && !check_oom_net(&mut guards[idx], &ns_name, total_net)
    {
        return resp_err_oom();
    }
    let mut metric_updates: Vec<StoreMetrics> = Vec::with_capacity(deduped.len());
    for (ns, key, value) in deduped {
        let db = &mut guards[store.shard_index(&ns, &key)];
        metric_updates.push(db.put_deferred(ns.as_ref(), key.as_ref(), Entry::new(value, None)));
    }
    drop(guards);
    for m in metric_updates {
        m.emit();
    }
    resp_ok()
}

pub(super) async fn cmd_msetnx(args: &[Vec<u8>], store: &Store) -> std::borrow::Cow<'static, [u8]> {
    if args.len() < 3 || !(args.len() - 1).is_multiple_of(2) {
        return wrong_args(&args[0]);
    }
    let mut pairs: Vec<(
        std::borrow::Cow<'_, str>,
        std::borrow::Cow<'_, str>,
        Vec<u8>,
    )> = Vec::with_capacity((args.len() - 1) / 2);
    let mut positions: HashMap<(String, String), usize> = HashMap::new();
    for c in args[1..].chunks(2) {
        let (ns, key) = parse_ns_key(&c[0]);
        let lookup = (ns.as_ref().to_owned(), key.as_ref().to_owned());
        if let Some(&idx) = positions.get(&lookup) {
            pairs[idx].2 = c[1].clone();
        } else {
            positions.insert(lookup, pairs.len());
            pairs.push((ns, key, c[1].clone()));
        }
    }

    let mut guards = store.write_all();
    let mut total_net = 0usize;
    let mut last_shard_ns: Option<(usize, String)> = None;
    for (ns, key, value) in &pairs {
        let idx = store.shard_index(ns, key);
        guards[idx].purge_if_expired(ns, key);
        if guards[idx]
            .entries
            .get::<str>(ns.as_ref())
            .and_then(|m| m.get::<str>(key.as_ref()))
            .is_some()
        {
            return resp_int(0);
        }
        total_net = total_net.saturating_add(Db::entry_size(ns, key, value.len()));
        last_shard_ns = Some((idx, ns.as_ref().to_owned()));
    }
    if let Some((idx, ns_name)) = last_shard_ns
        && !check_oom_net(&mut guards[idx], &ns_name, total_net)
    {
        return resp_err_oom();
    }
    let mut metric_updates: Vec<StoreMetrics> = Vec::with_capacity(pairs.len());
    for (ns, key, value) in pairs {
        let db = &mut guards[store.shard_index(&ns, &key)];
        metric_updates.push(db.put_deferred(ns.as_ref(), key.as_ref(), Entry::new(value, None)));
    }
    drop(guards);
    for m in metric_updates {
        m.emit();
    }
    resp_int(1)
}

pub(super) async fn cmd_setnx(args: &[Vec<u8>], store: &Store) -> std::borrow::Cow<'static, [u8]> {
    if args.len() != 3 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    let value = args[2].clone();
    let mut db = store.write_shard(&ns, &key);
    if let Some(e) = db
        .entries
        .get::<str>(ns.as_ref())
        .and_then(|m| m.get::<str>(key.as_ref()))
        && !e.is_expired()
    {
        return resp_int(0);
    }
    if !check_oom(&mut db, &ns, &key, value.len()) {
        return resp_err_oom();
    }
    let m = db.put_deferred(ns.as_ref(), key.as_ref(), Entry::new(value, None));
    drop(db);
    m.emit();
    resp_int(1)
}

pub(super) async fn cmd_getset(args: &[Vec<u8>], store: &Store) -> std::borrow::Cow<'static, [u8]> {
    if args.len() != 3 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    let new_value = args[2].clone();
    let mut db = store.write_shard(&ns, &key);
    db.purge_if_expired(&ns, &key);
    let old = match db
        .entries
        .get::<str>(ns.as_ref())
        .and_then(|m| m.get::<str>(key.as_ref()))
    {
        None => resp_null(),
        Some(entry) => match entry.value.as_string() {
            None => return resp_wrongtype(),
            Some(bytes) => resp_bulk(bytes),
        },
    };
    if !check_oom(&mut db, &ns, &key, new_value.len()) {
        return resp_err_oom();
    }
    let m = db.put_deferred(ns.as_ref(), key.as_ref(), Entry::new(new_value, None));
    drop(db);
    m.emit();
    old
}

pub(super) async fn cmd_getdel(args: &[Vec<u8>], store: &Store) -> std::borrow::Cow<'static, [u8]> {
    if args.len() != 2 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    let mut db = store.write_shard(&ns, &key);
    if db
        .entries
        .get::<str>(ns.as_ref())
        .and_then(|m| m.get::<str>(key.as_ref()))
        .is_some_and(|e| e.is_expired())
    {
        db.delete(&ns, &key);
        return resp_null();
    }
    // Clone value before releasing borrow, then delete.
    let val = match db
        .entries
        .get::<str>(ns.as_ref())
        .and_then(|m| m.get::<str>(key.as_ref()))
    {
        None => return resp_null(),
        Some(entry) => match entry.value.as_string() {
            None => return resp_wrongtype(),
            Some(bytes) => resp_bulk(bytes),
        },
    };
    db.delete(&ns, &key);
    val
}

pub(super) async fn cmd_getex(args: &[Vec<u8>], store: &Store) -> std::borrow::Cow<'static, [u8]> {
    if args.len() < 2 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    let mut db = store.write_shard(&ns, &key);
    if db
        .entries
        .get::<str>(ns.as_ref())
        .and_then(|m| m.get::<str>(key.as_ref()))
        .is_some_and(|e| e.is_expired())
    {
        db.delete(&ns, &key);
        return resp_null();
    }
    // Get value first
    let (val_bytes, _old_expiry) = match db
        .entries
        .get::<str>(ns.as_ref())
        .and_then(|m| m.get::<str>(key.as_ref()))
    {
        None => return resp_null(),
        Some(entry) => match entry.value.as_string() {
            None => return resp_wrongtype(),
            Some(bytes) => (bytes.to_vec(), entry.expiry),
        },
    };
    let response = resp_bulk(&val_bytes);

    // Parse options
    if args.len() == 2 {
        return response;
    }
    let opt = String::from_utf8_lossy(&args[2]).to_ascii_uppercase();

    let new_expiry: Option<Option<Instant>> = if opt == "PERSIST" {
        Some(None)
    } else {
        if args.len() < 4 {
            return resp_err_syntax();
        }
        let amount: u64 = match std::str::from_utf8(&args[3])
            .ok()
            .and_then(|s| s.parse().ok())
        {
            Some(n) => n,
            None => return resp_err_invalid_expire_time(),
        };
        let deadline = match opt.as_str() {
            "EX" => checked_deadline_after(Instant::now(), Duration::from_secs(amount)),
            "PX" => checked_deadline_after(Instant::now(), Duration::from_millis(amount)),
            "EXAT" => checked_deadline_from_unix(Duration::from_secs(amount)),
            "PXAT" => checked_deadline_from_unix(Duration::from_millis(amount)),
            _ => return resp_err_syntax(),
        };
        match deadline {
            Some(d) => Some(Some(d)),
            None => return resp_err_invalid_expire_time(),
        }
    };

    if let Some(new_exp) = new_expiry
        && let Some(entry) = db
            .entries
            .get_mut::<str>(ns.as_ref())
            .and_then(|m| m.get_mut::<str>(key.as_ref()))
    {
        entry.expiry = new_exp;
        let deadline = new_exp;
        db.touch_key_version(&ns, &key);
        db.persist_entry_if_configured(&ns, &key);
        drop(db);
        if let Some(d) = deadline {
            schedule_expiry(store, ns.as_ref(), key.as_ref(), d);
        }
    }
    response
}

pub(super) async fn cmd_append(args: &[Vec<u8>], store: &Store) -> std::borrow::Cow<'static, [u8]> {
    if args.len() != 3 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    let append_data = &args[2];
    let mut db = store.write_shard(&ns, &key);
    db.purge_if_expired(&ns, &key);
    let existing_len: Option<usize> = match db
        .entries
        .get::<str>(ns.as_ref())
        .and_then(|m| m.get::<str>(key.as_ref()))
    {
        None => None,
        Some(e) => match e.value.as_string() {
            None => return resp_wrongtype(),
            Some(b) => Some(b.len()),
        },
    };
    let result_len = existing_len.unwrap_or(0).saturating_add(append_data.len());
    if result_len > MAX_STRING_SIZE {
        return resp_err("string exceeds maximum allowed size");
    }
    if !check_oom(&mut db, &ns, &key, result_len) {
        return resp_err_oom();
    }
    let entry = db
        .entries
        .entry(ns.clone().into_owned())
        .or_default()
        .entry(key.clone().into_owned())
        .or_insert_with(|| Entry::new(vec![], None));
    match entry.value_mut().as_string_mut() {
        None => return resp_wrongtype(),
        Some(b) => b.extend_from_slice(append_data),
    }
    let m = db.record_entry_mutation(&ns, &key, existing_len, Some(result_len));
    drop(db);
    m.emit();
    resp_usize(result_len)
}

pub(super) async fn cmd_strlen(args: &[Vec<u8>], store: &Store) -> std::borrow::Cow<'static, [u8]> {
    if args.len() != 2 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    let (resp, expired) = {
        let db = store.read_shard(&ns, &key);
        match db
            .entries
            .get::<str>(ns.as_ref())
            .and_then(|m| m.get::<str>(key.as_ref()))
        {
            None => (resp_int(0), false),
            Some(entry) if entry.is_expired() => (resp_int(0), true),
            Some(entry) => match entry.value.as_string() {
                None => (resp_wrongtype(), false),
                Some(bytes) => (resp_usize(bytes.len()), false),
            },
        }
    };
    if expired {
        cleanup_expired_key(store, &ns, &key).await;
    }
    resp
}

async fn apply_integer_op(
    ns: &str,
    key: &str,
    store: &Store,
    delta: i64,
    overflow_msg: &str,
) -> std::borrow::Cow<'static, [u8]> {
    let mut db = store.write_shard(ns, key);
    db.purge_if_expired(ns, key);
    let (current, existing_expiry): (i64, Option<Instant>) =
        match db.entries.get::<str>(ns).and_then(|m| m.get::<str>(key)) {
            None => (0, None),
            Some(entry) => match entry.value.as_string() {
                None => return resp_wrongtype(),
                Some(bytes) => match std::str::from_utf8(bytes).ok().and_then(|s| s.parse().ok()) {
                    Some(n) => (n, entry.expiry),
                    None => return resp_err_not_integer(),
                },
            },
        };
    let next = match current.checked_add(delta) {
        Some(n) => n,
        None => return resp_err(overflow_msg),
    };
    let new_value = i64_to_bytes(next);
    if !check_oom(&mut db, ns, key, new_value.len()) {
        return resp_err_oom();
    }
    let m = db.put_deferred(ns, key, Entry::with_expiry(new_value, existing_expiry));
    drop(db);
    m.emit();
    resp_int(next)
}

pub(crate) async fn cmd_incr(args: &[Vec<u8>], store: &Store) -> std::borrow::Cow<'static, [u8]> {
    if args.len() != 2 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    apply_integer_op(&ns, &key, store, 1, "increment would overflow").await
}

pub(super) async fn cmd_incrby(args: &[Vec<u8>], store: &Store) -> std::borrow::Cow<'static, [u8]> {
    if args.len() != 3 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    let by: i64 = match std::str::from_utf8(&args[2])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(n) => n,
        None => return resp_err_not_integer(),
    };
    apply_integer_op(&ns, &key, store, by, "increment would overflow").await
}

pub(super) async fn cmd_decr(args: &[Vec<u8>], store: &Store) -> std::borrow::Cow<'static, [u8]> {
    if args.len() != 2 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    apply_integer_op(&ns, &key, store, -1, "decrement would overflow").await
}

pub(super) async fn cmd_decrby(args: &[Vec<u8>], store: &Store) -> std::borrow::Cow<'static, [u8]> {
    if args.len() != 3 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    let by: i64 = match std::str::from_utf8(&args[2])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(n) => n,
        None => return resp_err_not_integer(),
    };
    let delta = match by.checked_neg() {
        Some(v) => v,
        None => return resp_err("decrement would overflow"),
    };
    apply_integer_op(&ns, &key, store, delta, "decrement would overflow").await
}

pub(super) async fn cmd_incrbyfloat(
    args: &[Vec<u8>],
    store: &Store,
) -> std::borrow::Cow<'static, [u8]> {
    if args.len() != 3 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    let by: f64 = match std::str::from_utf8(&args[2])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(n) => n,
        None => return resp_err_not_float(),
    };
    let mut db = store.write_shard(&ns, &key);
    db.purge_if_expired(&ns, &key);
    let (current, existing_expiry): (f64, Option<Instant>) = match db
        .entries
        .get::<str>(ns.as_ref())
        .and_then(|m| m.get::<str>(key.as_ref()))
    {
        None => (0.0, None),
        Some(entry) => match entry.value.as_string() {
            None => return resp_wrongtype(),
            Some(bytes) => match std::str::from_utf8(bytes).ok().and_then(|s| s.parse().ok()) {
                Some(n) => (n, entry.expiry),
                None => return resp_err_not_float(),
            },
        },
    };
    let next = current + by;
    if next.is_nan() || next.is_infinite() {
        return resp_err("increment would produce NaN or Infinity");
    }
    let mut new_value = Vec::with_capacity(24);
    {
        use std::io::Write;
        write!(new_value, "{}", next).unwrap();
    }
    if !check_oom(&mut db, &ns, &key, new_value.len()) {
        return resp_err_oom();
    }
    let m = db.put_deferred(
        ns.as_ref(),
        key.as_ref(),
        Entry::with_expiry(new_value.clone(), existing_expiry),
    );
    drop(db);
    m.emit();
    resp_bulk(&new_value)
}

pub(super) async fn cmd_setrange(
    args: &[Vec<u8>],
    store: &Store,
) -> std::borrow::Cow<'static, [u8]> {
    if args.len() != 4 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    let offset: usize = match std::str::from_utf8(&args[2])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(n) => n,
        None => return resp_err_not_integer(),
    };
    let replacement = &args[3];
    let Some(needed_len) = offset.checked_add(replacement.len()) else {
        return resp_err("string exceeds maximum allowed size");
    };
    if needed_len > MAX_STRING_SIZE {
        return resp_err("string exceeds maximum allowed size");
    }
    let mut db = store.write_shard(&ns, &key);
    db.purge_if_expired(&ns, &key);
    let (existing_len, existing_expiry) = match db
        .entries
        .get::<str>(ns.as_ref())
        .and_then(|m| m.get::<str>(key.as_ref()))
    {
        None => (0usize, None),
        Some(entry) => match entry.value.as_string() {
            None => return resp_wrongtype(),
            Some(bytes) => (bytes.len(), entry.expiry),
        },
    };
    let final_len = existing_len.max(needed_len);
    if !check_oom(&mut db, &ns, &key, final_len) {
        return resp_err_oom();
    }
    let mut new_val = db
        .entries
        .get::<str>(ns.as_ref())
        .and_then(|m| m.get::<str>(key.as_ref()))
        .and_then(|e| e.value.as_string())
        .map(|b| b.to_vec())
        .unwrap_or_default();
    if new_val.len() < needed_len {
        new_val.resize(needed_len, 0);
    }
    new_val[offset..needed_len].copy_from_slice(replacement);
    let new_len = new_val.len();
    let m = db.put_deferred(
        ns.as_ref(),
        key.as_ref(),
        Entry::with_expiry(new_val, existing_expiry),
    );
    drop(db);
    m.emit();
    resp_usize(new_len)
}

pub(super) async fn cmd_getrange(
    args: &[Vec<u8>],
    store: &Store,
) -> std::borrow::Cow<'static, [u8]> {
    if args.len() != 4 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    let start_i: i64 = match std::str::from_utf8(&args[2])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(n) => n,
        None => return resp_err_not_integer(),
    };
    let end_i: i64 = match std::str::from_utf8(&args[3])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(n) => n,
        None => return resp_err_not_integer(),
    };
    let (resp, expired, mark, is_ear) = {
        let db = store.read_shard(&ns, &key);
        match db
            .entries
            .get::<str>(ns.as_ref())
            .and_then(|m| m.get::<str>(key.as_ref()))
        {
            None => (resp_bulk(b""), false, false, false),
            Some(entry) if entry.is_expired() => (resp_bulk(b""), true, false, false),
            Some(entry) => match entry.value.as_string() {
                None => (resp_wrongtype(), false, false, false),
                Some(bytes) => match normalize_range(bytes.len(), start_i, end_i) {
                    None => (resp_bulk(b""), false, false, false),
                    Some((start, end)) => (
                        resp_bulk(&bytes[start..=end]),
                        false,
                        true,
                        db.is_ear_namespace(&ns),
                    ),
                },
            },
        }
    };
    if expired {
        cleanup_expired_key(store, &ns, &key).await;
    } else if mark && is_ear {
        let mut db = store.write_shard(&ns, &key);
        db.mark_ear(&ns, &key);
    }
    resp
}

// ═══════════════════════════════════════════════════════════════════════════════
// LIST COMMANDS
// ═══════════════════════════════════════════════════════════════════════════════
