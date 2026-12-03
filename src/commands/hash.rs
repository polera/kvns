use std::collections::HashMap;
use std::sync::atomic::AtomicU64;

use super::{
    ConnState, MAX_RANDMEMBER_COUNT, check_oom, check_oom_net, cleanup_expired_key, i64_to_bytes,
    parse_ns_key, resp_array_of_nulls,
};
use crate::resp::{
    append_array_header, append_bulk, append_null, build_array, resp_array, resp_bulk, resp_err,
    resp_err_not_float, resp_err_not_integer, resp_err_oom, resp_int, resp_map, resp_null,
    resp_usize, resp_wrongtype, wrong_args,
};
use crate::store::{Db, Entry, Store, Value, ValueCell};

pub(super) async fn cmd_hset(args: &[Vec<u8>], store: &Store) -> std::borrow::Cow<'static, [u8]> {
    if args.len() < 4 || !(args.len() - 2).is_multiple_of(2) {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    let mut deduped: HashMap<&[u8], &[u8]> = HashMap::new();
    for c in args[2..].chunks(2) {
        deduped.insert(c[0].as_slice(), c[1].as_slice());
    }
    let mut db = store.write_shard(&ns, &key);
    db.purge_if_expired(&ns, &key);

    let (existing_byte_len, oom_net): (Option<usize>, usize) = match db
        .entries
        .get::<str>(ns.as_ref())
        .and_then(|m| m.get::<str>(key.as_ref()))
    {
        None => {
            let value_bytes: usize = deduped.iter().map(|(k, v)| k.len() + v.len()).sum();
            (None, Db::entry_size(&ns, &key, value_bytes))
        }
        Some(e) => match e.value.as_hash() {
            None => return resp_wrongtype(),
            Some(h) => {
                let existing = h.iter().map(|(k, v)| k.len() + v.len()).sum();
                let net: isize = deduped
                    .iter()
                    .map(|(field, value)| match h.get(*field) {
                        None => (field.len() + value.len()) as isize,
                        Some(old_v) => value.len() as isize - old_v.len() as isize,
                    })
                    .sum();
                (Some(existing), net.max(0) as usize)
            }
        },
    };
    if !check_oom_net(&mut db, &ns, oom_net) {
        return resp_err_oom();
    }

    let entry = db
        .entries
        .entry(ns.clone().into_owned())
        .or_default()
        .entry(key.clone().into_owned())
        .or_insert_with(|| Entry {
            value: ValueCell::new(Value::Hash(HashMap::new())),
            hits: AtomicU64::new(0),
            expiry: None,
        });

    let hash = match entry.value_mut().as_hash_mut() {
        Some(h) => h,
        None => return resp_wrongtype(),
    };

    let mut new_fields = 0i64;
    for (field, value) in deduped {
        if hash.insert(field.to_vec(), value.to_vec()).is_none() {
            new_fields += 1;
        }
    }

    let new_byte_len: usize = hash.iter().map(|(k, v)| k.len() + v.len()).sum();
    let m = db.record_entry_mutation(&ns, &key, existing_byte_len, Some(new_byte_len));
    drop(db);
    m.emit();

    resp_int(new_fields)
}

pub(super) async fn cmd_hget(args: &[Vec<u8>], store: &Store) -> std::borrow::Cow<'static, [u8]> {
    if args.len() != 3 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    let field = &args[2];
    let (resp, expired, field_found, is_ear) = {
        let db = store.read_shard(&ns, &key);
        match db
            .entries
            .get::<str>(ns.as_ref())
            .and_then(|m| m.get::<str>(key.as_ref()))
        {
            None => (resp_null(), false, false, false),
            Some(entry) if entry.is_expired() => (resp_null(), true, false, false),
            Some(entry) => match entry.value.as_hash() {
                None => (resp_wrongtype(), false, false, false),
                Some(h) => match h.get(field.as_slice()) {
                    None => (resp_null(), false, false, false),
                    Some(v) => (resp_bulk(v), false, true, db.is_ear_namespace(&ns)),
                },
            },
        }
    };
    if expired {
        cleanup_expired_key(store, &ns, &key).await;
    }
    if field_found && is_ear {
        let mut db = store.write_shard(&ns, &key);
        db.mark_ear(&ns, &key);
    }
    resp
}

pub(super) async fn cmd_hdel(args: &[Vec<u8>], store: &Store) -> std::borrow::Cow<'static, [u8]> {
    if args.len() < 3 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    let fields = &args[2..];
    let mut db = store.write_shard(&ns, &key);
    db.purge_if_expired(&ns, &key);
    let (removed, old_len, new_len) = match db
        .entries
        .get_mut::<str>(ns.as_ref())
        .and_then(|m| m.get_mut::<str>(key.as_ref()))
    {
        None => return resp_int(0),
        Some(entry) => match entry.value_mut().as_hash_mut() {
            None => return resp_wrongtype(),
            Some(h) => {
                let old_len: usize = h.iter().map(|(k, v)| k.len() + v.len()).sum();
                let mut removed = 0i64;
                for f in fields {
                    if h.remove(f.as_slice()).is_some() {
                        removed += 1;
                    }
                }
                let new_len =
                    (!h.is_empty()).then(|| h.iter().map(|(k, v)| k.len() + v.len()).sum());
                (removed, old_len, new_len)
            }
        },
    };
    if removed > 0 {
        let m = db.record_entry_mutation(&ns, &key, Some(old_len), new_len);
        drop(db);
        m.emit();
    }
    resp_int(removed)
}

pub(super) async fn cmd_hexists(
    args: &[Vec<u8>],
    store: &Store,
) -> std::borrow::Cow<'static, [u8]> {
    if args.len() != 3 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    let field = &args[2];
    let (resp, expired) = {
        let db = store.read_shard(&ns, &key);
        match db
            .entries
            .get::<str>(ns.as_ref())
            .and_then(|m| m.get::<str>(key.as_ref()))
        {
            None => (resp_int(0), false),
            Some(entry) if entry.is_expired() => (resp_int(0), true),
            Some(entry) => match entry.value.as_hash() {
                None => (resp_wrongtype(), false),
                Some(h) => (
                    resp_int(if h.contains_key(field.as_slice()) {
                        1
                    } else {
                        0
                    }),
                    false,
                ),
            },
        }
    };
    if expired {
        cleanup_expired_key(store, &ns, &key).await;
    }
    resp
}

pub(super) async fn cmd_hgetall(
    args: &[Vec<u8>],
    store: &Store,
    conn: &ConnState,
) -> std::borrow::Cow<'static, [u8]> {
    if args.len() != 2 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    let empty: std::borrow::Cow<'static, [u8]> = if conn.resp_version >= 3 {
        std::borrow::Cow::Borrowed(b"%0\r\n")
    } else {
        resp_array(&[])
    };
    let (resp, expired, found, is_ear) = {
        let db = store.read_shard(&ns, &key);
        match db
            .entries
            .get::<str>(ns.as_ref())
            .and_then(|m| m.get::<str>(key.as_ref()))
        {
            None => (empty, false, false, false),
            Some(entry) if entry.is_expired() => (empty, true, false, false),
            Some(entry) => match entry.value.as_hash() {
                None => (resp_wrongtype(), false, false, false),
                Some(h) => {
                    let is_ear = db.is_ear_namespace(&ns);
                    if conn.resp_version >= 3 {
                        let pairs: Vec<(Vec<u8>, Vec<u8>)> =
                            h.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
                        (resp_map(&pairs), false, true, is_ear)
                    } else {
                        let resp = build_array(
                            h.len() * 2,
                            h.iter().flat_map(|(k, v)| [k.as_slice(), v.as_slice()]),
                        );
                        (resp, false, true, is_ear)
                    }
                }
            },
        }
    };
    if expired {
        cleanup_expired_key(store, &ns, &key).await;
    }
    if found && is_ear {
        let mut db = store.write_shard(&ns, &key);
        db.mark_ear(&ns, &key);
    }
    resp
}

pub(super) async fn cmd_hkeys(args: &[Vec<u8>], store: &Store) -> std::borrow::Cow<'static, [u8]> {
    if args.len() != 2 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    let (resp, expired, found, is_ear) = {
        let db = store.read_shard(&ns, &key);
        match db
            .entries
            .get::<str>(ns.as_ref())
            .and_then(|m| m.get::<str>(key.as_ref()))
        {
            None => (resp_array(&[]), false, false, false),
            Some(entry) if entry.is_expired() => (resp_array(&[]), true, false, false),
            Some(entry) => match entry.value.as_hash() {
                None => (resp_wrongtype(), false, false, false),
                Some(h) => {
                    let resp = build_array(h.len(), h.keys().map(|k| k.as_slice()));
                    (resp, false, true, db.is_ear_namespace(&ns))
                }
            },
        }
    };
    if expired {
        cleanup_expired_key(store, &ns, &key).await;
    }
    if found && is_ear {
        let mut db = store.write_shard(&ns, &key);
        db.mark_ear(&ns, &key);
    }
    resp
}

pub(super) async fn cmd_hvals(args: &[Vec<u8>], store: &Store) -> std::borrow::Cow<'static, [u8]> {
    if args.len() != 2 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    let (resp, expired, found, is_ear) = {
        let db = store.read_shard(&ns, &key);
        match db
            .entries
            .get::<str>(ns.as_ref())
            .and_then(|m| m.get::<str>(key.as_ref()))
        {
            None => (resp_array(&[]), false, false, false),
            Some(entry) if entry.is_expired() => (resp_array(&[]), true, false, false),
            Some(entry) => match entry.value.as_hash() {
                None => (resp_wrongtype(), false, false, false),
                Some(h) => {
                    let resp = build_array(h.len(), h.values().map(|v| v.as_slice()));
                    (resp, false, true, db.is_ear_namespace(&ns))
                }
            },
        }
    };
    if expired {
        cleanup_expired_key(store, &ns, &key).await;
    }
    if found && is_ear {
        let mut db = store.write_shard(&ns, &key);
        db.mark_ear(&ns, &key);
    }
    resp
}

pub(super) async fn cmd_hlen(args: &[Vec<u8>], store: &Store) -> std::borrow::Cow<'static, [u8]> {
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
            Some(entry) => match entry.value.as_hash() {
                None => (resp_wrongtype(), false),
                Some(h) => (resp_usize(h.len()), false),
            },
        }
    };
    if expired {
        cleanup_expired_key(store, &ns, &key).await;
    }
    resp
}

pub(super) async fn cmd_hmget(args: &[Vec<u8>], store: &Store) -> std::borrow::Cow<'static, [u8]> {
    if args.len() < 3 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    let fields = &args[2..];
    let nulls = resp_array_of_nulls(fields.len());
    let (resp, expired, found, is_ear) = {
        let db = store.read_shard(&ns, &key);
        match db
            .entries
            .get::<str>(ns.as_ref())
            .and_then(|m| m.get::<str>(key.as_ref()))
        {
            None => (nulls, false, false, false),
            Some(entry) if entry.is_expired() => (nulls, true, false, false),
            Some(entry) => match entry.value.as_hash() {
                None => (resp_wrongtype(), false, false, false),
                Some(h) => {
                    let mut out = Vec::new();
                    append_array_header(&mut out, fields.len());
                    for f in fields {
                        match h.get(f.as_slice()) {
                            None => append_null(&mut out),
                            Some(v) => append_bulk(&mut out, v),
                        }
                    }
                    (out.into(), false, true, db.is_ear_namespace(&ns))
                }
            },
        }
    };
    if expired {
        cleanup_expired_key(store, &ns, &key).await;
    }
    if found && is_ear {
        let mut db = store.write_shard(&ns, &key);
        db.mark_ear(&ns, &key);
    }
    resp
}

pub(super) async fn cmd_hincrby(
    args: &[Vec<u8>],
    store: &Store,
) -> std::borrow::Cow<'static, [u8]> {
    if args.len() != 4 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    let field = args[2].clone();
    let by: i64 = match std::str::from_utf8(&args[3])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(n) => n,
        None => return resp_err_not_integer(),
    };
    let mut db = store.write_shard(&ns, &key);
    db.purge_if_expired(&ns, &key);

    let (current, existing_len, old_field_bytes): (i64, Option<usize>, Option<usize>) = match db
        .entries
        .get::<str>(ns.as_ref())
        .and_then(|m| m.get::<str>(key.as_ref()))
    {
        None => (0, None, None),
        Some(entry) => match entry.value.as_hash() {
            None => return resp_wrongtype(),
            Some(h) => {
                let total_len: usize = h.iter().map(|(k, v)| k.len() + v.len()).sum();
                match h.get(field.as_slice()) {
                    None => (0, Some(total_len), None),
                    Some(v) => match std::str::from_utf8(v).ok().and_then(|s| s.parse().ok()) {
                        Some(n) => (n, Some(total_len), Some(v.len())),
                        None => return resp_err("hash value is not an integer"),
                    },
                }
            }
        },
    };

    let next = match current.checked_add(by) {
        Some(n) => n,
        None => return resp_err("increment would overflow"),
    };
    let new_val = i64_to_bytes(next);
    let new_total_len = match (existing_len, old_field_bytes) {
        (None, _) => field.len() + new_val.len(),
        (Some(total), None) => total + field.len() + new_val.len(),
        (Some(total), Some(old_v)) => total.saturating_sub(old_v).saturating_add(new_val.len()),
    };
    if !check_oom(&mut db, &ns, &key, new_total_len) {
        return resp_err_oom();
    }

    let entry = db
        .entries
        .entry(ns.clone().into_owned())
        .or_default()
        .entry(key.clone().into_owned())
        .or_insert_with(|| Entry {
            value: ValueCell::new(Value::Hash(HashMap::new())),
            hits: AtomicU64::new(0),
            expiry: None,
        });
    match entry.value_mut().as_hash_mut() {
        Some(h) => {
            h.insert(field, new_val);
        }
        None => return resp_wrongtype(),
    }
    let m = db.record_entry_mutation(&ns, &key, existing_len, Some(new_total_len));
    drop(db);
    m.emit();
    resp_int(next)
}

pub(super) async fn cmd_hincrbyfloat(
    args: &[Vec<u8>],
    store: &Store,
) -> std::borrow::Cow<'static, [u8]> {
    if args.len() != 4 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    let field = args[2].clone();
    let by: f64 = match std::str::from_utf8(&args[3])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(n) => n,
        None => return resp_err_not_float(),
    };
    let mut db = store.write_shard(&ns, &key);
    db.purge_if_expired(&ns, &key);

    let (current, existing_len, old_field_bytes): (f64, Option<usize>, Option<usize>) = match db
        .entries
        .get::<str>(ns.as_ref())
        .and_then(|m| m.get::<str>(key.as_ref()))
    {
        None => (0.0, None, None),
        Some(entry) => match entry.value.as_hash() {
            None => return resp_wrongtype(),
            Some(h) => {
                let total_len: usize = h.iter().map(|(k, v)| k.len() + v.len()).sum();
                match h.get(field.as_slice()) {
                    None => (0.0, Some(total_len), None),
                    Some(v) => match std::str::from_utf8(v).ok().and_then(|s| s.parse().ok()) {
                        Some(n) => (n, Some(total_len), Some(v.len())),
                        None => return resp_err("hash value is not a float"),
                    },
                }
            }
        },
    };

    let next = current + by;
    if next.is_nan() || next.is_infinite() {
        return resp_err("increment would produce NaN or Infinity");
    }
    let new_val = format!("{}", next).into_bytes();
    let new_total_len = match (existing_len, old_field_bytes) {
        (None, _) => field.len() + new_val.len(),
        (Some(total), None) => total + field.len() + new_val.len(),
        (Some(total), Some(old_v)) => total.saturating_sub(old_v).saturating_add(new_val.len()),
    };
    if !check_oom(&mut db, &ns, &key, new_total_len) {
        return resp_err_oom();
    }

    let entry = db
        .entries
        .entry(ns.clone().into_owned())
        .or_default()
        .entry(key.clone().into_owned())
        .or_insert_with(|| Entry {
            value: ValueCell::new(Value::Hash(HashMap::new())),
            hits: AtomicU64::new(0),
            expiry: None,
        });
    match entry.value_mut().as_hash_mut() {
        Some(h) => {
            h.insert(field, new_val.clone());
        }
        None => return resp_wrongtype(),
    }
    let m = db.record_entry_mutation(&ns, &key, existing_len, Some(new_total_len));
    drop(db);
    m.emit();
    resp_bulk(&new_val)
}

pub(super) async fn cmd_hrandfield(
    args: &[Vec<u8>],
    store: &Store,
) -> std::borrow::Cow<'static, [u8]> {
    if args.len() < 2 || args.len() > 4 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    let count_opt: Option<i64> = if args.len() >= 3 {
        match std::str::from_utf8(&args[2])
            .ok()
            .and_then(|s| s.parse().ok())
        {
            Some(n) => Some(n),
            None => return resp_err_not_integer(),
        }
    } else {
        None
    };
    let withvalues =
        args.len() >= 4 && String::from_utf8_lossy(&args[3]).to_ascii_uppercase() == "WITHVALUES";

    let (resp, expired, mark, is_ear) = {
        let db = store.read_shard(&ns, &key);
        match db
            .entries
            .get::<str>(ns.as_ref())
            .and_then(|m| m.get::<str>(key.as_ref()))
        {
            Some(entry) if entry.is_expired() => {
                let resp = if count_opt.is_some() {
                    resp_array(&[])
                } else {
                    resp_null()
                };
                (resp, true, false, false)
            }
            None => {
                let resp = if count_opt.is_some() {
                    resp_array(&[])
                } else {
                    resp_null()
                };
                (resp, false, false, false)
            }
            Some(entry) => match entry.value.as_hash() {
                None => (resp_wrongtype(), false, false, false),
                Some(h) => {
                    let fields: Vec<(Vec<u8>, Vec<u8>)> =
                        h.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
                    if fields.is_empty() {
                        let resp = if count_opt.is_some() {
                            resp_array(&[])
                        } else {
                            resp_null()
                        };
                        (resp, false, false, false)
                    } else {
                        let is_ear = db.is_ear_namespace(&ns);
                        match count_opt {
                            None => (resp_bulk(&fields[0].0), false, true, is_ear),
                            Some(count) => {
                                let abs_count = count.unsigned_abs() as usize;
                                let allow_repeat = count < 0;
                                if allow_repeat && abs_count > MAX_RANDMEMBER_COUNT {
                                    (resp_err("count out of range"), false, false, false)
                                } else {
                                    let mut result: Vec<Vec<u8>> = Vec::new();
                                    if allow_repeat {
                                        for i in 0..abs_count {
                                            let idx = i % fields.len();
                                            result.push(fields[idx].0.clone());
                                            if withvalues {
                                                result.push(fields[idx].1.clone());
                                            }
                                        }
                                    } else {
                                        let take = abs_count.min(fields.len());
                                        for (field, value) in fields.iter().take(take) {
                                            result.push(field.clone());
                                            if withvalues {
                                                result.push(value.clone());
                                            }
                                        }
                                    }
                                    (resp_array(&result), false, true, is_ear)
                                }
                            }
                        }
                    }
                }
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
// SET COMMANDS
// ═══════════════════════════════════════════════════════════════════════════════
