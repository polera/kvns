use std::collections::HashSet;
use std::sync::atomic::AtomicU64;

use super::{MAX_RANDMEMBER_COUNT, check_oom, check_oom_net, cleanup_expired_key, parse_ns_key};
use crate::resp::{
    append_array_header, append_int, build_array, resp_array, resp_bulk, resp_err,
    resp_err_not_integer, resp_err_oom, resp_int, resp_null, resp_usize, resp_wrongtype,
    wrong_args,
};
use crate::store::{Db, Entry, Store, StoreMetrics, Value, ValueCell};

pub(super) async fn cmd_sadd(args: &[Vec<u8>], store: &Store) -> std::borrow::Cow<'static, [u8]> {
    if args.len() < 3 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    let unique_members: HashSet<&[u8]> = args[2..].iter().map(Vec::as_slice).collect();
    let mut db = store.write_shard(&ns, &key);
    db.purge_if_expired(&ns, &key);

    let (existing_byte_len, oom_net): (Option<usize>, usize) = match db
        .entries
        .get::<str>(ns.as_ref())
        .and_then(|m| m.get::<str>(key.as_ref()))
    {
        None => {
            let value_bytes: usize = unique_members.iter().map(|m| m.len()).sum();
            (None, Db::entry_size(&ns, &key, value_bytes))
        }
        Some(e) => match e.value.as_set() {
            None => return resp_wrongtype(),
            Some(s) => {
                let existing = s.iter().map(|v| v.len()).sum();
                let net: usize = unique_members
                    .iter()
                    .filter(|m| !s.contains(**m))
                    .map(|m| m.len())
                    .sum();
                (Some(existing), net)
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
            value: ValueCell::new(Value::Set(HashSet::new())),
            hits: AtomicU64::new(0),
            expiry: None,
        });
    let set = match entry.value_mut().as_set_mut() {
        Some(s) => s,
        None => return resp_wrongtype(),
    };

    let before = set.len();
    for m in unique_members {
        set.insert(m.to_vec());
    }
    let added = set.len() - before;

    let new_byte_len: usize = set.iter().map(|v| v.len()).sum();
    let m = db.record_entry_mutation(&ns, &key, existing_byte_len, Some(new_byte_len));
    drop(db);
    m.emit();

    resp_usize(added)
}

pub(super) async fn cmd_srem(args: &[Vec<u8>], store: &Store) -> std::borrow::Cow<'static, [u8]> {
    if args.len() < 3 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    let members = &args[2..];
    let mut db = store.write_shard(&ns, &key);
    db.purge_if_expired(&ns, &key);
    let (removed, old_len, new_len) = match db
        .entries
        .get_mut::<str>(ns.as_ref())
        .and_then(|m| m.get_mut::<str>(key.as_ref()))
    {
        None => return resp_int(0),
        Some(entry) => match entry.value_mut().as_set_mut() {
            None => return resp_wrongtype(),
            Some(s) => {
                let old_len: usize = s.iter().map(|v| v.len()).sum();
                let mut removed = 0i64;
                for m in members {
                    if s.remove(m.as_slice()) {
                        removed += 1;
                    }
                }
                let new_len = (!s.is_empty()).then(|| s.iter().map(|v| v.len()).sum());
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

pub(super) async fn cmd_smembers(
    args: &[Vec<u8>],
    store: &Store,
) -> std::borrow::Cow<'static, [u8]> {
    if args.len() != 2 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    let (resp, expired, mark, is_ear) = {
        let db = store.read_shard(&ns, &key);
        match db
            .entries
            .get::<str>(ns.as_ref())
            .and_then(|m| m.get::<str>(key.as_ref()))
        {
            None => (resp_array(&[]), false, false, false),
            Some(entry) if entry.is_expired() => (resp_array(&[]), true, false, false),
            Some(entry) => match entry.value.as_set() {
                None => (resp_wrongtype(), false, false, false),
                Some(s) => {
                    // Sort references, not owned bytes — avoids cloning payloads.
                    let mut members: Vec<&[u8]> = s.iter().map(Vec::as_slice).collect();
                    members.sort_unstable();
                    let resp = build_array(members.len(), members.iter().copied());
                    (resp, false, true, db.is_ear_namespace(&ns))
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

pub(super) async fn cmd_scard(args: &[Vec<u8>], store: &Store) -> std::borrow::Cow<'static, [u8]> {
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
            Some(entry) => match entry.value.as_set() {
                None => (resp_wrongtype(), false),
                Some(s) => (resp_usize(s.len()), false),
            },
        }
    };
    if expired {
        cleanup_expired_key(store, &ns, &key).await;
    }
    resp
}

pub(super) async fn cmd_sismember(
    args: &[Vec<u8>],
    store: &Store,
) -> std::borrow::Cow<'static, [u8]> {
    if args.len() != 3 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    let member = &args[2];
    let (resp, expired, mark, is_ear) = {
        let db = store.read_shard(&ns, &key);
        match db
            .entries
            .get::<str>(ns.as_ref())
            .and_then(|m| m.get::<str>(key.as_ref()))
        {
            None => (resp_int(0), false, false, false),
            Some(entry) if entry.is_expired() => (resp_int(0), true, false, false),
            Some(entry) => match entry.value.as_set() {
                None => (resp_wrongtype(), false, false, false),
                Some(s) => {
                    let found = s.contains(member.as_slice());
                    (
                        resp_int(if found { 1 } else { 0 }),
                        false,
                        found,
                        found && db.is_ear_namespace(&ns),
                    )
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

pub(super) async fn cmd_smismember(
    args: &[Vec<u8>],
    store: &Store,
) -> std::borrow::Cow<'static, [u8]> {
    if args.len() < 3 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    let members = &args[2..];
    let (resp, expired, mark, is_ear) = {
        let db = store.read_shard(&ns, &key);
        match db
            .entries
            .get::<str>(ns.as_ref())
            .and_then(|m| m.get::<str>(key.as_ref()))
        {
            None => {
                let mut out = Vec::new();
                append_array_header(&mut out, members.len());
                for _ in members {
                    append_int(&mut out, 0);
                }
                (out.into(), false, false, false)
            }
            Some(entry) if entry.is_expired() => {
                let mut out = Vec::new();
                append_array_header(&mut out, members.len());
                for _ in members {
                    append_int(&mut out, 0);
                }
                (out.into(), true, false, false)
            }
            Some(entry) => match entry.value.as_set() {
                None => (resp_wrongtype(), false, false, false),
                Some(s) => {
                    let mut out = Vec::new();
                    append_array_header(&mut out, members.len());
                    for m in members {
                        append_int(&mut out, if s.contains(m.as_slice()) { 1 } else { 0 });
                    }
                    (out.into(), false, true, db.is_ear_namespace(&ns))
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

pub(super) async fn cmd_sunion(args: &[Vec<u8>], store: &Store) -> std::borrow::Cow<'static, [u8]> {
    if args.len() < 2 {
        return wrong_args(&args[0]);
    }
    let mut expired: Vec<(String, String)> = Vec::new();
    let resp = {
        let guards = store.read_all();
        // Accumulate references into the store; no member bytes are cloned.
        let mut acc: HashSet<&[u8]> = HashSet::new();
        for raw_key in &args[1..] {
            let (ns, key) = parse_ns_key(raw_key);
            let db = &guards[store.shard_index(&ns, &key)];
            match db
                .entries
                .get::<str>(ns.as_ref())
                .and_then(|m| m.get::<str>(key.as_ref()))
            {
                None => {}
                Some(entry) if entry.is_expired() => {
                    expired.push((ns.into_owned(), key.into_owned()));
                }
                Some(entry) => match entry.value.as_set() {
                    None => return resp_wrongtype(),
                    Some(s) => {
                        for member in s {
                            acc.insert(member.as_slice());
                        }
                    }
                },
            }
        }
        let mut members: Vec<&[u8]> = acc.into_iter().collect();
        members.sort_unstable();
        build_array(members.len(), members.iter().copied())
    };
    for (ns, key) in &expired {
        cleanup_expired_key(store, ns, key).await;
    }
    resp
}

pub(super) async fn cmd_sinter(args: &[Vec<u8>], store: &Store) -> std::borrow::Cow<'static, [u8]> {
    if args.len() < 2 {
        return wrong_args(&args[0]);
    }
    // Lock all shards for the entire intersection computation — references
    // into the store remain valid for the duration of the function.
    let guards = store.read_all();
    let mut sets: Vec<&HashSet<Vec<u8>>> = Vec::with_capacity(args.len() - 1);
    for raw_key in &args[1..] {
        let (ns, key) = parse_ns_key(raw_key);
        let db = &guards[store.shard_index(&ns, &key)];
        match db
            .entries
            .get::<str>(ns.as_ref())
            .and_then(|m| m.get::<str>(key.as_ref()))
        {
            // Missing or expired key means empty intersection.
            None => return resp_array(&[]),
            Some(entry) if entry.is_expired() => return resp_array(&[]),
            Some(entry) => match entry.value.as_set() {
                None => return resp_wrongtype(),
                Some(s) => sets.push(s),
            },
        }
    }
    if sets.is_empty() {
        return resp_array(&[]);
    }
    let (smallest_idx, smallest) = sets
        .iter()
        .enumerate()
        .min_by_key(|(_, s)| s.len())
        .unwrap_or_else(|| unreachable!("sets is non-empty, guarded above"));
    let mut members: Vec<&[u8]> = Vec::new();
    for member in smallest.iter() {
        if sets
            .iter()
            .enumerate()
            .all(|(idx, s)| idx == smallest_idx || s.contains(member))
        {
            members.push(member.as_slice());
        }
    }
    members.sort_unstable();
    build_array(members.len(), members.iter().copied())
}

pub(super) async fn cmd_sdiff(args: &[Vec<u8>], store: &Store) -> std::borrow::Cow<'static, [u8]> {
    if args.len() < 2 {
        return wrong_args(&args[0]);
    }
    let guards = store.read_all();
    // None means "key missing or expired" for non-first slots.
    let mut sets: Vec<Option<&HashSet<Vec<u8>>>> = Vec::with_capacity(args.len() - 1);
    for (idx, raw_key) in args[1..].iter().enumerate() {
        let (ns, key) = parse_ns_key(raw_key);
        let db = &guards[store.shard_index(&ns, &key)];
        match db
            .entries
            .get::<str>(ns.as_ref())
            .and_then(|m| m.get::<str>(key.as_ref()))
        {
            None => {
                if idx == 0 {
                    return resp_array(&[]);
                }
                sets.push(None);
            }
            Some(entry) if entry.is_expired() => {
                if idx == 0 {
                    return resp_array(&[]);
                }
                sets.push(None);
            }
            Some(entry) => match entry.value.as_set() {
                None => return resp_wrongtype(),
                Some(s) => sets.push(Some(s)),
            },
        }
    }
    if sets.is_empty() || sets[0].is_none() {
        return resp_array(&[]);
    }
    let first = sets[0].unwrap_or_else(|| unreachable!("guarded above"));
    let mut members: Vec<&[u8]> = Vec::new();
    for member in first {
        let present_elsewhere = sets[1..].iter().flatten().any(|s| s.contains(member));
        if !present_elsewhere {
            members.push(member.as_slice());
        }
    }
    members.sort_unstable();
    build_array(members.len(), members.iter().copied())
}

pub(super) async fn cmd_sunionstore(
    args: &[Vec<u8>],
    store: &Store,
) -> std::borrow::Cow<'static, [u8]> {
    if args.len() < 3 {
        return wrong_args(&args[0]);
    }
    let (dst_ns, dst_key) = parse_ns_key(&args[1]);
    let mut guards = store.write_all();
    let mut result: HashSet<Vec<u8>> = HashSet::new();
    for raw_key in &args[2..] {
        let (ns, key) = parse_ns_key(raw_key);
        let db = &mut guards[store.shard_index(&ns, &key)];
        if db
            .entries
            .get::<str>(ns.as_ref())
            .and_then(|m| m.get::<str>(key.as_ref()))
            .is_some_and(|e| e.is_expired())
        {
            db.delete(&ns, &key);
            continue;
        }
        match db
            .entries
            .get::<str>(ns.as_ref())
            .and_then(|m| m.get::<str>(key.as_ref()))
        {
            None => {}
            Some(entry) => match entry.value.as_set() {
                None => return resp_wrongtype(),
                Some(s) => {
                    for member in s {
                        result.insert(member.clone());
                    }
                }
            },
        }
    }
    let count = result.len();
    let dst_db = &mut guards[store.shard_index(&dst_ns, &dst_key)];
    if result.is_empty() {
        let (_, m) = dst_db.delete_deferred(dst_ns.as_ref(), dst_key.as_ref());
        drop(guards);
        m.emit();
        return resp_usize(0);
    }
    let result_bytes: usize = result.iter().map(|v| v.len()).sum();
    if !check_oom(dst_db, &dst_ns, &dst_key, result_bytes) {
        return resp_err_oom();
    }
    let entry = Entry {
        value: ValueCell::new(Value::Set(result)),
        hits: AtomicU64::new(0),
        expiry: None,
    };
    let m = dst_db.put_deferred(dst_ns.as_ref(), dst_key.as_ref(), entry);
    drop(guards);
    m.emit();
    resp_usize(count)
}

pub(super) async fn cmd_sinterstore(
    args: &[Vec<u8>],
    store: &Store,
) -> std::borrow::Cow<'static, [u8]> {
    if args.len() < 3 {
        return wrong_args(&args[0]);
    }
    let (dst_ns, dst_key) = parse_ns_key(&args[1]);
    let mut guards = store.write_all();
    let parsed: Vec<(std::borrow::Cow<'_, str>, std::borrow::Cow<'_, str>)> =
        args[2..].iter().map(|raw| parse_ns_key(raw)).collect();
    for (ns, key) in &parsed {
        let db = &mut guards[store.shard_index(ns, key)];
        if db
            .entries
            .get::<str>(ns.as_ref())
            .and_then(|m| m.get::<str>(key.as_ref()))
            .is_some_and(|e| e.is_expired())
        {
            db.delete(ns, key);
        }
    }

    let wrongtype = std::cell::Cell::new(false);
    let result: HashSet<Vec<u8>> = {
        let mut sets: Vec<&HashSet<Vec<u8>>> = Vec::new();
        let mut empty = false;
        for (ns, key) in &parsed {
            let db = &guards[store.shard_index(ns, key)];
            match db
                .entries
                .get::<str>(ns.as_ref())
                .and_then(|m| m.get::<str>(key.as_ref()))
            {
                None => {
                    empty = true;
                    break;
                }
                Some(entry) => match entry.value.as_set() {
                    None => {
                        wrongtype.set(true);
                        break;
                    }
                    Some(s) => sets.push(s),
                },
            }
        }
        if wrongtype.get() || empty || sets.is_empty() {
            HashSet::new()
        } else {
            let (smallest_idx, smallest) = sets
                .iter()
                .enumerate()
                .min_by_key(|(_, s)| s.len())
                .expect("non-empty sets");
            let mut out = HashSet::new();
            for member in smallest.iter() {
                if sets
                    .iter()
                    .enumerate()
                    .all(|(idx, s)| idx == smallest_idx || s.contains(member))
                {
                    out.insert(member.clone());
                }
            }
            out
        }
    };
    if wrongtype.get() {
        return resp_wrongtype();
    }
    let count = result.len();
    let dst_db = &mut guards[store.shard_index(&dst_ns, &dst_key)];
    if result.is_empty() {
        let (_, m) = dst_db.delete_deferred(dst_ns.as_ref(), dst_key.as_ref());
        drop(guards);
        m.emit();
        return resp_usize(0);
    }
    let result_bytes: usize = result.iter().map(|v| v.len()).sum();
    if !check_oom(dst_db, &dst_ns, &dst_key, result_bytes) {
        return resp_err_oom();
    }
    let m = dst_db.put_deferred(
        dst_ns.as_ref(),
        dst_key.as_ref(),
        Entry {
            value: ValueCell::new(Value::Set(result)),
            hits: AtomicU64::new(0),
            expiry: None,
        },
    );
    drop(guards);
    m.emit();
    resp_usize(count)
}

pub(super) async fn cmd_sdiffstore(
    args: &[Vec<u8>],
    store: &Store,
) -> std::borrow::Cow<'static, [u8]> {
    if args.len() < 3 {
        return wrong_args(&args[0]);
    }
    let (dst_ns, dst_key) = parse_ns_key(&args[1]);
    let mut guards = store.write_all();
    let parsed: Vec<(std::borrow::Cow<'_, str>, std::borrow::Cow<'_, str>)> =
        args[2..].iter().map(|raw| parse_ns_key(raw)).collect();
    for (ns, key) in &parsed {
        let db = &mut guards[store.shard_index(ns, key)];
        if db
            .entries
            .get::<str>(ns.as_ref())
            .and_then(|m| m.get::<str>(key.as_ref()))
            .is_some_and(|e| e.is_expired())
        {
            db.delete(ns, key);
        }
    }

    let wrongtype = std::cell::Cell::new(false);
    let result: HashSet<Vec<u8>> = {
        let mut sets: Vec<Option<&HashSet<Vec<u8>>>> = Vec::new();
        for (ns, key) in &parsed {
            let db = &guards[store.shard_index(ns, key)];
            match db
                .entries
                .get::<str>(ns.as_ref())
                .and_then(|m| m.get::<str>(key.as_ref()))
            {
                None => sets.push(None),
                Some(entry) => match entry.value.as_set() {
                    None => {
                        wrongtype.set(true);
                        break;
                    }
                    Some(s) => sets.push(Some(s)),
                },
            }
        }
        if wrongtype.get() || sets.is_empty() {
            HashSet::new()
        } else {
            match sets[0] {
                None => HashSet::new(),
                Some(first) => {
                    let mut out = HashSet::new();
                    for member in first {
                        let present_elsewhere =
                            sets[1..].iter().flatten().any(|s| s.contains(member));
                        if !present_elsewhere {
                            out.insert(member.clone());
                        }
                    }
                    out
                }
            }
        }
    };
    if wrongtype.get() {
        return resp_wrongtype();
    }
    let count = result.len();
    let dst_db = &mut guards[store.shard_index(&dst_ns, &dst_key)];
    if result.is_empty() {
        let (_, m) = dst_db.delete_deferred(dst_ns.as_ref(), dst_key.as_ref());
        drop(guards);
        m.emit();
        return resp_usize(0);
    }
    let result_bytes: usize = result.iter().map(|v| v.len()).sum();
    if !check_oom(dst_db, &dst_ns, &dst_key, result_bytes) {
        return resp_err_oom();
    }
    let m = dst_db.put_deferred(
        dst_ns.as_ref(),
        dst_key.as_ref(),
        Entry {
            value: ValueCell::new(Value::Set(result)),
            hits: AtomicU64::new(0),
            expiry: None,
        },
    );
    drop(guards);
    m.emit();
    resp_usize(count)
}

pub(super) async fn cmd_smove(args: &[Vec<u8>], store: &Store) -> std::borrow::Cow<'static, [u8]> {
    if args.len() != 4 {
        return wrong_args(&args[0]);
    }
    let (src_ns, src_key) = parse_ns_key(&args[1]);
    let (dst_ns, dst_key) = parse_ns_key(&args[2]);
    let member = args[3].clone();

    let src_idx = store.shard_index(&src_ns, &src_key);
    let dst_idx = store.shard_index(&dst_ns, &dst_key);
    if src_idx == dst_idx {
        let mut db = store.write_shard(&src_ns, &src_key);
        let (resp, metrics) =
            smove_same_shard(&mut db, &src_ns, &src_key, &dst_ns, &dst_key, member);
        drop(db);
        for m in metrics {
            m.emit();
        }
        resp
    } else {
        let mut guards = store.write_all();
        let (lo, hi) = (src_idx.min(dst_idx), src_idx.max(dst_idx));
        let (left, right) = guards.split_at_mut(hi);
        let (src_db, dst_db) = if src_idx < dst_idx {
            (&mut *left[lo], &mut *right[0])
        } else {
            (&mut *right[0], &mut *left[lo])
        };
        let (resp, metrics) =
            smove_inner(src_db, dst_db, &src_ns, &src_key, &dst_ns, &dst_key, member);
        drop(guards);
        for m in metrics {
            m.emit();
        }
        resp
    }
}

fn smove_same_shard(
    db: &mut Db,
    src_ns: &str,
    src_key: &str,
    dst_ns: &str,
    dst_key: &str,
    member: Vec<u8>,
) -> (std::borrow::Cow<'static, [u8]>, Vec<StoreMetrics>) {
    db.purge_if_expired(src_ns, src_key);
    let same_key = src_ns == dst_ns && src_key == dst_key;
    if !same_key {
        db.purge_if_expired(dst_ns, dst_key);
    }

    let (old_src_len, src_will_be_empty) = match db
        .entries
        .get::<str>(src_ns)
        .and_then(|m| m.get::<str>(src_key))
    {
        None => return (resp_int(0), Vec::new()),
        Some(entry) => match entry.value.as_set() {
            None => return (resp_wrongtype(), Vec::new()),
            Some(s) => {
                if !s.contains(member.as_slice()) {
                    return (resp_int(0), Vec::new());
                }
                (s.iter().map(|v| v.len()).sum::<usize>(), s.len() == 1)
            }
        },
    };

    if same_key {
        return (resp_int(1), Vec::new());
    }

    let (old_dst_len, dst_already_has) = match db
        .entries
        .get::<str>(dst_ns)
        .and_then(|m| m.get::<str>(dst_key))
    {
        None => (None, false),
        Some(entry) => match entry.value.as_set() {
            None => return (resp_wrongtype(), Vec::new()),
            Some(s) => (
                Some(s.iter().map(|v| v.len()).sum::<usize>()),
                s.contains(member.as_slice()),
            ),
        },
    };

    let elem_len = member.len();
    let dst_extra = if old_dst_len.is_none() {
        Db::entry_size(dst_ns, dst_key, elem_len)
    } else if dst_already_has {
        0
    } else {
        elem_len
    };
    let src_freed = if src_will_be_empty {
        Db::entry_size(src_ns, src_key, elem_len)
    } else {
        elem_len
    };
    let net_delta = dst_extra.saturating_sub(src_freed);
    if !check_oom_net(db, dst_ns, net_delta) {
        return (resp_err_oom(), Vec::new());
    }

    let new_src_len = match db
        .entries
        .get_mut::<str>(src_ns)
        .and_then(|m| m.get_mut::<str>(src_key))
        .and_then(|e| e.value_mut().as_set_mut())
    {
        Some(s) => {
            s.remove(member.as_slice());
            (!s.is_empty()).then(|| old_src_len.saturating_sub(elem_len))
        }
        None => return (resp_int(0), Vec::new()),
    };

    let new_dst_len = match db
        .entries
        .get_mut::<str>(dst_ns)
        .and_then(|m| m.get_mut::<str>(dst_key))
    {
        Some(entry) => match entry.value_mut().as_set_mut() {
            Some(s) => {
                let inserted = s.insert(member);
                let base = old_dst_len.unwrap_or(0);
                if inserted { base + elem_len } else { base }
            }
            None => unreachable!(),
        },
        None => {
            let mut s = HashSet::new();
            s.insert(member);
            db.entries.entry(dst_ns.to_owned()).or_default().insert(
                dst_key.to_owned(),
                Entry {
                    value: ValueCell::new(Value::Set(s)),
                    hits: AtomicU64::new(0),
                    expiry: None,
                },
            );
            elem_len
        }
    };

    let m1 = db.record_entry_mutation(src_ns, src_key, Some(old_src_len), new_src_len);
    let m2 = db.record_entry_mutation(dst_ns, dst_key, old_dst_len, Some(new_dst_len));
    (resp_int(1), vec![m1, m2])
}

fn smove_inner(
    src_db: &mut Db,
    dst_db: &mut Db,
    src_ns: &str,
    src_key: &str,
    dst_ns: &str,
    dst_key: &str,
    member: Vec<u8>,
) -> (std::borrow::Cow<'static, [u8]>, Vec<StoreMetrics>) {
    src_db.purge_if_expired(src_ns, src_key);
    dst_db.purge_if_expired(dst_ns, dst_key);

    let (old_src_len, src_will_be_empty) = match src_db
        .entries
        .get::<str>(src_ns)
        .and_then(|m| m.get::<str>(src_key))
    {
        None => return (resp_int(0), Vec::new()),
        Some(entry) => match entry.value.as_set() {
            None => return (resp_wrongtype(), Vec::new()),
            Some(s) => {
                if !s.contains(member.as_slice()) {
                    return (resp_int(0), Vec::new());
                }
                (s.iter().map(|v| v.len()).sum::<usize>(), s.len() == 1)
            }
        },
    };

    let (old_dst_len, dst_already_has) = match dst_db
        .entries
        .get::<str>(dst_ns)
        .and_then(|m| m.get::<str>(dst_key))
    {
        None => (None, false),
        Some(entry) => match entry.value.as_set() {
            None => return (resp_wrongtype(), Vec::new()),
            Some(s) => (
                Some(s.iter().map(|v| v.len()).sum::<usize>()),
                s.contains(member.as_slice()),
            ),
        },
    };

    let elem_len = member.len();
    let dst_extra = if old_dst_len.is_none() {
        Db::entry_size(dst_ns, dst_key, elem_len)
    } else if dst_already_has {
        0
    } else {
        elem_len
    };
    let src_freed = if src_will_be_empty {
        Db::entry_size(src_ns, src_key, elem_len)
    } else {
        elem_len
    };
    let net_delta = dst_extra.saturating_sub(src_freed);
    if !check_oom_net(dst_db, dst_ns, net_delta) {
        return (resp_err_oom(), Vec::new());
    }

    let new_src_len = match src_db
        .entries
        .get_mut::<str>(src_ns)
        .and_then(|m| m.get_mut::<str>(src_key))
        .and_then(|e| e.value_mut().as_set_mut())
    {
        Some(s) => {
            s.remove(member.as_slice());
            (!s.is_empty()).then(|| old_src_len.saturating_sub(elem_len))
        }
        None => return (resp_int(0), Vec::new()),
    };

    let new_dst_len = match dst_db
        .entries
        .get_mut::<str>(dst_ns)
        .and_then(|m| m.get_mut::<str>(dst_key))
    {
        Some(entry) => match entry.value_mut().as_set_mut() {
            Some(s) => {
                let inserted = s.insert(member);
                let base = old_dst_len.unwrap_or(0);
                if inserted { base + elem_len } else { base }
            }
            None => unreachable!(),
        },
        None => {
            let mut s = HashSet::new();
            s.insert(member);
            dst_db.entries.entry(dst_ns.to_owned()).or_default().insert(
                dst_key.to_owned(),
                Entry {
                    value: ValueCell::new(Value::Set(s)),
                    hits: AtomicU64::new(0),
                    expiry: None,
                },
            );
            elem_len
        }
    };

    let m1 = src_db.record_entry_mutation(src_ns, src_key, Some(old_src_len), new_src_len);
    let m2 = dst_db.record_entry_mutation(dst_ns, dst_key, old_dst_len, Some(new_dst_len));
    (resp_int(1), vec![m1, m2])
}

pub(super) async fn cmd_spop(args: &[Vec<u8>], store: &Store) -> std::borrow::Cow<'static, [u8]> {
    if args.len() < 2 || args.len() > 3 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    let count: Option<usize> = if args.len() == 3 {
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

    let mut db = store.write_shard(&ns, &key);
    db.purge_if_expired(&ns, &key);

    let (resp, old_len, new_len, modified) = match db
        .entries
        .get_mut::<str>(ns.as_ref())
        .and_then(|m| m.get_mut::<str>(key.as_ref()))
    {
        None => (
            if count.is_some() {
                resp_array(&[])
            } else {
                resp_null()
            },
            0,
            None,
            false,
        ),
        Some(entry) => match entry.value_mut().as_set_mut() {
            None => return resp_wrongtype(),
            Some(s) => {
                let old_len: usize = s.iter().map(|v| v.len()).sum();
                if let Some(c) = count {
                    let popped: Vec<Vec<u8>> = s.iter().take(c).cloned().collect();
                    let mut popped_bytes = 0usize;
                    for m in &popped {
                        if s.remove(m.as_slice()) {
                            popped_bytes = popped_bytes.saturating_add(m.len());
                        }
                    }
                    let was_popped = !popped.is_empty();
                    let new_len = (!s.is_empty()).then(|| old_len.saturating_sub(popped_bytes));
                    (resp_array(&popped), old_len, new_len, was_popped)
                } else {
                    let member = s.iter().next().cloned();
                    match member {
                        None => (resp_null(), old_len, None, false),
                        Some(m) => {
                            s.remove(m.as_slice());
                            let new_len = (!s.is_empty()).then(|| old_len.saturating_sub(m.len()));
                            (resp_bulk(&m), old_len, new_len, true)
                        }
                    }
                }
            }
        },
    };
    if modified {
        let m = db.record_entry_mutation(&ns, &key, Some(old_len), new_len);
        drop(db);
        m.emit();
    }
    resp
}

pub(super) async fn cmd_srandmember(
    args: &[Vec<u8>],
    store: &Store,
) -> std::borrow::Cow<'static, [u8]> {
    if args.len() < 2 || args.len() > 3 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    let count_opt: Option<i64> = if args.len() == 3 {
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

    let (resp, expired, mark, is_ear) = {
        let db = store.read_shard(&ns, &key);
        match db
            .entries
            .get::<str>(ns.as_ref())
            .and_then(|m| m.get::<str>(key.as_ref()))
        {
            None => {
                let r = if count_opt.is_some() {
                    resp_array(&[])
                } else {
                    resp_null()
                };
                (r, false, false, false)
            }
            Some(entry) if entry.is_expired() => {
                let r = if count_opt.is_some() {
                    resp_array(&[])
                } else {
                    resp_null()
                };
                (r, true, false, false)
            }
            Some(entry) => match entry.value.as_set() {
                None => (resp_wrongtype(), false, false, false),
                Some(s) => {
                    let is_ear = db.is_ear_namespace(&ns);
                    let mut members: Vec<Vec<u8>> = s.iter().cloned().collect();
                    members.sort();
                    if members.is_empty() {
                        let r = if count_opt.is_some() {
                            resp_array(&[])
                        } else {
                            resp_null()
                        };
                        (r, false, false, false)
                    } else {
                        let (r, mark) = match count_opt {
                            None => (resp_bulk(&members[0]), true),
                            Some(count) => {
                                let abs_count = count.unsigned_abs() as usize;
                                let allow_repeat = count < 0;
                                if allow_repeat && abs_count > MAX_RANDMEMBER_COUNT {
                                    (resp_err("count out of range"), false)
                                } else {
                                    let mut result: Vec<Vec<u8>> = Vec::new();
                                    if allow_repeat {
                                        for i in 0..abs_count {
                                            let idx = i % members.len();
                                            result.push(members[idx].clone());
                                        }
                                    } else {
                                        let take = abs_count.min(members.len());
                                        for member in members.iter().take(take) {
                                            result.push(member.clone());
                                        }
                                    }
                                    let nonempty = !result.is_empty();
                                    (resp_array(&result), nonempty)
                                }
                            }
                        };
                        (r, false, mark, is_ear)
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
// ZSET COMMANDS
// ═══════════════════════════════════════════════════════════════════════════════
