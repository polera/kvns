use std::collections::VecDeque;
use std::sync::atomic::AtomicU64;

use super::{
    check_oom, check_oom_net, cleanup_expired_key, i64_to_bytes, normalize_range, parse_ns_key,
};
use crate::resp::{
    append_array_header, append_bulk, resp_array, resp_bulk, resp_err, resp_err_no_such_key,
    resp_err_not_integer, resp_err_oom, resp_err_syntax, resp_int, resp_null, resp_null_array,
    resp_ok, resp_usize, resp_wrongtype, wrong_args,
};
use crate::store::{Db, Entry, Store, StoreMetrics, Value, ValueCell};

async fn list_push(
    args: &[Vec<u8>],
    store: &Store,
    front: bool,
    only_existing: bool,
) -> std::borrow::Cow<'static, [u8]> {
    if args.len() < 3 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    let new_items = &args[2..];
    let mut db = store.write_shard(&ns, &key);
    db.purge_if_expired(&ns, &key);

    let existing_byte_len: Option<usize> = match db
        .entries
        .get::<str>(ns.as_ref())
        .and_then(|m| m.get::<str>(key.as_ref()))
    {
        None => {
            if only_existing {
                return resp_int(0);
            }
            None
        }
        Some(e) => match &*e.value {
            Value::List(l) => Some(l.iter().map(|v| v.len()).sum()),
            _ => return resp_wrongtype(),
        },
    };

    let added_byte_len: usize = new_items.iter().map(|v| v.len()).sum();
    let new_byte_len = existing_byte_len
        .unwrap_or(0)
        .saturating_add(added_byte_len);
    if !check_oom(&mut db, &ns, &key, new_byte_len) {
        return resp_err_oom();
    }

    let entry = db
        .entries
        .entry(ns.clone().into_owned())
        .or_default()
        .entry(key.clone().into_owned())
        .or_insert_with(|| Entry {
            value: ValueCell::new(Value::List(VecDeque::new())),
            hits: AtomicU64::new(0),
            expiry: None,
        });
    let list = match entry.value_mut() {
        Value::List(l) => l,
        _ => unreachable!(),
    };
    for item in new_items {
        if front {
            list.push_front(item.clone());
        } else {
            list.push_back(item.clone());
        }
    }
    let len = list.len();
    let m = db.record_entry_mutation(&ns, &key, existing_byte_len, Some(new_byte_len));
    drop(db);
    m.emit();
    store.notify_key(&ns, &key);
    resp_usize(len)
}

pub(crate) async fn cmd_lpush(args: &[Vec<u8>], store: &Store) -> std::borrow::Cow<'static, [u8]> {
    list_push(args, store, true, false).await
}

pub(super) async fn cmd_rpush(args: &[Vec<u8>], store: &Store) -> std::borrow::Cow<'static, [u8]> {
    list_push(args, store, false, false).await
}

pub(super) async fn cmd_lpushx(args: &[Vec<u8>], store: &Store) -> std::borrow::Cow<'static, [u8]> {
    list_push(args, store, true, true).await
}

pub(super) async fn cmd_rpushx(args: &[Vec<u8>], store: &Store) -> std::borrow::Cow<'static, [u8]> {
    list_push(args, store, false, true).await
}

async fn list_pop(args: &[Vec<u8>], store: &Store, front: bool) -> std::borrow::Cow<'static, [u8]> {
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

    enum PopOutcome {
        Null,
        WrongType,
        Single(Vec<u8>, usize, Option<usize>),
        Multi(Vec<Vec<u8>>, usize, Option<usize>),
    }

    let outcome = match db
        .entries
        .get_mut::<str>(ns.as_ref())
        .and_then(|m| m.get_mut::<str>(key.as_ref()))
    {
        None => PopOutcome::Null,
        Some(entry) => match entry.value_mut() {
            Value::List(list) => {
                let old_len: usize = list.iter().map(|v| v.len()).sum();
                if let Some(c) = count {
                    let mut popped = Vec::with_capacity(c.min(list.len()));
                    let mut popped_bytes = 0usize;
                    for _ in 0..c {
                        let item = if front {
                            list.pop_front()
                        } else {
                            list.pop_back()
                        };
                        match item {
                            Some(v) => {
                                popped_bytes = popped_bytes.saturating_add(v.len());
                                popped.push(v);
                            }
                            None => break,
                        }
                    }
                    let new_len = (!list.is_empty()).then(|| old_len.saturating_sub(popped_bytes));
                    PopOutcome::Multi(popped, old_len, new_len)
                } else {
                    let item = if front {
                        list.pop_front()
                    } else {
                        list.pop_back()
                    };
                    match item {
                        None => PopOutcome::Null,
                        Some(val) => {
                            let new_len =
                                (!list.is_empty()).then(|| old_len.saturating_sub(val.len()));
                            PopOutcome::Single(val, old_len, new_len)
                        }
                    }
                }
            }
            _ => PopOutcome::WrongType,
        },
    };

    match outcome {
        PopOutcome::Null => {
            if count.is_some() {
                resp_null_array()
            } else {
                resp_null()
            }
        }
        PopOutcome::WrongType => resp_wrongtype(),
        PopOutcome::Single(val, old_len, new_len) => {
            let m = db.record_entry_mutation(&ns, &key, Some(old_len), new_len);
            drop(db);
            m.emit();
            resp_bulk(&val)
        }
        PopOutcome::Multi(popped, old_len, new_len) => {
            if !popped.is_empty() || new_len.is_none() {
                let m = db.record_entry_mutation(&ns, &key, Some(old_len), new_len);
                drop(db);
                m.emit();
            }
            resp_array(&popped)
        }
    }
}

pub(super) async fn cmd_lpop(args: &[Vec<u8>], store: &Store) -> std::borrow::Cow<'static, [u8]> {
    list_pop(args, store, true).await
}

pub(super) async fn cmd_rpop(args: &[Vec<u8>], store: &Store) -> std::borrow::Cow<'static, [u8]> {
    list_pop(args, store, false).await
}

pub(super) async fn cmd_llen(args: &[Vec<u8>], store: &Store) -> std::borrow::Cow<'static, [u8]> {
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
            Some(entry) => match &*entry.value {
                Value::List(l) => (resp_usize(l.len()), false),
                _ => (resp_wrongtype(), false),
            },
        }
    };
    if expired {
        cleanup_expired_key(store, &ns, &key).await;
    }
    resp
}

pub(super) async fn cmd_lrange(args: &[Vec<u8>], store: &Store) -> std::borrow::Cow<'static, [u8]> {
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
    let stop_i: i64 = match std::str::from_utf8(&args[3])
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
            None => (resp_array(&[]), false, false, false),
            Some(entry) if entry.is_expired() => (resp_array(&[]), true, false, false),
            Some(entry) => match &*entry.value {
                Value::List(list) => match normalize_range(list.len(), start_i, stop_i) {
                    None => (resp_array(&[]), false, false, false),
                    Some((start, stop)) => {
                        let count = stop - start + 1;
                        let mut out = Vec::with_capacity(16 + count * 24);
                        append_array_header(&mut out, count);
                        for item in list.iter().skip(start).take(count) {
                            append_bulk(&mut out, item);
                        }
                        (
                            std::borrow::Cow::Owned(out),
                            false,
                            true,
                            db.is_ear_namespace(&ns),
                        )
                    }
                },
                _ => (resp_wrongtype(), false, false, false),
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

pub(super) async fn cmd_lindex(args: &[Vec<u8>], store: &Store) -> std::borrow::Cow<'static, [u8]> {
    if args.len() != 3 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    let idx_i: i64 = match std::str::from_utf8(&args[2])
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
            None => (resp_null(), false, false, false),
            Some(entry) if entry.is_expired() => (resp_null(), true, false, false),
            Some(entry) => match &*entry.value {
                Value::List(list) => {
                    let len = list.len() as i64;
                    let idx = if idx_i < 0 { len + idx_i } else { idx_i };
                    if idx < 0 || idx >= len {
                        (resp_null(), false, false, false)
                    } else {
                        (
                            resp_bulk(&list[idx as usize]),
                            false,
                            true,
                            db.is_ear_namespace(&ns),
                        )
                    }
                }
                _ => (resp_wrongtype(), false, false, false),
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

pub(super) async fn cmd_lset(args: &[Vec<u8>], store: &Store) -> std::borrow::Cow<'static, [u8]> {
    if args.len() != 4 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    let idx_i: i64 = match std::str::from_utf8(&args[2])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(n) => n,
        None => return resp_err_not_integer(),
    };
    let new_val = args[3].clone();
    let mut db = store.write_shard(&ns, &key);
    db.purge_if_expired(&ns, &key);
    let (old_total_len, target_idx, old_elem_len) = match db
        .entries
        .get::<str>(ns.as_ref())
        .and_then(|m| m.get::<str>(key.as_ref()))
    {
        None => return resp_err_no_such_key(),
        Some(entry) => match &*entry.value {
            Value::List(list) => {
                let len = list.len() as i64;
                let idx = if idx_i < 0 {
                    len.saturating_add(idx_i)
                } else {
                    idx_i
                };
                if idx < 0 || idx >= len {
                    return resp_err("index out of range");
                }
                let old_total: usize = list.iter().map(|v| v.len()).sum();
                (old_total, idx as usize, list[idx as usize].len())
            }
            _ => return resp_wrongtype(),
        },
    };
    let new_total_len = old_total_len
        .saturating_sub(old_elem_len)
        .saturating_add(new_val.len());
    if new_total_len > old_total_len && !check_oom_net(&mut db, &ns, new_total_len - old_total_len)
    {
        return resp_err_oom();
    }
    if let Some(entry) = db
        .entries
        .get_mut::<str>(ns.as_ref())
        .and_then(|m| m.get_mut::<str>(key.as_ref()))
        && let Value::List(list) = entry.value_mut()
        && target_idx < list.len()
    {
        list[target_idx] = new_val;
        let m = db.record_entry_mutation(&ns, &key, Some(old_total_len), Some(new_total_len));
        drop(db);
        m.emit();
        return resp_ok();
    }
    resp_err_no_such_key()
}

pub(super) async fn cmd_lrem(args: &[Vec<u8>], store: &Store) -> std::borrow::Cow<'static, [u8]> {
    if args.len() != 4 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    let count_i: i64 = match std::str::from_utf8(&args[2])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(n) => n,
        None => return resp_err_not_integer(),
    };
    let element = &args[3];
    let mut db = store.write_shard(&ns, &key);
    db.purge_if_expired(&ns, &key);
    let (removed, old_len, new_len) = match db
        .entries
        .get_mut::<str>(ns.as_ref())
        .and_then(|m| m.get_mut::<str>(key.as_ref()))
    {
        None => return resp_int(0),
        Some(entry) => match entry.value_mut() {
            Value::List(list) => {
                let old_len: usize = list.iter().map(|v| v.len()).sum();
                let mut removed = 0i64;
                if count_i == 0 {
                    let before = list.len();
                    list.retain(|e| e != element);
                    removed = (before - list.len()) as i64;
                } else if count_i > 0 {
                    let mut to_remove = count_i;
                    list.retain(|e| {
                        if to_remove > 0 && e == element {
                            to_remove -= 1;
                            removed += 1;
                            false
                        } else {
                            true
                        }
                    });
                } else {
                    let to_remove = count_i.unsigned_abs() as usize;
                    let len = list.len();
                    let mut indices: Vec<usize> =
                        (0..len).filter(|&i| &list[i] == element).collect();
                    indices.reverse();
                    for idx in indices.iter().take(to_remove) {
                        list.remove(*idx);
                        removed += 1;
                    }
                }
                let new_len = (!list.is_empty()).then(|| list.iter().map(|v| v.len()).sum());
                (removed, old_len, new_len)
            }
            _ => return resp_wrongtype(),
        },
    };
    if removed > 0 {
        let m = db.record_entry_mutation(&ns, &key, Some(old_len), new_len);
        drop(db);
        m.emit();
    }
    resp_int(removed)
}

pub(super) async fn cmd_ltrim(args: &[Vec<u8>], store: &Store) -> std::borrow::Cow<'static, [u8]> {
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
    let stop_i: i64 = match std::str::from_utf8(&args[3])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(n) => n,
        None => return resp_err_not_integer(),
    };
    let mut db = store.write_shard(&ns, &key);
    db.purge_if_expired(&ns, &key);
    let (old_len, new_len) = match db
        .entries
        .get_mut::<str>(ns.as_ref())
        .and_then(|m| m.get_mut::<str>(key.as_ref()))
    {
        None => return resp_ok(),
        Some(entry) => match entry.value_mut() {
            Value::List(list) => {
                let old_len: usize = list.iter().map(|v| v.len()).sum();
                match normalize_range(list.len(), start_i, stop_i) {
                    None => {
                        list.clear();
                        (old_len, None)
                    }
                    Some((start, stop)) => {
                        let new_list: VecDeque<Vec<u8>> = list
                            .iter()
                            .skip(start)
                            .take(stop - start + 1)
                            .cloned()
                            .collect();
                        let new_len: usize = new_list.iter().map(|v| v.len()).sum();
                        *list = new_list;
                        (old_len, Some(new_len))
                    }
                }
            }
            _ => return resp_wrongtype(),
        },
    };
    let m = db.record_entry_mutation(&ns, &key, Some(old_len), new_len);
    drop(db);
    m.emit();
    resp_ok()
}

pub(super) async fn cmd_linsert(
    args: &[Vec<u8>],
    store: &Store,
) -> std::borrow::Cow<'static, [u8]> {
    if args.len() != 5 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    let after = if args[2].eq_ignore_ascii_case(b"AFTER") {
        true
    } else if args[2].eq_ignore_ascii_case(b"BEFORE") {
        false
    } else {
        return resp_err_syntax();
    };
    let pivot = &args[3];
    let element = args[4].clone();
    let mut db = store.write_shard(&ns, &key);
    db.purge_if_expired(&ns, &key);
    let (old_len, insert_at) = match db
        .entries
        .get::<str>(ns.as_ref())
        .and_then(|m| m.get::<str>(key.as_ref()))
    {
        None => return resp_int(0),
        Some(entry) => match &*entry.value {
            Value::List(list) => match list.iter().position(|e| e == pivot) {
                None => return resp_int(-1),
                Some(idx) => {
                    let old_len: usize = list.iter().map(|v| v.len()).sum();
                    (old_len, if after { idx + 1 } else { idx })
                }
            },
            _ => return resp_wrongtype(),
        },
    };
    if !check_oom_net(&mut db, &ns, element.len()) {
        return resp_err_oom();
    }
    let elem_len = element.len();
    let new_list_len = match db
        .entries
        .get_mut::<str>(ns.as_ref())
        .and_then(|m| m.get_mut::<str>(key.as_ref()))
    {
        Some(entry) => match entry.value_mut() {
            Value::List(list) => {
                let idx = insert_at.min(list.len());
                list.insert(idx, element);
                list.len()
            }
            _ => return resp_wrongtype(),
        },
        None => return resp_int(0),
    };
    let m = db.record_entry_mutation(
        &ns,
        &key,
        Some(old_len),
        Some(old_len.saturating_add(elem_len)),
    );
    drop(db);
    m.emit();
    resp_usize(new_list_len)
}

pub(super) async fn cmd_lpos(args: &[Vec<u8>], store: &Store) -> std::borrow::Cow<'static, [u8]> {
    if args.len() < 3 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    let element = args[2].clone();
    let mut rank: i64 = 1;
    let mut count_opt: Option<usize> = None;
    let mut i = 3;
    while i + 1 < args.len() {
        let opt = String::from_utf8_lossy(&args[i]).to_ascii_uppercase();
        match opt.as_str() {
            "RANK" => {
                rank = match std::str::from_utf8(&args[i + 1])
                    .ok()
                    .and_then(|s| s.parse().ok())
                {
                    Some(n) => n,
                    None => return resp_err_not_integer(),
                };
            }
            "COUNT" => {
                count_opt = match std::str::from_utf8(&args[i + 1])
                    .ok()
                    .and_then(|s| s.parse::<usize>().ok())
                {
                    Some(n) => Some(n),
                    None => return resp_err_not_integer(),
                };
            }
            _ => {}
        }
        i += 2;
    }
    if rank == 0 {
        return resp_err(
            "RANK can't be zero: use 1 to start from the first match, 2 from the second ... or use negative to start from the end of the list",
        );
    }
    let (resp, expired) = {
        let db = store.read_shard(&ns, &key);
        match db
            .entries
            .get::<str>(ns.as_ref())
            .and_then(|m| m.get::<str>(key.as_ref()))
        {
            None => (resp_null(), false),
            Some(entry) if entry.is_expired() => (resp_null(), true),
            Some(entry) => match &*entry.value {
                Value::List(list) => {
                    let mut results: Vec<Vec<u8>> = Vec::new();
                    let mut match_count = 0usize;
                    let forward = rank > 0;
                    let skip = (rank.unsigned_abs() - 1) as usize;

                    if forward {
                        for (idx, item) in list.iter().enumerate() {
                            if item == &element {
                                match_count += 1;
                                if match_count > skip {
                                    results.push(i64_to_bytes(idx as i64));
                                    if let Some(c) = count_opt {
                                        if c > 0 && results.len() >= c {
                                            break;
                                        }
                                    } else {
                                        break;
                                    }
                                }
                            }
                        }
                    } else {
                        for (idx, item) in list.iter().enumerate().rev() {
                            if item == &element {
                                match_count += 1;
                                if match_count > skip {
                                    results.push(i64_to_bytes(idx as i64));
                                    if let Some(c) = count_opt {
                                        if c > 0 && results.len() >= c {
                                            break;
                                        }
                                    } else {
                                        break;
                                    }
                                }
                            }
                        }
                    }

                    let r = if count_opt.is_some() {
                        resp_array(&results)
                    } else if results.is_empty() {
                        resp_null()
                    } else {
                        resp_bulk(&results[0])
                    };
                    (r, false)
                }
                _ => (resp_wrongtype(), false),
            },
        }
    };
    if expired {
        cleanup_expired_key(store, &ns, &key).await;
    }
    resp
}

fn parse_list_dir(raw: &[u8]) -> Option<bool> {
    if raw.eq_ignore_ascii_case(b"LEFT") {
        Some(true)
    } else if raw.eq_ignore_ascii_case(b"RIGHT") {
        Some(false)
    } else {
        None
    }
}

pub(super) async fn cmd_lmove(args: &[Vec<u8>], store: &Store) -> std::borrow::Cow<'static, [u8]> {
    if args.len() != 5 {
        return wrong_args(&args[0]);
    }
    let Some(src_left) = parse_list_dir(&args[3]) else {
        return resp_err_syntax();
    };
    let Some(dst_left) = parse_list_dir(&args[4]) else {
        return resp_err_syntax();
    };
    let (src_ns, src_key) = parse_ns_key(&args[1]);
    let (dst_ns, dst_key) = parse_ns_key(&args[2]);

    let src_idx = store.shard_index(&src_ns, &src_key);
    let dst_idx = store.shard_index(&dst_ns, &dst_key);
    if src_idx == dst_idx {
        let mut db = store.write_shard(&src_ns, &src_key);
        let (resp, metrics) = lmove_same_shard(
            &mut db, &src_ns, &src_key, &dst_ns, &dst_key, src_left, dst_left,
        );
        drop(db);
        for m in metrics {
            m.emit();
        }
        if !resp.starts_with(b"-") && resp.as_ref() != b"$-1\r\n" {
            store.notify_key(&dst_ns, &dst_key);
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
        let (resp, metrics) = lmove_inner(
            src_db, dst_db, &src_ns, &src_key, &dst_ns, &dst_key, src_left, dst_left,
        );
        drop(guards);
        for m in metrics {
            m.emit();
        }
        if !resp.starts_with(b"-") && resp.as_ref() != b"$-1\r\n" {
            store.notify_key(&dst_ns, &dst_key);
        }
        resp
    }
}

#[allow(clippy::too_many_arguments)]
fn lmove_same_shard(
    db: &mut Db,
    src_ns: &str,
    src_key: &str,
    dst_ns: &str,
    dst_key: &str,
    src_left: bool,
    dst_left: bool,
) -> (std::borrow::Cow<'static, [u8]>, Vec<StoreMetrics>) {
    db.purge_if_expired(src_ns, src_key);
    let same_key = src_ns == dst_ns && src_key == dst_key;
    if !same_key {
        db.purge_if_expired(dst_ns, dst_key);
    }

    let (old_src_len, elem_len) = match db
        .entries
        .get::<str>(src_ns)
        .and_then(|m| m.get::<str>(src_key))
    {
        None => return (resp_null(), Vec::new()),
        Some(entry) => match &*entry.value {
            Value::List(list) => {
                let elem = if src_left { list.front() } else { list.back() };
                let Some(e) = elem else {
                    return (resp_null(), Vec::new());
                };
                (list.iter().map(|v| v.len()).sum::<usize>(), e.len())
            }
            _ => return (resp_wrongtype(), Vec::new()),
        },
    };

    if same_key {
        let element = match db
            .entries
            .get_mut::<str>(src_ns)
            .and_then(|m| m.get_mut::<str>(src_key))
            .and_then(|e| match e.value_mut() {
                Value::List(list) => {
                    let el = if src_left {
                        list.pop_front()
                    } else {
                        list.pop_back()
                    }?;
                    if dst_left {
                        list.push_front(el.clone());
                    } else {
                        list.push_back(el.clone());
                    }
                    Some(el)
                }
                _ => None,
            }) {
            Some(el) => el,
            None => return (resp_null(), Vec::new()),
        };
        db.touch_key_version(src_ns, src_key);
        return (resp_bulk(&element), Vec::new());
    }

    let old_dst_len: Option<usize> = match db
        .entries
        .get::<str>(dst_ns)
        .and_then(|m| m.get::<str>(dst_key))
    {
        None => None,
        Some(entry) => match &*entry.value {
            Value::List(list) => Some(list.iter().map(|v| v.len()).sum()),
            _ => return (resp_wrongtype(), Vec::new()),
        },
    };

    let src_will_be_empty = db
        .entries
        .get::<str>(src_ns)
        .and_then(|m| m.get::<str>(src_key))
        .is_some_and(|e| matches!(&*e.value, Value::List(l) if l.len() == 1));
    let dst_extra = if old_dst_len.is_none() {
        Db::entry_size(dst_ns, dst_key, elem_len)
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

    let (element, new_src_len) = match db
        .entries
        .get_mut::<str>(src_ns)
        .and_then(|m| m.get_mut::<str>(src_key))
    {
        Some(entry) => match entry.value_mut() {
            Value::List(list) => {
                let el = if src_left {
                    list.pop_front()
                } else {
                    list.pop_back()
                };
                match el {
                    None => return (resp_null(), Vec::new()),
                    Some(v) => {
                        let rem = (!list.is_empty()).then(|| old_src_len.saturating_sub(v.len()));
                        (v, rem)
                    }
                }
            }
            _ => return (resp_wrongtype(), Vec::new()),
        },
        None => return (resp_null(), Vec::new()),
    };

    let result = resp_bulk(&element);
    let new_dst_len = old_dst_len.unwrap_or(0).saturating_add(element.len());
    match db
        .entries
        .get_mut::<str>(dst_ns)
        .and_then(|m| m.get_mut::<str>(dst_key))
    {
        Some(entry) => match entry.value_mut() {
            Value::List(list) => {
                if dst_left {
                    list.push_front(element);
                } else {
                    list.push_back(element);
                }
            }
            _ => unreachable!(),
        },
        None => {
            let mut new_list = VecDeque::new();
            if dst_left {
                new_list.push_front(element);
            } else {
                new_list.push_back(element);
            }
            db.entries.entry(dst_ns.to_owned()).or_default().insert(
                dst_key.to_owned(),
                Entry {
                    value: ValueCell::new(Value::List(new_list)),
                    hits: AtomicU64::new(0),
                    expiry: None,
                },
            );
        }
    }

    let m1 = db.record_entry_mutation(src_ns, src_key, Some(old_src_len), new_src_len);
    let m2 = db.record_entry_mutation(dst_ns, dst_key, old_dst_len, Some(new_dst_len));
    (result, vec![m1, m2])
}

#[allow(clippy::too_many_arguments)]
fn lmove_inner(
    src_db: &mut Db,
    dst_db: &mut Db,
    src_ns: &str,
    src_key: &str,
    dst_ns: &str,
    dst_key: &str,
    src_left: bool,
    dst_left: bool,
) -> (std::borrow::Cow<'static, [u8]>, Vec<StoreMetrics>) {
    src_db.purge_if_expired(src_ns, src_key);
    dst_db.purge_if_expired(dst_ns, dst_key);

    let (old_src_len, elem_len, src_will_be_empty) = match src_db
        .entries
        .get::<str>(src_ns)
        .and_then(|m| m.get::<str>(src_key))
    {
        None => return (resp_null(), Vec::new()),
        Some(entry) => match &*entry.value {
            Value::List(list) => {
                let elem = if src_left { list.front() } else { list.back() };
                let Some(e) = elem else {
                    return (resp_null(), Vec::new());
                };
                (
                    list.iter().map(|v| v.len()).sum::<usize>(),
                    e.len(),
                    list.len() == 1,
                )
            }
            _ => return (resp_wrongtype(), Vec::new()),
        },
    };

    let old_dst_len: Option<usize> = match dst_db
        .entries
        .get::<str>(dst_ns)
        .and_then(|m| m.get::<str>(dst_key))
    {
        None => None,
        Some(entry) => match &*entry.value {
            Value::List(list) => Some(list.iter().map(|v| v.len()).sum()),
            _ => return (resp_wrongtype(), Vec::new()),
        },
    };

    let dst_extra = if old_dst_len.is_none() {
        Db::entry_size(dst_ns, dst_key, elem_len)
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

    let (element, new_src_len) = match src_db
        .entries
        .get_mut::<str>(src_ns)
        .and_then(|m| m.get_mut::<str>(src_key))
    {
        Some(entry) => match entry.value_mut() {
            Value::List(list) => {
                let el = if src_left {
                    list.pop_front()
                } else {
                    list.pop_back()
                };
                match el {
                    None => return (resp_null(), Vec::new()),
                    Some(v) => {
                        let rem = (!list.is_empty()).then(|| old_src_len.saturating_sub(v.len()));
                        (v, rem)
                    }
                }
            }
            _ => return (resp_wrongtype(), Vec::new()),
        },
        None => return (resp_null(), Vec::new()),
    };

    let result = resp_bulk(&element);
    let new_dst_len = old_dst_len.unwrap_or(0).saturating_add(element.len());
    match dst_db
        .entries
        .get_mut::<str>(dst_ns)
        .and_then(|m| m.get_mut::<str>(dst_key))
    {
        Some(entry) => match entry.value_mut() {
            Value::List(list) => {
                if dst_left {
                    list.push_front(element);
                } else {
                    list.push_back(element);
                }
            }
            _ => unreachable!(),
        },
        None => {
            let mut new_list = VecDeque::new();
            if dst_left {
                new_list.push_front(element);
            } else {
                new_list.push_back(element);
            }
            dst_db.entries.entry(dst_ns.to_owned()).or_default().insert(
                dst_key.to_owned(),
                Entry {
                    value: ValueCell::new(Value::List(new_list)),
                    hits: AtomicU64::new(0),
                    expiry: None,
                },
            );
        }
    }

    let m1 = src_db.record_entry_mutation(src_ns, src_key, Some(old_src_len), new_src_len);
    let m2 = dst_db.record_entry_mutation(dst_ns, dst_key, old_dst_len, Some(new_dst_len));
    (result, vec![m1, m2])
}

pub(super) async fn wait_any_notified(
    futs: &mut [std::pin::Pin<Box<tokio::sync::futures::Notified<'_>>>],
) {
    use std::future::Future;
    use std::task::Poll;

    std::future::poll_fn(|cx| {
        for fut in futs.iter_mut() {
            if fut.as_mut().poll(cx).is_ready() {
                return Poll::Ready(());
            }
        }
        Poll::Pending
    })
    .await;
}

fn try_pop_blocking_keys(
    keys: &[(&[u8], String, String)],
    store: &Store,
    front: bool,
    strip_prefix: Option<&[u8]>,
) -> Option<std::borrow::Cow<'static, [u8]>> {
    for (raw_key, ns, key) in keys {
        let mut db = store.write_shard(ns, key);
        db.purge_if_expired(ns, key);
        let popped = match db
            .entries
            .get_mut::<str>(ns.as_str())
            .and_then(|m| m.get_mut::<str>(key.as_str()))
        {
            None => None,
            Some(entry) => match entry.value_mut() {
                Value::List(list) => {
                    let old_len: usize = list.iter().map(|v| v.len()).sum();
                    let val = if front {
                        list.pop_front()
                    } else {
                        list.pop_back()
                    };
                    match val {
                        Some(v) => {
                            let new_len =
                                (!list.is_empty()).then(|| list.iter().map(|x| x.len()).sum());
                            Some((v, old_len, new_len))
                        }
                        None => None,
                    }
                }
                _ => return Some(resp_wrongtype()),
            },
        };
        if let Some((val, old_len, new_len)) = popped {
            let m = db.record_entry_mutation(ns, key, Some(old_len), new_len);
            drop(db);
            m.emit();
            let display_key = match strip_prefix {
                Some(prefix) if raw_key.starts_with(prefix) => &raw_key[prefix.len()..],
                _ => *raw_key,
            };
            let mut out = Vec::new();
            append_array_header(&mut out, 2);
            append_bulk(&mut out, display_key);
            append_bulk(&mut out, &val);
            return Some(std::borrow::Cow::Owned(out));
        }
    }
    None
}

async fn cmd_blocking_pop(
    args: &[Vec<u8>],
    store: &Store,
    front: bool,
    pinned_ns: Option<&str>,
    in_tx: bool,
) -> std::borrow::Cow<'static, [u8]> {
    if args.len() < 3 {
        return wrong_args(&args[0]);
    }
    let timeout_secs: f64 = match std::str::from_utf8(args.last().expect("len >= 3"))
        .ok()
        .and_then(|s| s.parse::<f64>().ok())
    {
        Some(v) if v.is_finite() && v >= 0.0 => v,
        _ => return resp_err("timeout is not a float or out of range"),
    };

    let raw_keys = &args[1..args.len() - 1];
    let parsed_keys: Vec<(&[u8], String, String)> = raw_keys
        .iter()
        .map(|raw| {
            let (ns, key) = parse_ns_key(raw);
            (raw.as_slice(), ns.into_owned(), key.into_owned())
        })
        .collect();
    let strip_prefix = pinned_ns.map(|ns| format!("{ns}/").into_bytes());

    if in_tx {
        return try_pop_blocking_keys(&parsed_keys, store, front, strip_prefix.as_deref())
            .unwrap_or_else(resp_null_array);
    }

    let deadline = if timeout_secs == 0.0 {
        None
    } else {
        Some(tokio::time::Instant::now() + std::time::Duration::from_secs_f64(timeout_secs))
    };

    let waiters: Vec<std::sync::Arc<tokio::sync::Notify>> = parsed_keys
        .iter()
        .map(|(_, ns, key)| store.subscribe_key(ns, key))
        .collect();

    let result = loop {
        let mut futs: Vec<_> = waiters
            .iter()
            .map(|n| {
                let mut f = Box::pin(n.notified());
                f.as_mut().enable();
                f
            })
            .collect();

        let popped = {
            let _guard = store.enter_command().await;
            try_pop_blocking_keys(&parsed_keys, store, front, strip_prefix.as_deref())
        };
        if let Some(resp) = popped {
            break resp;
        }

        match deadline {
            Some(dl) => {
                if tokio::time::Instant::now() >= dl {
                    break resp_null_array();
                }
                if tokio::time::timeout_at(dl, wait_any_notified(&mut futs))
                    .await
                    .is_err()
                {
                    break resp_null_array();
                }
            }
            None => {
                wait_any_notified(&mut futs).await;
            }
        }
    };

    for ((_, ns, key), notify) in parsed_keys.iter().zip(waiters) {
        store.unsubscribe_key(ns, key, notify);
    }
    result
}

pub(super) async fn cmd_blpop(
    args: &[Vec<u8>],
    store: &Store,
    pinned_ns: Option<&str>,
    in_tx: bool,
) -> std::borrow::Cow<'static, [u8]> {
    cmd_blocking_pop(args, store, true, pinned_ns, in_tx).await
}

pub(super) async fn cmd_brpop(
    args: &[Vec<u8>],
    store: &Store,
    pinned_ns: Option<&str>,
    in_tx: bool,
) -> std::borrow::Cow<'static, [u8]> {
    cmd_blocking_pop(args, store, false, pinned_ns, in_tx).await
}
