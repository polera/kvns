use std::sync::atomic::AtomicU64;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use super::expiry::schedule_expiry;
use super::glob::glob_match;
use super::{check_oom, check_oom_net, cleanup_expired_key, cleanup_expired_keys, parse_ns_key};
use crate::resp::{
    append_array_header, append_bulk, resp_array, resp_bulk, resp_err_invalid_expire_time,
    resp_err_no_such_key, resp_err_not_integer, resp_err_oom, resp_err_syntax,
    resp_err_unknown_subcommand, resp_int, resp_null, resp_ok, wrong_args,
};
use crate::store::{Db, Entry, Store, Value, checked_deadline_after, checked_deadline_from_unix};

pub(super) async fn cmd_del(args: &[Vec<u8>], store: &Store) -> std::borrow::Cow<'static, [u8]> {
    if args.len() < 2 {
        return wrong_args(&args[0]);
    }
    if args.len() == 2 {
        let (ns, key) = parse_ns_key(&args[1]);
        let mut db = store.write_shard(&ns, &key);
        let (removed, m) = db.delete_any_deferred(&ns, &key);
        drop(db);
        if removed {
            m.emit();
            return resp_int(1);
        }
        return resp_int(0);
    }
    let mut count = 0i64;
    let mut metrics = Vec::with_capacity(args.len() - 1);
    let mut guards = store.write_all();
    for raw_key in &args[1..] {
        let (ns, key) = parse_ns_key(raw_key);
        let db = &mut guards[store.shard_index(&ns, &key)];
        let (removed, m) = db.delete_any_deferred(&ns, &key);
        if removed {
            count += 1;
            metrics.push(m);
        }
    }
    drop(guards);
    for m in metrics {
        m.emit();
    }
    resp_int(count)
}

pub(super) async fn cmd_exists(args: &[Vec<u8>], store: &Store) -> std::borrow::Cow<'static, [u8]> {
    if args.len() < 2 {
        return wrong_args(&args[0]);
    }
    if args.len() == 2 {
        let (ns, key) = parse_ns_key(&args[1]);
        let (exists, expired) = {
            let db = store.read_shard(&ns, &key);
            match db
                .entries
                .get::<str>(ns.as_ref())
                .and_then(|m| m.get::<str>(key.as_ref()))
            {
                Some(entry) if entry.is_expired() => (0i64, true),
                Some(_) => (1i64, false),
                None => match db
                    .cold_entries
                    .get::<str>(ns.as_ref())
                    .and_then(|m| m.get::<str>(key.as_ref()))
                {
                    Some(meta) if meta.is_expired() => (0i64, true),
                    Some(_) => (1i64, false),
                    None => (0i64, false),
                },
            }
        };
        if expired {
            cleanup_expired_key(store, &ns, &key).await;
        }
        return resp_int(exists);
    }
    let (count, expired_keys) = {
        let guards = store.read_all();
        let mut count = 0i64;
        let mut expired_keys: Vec<(String, String)> = Vec::new();
        for raw_key in &args[1..] {
            let (ns, key) = parse_ns_key(raw_key);
            let db = &guards[store.shard_index(&ns, &key)];
            match db
                .entries
                .get::<str>(ns.as_ref())
                .and_then(|m| m.get::<str>(key.as_ref()))
            {
                Some(entry) if entry.is_expired() => {
                    expired_keys.push((ns.as_ref().to_owned(), key.as_ref().to_owned()))
                }
                Some(_) => count += 1,
                None => match db
                    .cold_entries
                    .get::<str>(ns.as_ref())
                    .and_then(|m| m.get::<str>(key.as_ref()))
                {
                    Some(meta) if meta.is_expired() => {
                        expired_keys.push((ns.as_ref().to_owned(), key.as_ref().to_owned()))
                    }
                    Some(_) => count += 1,
                    None => {}
                },
            }
        }
        (count, expired_keys)
    };
    cleanup_expired_keys(store, &expired_keys).await;
    resp_int(count)
}

pub(super) async fn cmd_type(args: &[Vec<u8>], store: &Store) -> std::borrow::Cow<'static, [u8]> {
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
            Some(entry) if entry.is_expired() => {
                (std::borrow::Cow::Borrowed(b"+none\r\n" as &[u8]), true)
            }
            Some(entry) => (
                std::borrow::Cow::Owned(format!("+{}\r\n", entry.value.type_name()).into_bytes()),
                false,
            ),
            None => match db
                .cold_entries
                .get::<str>(ns.as_ref())
                .and_then(|m| m.get::<str>(key.as_ref()))
            {
                Some(meta) if meta.is_expired() => {
                    (std::borrow::Cow::Borrowed(b"+none\r\n" as &[u8]), true)
                }
                Some(meta) => (
                    std::borrow::Cow::Owned(format!("+{}\r\n", meta.type_name).into_bytes()),
                    false,
                ),
                None => (std::borrow::Cow::Borrowed(b"+none\r\n" as &[u8]), false),
            },
        }
    };
    if expired {
        cleanup_expired_key(store, &ns, &key).await;
    }
    resp
}

pub(super) async fn cmd_ttl(args: &[Vec<u8>], store: &Store) -> std::borrow::Cow<'static, [u8]> {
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
            Some(entry) if entry.is_expired() => (resp_int(-2), true),
            Some(entry) => (resp_int(entry.time_to_expiry_secs()), false),
            None => match db
                .cold_entries
                .get::<str>(ns.as_ref())
                .and_then(|m| m.get::<str>(key.as_ref()))
            {
                Some(meta) if meta.is_expired() => (resp_int(-2), true),
                Some(meta) => (resp_int(meta.time_to_expiry_secs()), false),
                None => (resp_int(-2), false),
            },
        }
    };
    if expired {
        cleanup_expired_key(store, &ns, &key).await;
    }
    resp
}

pub(super) async fn cmd_pttl(args: &[Vec<u8>], store: &Store) -> std::borrow::Cow<'static, [u8]> {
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
            Some(entry) if entry.is_expired() => (resp_int(-2), true),
            Some(entry) => (resp_int(entry.time_to_expiry_ms()), false),
            None => match db
                .cold_entries
                .get::<str>(ns.as_ref())
                .and_then(|m| m.get::<str>(key.as_ref()))
            {
                Some(meta) if meta.is_expired() => (resp_int(-2), true),
                Some(meta) => (resp_int(meta.time_to_expiry_ms()), false),
                None => (resp_int(-2), false),
            },
        }
    };
    if expired {
        cleanup_expired_key(store, &ns, &key).await;
    }
    resp
}

enum ExpireCondition {
    Always,
    Nx,
    Xx,
    Gt,
    Lt,
}

fn parse_expire_condition(arg: Option<&Vec<u8>>) -> Option<ExpireCondition> {
    let Some(raw) = arg else {
        return Some(ExpireCondition::Always);
    };
    if raw.eq_ignore_ascii_case(b"NX") {
        Some(ExpireCondition::Nx)
    } else if raw.eq_ignore_ascii_case(b"XX") {
        Some(ExpireCondition::Xx)
    } else if raw.eq_ignore_ascii_case(b"GT") {
        Some(ExpireCondition::Gt)
    } else if raw.eq_ignore_ascii_case(b"LT") {
        Some(ExpireCondition::Lt)
    } else {
        None
    }
}

async fn apply_expiry_update(
    store: &Store,
    ns: &str,
    key: &str,
    new_expiry: Instant,
    delete_immediately: bool,
    condition: ExpireCondition,
) -> std::borrow::Cow<'static, [u8]> {
    let mut db = store.write_shard(ns, key);
    db.purge_if_expired(ns, key);
    let current_expiry = match db.entries.get::<str>(ns).and_then(|m| m.get::<str>(key)) {
        None => return resp_int(0),
        Some(e) => e.expiry,
    };

    let should_set = match condition {
        ExpireCondition::Always => true,
        ExpireCondition::Nx => current_expiry.is_none(),
        ExpireCondition::Xx => current_expiry.is_some(),
        ExpireCondition::Gt => matches!(current_expiry, Some(cur) if new_expiry > cur),
        ExpireCondition::Lt => match current_expiry {
            None => true,
            Some(cur) => new_expiry < cur,
        },
    };
    if !should_set {
        return resp_int(0);
    }
    if delete_immediately {
        let (_, m) = db.delete_deferred(ns, key);
        drop(db);
        m.emit();
        return resp_int(1);
    }
    if let Some(entry) = db
        .entries
        .get_mut::<str>(ns)
        .and_then(|m| m.get_mut::<str>(key))
    {
        entry.expiry = Some(new_expiry);
        db.touch_key_version(ns, key);
        db.persist_entry_if_configured(ns, key);
        drop(db);
        schedule_expiry(store, ns, key, new_expiry);
        return resp_int(1);
    }
    resp_int(0)
}

pub(super) async fn cmd_expire(args: &[Vec<u8>], store: &Store) -> std::borrow::Cow<'static, [u8]> {
    if args.len() < 3 || args.len() > 4 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    let secs: i64 = match std::str::from_utf8(&args[2])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(n) => n,
        None => return resp_err_not_integer(),
    };
    let Some(condition) = parse_expire_condition(args.get(3)) else {
        return resp_err_syntax();
    };
    let delete_immediately = secs <= 0;
    let new_expiry = if delete_immediately {
        Instant::now()
    } else {
        match checked_deadline_after(Instant::now(), Duration::from_secs(secs as u64)) {
            Some(d) => d,
            None => return resp_err_invalid_expire_time(),
        }
    };
    apply_expiry_update(store, &ns, &key, new_expiry, delete_immediately, condition).await
}

pub(super) async fn cmd_expireat(
    args: &[Vec<u8>],
    store: &Store,
) -> std::borrow::Cow<'static, [u8]> {
    if args.len() < 3 || args.len() > 4 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    let unix_secs: u64 = match std::str::from_utf8(&args[2])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(n) => n,
        None => return resp_err_not_integer(),
    };
    let Some(condition) = parse_expire_condition(args.get(3)) else {
        return resp_err_syntax();
    };
    let Some(new_expiry) = checked_deadline_from_unix(Duration::from_secs(unix_secs)) else {
        return resp_err_invalid_expire_time();
    };
    let delete_immediately = new_expiry <= Instant::now();
    apply_expiry_update(store, &ns, &key, new_expiry, delete_immediately, condition).await
}

pub(super) async fn cmd_pexpire(
    args: &[Vec<u8>],
    store: &Store,
) -> std::borrow::Cow<'static, [u8]> {
    if args.len() < 3 || args.len() > 4 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    let ms: i64 = match std::str::from_utf8(&args[2])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(n) => n,
        None => return resp_err_not_integer(),
    };
    let Some(condition) = parse_expire_condition(args.get(3)) else {
        return resp_err_syntax();
    };
    let delete_immediately = ms <= 0;
    let new_expiry = if delete_immediately {
        Instant::now()
    } else {
        match checked_deadline_after(Instant::now(), Duration::from_millis(ms as u64)) {
            Some(d) => d,
            None => return resp_err_invalid_expire_time(),
        }
    };
    apply_expiry_update(store, &ns, &key, new_expiry, delete_immediately, condition).await
}

pub(super) async fn cmd_pexpireat(
    args: &[Vec<u8>],
    store: &Store,
) -> std::borrow::Cow<'static, [u8]> {
    if args.len() < 3 || args.len() > 4 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    let unix_ms: u64 = match std::str::from_utf8(&args[2])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(n) => n,
        None => return resp_err_not_integer(),
    };
    let Some(condition) = parse_expire_condition(args.get(3)) else {
        return resp_err_syntax();
    };
    let Some(new_expiry) = checked_deadline_from_unix(Duration::from_millis(unix_ms)) else {
        return resp_err_invalid_expire_time();
    };
    let delete_immediately = new_expiry <= Instant::now();
    apply_expiry_update(store, &ns, &key, new_expiry, delete_immediately, condition).await
}

pub(super) async fn cmd_persist(
    args: &[Vec<u8>],
    store: &Store,
) -> std::borrow::Cow<'static, [u8]> {
    if args.len() != 2 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    let mut db = store.write_shard(&ns, &key);
    db.purge_if_expired(&ns, &key);
    let updated = match db
        .entries
        .get_mut::<str>(ns.as_ref())
        .and_then(|m| m.get_mut::<str>(key.as_ref()))
    {
        None => false,
        Some(entry) => {
            if entry.expiry.is_none() {
                false
            } else {
                entry.expiry = None;
                true
            }
        }
    };
    if updated {
        db.touch_key_version(&ns, &key);
        db.persist_entry_if_configured(&ns, &key);
        resp_int(1)
    } else {
        resp_int(0)
    }
}

pub(super) async fn cmd_expiretime(
    args: &[Vec<u8>],
    store: &Store,
) -> std::borrow::Cow<'static, [u8]> {
    if args.len() != 2 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    let (resp, expired) = {
        let db = store.read_shard(&ns, &key);
        let found = match db
            .entries
            .get::<str>(ns.as_ref())
            .and_then(|m| m.get::<str>(key.as_ref()))
        {
            Some(entry) => Some((entry.is_expired(), entry.expiry)),
            None => db
                .cold_entries
                .get::<str>(ns.as_ref())
                .and_then(|m| m.get::<str>(key.as_ref()))
                .map(|meta| (meta.is_expired(), meta.expiry)),
        };
        match found {
            None => (resp_int(-2), false),
            Some((true, _)) => (resp_int(-2), true),
            Some((false, None)) => (resp_int(-1), false),
            Some((false, Some(deadline))) => {
                let now_instant = Instant::now();
                let now_sys = SystemTime::now();
                let unix_secs = if deadline > now_instant {
                    let remaining = deadline - now_instant;
                    now_sys
                        .duration_since(UNIX_EPOCH)
                        .unwrap_or_default()
                        .as_secs()
                        .saturating_add(remaining.as_secs())
                } else {
                    now_sys
                        .duration_since(UNIX_EPOCH)
                        .unwrap_or_default()
                        .as_secs()
                };
                (
                    resp_int(i64::try_from(unix_secs).unwrap_or(i64::MAX)),
                    false,
                )
            }
        }
    };
    if expired {
        cleanup_expired_key(store, &ns, &key).await;
    }
    resp
}

pub(super) async fn cmd_pexpiretime(
    args: &[Vec<u8>],
    store: &Store,
) -> std::borrow::Cow<'static, [u8]> {
    if args.len() != 2 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    let (resp, expired) = {
        let db = store.read_shard(&ns, &key);
        let found = match db
            .entries
            .get::<str>(ns.as_ref())
            .and_then(|m| m.get::<str>(key.as_ref()))
        {
            Some(entry) => Some((entry.is_expired(), entry.expiry)),
            None => db
                .cold_entries
                .get::<str>(ns.as_ref())
                .and_then(|m| m.get::<str>(key.as_ref()))
                .map(|meta| (meta.is_expired(), meta.expiry)),
        };
        match found {
            None => (resp_int(-2), false),
            Some((true, _)) => (resp_int(-2), true),
            Some((false, None)) => (resp_int(-1), false),
            Some((false, Some(deadline))) => {
                let now_instant = Instant::now();
                let now_sys = SystemTime::now();
                let unix_ms = if deadline > now_instant {
                    let remaining = deadline - now_instant;
                    (now_sys
                        .duration_since(UNIX_EPOCH)
                        .unwrap_or_default()
                        .as_millis() as u64)
                        .saturating_add(remaining.as_millis() as u64)
                } else {
                    now_sys
                        .duration_since(UNIX_EPOCH)
                        .unwrap_or_default()
                        .as_millis() as u64
                };
                (resp_int(i64::try_from(unix_ms).unwrap_or(i64::MAX)), false)
            }
        }
    };
    if expired {
        cleanup_expired_key(store, &ns, &key).await;
    }
    resp
}

pub(super) async fn cmd_rename(args: &[Vec<u8>], store: &Store) -> std::borrow::Cow<'static, [u8]> {
    if args.len() != 3 {
        return wrong_args(&args[0]);
    }
    let (src_ns, src_key) = parse_ns_key(&args[1]);
    let (dst_ns, dst_key) = parse_ns_key(&args[2]);
    let src_idx = store.shard_index(&src_ns, &src_key);
    let dst_idx = store.shard_index(&dst_ns, &dst_key);
    let mut guards = store.write_all();

    guards[src_idx].purge_if_expired(&src_ns, &src_key);
    let src_val_len = match guards[src_idx]
        .entries
        .get::<str>(src_ns.as_ref())
        .and_then(|m| m.get::<str>(src_key.as_ref()))
    {
        None => return resp_err_no_such_key(),
        Some(e) => e.value.byte_len(),
    };
    if src_ns == dst_ns && src_key == dst_key {
        return resp_ok();
    }
    guards[dst_idx].purge_if_expired(&dst_ns, &dst_key);
    let src_size = Db::entry_size(&src_ns, &src_key, src_val_len);
    let dst_new_size = Db::entry_size(&dst_ns, &dst_key, src_val_len);
    let dst_old_size = guards[dst_idx]
        .entries
        .get::<str>(dst_ns.as_ref())
        .and_then(|m| m.get::<str>(dst_key.as_ref()))
        .map(|e| Db::entry_size(&dst_ns, &dst_key, e.value.byte_len()))
        .unwrap_or(0);
    let net_delta = dst_new_size.saturating_sub(src_size.saturating_add(dst_old_size));
    if !check_oom_net(&mut guards[dst_idx], &dst_ns, net_delta) {
        return resp_err_oom();
    }

    let (entry, m_del) = guards[src_idx].delete_deferred(&src_ns, &src_key);
    let Some(entry) = entry else {
        return resp_err_no_such_key();
    };
    let expiry = entry.expiry;
    let m_put = guards[dst_idx].put_deferred(dst_ns.as_ref(), dst_key.as_ref(), entry);
    drop(guards);
    m_del.emit();
    m_put.emit();
    if let Some(deadline) = expiry {
        schedule_expiry(store, dst_ns.as_ref(), dst_key.as_ref(), deadline);
    }
    resp_ok()
}

pub(super) async fn cmd_renamenx(
    args: &[Vec<u8>],
    store: &Store,
) -> std::borrow::Cow<'static, [u8]> {
    if args.len() != 3 {
        return wrong_args(&args[0]);
    }
    let (src_ns, src_key) = parse_ns_key(&args[1]);
    let (dst_ns, dst_key) = parse_ns_key(&args[2]);
    let src_idx = store.shard_index(&src_ns, &src_key);
    let dst_idx = store.shard_index(&dst_ns, &dst_key);
    let mut guards = store.write_all();

    guards[src_idx].purge_if_expired(&src_ns, &src_key);
    let src_val_len = match guards[src_idx]
        .entries
        .get::<str>(src_ns.as_ref())
        .and_then(|m| m.get::<str>(src_key.as_ref()))
    {
        None => return resp_err_no_such_key(),
        Some(e) => e.value.byte_len(),
    };
    if src_ns == dst_ns && src_key == dst_key {
        return resp_int(0);
    }
    guards[dst_idx].purge_if_expired(&dst_ns, &dst_key);
    if guards[dst_idx]
        .entries
        .get::<str>(dst_ns.as_ref())
        .and_then(|m| m.get::<str>(dst_key.as_ref()))
        .is_some()
    {
        return resp_int(0);
    }
    let src_size = Db::entry_size(&src_ns, &src_key, src_val_len);
    let dst_new_size = Db::entry_size(&dst_ns, &dst_key, src_val_len);
    let net_delta = dst_new_size.saturating_sub(src_size);
    if !check_oom_net(&mut guards[dst_idx], &dst_ns, net_delta) {
        return resp_err_oom();
    }

    let (entry, m_del) = guards[src_idx].delete_deferred(&src_ns, &src_key);
    let Some(entry) = entry else {
        return resp_err_no_such_key();
    };
    let expiry = entry.expiry;
    let m_put = guards[dst_idx].put_deferred(dst_ns.as_ref(), dst_key.as_ref(), entry);
    drop(guards);
    m_del.emit();
    m_put.emit();
    if let Some(deadline) = expiry {
        schedule_expiry(store, dst_ns.as_ref(), dst_key.as_ref(), deadline);
    }
    resp_int(1)
}

pub(super) async fn cmd_scan(
    args: &[Vec<u8>],
    store: &Store,
    pinned_ns: Option<&str>,
) -> std::borrow::Cow<'static, [u8]> {
    if args.len() < 2 {
        return wrong_args(&args[0]);
    }
    let cursor: usize = std::str::from_utf8(&args[1])
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let mut pattern: Option<&[u8]> = None;
    let mut page_size: usize = 10;
    let mut type_filter: Option<&[u8]> = None;

    let mut i = 2;
    while i + 1 < args.len() {
        let opt = args[i].as_slice();
        if opt.eq_ignore_ascii_case(b"MATCH") {
            pattern = Some(&args[i + 1]);
            i += 2;
        } else if opt.eq_ignore_ascii_case(b"COUNT") {
            page_size = std::str::from_utf8(&args[i + 1])
                .ok()
                .and_then(|s| s.parse().ok())
                .unwrap_or(10);
            i += 2;
        } else if opt.eq_ignore_ascii_case(b"TYPE") {
            type_filter = Some(&args[i + 1]);
            i += 2;
        } else {
            i += 1;
        }
    }

    // Prevent infinite loop when COUNT 0 is supplied.
    let page_size = page_size.max(1);

    let guards = store.read_all();
    let mut all_keys: Vec<Vec<u8>> = Vec::new();
    let mut scratch: Vec<u8> = Vec::new();

    for db in &guards {
        for (ns, ns_map) in &db.entries {
            if let Some(target) = pinned_ns
                && ns != target
            {
                continue;
            }
            for (key, entry) in ns_map {
                if entry.is_expired() {
                    continue;
                }
                if let Some(tf) = type_filter
                    && !entry.value.type_name().as_bytes().eq_ignore_ascii_case(tf)
                {
                    continue;
                }
                let display: &[u8] = if pinned_ns.is_some() || ns == "default" {
                    key.as_bytes()
                } else {
                    scratch.clear();
                    scratch.extend_from_slice(ns.as_bytes());
                    scratch.push(b'/');
                    scratch.extend_from_slice(key.as_bytes());
                    &scratch
                };
                if let Some(pat) = pattern
                    && !glob_match(pat, display)
                {
                    continue;
                }
                all_keys.push(display.to_vec());
            }
        }
        for (ns, ns_map) in &db.cold_entries {
            if let Some(target) = pinned_ns
                && ns != target
            {
                continue;
            }
            for (key, meta) in ns_map {
                if meta.is_expired() {
                    continue;
                }
                if let Some(tf) = type_filter
                    && !meta.type_name.as_bytes().eq_ignore_ascii_case(tf)
                {
                    continue;
                }
                let display: &[u8] = if pinned_ns.is_some() || ns == "default" {
                    key.as_bytes()
                } else {
                    scratch.clear();
                    scratch.extend_from_slice(ns.as_bytes());
                    scratch.push(b'/');
                    scratch.extend_from_slice(key.as_bytes());
                    &scratch
                };
                if let Some(pat) = pattern
                    && !glob_match(pat, display)
                {
                    continue;
                }
                all_keys.push(display.to_vec());
            }
        }
    }
    drop(guards);
    all_keys.sort_unstable();

    let total = all_keys.len();
    let start = cursor.min(total);
    let end = start.saturating_add(page_size).min(total);
    let page = &all_keys[start..end];
    let next_cursor: usize = if end < total { end } else { 0 };

    let mut out = Vec::new();
    append_array_header(&mut out, 2);
    append_bulk(&mut out, next_cursor.to_string().as_bytes());
    append_array_header(&mut out, page.len());
    for item in page {
        append_bulk(&mut out, item);
    }
    out.into()
}

pub(crate) async fn cmd_keys(
    args: &[Vec<u8>],
    store: &Store,
    pinned_ns: Option<&str>,
) -> std::borrow::Cow<'static, [u8]> {
    if args.len() != 2 {
        return wrong_args(&args[0]);
    }
    let pattern = &args[1];
    let guards = store.read_all();

    let mut matched: Vec<Vec<u8>> = Vec::new();
    let mut scratch: Vec<u8> = Vec::new();
    for db in &guards {
        for (ns, ns_map) in &db.entries {
            if let Some(target) = pinned_ns
                && ns != target
            {
                continue;
            }
            for (key, entry) in ns_map {
                if entry.is_expired() {
                    continue;
                }
                let display: &[u8] = if pinned_ns.is_some() || ns == "default" {
                    key.as_bytes()
                } else {
                    scratch.clear();
                    scratch.extend_from_slice(ns.as_bytes());
                    scratch.push(b'/');
                    scratch.extend_from_slice(key.as_bytes());
                    &scratch
                };
                if glob_match(pattern, display) {
                    matched.push(display.to_vec());
                }
            }
        }
        for (ns, ns_map) in &db.cold_entries {
            if let Some(target) = pinned_ns
                && ns != target
            {
                continue;
            }
            for (key, meta) in ns_map {
                if meta.is_expired() {
                    continue;
                }
                let display: &[u8] = if pinned_ns.is_some() || ns == "default" {
                    key.as_bytes()
                } else {
                    scratch.clear();
                    scratch.extend_from_slice(ns.as_bytes());
                    scratch.push(b'/');
                    scratch.extend_from_slice(key.as_bytes());
                    &scratch
                };
                if glob_match(pattern, display) {
                    matched.push(display.to_vec());
                }
            }
        }
    }
    matched.sort();
    resp_array(&matched)
}

pub(crate) async fn cmd_touch(args: &[Vec<u8>], store: &Store) -> std::borrow::Cow<'static, [u8]> {
    if args.len() < 2 {
        return wrong_args(&args[0]);
    }
    let mut expired: Vec<(String, String)> = Vec::new();
    let count = {
        let guards = store.read_all();
        let mut n = 0i64;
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
                Some(entry) => {
                    entry
                        .hits
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    n += 1;
                }
            }
        }
        n
    };
    for (ns, key) in &expired {
        cleanup_expired_key(store, ns, key).await;
    }
    resp_int(count)
}

pub(super) async fn cmd_copy(args: &[Vec<u8>], store: &Store) -> std::borrow::Cow<'static, [u8]> {
    if args.len() < 3 {
        return wrong_args(&args[0]);
    }
    let (src_ns, src_key) = parse_ns_key(&args[1]);
    let (dst_ns, dst_key) = parse_ns_key(&args[2]);
    let replace =
        args.len() > 3 && String::from_utf8_lossy(&args[3]).to_ascii_uppercase() == "REPLACE";

    let src_idx = store.shard_index(&src_ns, &src_key);
    let dst_idx = store.shard_index(&dst_ns, &dst_key);
    let mut guards = store.write_all();

    let (src_value, src_expiry) = {
        let src_db = &mut guards[src_idx];
        if src_db
            .entries
            .get::<str>(src_ns.as_ref())
            .and_then(|m| m.get::<str>(src_key.as_ref()))
            .is_some_and(|e| e.is_expired())
        {
            src_db.delete(&src_ns, &src_key);
            return resp_int(0);
        }

        let src_value = match src_db
            .entries
            .get::<str>(src_ns.as_ref())
            .and_then(|m| m.get::<str>(src_key.as_ref()))
        {
            None => return resp_int(0),
            Some(e) => e.value.clone(),
        };
        let src_expiry = src_db
            .entries
            .get::<str>(src_ns.as_ref())
            .and_then(|m| m.get::<str>(src_key.as_ref()))
            .and_then(|e| e.expiry);
        (src_value, src_expiry)
    };

    {
        let dst_db = &mut guards[dst_idx];
        if dst_db
            .entries
            .get::<str>(dst_ns.as_ref())
            .and_then(|m| m.get::<str>(dst_key.as_ref()))
            .is_some_and(|e| e.is_expired())
        {
            dst_db.delete(&dst_ns, &dst_key);
        }

        if !replace
            && dst_db
                .entries
                .get::<str>(dst_ns.as_ref())
                .and_then(|m| m.get::<str>(dst_key.as_ref()))
                .is_some()
        {
            return resp_int(0);
        }
    }

    let val_len = src_value.byte_len();
    if !check_oom(&mut guards[dst_idx], &dst_ns, &dst_key, val_len) {
        return resp_err_oom();
    }
    let new_entry = Entry {
        value: src_value,
        hits: AtomicU64::new(0),
        expiry: src_expiry,
    };
    let m = guards[dst_idx].put_deferred(dst_ns.as_ref(), dst_key.as_ref(), new_entry);
    drop(guards);
    m.emit();

    if let Some(deadline) = src_expiry {
        schedule_expiry(store, dst_ns.as_ref(), dst_key.as_ref(), deadline);
    }

    resp_int(1)
}

pub(super) async fn cmd_object(args: &[Vec<u8>], store: &Store) -> std::borrow::Cow<'static, [u8]> {
    if args.len() < 2 {
        return wrong_args(&args[0]);
    }
    let subcommand = String::from_utf8_lossy(&args[1]).to_ascii_uppercase();
    match subcommand.as_str() {
        "ENCODING" => {
            if args.len() < 3 {
                return wrong_args(&args[0]);
            }
            let (ns, key) = parse_ns_key(&args[2]);
            let (resp, expired) = {
                let db = store.read_shard(&ns, &key);
                match db
                    .entries
                    .get::<str>(ns.as_ref())
                    .and_then(|m| m.get::<str>(key.as_ref()))
                {
                    None => (resp_null(), false),
                    Some(entry) if entry.is_expired() => (resp_null(), true),
                    Some(entry) => {
                        let enc = match &*entry.value {
                            Value::String(_) => "embstr",
                            Value::List(_) => "listpack",
                            Value::Hash(_) => "listpack",
                            Value::Set(_) => "listpack",
                            Value::ZSet(_) => "listpack",
                            Value::Stream(_) => "stream",
                            Value::Parquet(_) => "parquet",
                        };
                        (resp_bulk(enc.as_bytes()), false)
                    }
                }
            };
            if expired {
                cleanup_expired_key(store, &ns, &key).await;
            }
            resp
        }
        "IDLETIME" => resp_int(0),
        "FREQ" => {
            if args.len() < 3 {
                return wrong_args(&args[0]);
            }
            let (ns, key) = parse_ns_key(&args[2]);
            let (resp, expired) = {
                let db = store.read_shard(&ns, &key);
                match db
                    .entries
                    .get::<str>(ns.as_ref())
                    .and_then(|m| m.get::<str>(key.as_ref()))
                {
                    None => (resp_null(), false),
                    Some(entry) if entry.is_expired() => (resp_null(), true),
                    Some(entry) => (
                        resp_int(
                            i64::try_from(entry.hits.load(std::sync::atomic::Ordering::Relaxed))
                                .unwrap_or(i64::MAX),
                        ),
                        false,
                    ),
                }
            };
            if expired {
                cleanup_expired_key(store, &ns, &key).await;
            }
            resp
        }
        "HELP" => {
            let help = vec![
                b"ENCODING <key>".to_vec(),
                b"FREQ <key>".to_vec(),
                b"IDLETIME <key>".to_vec(),
                b"HELP".to_vec(),
            ];
            resp_array(&help)
        }
        _ => resp_err_unknown_subcommand(),
    }
}

pub(super) async fn cmd_unlink(args: &[Vec<u8>], store: &Store) -> std::borrow::Cow<'static, [u8]> {
    // Same as DEL
    cmd_del(args, store).await
}

// ═══════════════════════════════════════════════════════════════════════════════
// SERVER COMMANDS
// ═══════════════════════════════════════════════════════════════════════════════
