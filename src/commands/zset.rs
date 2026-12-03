use std::collections::HashSet;
use std::sync::atomic::AtomicU64;

use super::{
    MAX_RANDMEMBER_COUNT, check_oom, check_oom_net, cleanup_expired_key, normalize_range,
    parse_ns_key, resp_array_of_nulls,
};
use crate::resp::{
    append_array_header, append_bulk, append_null, resp_array, resp_bulk, resp_err,
    resp_err_invalid_lex_range, resp_err_min_or_max_not_float, resp_err_not_integer, resp_err_oom,
    resp_err_syntax, resp_int, resp_null, resp_usize, resp_wrongtype, wrong_args,
};
use crate::store::{Db, Entry, Store, Value, ValueCell, ZEntry, ZSetData};

fn zset_insert_or_update(data: &mut ZSetData, score: f64, member: Vec<u8>) -> bool {
    if let Some(&old_score) = data.index.get(&member) {
        let old_pos = data.sorted.partition_point(|e| {
            e.score < old_score || (e.score == old_score && e.member.as_slice() < member.as_slice())
        });
        if old_pos < data.sorted.len() && data.sorted[old_pos].member == member {
            data.sorted.remove(old_pos);
        }
        let new_pos = data.sorted.partition_point(|e| {
            e.score < score || (e.score == score && e.member.as_slice() < member.as_slice())
        });
        data.sorted.insert(
            new_pos,
            ZEntry {
                score,
                member: member.clone(),
            },
        );
        data.index.insert(member, score);
        false
    } else {
        let pos = data.sorted.partition_point(|e| {
            e.score < score || (e.score == score && e.member.as_slice() < member.as_slice())
        });
        data.sorted.insert(
            pos,
            ZEntry {
                score,
                member: member.clone(),
            },
        );
        data.index.insert(member, score);
        true
    }
}

fn parse_score_bound(s: &[u8]) -> Option<(f64, bool)> {
    if s.eq_ignore_ascii_case(b"+inf") || s == b"+\xE2\x88\x9E" {
        return Some((f64::INFINITY, false));
    }
    if s.eq_ignore_ascii_case(b"-inf") || s == b"-\xE2\x88\x9E" {
        return Some((f64::NEG_INFINITY, false));
    }
    if s.first() == Some(&b'(') {
        let n: f64 = std::str::from_utf8(&s[1..]).ok()?.parse().ok()?;
        Some((n, true))
    } else {
        let n: f64 = std::str::from_utf8(s).ok()?.parse().ok()?;
        Some((n, false))
    }
}

#[derive(Debug, Clone)]
enum LexBound {
    NegInf,
    PosInf,
    Included(Vec<u8>),
    Excluded(Vec<u8>),
}

fn parse_lex_bound(s: &[u8]) -> Option<LexBound> {
    if s == b"-" {
        return Some(LexBound::NegInf);
    }
    if s == b"+" {
        return Some(LexBound::PosInf);
    }
    match s.first() {
        Some(b'[') => Some(LexBound::Included(s[1..].to_vec())),
        Some(b'(') => Some(LexBound::Excluded(s[1..].to_vec())),
        _ => None,
    }
}

fn member_in_lex_range(member: &[u8], min: &LexBound, max: &LexBound) -> bool {
    let above_min = match min {
        LexBound::NegInf => true,
        LexBound::PosInf => false,
        LexBound::Included(v) => member >= v.as_slice(),
        LexBound::Excluded(v) => member > v.as_slice(),
    };
    let below_max = match max {
        LexBound::PosInf => true,
        LexBound::NegInf => false,
        LexBound::Included(v) => member <= v.as_slice(),
        LexBound::Excluded(v) => member < v.as_slice(),
    };
    above_min && below_max
}

fn zset_score_slice(
    sorted: &[ZEntry],
    min_score: f64,
    min_excl: bool,
    max_score: f64,
    max_excl: bool,
) -> &[ZEntry] {
    if min_score.is_nan() || max_score.is_nan() || min_score > max_score {
        return &[];
    }
    let start = sorted.partition_point(|e| {
        if min_excl {
            e.score <= min_score
        } else {
            e.score < min_score
        }
    });
    let end = sorted.partition_point(|e| {
        if max_excl {
            e.score < max_score
        } else {
            e.score <= max_score
        }
    });
    if start >= end {
        &[]
    } else {
        &sorted[start..end]
    }
}

fn format_score(s: f64) -> Vec<u8> {
    if s == f64::INFINITY {
        return b"inf".to_vec();
    }
    if s == f64::NEG_INFINITY {
        return b"-inf".to_vec();
    }
    format!("{}", s).into_bytes()
}

pub(super) async fn cmd_zadd(args: &[Vec<u8>], store: &Store) -> std::borrow::Cow<'static, [u8]> {
    if args.len() < 4 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    let mut idx = 2usize;
    let mut nx = false;
    let mut xx = false;
    let mut gt = false;
    let mut lt = false;
    let mut ch = false;
    let mut incr = false;

    // Parse flags
    loop {
        if idx >= args.len() {
            break;
        }
        let flag = String::from_utf8_lossy(&args[idx]).to_ascii_uppercase();
        match flag.as_str() {
            "NX" => {
                nx = true;
                idx += 1;
            }
            "XX" => {
                xx = true;
                idx += 1;
            }
            "GT" => {
                gt = true;
                idx += 1;
            }
            "LT" => {
                lt = true;
                idx += 1;
            }
            "CH" => {
                ch = true;
                idx += 1;
            }
            "INCR" => {
                incr = true;
                idx += 1;
            }
            _ => break,
        }
    }

    if nx && xx {
        return resp_err("XX and NX options at the same time are not compatible");
    }
    if gt && lt || nx && (gt || lt) {
        return resp_err("GT, LT, and NX options at the same time are not compatible");
    }

    if idx + 1 >= args.len() || !(args.len() - idx).is_multiple_of(2) {
        return wrong_args(&args[0]);
    }

    let mut db = store.write_shard(&ns, &key);
    db.purge_if_expired(&ns, &key);
    let existing_zset_len: Option<usize> = match db
        .entries
        .get::<str>(ns.as_ref())
        .and_then(|m| m.get::<str>(key.as_ref()))
    {
        None => None,
        Some(e) => match e.value.as_zset() {
            None => return resp_wrongtype(),
            Some(z) => Some(z.sorted.iter().map(|ze| 8 + ze.member.len()).sum()),
        },
    };

    let mut added = 0i64;
    let mut changed = 0i64;
    let mut last_score: Option<f64> = None;

    let pairs: Vec<(f64, Vec<u8>)> = {
        let mut v = Vec::new();
        let mut i = idx;
        while i + 1 < args.len() {
            let score_str = &args[i];
            let member = args[i + 1].clone();
            let score = if score_str.eq_ignore_ascii_case(b"+inf") {
                f64::INFINITY
            } else if score_str.eq_ignore_ascii_case(b"-inf") {
                f64::NEG_INFINITY
            } else {
                match std::str::from_utf8(score_str)
                    .ok()
                    .and_then(|s| s.parse::<f64>().ok())
                {
                    Some(s) => {
                        if s.is_nan() {
                            return resp_err("not a finite value");
                        }
                        s
                    }
                    None => return resp_err("not a float or out of range"),
                }
            };
            v.push((score, member));
            i += 2;
        }
        v
    };

    let new_members_bytes: usize = {
        let existing_zset = db
            .entries
            .get::<str>(ns.as_ref())
            .and_then(|m| m.get::<str>(key.as_ref()))
            .and_then(|e| e.value.as_zset());
        let mut seen_new: HashSet<&[u8]> = HashSet::new();
        let mut total = 0usize;
        for (_, member) in &pairs {
            let already_exists =
                existing_zset.is_some_and(|z| z.index.contains_key(member.as_slice()));
            if !already_exists && !xx && seen_new.insert(member.as_slice()) {
                total = total.saturating_add(8 + member.len());
            }
        }
        total
    };
    let oom_net = match existing_zset_len {
        None if new_members_bytes > 0 => Db::entry_size(&ns, &key, new_members_bytes),
        None => 0,
        Some(_) => new_members_bytes,
    };
    if !check_oom_net(&mut db, &ns, oom_net) {
        return resp_err_oom();
    }

    for (score, member) in pairs {
        if existing_zset_len.is_none() && xx {
            continue;
        }
        let existing_score = db
            .entries
            .get::<str>(ns.as_ref())
            .and_then(|m| m.get::<str>(key.as_ref()))
            .and_then(|e| e.value.as_zset())
            .and_then(|z| z.index.get(&member).copied());

        let should_update = match existing_score {
            None => !xx,
            Some(cur_score) => !nx && !(gt && score <= cur_score) && !(lt && score >= cur_score),
        };

        if should_update {
            let target_score = if incr {
                let new_score = existing_score.unwrap_or(0.0) + score;
                if new_score.is_nan() {
                    return resp_err("resulting score is not a number (NaN)");
                }
                new_score
            } else {
                score
            };
            let entry = db
                .entries
                .entry(ns.clone().into_owned())
                .or_default()
                .entry(key.clone().into_owned())
                .or_insert_with(|| Entry {
                    value: ValueCell::new(Value::ZSet(ZSetData::default())),
                    hits: AtomicU64::new(0),
                    expiry: None,
                });
            let zset = match entry.value_mut().as_zset_mut() {
                Some(z) => z,
                None => return resp_wrongtype(),
            };
            last_score = Some(target_score);
            let is_new = zset_insert_or_update(zset, target_score, member);
            if is_new {
                added += 1;
            } else if !incr && existing_score != Some(target_score) {
                changed += 1;
            }
        }
    }

    if added > 0 || changed > 0 || (incr && last_score.is_some()) {
        let new_zset_len = db
            .entries
            .get::<str>(ns.as_ref())
            .and_then(|m| m.get::<str>(key.as_ref()))
            .and_then(|e| e.value.as_zset())
            .map(|z| z.sorted.iter().map(|ze| 8 + ze.member.len()).sum::<usize>());
        let m = db.record_entry_mutation(&ns, &key, existing_zset_len, new_zset_len);
        drop(db);
        m.emit();
    }

    if incr {
        return match last_score {
            Some(s) => resp_bulk(&format_score(s)),
            None => resp_null(),
        };
    }

    if ch {
        resp_int(added + changed)
    } else {
        resp_int(added)
    }
}

pub(super) async fn cmd_zrange(args: &[Vec<u8>], store: &Store) -> std::borrow::Cow<'static, [u8]> {
    if args.len() < 4 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    let start_raw = &args[2];
    let stop_raw = &args[3];

    let mut byscore = false;
    let mut bylex = false;
    let mut rev = false;
    let mut withscores = false;
    let mut limit_offset: usize = 0;
    let mut limit_count: Option<usize> = None;

    let mut i = 4;
    while i < args.len() {
        let opt = args[i].as_slice();
        if opt.eq_ignore_ascii_case(b"BYSCORE") {
            byscore = true;
            i += 1;
        } else if opt.eq_ignore_ascii_case(b"BYLEX") {
            bylex = true;
            i += 1;
        } else if opt.eq_ignore_ascii_case(b"REV") {
            rev = true;
            i += 1;
        } else if opt.eq_ignore_ascii_case(b"WITHSCORES") {
            withscores = true;
            i += 1;
        } else if opt.eq_ignore_ascii_case(b"LIMIT") {
            if i + 2 >= args.len() {
                return resp_err_syntax();
            }
            limit_offset = std::str::from_utf8(&args[i + 1])
                .ok()
                .and_then(|s| s.parse().ok())
                .unwrap_or(0);
            limit_count = std::str::from_utf8(&args[i + 2])
                .ok()
                .and_then(|s| s.parse().ok());
            i += 3;
        } else {
            i += 1;
        }
    }

    let (resp, expired, mark, is_ear) = {
        let db = store.read_shard(&ns, &key);
        match db
            .entries
            .get::<str>(ns.as_ref())
            .and_then(|m| m.get::<str>(key.as_ref()))
        {
            None => (resp_array(&[]), false, false, false),
            Some(entry) if entry.is_expired() => (resp_array(&[]), true, false, false),
            Some(entry) => match entry.value.as_zset() {
                None => (resp_wrongtype(), false, false, false),
                Some(data) => {
                    let mut out_items: Vec<Vec<u8>> = Vec::new();
                    let mut skipped = 0usize;
                    let mut selected = 0usize;
                    let take = limit_count.unwrap_or(usize::MAX);

                    if bylex {
                        let (min_raw, max_raw) = if rev {
                            (stop_raw, start_raw)
                        } else {
                            (start_raw, stop_raw)
                        };
                        let min = match parse_lex_bound(min_raw) {
                            Some(b) => b,
                            None => return resp_err_invalid_lex_range(),
                        };
                        let max = match parse_lex_bound(max_raw) {
                            Some(b) => b,
                            None => return resp_err_invalid_lex_range(),
                        };
                        if rev {
                            for e in data.sorted.iter().rev() {
                                if !member_in_lex_range(&e.member, &min, &max) {
                                    continue;
                                }
                                if skipped < limit_offset {
                                    skipped += 1;
                                    continue;
                                }
                                if selected >= take {
                                    break;
                                }
                                out_items.push(e.member.clone());
                                if withscores {
                                    out_items.push(format_score(e.score));
                                }
                                selected += 1;
                            }
                        } else {
                            for e in &data.sorted {
                                if !member_in_lex_range(&e.member, &min, &max) {
                                    continue;
                                }
                                if skipped < limit_offset {
                                    skipped += 1;
                                    continue;
                                }
                                if selected >= take {
                                    break;
                                }
                                out_items.push(e.member.clone());
                                if withscores {
                                    out_items.push(format_score(e.score));
                                }
                                selected += 1;
                            }
                        }
                    } else if byscore {
                        let (min_raw, max_raw) = if rev {
                            (stop_raw, start_raw)
                        } else {
                            (start_raw, stop_raw)
                        };
                        let (min_score, min_excl) = match parse_score_bound(min_raw) {
                            Some(b) => b,
                            None => return resp_err_min_or_max_not_float(),
                        };
                        let (max_score, max_excl) = match parse_score_bound(max_raw) {
                            Some(b) => b,
                            None => return resp_err_min_or_max_not_float(),
                        };
                        let slice = zset_score_slice(
                            &data.sorted,
                            min_score,
                            min_excl,
                            max_score,
                            max_excl,
                        );
                        if rev {
                            for e in slice.iter().rev().skip(limit_offset).take(take) {
                                out_items.push(e.member.clone());
                                if withscores {
                                    out_items.push(format_score(e.score));
                                }
                            }
                        } else {
                            for e in slice.iter().skip(limit_offset).take(take) {
                                out_items.push(e.member.clone());
                                if withscores {
                                    out_items.push(format_score(e.score));
                                }
                            }
                        }
                    } else {
                        let start_i: i64 = std::str::from_utf8(start_raw)
                            .ok()
                            .and_then(|s| s.parse().ok())
                            .unwrap_or(0);
                        let stop_i: i64 = std::str::from_utf8(stop_raw)
                            .ok()
                            .and_then(|s| s.parse().ok())
                            .unwrap_or(-1);
                        if let Some((start, stop)) =
                            normalize_range(data.sorted.len(), start_i, stop_i)
                        {
                            if rev {
                                let len_usize = data.sorted.len();
                                let rev_lo = len_usize - 1 - stop;
                                let rev_hi = len_usize - 1 - start;
                                for e in data.sorted[rev_lo..=rev_hi].iter().rev() {
                                    if skipped < limit_offset {
                                        skipped += 1;
                                        continue;
                                    }
                                    if selected >= take {
                                        break;
                                    }
                                    out_items.push(e.member.clone());
                                    if withscores {
                                        out_items.push(format_score(e.score));
                                    }
                                    selected += 1;
                                }
                            } else {
                                for e in &data.sorted[start..=stop] {
                                    if skipped < limit_offset {
                                        skipped += 1;
                                        continue;
                                    }
                                    if selected >= take {
                                        break;
                                    }
                                    out_items.push(e.member.clone());
                                    if withscores {
                                        out_items.push(format_score(e.score));
                                    }
                                    selected += 1;
                                }
                            }
                        }
                    }

                    (
                        resp_array(&out_items),
                        false,
                        true,
                        db.is_ear_namespace(&ns),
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

pub(super) async fn cmd_zrangebyscore(
    args: &[Vec<u8>],
    store: &Store,
) -> std::borrow::Cow<'static, [u8]> {
    if args.len() < 4 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    let min_raw = &args[2];
    let max_raw = &args[3];

    let (min_score, min_excl) = match parse_score_bound(min_raw) {
        Some(b) => b,
        None => return resp_err_min_or_max_not_float(),
    };
    let (max_score, max_excl) = match parse_score_bound(max_raw) {
        Some(b) => b,
        None => return resp_err_min_or_max_not_float(),
    };

    let mut withscores = false;
    let mut limit_offset: usize = 0;
    let mut limit_count: Option<usize> = None;
    let mut i = 4;
    while i < args.len() {
        let opt = args[i].as_slice();
        if opt.eq_ignore_ascii_case(b"WITHSCORES") {
            withscores = true;
            i += 1;
        } else if opt.eq_ignore_ascii_case(b"LIMIT") {
            if i + 2 >= args.len() {
                return resp_err_syntax();
            }
            limit_offset = std::str::from_utf8(&args[i + 1])
                .ok()
                .and_then(|s| s.parse().ok())
                .unwrap_or(0);
            limit_count = std::str::from_utf8(&args[i + 2])
                .ok()
                .and_then(|s| s.parse().ok());
            i += 3;
        } else {
            i += 1;
        }
    }

    let (resp, expired, mark, is_ear) = {
        let db = store.read_shard(&ns, &key);
        match db
            .entries
            .get::<str>(ns.as_ref())
            .and_then(|m| m.get::<str>(key.as_ref()))
        {
            None => (resp_array(&[]), false, false, false),
            Some(entry) if entry.is_expired() => (resp_array(&[]), true, false, false),
            Some(entry) => match entry.value.as_zset() {
                None => (resp_wrongtype(), false, false, false),
                Some(data) => {
                    let take = limit_count.unwrap_or(usize::MAX);
                    let slice =
                        zset_score_slice(&data.sorted, min_score, min_excl, max_score, max_excl);
                    let mut out: Vec<Vec<u8>> = Vec::new();
                    for e in slice.iter().skip(limit_offset).take(take) {
                        out.push(e.member.clone());
                        if withscores {
                            out.push(format_score(e.score));
                        }
                    }
                    (resp_array(&out), false, true, db.is_ear_namespace(&ns))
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

pub(super) async fn cmd_zrevrangebyscore(
    args: &[Vec<u8>],
    store: &Store,
) -> std::borrow::Cow<'static, [u8]> {
    if args.len() < 4 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    let max_raw = &args[2];
    let min_raw = &args[3];

    let (min_score, min_excl) = match parse_score_bound(min_raw) {
        Some(b) => b,
        None => return resp_err_min_or_max_not_float(),
    };
    let (max_score, max_excl) = match parse_score_bound(max_raw) {
        Some(b) => b,
        None => return resp_err_min_or_max_not_float(),
    };

    let mut withscores = false;
    let mut limit_offset: usize = 0;
    let mut limit_count: Option<usize> = None;
    let mut i = 4;
    while i < args.len() {
        let opt = args[i].as_slice();
        if opt.eq_ignore_ascii_case(b"WITHSCORES") {
            withscores = true;
            i += 1;
        } else if opt.eq_ignore_ascii_case(b"LIMIT") {
            if i + 2 >= args.len() {
                return resp_err_syntax();
            }
            limit_offset = std::str::from_utf8(&args[i + 1])
                .ok()
                .and_then(|s| s.parse().ok())
                .unwrap_or(0);
            limit_count = std::str::from_utf8(&args[i + 2])
                .ok()
                .and_then(|s| s.parse().ok());
            i += 3;
        } else {
            i += 1;
        }
    }

    let (resp, expired, mark, is_ear) = {
        let db = store.read_shard(&ns, &key);
        match db
            .entries
            .get::<str>(ns.as_ref())
            .and_then(|m| m.get::<str>(key.as_ref()))
        {
            None => (resp_array(&[]), false, false, false),
            Some(entry) if entry.is_expired() => (resp_array(&[]), true, false, false),
            Some(entry) => match entry.value.as_zset() {
                None => (resp_wrongtype(), false, false, false),
                Some(data) => {
                    let take = limit_count.unwrap_or(usize::MAX);
                    let slice =
                        zset_score_slice(&data.sorted, min_score, min_excl, max_score, max_excl);
                    let mut out: Vec<Vec<u8>> = Vec::new();
                    for e in slice.iter().rev().skip(limit_offset).take(take) {
                        out.push(e.member.clone());
                        if withscores {
                            out.push(format_score(e.score));
                        }
                    }
                    (resp_array(&out), false, true, db.is_ear_namespace(&ns))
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

pub(super) async fn cmd_zrevrange(
    args: &[Vec<u8>],
    store: &Store,
) -> std::borrow::Cow<'static, [u8]> {
    if args.len() < 4 {
        return wrong_args(&args[0]);
    }
    // Build zrange-compatible args: ZRANGE key start stop REV [WITHSCORES]
    let withscores =
        args.len() > 4 && String::from_utf8_lossy(&args[4]).to_ascii_uppercase() == "WITHSCORES";

    let (ns, key) = parse_ns_key(&args[1]);
    let start_i: i64 = std::str::from_utf8(&args[2])
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let stop_i: i64 = std::str::from_utf8(&args[3])
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(-1);

    let (resp, expired, mark, is_ear) = {
        let db = store.read_shard(&ns, &key);
        match db
            .entries
            .get::<str>(ns.as_ref())
            .and_then(|m| m.get::<str>(key.as_ref()))
        {
            None => (resp_array(&[]), false, false, false),
            Some(entry) if entry.is_expired() => (resp_array(&[]), true, false, false),
            Some(entry) => match entry.value.as_zset() {
                None => (resp_wrongtype(), false, false, false),
                Some(data) => match normalize_range(data.sorted.len(), start_i, stop_i) {
                    None => (resp_array(&[]), false, true, db.is_ear_namespace(&ns)),
                    Some((start, stop)) => {
                        let len_usize = data.sorted.len();
                        let rev_lo = len_usize - 1 - stop;
                        let rev_hi = len_usize - 1 - start;
                        let mut out: Vec<Vec<u8>> = Vec::new();
                        for e in data.sorted[rev_lo..=rev_hi].iter().rev() {
                            out.push(e.member.clone());
                            if withscores {
                                out.push(format_score(e.score));
                            }
                        }
                        (resp_array(&out), false, true, db.is_ear_namespace(&ns))
                    }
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

pub(super) async fn cmd_zrank(args: &[Vec<u8>], store: &Store) -> std::borrow::Cow<'static, [u8]> {
    if args.len() < 3 || args.len() > 4 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    let member = &args[2];
    let withscore =
        args.len() == 4 && String::from_utf8_lossy(&args[3]).to_ascii_uppercase() == "WITHSCORE";

    let (resp, expired, mark_ear) = {
        let db = store.read_shard(&ns, &key);
        match db
            .entries
            .get::<str>(ns.as_ref())
            .and_then(|m| m.get::<str>(key.as_ref()))
        {
            None => (resp_null(), false, false),
            Some(entry) if entry.is_expired() => (resp_null(), true, false),
            Some(entry) => match entry.value.as_zset() {
                None => (resp_wrongtype(), false, false),
                Some(zset) => match zset.index.get(member.as_slice()) {
                    None => (resp_null(), false, false),
                    Some(&score) => {
                        let rank = zset.sorted.partition_point(|e| {
                            e.score < score
                                || (e.score == score && e.member.as_slice() < member.as_slice())
                        });
                        let resp: std::borrow::Cow<'static, [u8]> = if withscore {
                            let mut out = b"*2\r\n".to_vec();
                            out.extend_from_slice(&resp_usize(rank));
                            out.extend_from_slice(&resp_bulk(&format_score(score)));
                            out.into()
                        } else {
                            resp_usize(rank)
                        };
                        (resp, false, db.is_ear_namespace(&ns))
                    }
                },
            },
        }
    };
    if expired {
        cleanup_expired_key(store, &ns, &key).await;
    } else if mark_ear {
        store.write_shard(&ns, &key).mark_ear(&ns, &key);
    }
    resp
}

pub(super) async fn cmd_zrevrank(
    args: &[Vec<u8>],
    store: &Store,
) -> std::borrow::Cow<'static, [u8]> {
    if args.len() < 3 || args.len() > 4 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    let member = &args[2];
    let withscore =
        args.len() == 4 && String::from_utf8_lossy(&args[3]).to_ascii_uppercase() == "WITHSCORE";

    let (resp, expired, mark_ear) = {
        let db = store.read_shard(&ns, &key);
        match db
            .entries
            .get::<str>(ns.as_ref())
            .and_then(|m| m.get::<str>(key.as_ref()))
        {
            None => (resp_null(), false, false),
            Some(entry) if entry.is_expired() => (resp_null(), true, false),
            Some(entry) => match entry.value.as_zset() {
                None => (resp_wrongtype(), false, false),
                Some(zset) => match zset.index.get(member.as_slice()) {
                    None => (resp_null(), false, false),
                    Some(&score) => {
                        let rank = zset.sorted.partition_point(|e| {
                            e.score < score
                                || (e.score == score && e.member.as_slice() < member.as_slice())
                        });
                        let rev_rank = zset.sorted.len().saturating_sub(1).saturating_sub(rank);
                        let resp: std::borrow::Cow<'static, [u8]> = if withscore {
                            let mut out = b"*2\r\n".to_vec();
                            out.extend_from_slice(&resp_usize(rev_rank));
                            out.extend_from_slice(&resp_bulk(&format_score(score)));
                            out.into()
                        } else {
                            resp_usize(rev_rank)
                        };
                        (resp, false, db.is_ear_namespace(&ns))
                    }
                },
            },
        }
    };
    if expired {
        cleanup_expired_key(store, &ns, &key).await;
    } else if mark_ear {
        store.write_shard(&ns, &key).mark_ear(&ns, &key);
    }
    resp
}

pub(super) async fn cmd_zscore(args: &[Vec<u8>], store: &Store) -> std::borrow::Cow<'static, [u8]> {
    if args.len() != 3 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    let member = &args[2];
    let (resp, expired, mark_ear) = {
        let db = store.read_shard(&ns, &key);
        match db
            .entries
            .get::<str>(ns.as_ref())
            .and_then(|m| m.get::<str>(key.as_ref()))
        {
            None => (resp_null(), false, false),
            Some(entry) if entry.is_expired() => (resp_null(), true, false),
            Some(entry) => match entry.value.as_zset() {
                None => (resp_wrongtype(), false, false),
                Some(zset) => match zset.index.get(member.as_slice()) {
                    None => (resp_null(), false, false),
                    Some(&score) => (
                        resp_bulk(&format_score(score)),
                        false,
                        db.is_ear_namespace(&ns),
                    ),
                },
            },
        }
    };
    if expired {
        cleanup_expired_key(store, &ns, &key).await;
    } else if mark_ear {
        store.write_shard(&ns, &key).mark_ear(&ns, &key);
    }
    resp
}

pub(super) async fn cmd_zmscore(
    args: &[Vec<u8>],
    store: &Store,
) -> std::borrow::Cow<'static, [u8]> {
    if args.len() < 3 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    let members = &args[2..];
    let (resp, expired, mark_ear) = {
        let db = store.read_shard(&ns, &key);
        match db
            .entries
            .get::<str>(ns.as_ref())
            .and_then(|m| m.get::<str>(key.as_ref()))
        {
            None => (resp_array_of_nulls(members.len()), false, false),
            Some(entry) if entry.is_expired() => (resp_array_of_nulls(members.len()), true, false),
            Some(entry) => match entry.value.as_zset() {
                None => (resp_wrongtype(), false, false),
                Some(zset) => {
                    let mut out = Vec::new();
                    append_array_header(&mut out, members.len());
                    for m in members {
                        match zset.index.get(m.as_slice()) {
                            None => append_null(&mut out),
                            Some(&score) => append_bulk(&mut out, &format_score(score)),
                        }
                    }
                    (out.into(), false, db.is_ear_namespace(&ns))
                }
            },
        }
    };
    if expired {
        cleanup_expired_key(store, &ns, &key).await;
    } else if mark_ear {
        store.write_shard(&ns, &key).mark_ear(&ns, &key);
    }
    resp
}

pub(super) async fn cmd_zrem(args: &[Vec<u8>], store: &Store) -> std::borrow::Cow<'static, [u8]> {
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
        Some(entry) => match entry.value_mut().as_zset_mut() {
            None => return resp_wrongtype(),
            Some(data) => {
                let old_len: usize = data.sorted.iter().map(|e| 8 + e.member.len()).sum();
                let before = data.len();
                for m in members {
                    if let Some(score) = data.index.remove(m.as_slice()) {
                        let pos = data.sorted.partition_point(|e| {
                            e.score < score
                                || (e.score == score && e.member.as_slice() < m.as_slice())
                        });
                        if pos < data.sorted.len() && data.sorted[pos].member == m.as_slice() {
                            data.sorted.remove(pos);
                        }
                    }
                }
                let removed = before - data.len();
                let new_len = (!data.is_empty())
                    .then(|| data.sorted.iter().map(|e| 8 + e.member.len()).sum());
                (removed, old_len, new_len)
            }
        },
    };
    if removed > 0 {
        let m = db.record_entry_mutation(&ns, &key, Some(old_len), new_len);
        drop(db);
        m.emit();
    }
    resp_usize(removed)
}

pub(super) async fn cmd_zcard(args: &[Vec<u8>], store: &Store) -> std::borrow::Cow<'static, [u8]> {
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
            Some(entry) => match entry.value.as_zset() {
                None => (resp_wrongtype(), false),
                Some(data) => (resp_usize(data.len()), false),
            },
        }
    };
    if expired {
        cleanup_expired_key(store, &ns, &key).await;
    }
    resp
}

pub(super) async fn cmd_zcount(args: &[Vec<u8>], store: &Store) -> std::borrow::Cow<'static, [u8]> {
    if args.len() != 4 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    let (min_score, min_excl) = match parse_score_bound(&args[2]) {
        Some(b) => b,
        None => return resp_err_min_or_max_not_float(),
    };
    let (max_score, max_excl) = match parse_score_bound(&args[3]) {
        Some(b) => b,
        None => return resp_err_min_or_max_not_float(),
    };
    let (resp, expired) = {
        let db = store.read_shard(&ns, &key);
        match db
            .entries
            .get::<str>(ns.as_ref())
            .and_then(|m| m.get::<str>(key.as_ref()))
        {
            None => (resp_int(0), false),
            Some(entry) if entry.is_expired() => (resp_int(0), true),
            Some(entry) => match entry.value.as_zset() {
                None => (resp_wrongtype(), false),
                Some(data) => {
                    let count =
                        zset_score_slice(&data.sorted, min_score, min_excl, max_score, max_excl)
                            .len();
                    (resp_usize(count), false)
                }
            },
        }
    };
    if expired {
        cleanup_expired_key(store, &ns, &key).await;
    }
    resp
}

pub(super) async fn cmd_zincrby(
    args: &[Vec<u8>],
    store: &Store,
) -> std::borrow::Cow<'static, [u8]> {
    if args.len() != 4 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    let by: f64 = match std::str::from_utf8(&args[2])
        .ok()
        .and_then(|s| s.parse::<f64>().ok())
    {
        Some(n) if !n.is_nan() => n,
        Some(_) => return resp_err("resulting score is not a number (NaN)"),
        None => return resp_err("not a float or out of range"),
    };
    let member = args[3].clone();
    let mut db = store.write_shard(&ns, &key);
    db.purge_if_expired(&ns, &key);

    let (current_score, existing_len, is_new_member): (f64, Option<usize>, bool) = match db
        .entries
        .get::<str>(ns.as_ref())
        .and_then(|m| m.get::<str>(key.as_ref()))
    {
        None => (0.0, None, true),
        Some(entry) => match entry.value.as_zset() {
            None => return resp_wrongtype(),
            Some(data) => {
                let total_len: usize = data.sorted.iter().map(|e| 8 + e.member.len()).sum();
                match data.index.get(member.as_slice()).copied() {
                    Some(s) => (s, Some(total_len), false),
                    None => (0.0, Some(total_len), true),
                }
            }
        },
    };

    let new_score = current_score + by;
    if new_score.is_nan() {
        return resp_err("resulting score is not a number (NaN)");
    }
    let added_bytes = if is_new_member { 8 + member.len() } else { 0 };
    let new_total_len = existing_len.unwrap_or(0).saturating_add(added_bytes);
    if !check_oom(&mut db, &ns, &key, new_total_len) {
        return resp_err_oom();
    }
    let entry = db
        .entries
        .entry(ns.clone().into_owned())
        .or_default()
        .entry(key.clone().into_owned())
        .or_insert_with(|| Entry {
            value: ValueCell::new(Value::ZSet(ZSetData::default())),
            hits: AtomicU64::new(0),
            expiry: None,
        });
    match entry.value_mut().as_zset_mut() {
        Some(data) => {
            zset_insert_or_update(data, new_score, member);
        }
        None => return resp_wrongtype(),
    }
    let m = db.record_entry_mutation(&ns, &key, existing_len, Some(new_total_len));
    drop(db);
    m.emit();
    resp_bulk(&format_score(new_score))
}

pub(super) async fn cmd_zrangebylex(
    args: &[Vec<u8>],
    store: &Store,
) -> std::borrow::Cow<'static, [u8]> {
    if args.len() < 4 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    let min = match parse_lex_bound(&args[2]) {
        Some(b) => b,
        None => return resp_err_invalid_lex_range(),
    };
    let max = match parse_lex_bound(&args[3]) {
        Some(b) => b,
        None => return resp_err_invalid_lex_range(),
    };

    let mut limit_offset: usize = 0;
    let mut limit_count: Option<usize> = None;
    let mut i = 4;
    while i + 2 < args.len() {
        let opt = String::from_utf8_lossy(&args[i]).to_ascii_uppercase();
        if opt == "LIMIT" {
            limit_offset = std::str::from_utf8(&args[i + 1])
                .ok()
                .and_then(|s| s.parse().ok())
                .unwrap_or(0);
            limit_count = std::str::from_utf8(&args[i + 2])
                .ok()
                .and_then(|s| s.parse().ok());
            i += 3;
        } else {
            i += 1;
        }
    }

    let (resp, expired, mark, is_ear) = {
        let db = store.read_shard(&ns, &key);
        match db
            .entries
            .get::<str>(ns.as_ref())
            .and_then(|m| m.get::<str>(key.as_ref()))
        {
            Some(entry) if entry.is_expired() => (resp_array(&[]), true, false, false),
            None => (resp_array(&[]), false, false, false),
            Some(entry) => match entry.value.as_zset() {
                None => (resp_wrongtype(), false, false, false),
                Some(data) => {
                    let mut result: Vec<Vec<u8>> = Vec::new();
                    let mut seen = 0usize;
                    let take = limit_count.unwrap_or(usize::MAX);
                    for e in &data.sorted {
                        if !member_in_lex_range(&e.member, &min, &max) {
                            continue;
                        }
                        if seen < limit_offset {
                            seen += 1;
                            continue;
                        }
                        if result.len() >= take {
                            break;
                        }
                        result.push(e.member.clone());
                    }
                    (resp_array(&result), false, true, db.is_ear_namespace(&ns))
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

pub(super) async fn cmd_zlexcount(
    args: &[Vec<u8>],
    store: &Store,
) -> std::borrow::Cow<'static, [u8]> {
    if args.len() != 4 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    let min = match parse_lex_bound(&args[2]) {
        Some(b) => b,
        None => return resp_err_invalid_lex_range(),
    };
    let max = match parse_lex_bound(&args[3]) {
        Some(b) => b,
        None => return resp_err_invalid_lex_range(),
    };
    let (resp, expired) = {
        let db = store.read_shard(&ns, &key);
        match db
            .entries
            .get::<str>(ns.as_ref())
            .and_then(|m| m.get::<str>(key.as_ref()))
        {
            None => (resp_int(0), false),
            Some(entry) if entry.is_expired() => (resp_int(0), true),
            Some(entry) => match entry.value.as_zset() {
                None => (resp_wrongtype(), false),
                Some(data) => {
                    let count = data
                        .sorted
                        .iter()
                        .filter(|e| member_in_lex_range(&e.member, &min, &max))
                        .count();
                    (resp_usize(count), false)
                }
            },
        }
    };
    if expired {
        cleanup_expired_key(store, &ns, &key).await;
    }
    resp
}

pub(super) async fn cmd_zremrangebyrank(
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
    let stop_i: i64 = match std::str::from_utf8(&args[3])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(n) => n,
        None => return resp_err_not_integer(),
    };
    let mut db = store.write_shard(&ns, &key);
    db.purge_if_expired(&ns, &key);
    let (count, old_len, new_len) = match db
        .entries
        .get_mut::<str>(ns.as_ref())
        .and_then(|m| m.get_mut::<str>(key.as_ref()))
    {
        None => return resp_int(0),
        Some(entry) => match entry.value_mut().as_zset_mut() {
            None => return resp_wrongtype(),
            Some(data) => {
                let Some((start, stop)) = normalize_range(data.sorted.len(), start_i, stop_i)
                else {
                    return resp_int(0);
                };
                let old_len: usize = data.sorted.iter().map(|e| 8 + e.member.len()).sum();
                let drained: Vec<ZEntry> = data.sorted.drain(start..=stop).collect();
                let count = drained.len();
                for e in &drained {
                    data.index.remove(e.member.as_slice());
                }
                let new_len = (!data.is_empty())
                    .then(|| data.sorted.iter().map(|e| 8 + e.member.len()).sum());
                (count, old_len, new_len)
            }
        },
    };
    if count > 0 {
        let m = db.record_entry_mutation(&ns, &key, Some(old_len), new_len);
        drop(db);
        m.emit();
    }
    resp_usize(count)
}

pub(super) async fn cmd_zremrangebyscore(
    args: &[Vec<u8>],
    store: &Store,
) -> std::borrow::Cow<'static, [u8]> {
    if args.len() != 4 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    let (min_score, min_excl) = match parse_score_bound(&args[2]) {
        Some(b) => b,
        None => return resp_err_min_or_max_not_float(),
    };
    let (max_score, max_excl) = match parse_score_bound(&args[3]) {
        Some(b) => b,
        None => return resp_err_min_or_max_not_float(),
    };
    let mut db = store.write_shard(&ns, &key);
    db.purge_if_expired(&ns, &key);
    let (removed, old_len, new_len) = match db
        .entries
        .get_mut::<str>(ns.as_ref())
        .and_then(|m| m.get_mut::<str>(key.as_ref()))
    {
        None => return resp_int(0),
        Some(entry) => match entry.value_mut().as_zset_mut() {
            None => return resp_wrongtype(),
            Some(data) => {
                let old_len: usize = data.sorted.iter().map(|e| 8 + e.member.len()).sum();
                let before = data.len();
                let mut to_remove: Vec<Vec<u8>> = Vec::new();
                data.sorted.retain(|e| {
                    let above = if min_excl {
                        e.score > min_score
                    } else {
                        e.score >= min_score
                    };
                    let below = if max_excl {
                        e.score < max_score
                    } else {
                        e.score <= max_score
                    };
                    if above && below {
                        to_remove.push(e.member.clone());
                    }
                    !(above && below)
                });
                for m in to_remove {
                    data.index.remove(m.as_slice());
                }
                let removed = before - data.len();
                let new_len = (!data.is_empty())
                    .then(|| data.sorted.iter().map(|e| 8 + e.member.len()).sum());
                (removed, old_len, new_len)
            }
        },
    };
    if removed > 0 {
        let m = db.record_entry_mutation(&ns, &key, Some(old_len), new_len);
        drop(db);
        m.emit();
    }
    resp_usize(removed)
}

pub(super) async fn cmd_zremrangebylex(
    args: &[Vec<u8>],
    store: &Store,
) -> std::borrow::Cow<'static, [u8]> {
    if args.len() != 4 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    let min = match parse_lex_bound(&args[2]) {
        Some(b) => b,
        None => return resp_err_invalid_lex_range(),
    };
    let max = match parse_lex_bound(&args[3]) {
        Some(b) => b,
        None => return resp_err_invalid_lex_range(),
    };
    let mut db = store.write_shard(&ns, &key);
    db.purge_if_expired(&ns, &key);
    let (removed, old_len, new_len) = match db
        .entries
        .get_mut::<str>(ns.as_ref())
        .and_then(|m| m.get_mut::<str>(key.as_ref()))
    {
        None => return resp_int(0),
        Some(entry) => match entry.value_mut().as_zset_mut() {
            None => return resp_wrongtype(),
            Some(data) => {
                let old_len: usize = data.sorted.iter().map(|e| 8 + e.member.len()).sum();
                let before = data.len();
                let mut to_remove: Vec<Vec<u8>> = Vec::new();
                data.sorted.retain(|e| {
                    if member_in_lex_range(&e.member, &min, &max) {
                        to_remove.push(e.member.clone());
                        false
                    } else {
                        true
                    }
                });
                for m in to_remove {
                    data.index.remove(m.as_slice());
                }
                let removed = before - data.len();
                let new_len = (!data.is_empty())
                    .then(|| data.sorted.iter().map(|e| 8 + e.member.len()).sum());
                (removed, old_len, new_len)
            }
        },
    };
    if removed > 0 {
        let m = db.record_entry_mutation(&ns, &key, Some(old_len), new_len);
        drop(db);
        m.emit();
    }
    resp_usize(removed)
}

pub(super) async fn cmd_zpopmin(
    args: &[Vec<u8>],
    store: &Store,
) -> std::borrow::Cow<'static, [u8]> {
    if args.len() < 2 || args.len() > 3 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    let count: usize = if args.len() == 3 {
        match std::str::from_utf8(&args[2])
            .ok()
            .and_then(|s| s.parse().ok())
        {
            Some(n) => n,
            None => return resp_err_not_integer(),
        }
    } else {
        1
    };

    let mut db = store.write_shard(&ns, &key);
    db.purge_if_expired(&ns, &key);
    let (resp, old_len, new_len, modified) = match db
        .entries
        .get_mut::<str>(ns.as_ref())
        .and_then(|m| m.get_mut::<str>(key.as_ref()))
    {
        None => (resp_array(&[]), 0, None, false),
        Some(entry) => match entry.value_mut().as_zset_mut() {
            None => return resp_wrongtype(),
            Some(data) => {
                let old_len: usize = data.sorted.iter().map(|e| 8 + e.member.len()).sum();
                let take = count.min(data.sorted.len());
                let mut result: Vec<Vec<u8>> = Vec::with_capacity(take * 2);
                for e in data.sorted.drain(..take) {
                    data.index.remove(e.member.as_slice());
                    result.push(e.member);
                    result.push(format_score(e.score));
                }
                let was_popped = !result.is_empty();
                let new_len = (!data.is_empty())
                    .then(|| data.sorted.iter().map(|e| 8 + e.member.len()).sum());
                (resp_array(&result), old_len, new_len, was_popped)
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

pub(super) async fn cmd_zpopmax(
    args: &[Vec<u8>],
    store: &Store,
) -> std::borrow::Cow<'static, [u8]> {
    if args.len() < 2 || args.len() > 3 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    let count: usize = if args.len() == 3 {
        match std::str::from_utf8(&args[2])
            .ok()
            .and_then(|s| s.parse().ok())
        {
            Some(n) => n,
            None => return resp_err_not_integer(),
        }
    } else {
        1
    };

    let mut db = store.write_shard(&ns, &key);
    db.purge_if_expired(&ns, &key);
    let (resp, old_len, new_len, modified) = match db
        .entries
        .get_mut::<str>(ns.as_ref())
        .and_then(|m| m.get_mut::<str>(key.as_ref()))
    {
        None => (resp_array(&[]), 0, None, false),
        Some(entry) => match entry.value_mut().as_zset_mut() {
            None => return resp_wrongtype(),
            Some(data) => {
                let old_len: usize = data.sorted.iter().map(|e| 8 + e.member.len()).sum();
                let mut result: Vec<Vec<u8>> = Vec::new();
                for _ in 0..count {
                    let Some(e) = data.sorted.pop() else {
                        break;
                    };
                    data.index.remove(e.member.as_slice());
                    result.push(e.member);
                    result.push(format_score(e.score));
                }
                let was_popped = !result.is_empty();
                let new_len = (!data.is_empty())
                    .then(|| data.sorted.iter().map(|e| 8 + e.member.len()).sum());
                (resp_array(&result), old_len, new_len, was_popped)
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

pub(super) async fn cmd_zrandmember(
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
    let withscores =
        args.len() >= 4 && String::from_utf8_lossy(&args[3]).to_ascii_uppercase() == "WITHSCORES";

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
            Some(entry) => match entry.value.as_zset() {
                None => (resp_wrongtype(), false, false, false),
                Some(data) => {
                    if data.is_empty() {
                        let resp = if count_opt.is_some() {
                            resp_array(&[])
                        } else {
                            resp_null()
                        };
                        (resp, false, false, false)
                    } else {
                        let is_ear = db.is_ear_namespace(&ns);
                        match count_opt {
                            None => (resp_bulk(&data.sorted[0].member), false, true, is_ear),
                            Some(count) => {
                                let abs_count = count.unsigned_abs() as usize;
                                let allow_repeat = count < 0;
                                if allow_repeat && abs_count > MAX_RANDMEMBER_COUNT {
                                    (resp_err("count out of range"), false, false, false)
                                } else {
                                    let mut result: Vec<Vec<u8>> = Vec::new();
                                    if allow_repeat {
                                        for i in 0..abs_count {
                                            let idx = i % data.sorted.len();
                                            result.push(data.sorted[idx].member.clone());
                                            if withscores {
                                                result.push(format_score(data.sorted[idx].score));
                                            }
                                        }
                                    } else {
                                        let take = abs_count.min(data.sorted.len());
                                        for item in data.sorted.iter().take(take) {
                                            result.push(item.member.clone());
                                            if withscores {
                                                result.push(format_score(item.score));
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
// GENERIC KEY COMMANDS
// ═══════════════════════════════════════════════════════════════════════════════
