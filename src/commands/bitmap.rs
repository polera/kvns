use std::borrow::Cow;
use std::sync::atomic::Ordering;

use super::{MAX_STRING_SIZE, check_oom, check_oom_net, cleanup_expired_key, parse_ns_key};
use crate::resp::{
    resp_err, resp_err_not_integer, resp_err_oom, resp_err_syntax, resp_int, resp_usize,
    resp_wrongtype, wrong_args,
};
use crate::store::{Entry, Store};

const MAX_BIT_OFFSET: u64 = (MAX_STRING_SIZE as u64) * 8 - 1;

fn parse_bit_offset(raw: &[u8]) -> Option<u64> {
    let val: u64 = std::str::from_utf8(raw).ok()?.parse().ok()?;
    (val <= MAX_BIT_OFFSET).then_some(val)
}

pub(super) async fn cmd_setbit(args: &[Vec<u8>], store: &Store) -> Cow<'static, [u8]> {
    if args.len() != 4 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    let Some(offset) = parse_bit_offset(&args[2]) else {
        return resp_err("bit offset is not an integer or out of range");
    };
    let bit: u8 = match std::str::from_utf8(&args[3])
        .ok()
        .and_then(|s| s.parse::<u8>().ok())
    {
        Some(v @ 0..=1) => v,
        _ => return resp_err("bit is not an integer or out of range"),
    };

    let byte_idx = (offset / 8) as usize;
    let bit_mask = 1u8 << (7 - (offset % 8));
    let min_len = byte_idx + 1;

    let mut db = store.write_shard(&ns, &key);
    db.purge_if_expired(&ns, &key);

    let old_len = match db
        .entries
        .get::<str>(ns.as_ref())
        .and_then(|m| m.get::<str>(key.as_ref()))
    {
        None => None,
        Some(e) => match e.value.as_string() {
            Some(s) => Some(s.len()),
            None => return resp_wrongtype(),
        },
    };

    let new_len = old_len.unwrap_or(0).max(min_len);
    if !check_oom(&mut db, &ns, &key, new_len) {
        return resp_err_oom();
    }

    if old_len.is_none() {
        let mut buf = vec![0u8; min_len];
        if bit == 1 {
            buf[byte_idx] |= bit_mask;
        }
        let m = db.put_deferred(&ns, &key, Entry::new(buf, None));
        drop(db);
        m.emit();
        return resp_int(0);
    }

    let prev = {
        let entry = db
            .entries
            .get_mut::<str>(ns.as_ref())
            .and_then(|m| m.get_mut::<str>(key.as_ref()))
            .expect("entry checked above");
        let buf = entry.value_mut().as_string_mut().expect("string checked");
        if buf.len() < min_len {
            buf.resize(min_len, 0);
        }
        let old_bit = i64::from((buf[byte_idx] & bit_mask) != 0);
        if bit == 1 {
            buf[byte_idx] |= bit_mask;
        } else {
            buf[byte_idx] &= !bit_mask;
        }
        old_bit
    };

    let m = db.record_entry_mutation(&ns, &key, old_len, Some(new_len));
    drop(db);
    m.emit();
    resp_int(prev)
}

pub(super) async fn cmd_getbit(args: &[Vec<u8>], store: &Store) -> Cow<'static, [u8]> {
    if args.len() != 3 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    let Some(offset) = parse_bit_offset(&args[2]) else {
        return resp_err("bit offset is not an integer or out of range");
    };

    let byte_idx = (offset / 8) as usize;
    let bit_mask = 1u8 << (7 - (offset % 8));

    let (resp, expired, is_ear) = {
        let db = store.read_shard(&ns, &key);
        match db
            .entries
            .get::<str>(ns.as_ref())
            .and_then(|m| m.get::<str>(key.as_ref()))
        {
            None => (resp_int(0), false, false),
            Some(e) if e.is_expired() => (resp_int(0), true, false),
            Some(e) => match e.value.as_string() {
                None => (resp_wrongtype(), false, false),
                Some(buf) => {
                    if db.tracks_hits(&ns) {
                        e.hits.fetch_add(1, Ordering::Relaxed);
                    }
                    let bit = buf
                        .get(byte_idx)
                        .map(|b| i64::from((b & bit_mask) != 0))
                        .unwrap_or(0);
                    (resp_int(bit), false, db.is_ear_namespace(&ns))
                }
            },
        }
    };

    if expired {
        cleanup_expired_key(store, &ns, &key).await;
    } else if is_ear {
        store.write_shard(&ns, &key).mark_ear(&ns, &key);
    }
    resp
}

pub(super) async fn cmd_bitcount(args: &[Vec<u8>], store: &Store) -> Cow<'static, [u8]> {
    if !matches!(args.len(), 2 | 4 | 5) {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);

    let range = if args.len() >= 4 {
        let start: i64 = match std::str::from_utf8(&args[2])
            .ok()
            .and_then(|s| s.parse().ok())
        {
            Some(n) => n,
            None => return resp_err_not_integer(),
        };
        let end: i64 = match std::str::from_utf8(&args[3])
            .ok()
            .and_then(|s| s.parse().ok())
        {
            Some(n) => n,
            None => return resp_err_not_integer(),
        };
        let bit_mode = if args.len() == 5 {
            if args[4].eq_ignore_ascii_case(b"BIT") {
                true
            } else if args[4].eq_ignore_ascii_case(b"BYTE") {
                false
            } else {
                return resp_err_syntax();
            }
        } else {
            false
        };
        Some((start, end, bit_mode))
    } else {
        None
    };

    let (resp, expired, is_ear) = {
        let db = store.read_shard(&ns, &key);
        match db
            .entries
            .get::<str>(ns.as_ref())
            .and_then(|m| m.get::<str>(key.as_ref()))
        {
            None => (resp_int(0), false, false),
            Some(e) if e.is_expired() => (resp_int(0), true, false),
            Some(e) => match e.value.as_string() {
                None => (resp_wrongtype(), false, false),
                Some(buf) => {
                    if db.tracks_hits(&ns) {
                        e.hits.fetch_add(1, Ordering::Relaxed);
                    }
                    let count = count_bits(buf, range);
                    (resp_usize(count), false, db.is_ear_namespace(&ns))
                }
            },
        }
    };

    if expired {
        cleanup_expired_key(store, &ns, &key).await;
    } else if is_ear {
        store.write_shard(&ns, &key).mark_ear(&ns, &key);
    }
    resp
}

fn count_bits(buf: &[u8], range: Option<(i64, i64, bool)>) -> usize {
    if buf.is_empty() {
        return 0;
    }
    let Some((start, end, bit_mode)) = range else {
        return buf.iter().map(|b| b.count_ones() as usize).sum();
    };
    if !bit_mode {
        let len = buf.len() as i64;
        let s = if start < 0 {
            (len + start).max(0)
        } else {
            start
        };
        let e = if end < 0 { len + end } else { end.min(len - 1) };
        if e < 0 || s > e || s >= len {
            return 0;
        }
        return buf[s as usize..=e as usize]
            .iter()
            .map(|b| b.count_ones() as usize)
            .sum();
    }

    let total_bits = (buf.len() as i64) * 8;
    let s = if start < 0 {
        (total_bits + start).max(0)
    } else {
        start
    };
    let e = if end < 0 {
        total_bits + end
    } else {
        end.min(total_bits - 1)
    };
    if e < 0 || s > e || s >= total_bits {
        return 0;
    }
    let mut count = 0usize;
    for bit_pos in s as usize..=e as usize {
        let byte = buf[bit_pos / 8];
        let mask = 1u8 << (7 - (bit_pos % 8));
        if (byte & mask) != 0 {
            count += 1;
        }
    }
    count
}

pub(super) async fn cmd_bitop(args: &[Vec<u8>], store: &Store) -> Cow<'static, [u8]> {
    if args.len() < 4 {
        return wrong_args(&args[0]);
    }
    enum Op {
        And,
        Or,
        Xor,
        Not,
    }
    let op = if args[1].eq_ignore_ascii_case(b"AND") {
        Op::And
    } else if args[1].eq_ignore_ascii_case(b"OR") {
        Op::Or
    } else if args[1].eq_ignore_ascii_case(b"XOR") {
        Op::Xor
    } else if args[1].eq_ignore_ascii_case(b"NOT") {
        if args.len() != 4 {
            return resp_err("BITOP NOT must be called with a single source key.");
        }
        Op::Not
    } else {
        return resp_err_syntax();
    };

    let (dst_ns, dst_key) = parse_ns_key(&args[2]);
    let mut guards = store.write_all();

    let mut sources: Vec<Vec<u8>> = Vec::with_capacity(args.len() - 3);
    let mut max_len = 0usize;
    for raw in &args[3..] {
        let (ns, key) = parse_ns_key(raw);
        let db = &mut guards[store.shard_index(&ns, &key)];
        db.purge_if_expired(&ns, &key);
        match db
            .entries
            .get::<str>(ns.as_ref())
            .and_then(|m| m.get::<str>(key.as_ref()))
        {
            None => sources.push(Vec::new()),
            Some(e) => match e.value.as_string() {
                Some(s) => {
                    max_len = max_len.max(s.len());
                    sources.push(s.to_vec());
                }
                None => return resp_wrongtype(),
            },
        }
    }

    let mut result = vec![0u8; max_len];
    match op {
        Op::Not => {
            for (dst, &src) in result.iter_mut().zip(&sources[0]) {
                *dst = !src;
            }
        }
        Op::And => {
            if let Some(first) = sources.first() {
                result[..first.len()].copy_from_slice(first);
                for src in &sources[1..] {
                    for (i, dst) in result.iter_mut().enumerate() {
                        *dst &= src.get(i).copied().unwrap_or(0);
                    }
                }
            }
        }
        Op::Or => {
            for src in &sources {
                for (dst, &b) in result.iter_mut().zip(src) {
                    *dst |= b;
                }
            }
        }
        Op::Xor => {
            for src in &sources {
                for (dst, &b) in result.iter_mut().zip(src) {
                    *dst ^= b;
                }
            }
        }
    }

    let dst_db = &mut guards[store.shard_index(&dst_ns, &dst_key)];
    dst_db.purge_if_expired(&dst_ns, &dst_key);
    if result.is_empty() {
        let (_, m) = dst_db.delete_any_deferred(&dst_ns, &dst_key);
        drop(guards);
        m.emit();
        return resp_int(0);
    }

    let net = dst_db.net_delta(&dst_ns, &dst_key, result.len());
    if !check_oom_net(dst_db, &dst_ns, net) {
        return resp_err_oom();
    }
    let m = dst_db.put_deferred(&dst_ns, &dst_key, Entry::new(result, None));
    drop(guards);
    m.emit();
    resp_usize(max_len)
}
