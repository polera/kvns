use std::borrow::Cow;
use std::hash::{BuildHasher, Hasher};

use ahash::RandomState;

use super::{check_oom, check_oom_net, parse_ns_key};
use crate::resp::{resp_err, resp_err_oom, resp_int, resp_ok, resp_usize, wrong_args};
use crate::store::{Entry, Store};

const HLL_MAGIC: &[u8; 4] = b"HYLL";
const HLL_P: u32 = 14;
const HLL_REGISTERS: usize = 1 << HLL_P;
const HLL_BYTES: usize = HLL_MAGIC.len() + HLL_REGISTERS;

fn hll_hash(element: &[u8]) -> u64 {
    let state = RandomState::with_seeds(
        0x517cc1b727220a95,
        0x9e3779b97f4a7c15,
        0xbf58476d1ce4e5b9,
        0x94d049bb133111eb,
    );
    let mut h = state.build_hasher();
    h.write(element);
    h.finish()
}

fn is_valid_hll(bytes: &[u8]) -> bool {
    bytes.len() == HLL_BYTES && bytes.starts_with(HLL_MAGIC)
}

fn empty_hll() -> Vec<u8> {
    let mut buf = vec![0u8; HLL_BYTES];
    buf[..HLL_MAGIC.len()].copy_from_slice(HLL_MAGIC);
    buf
}

fn hll_add_element(buf: &mut [u8], element: &[u8]) -> bool {
    let hash = hll_hash(element);
    let idx = (hash & ((HLL_REGISTERS as u64) - 1)) as usize;
    let remaining = hash >> HLL_P;
    let rho = if remaining == 0 {
        (64 - HLL_P + 1) as u8
    } else {
        (remaining.trailing_zeros() + 1) as u8
    };
    let slot = &mut buf[HLL_MAGIC.len() + idx];
    if rho > *slot {
        *slot = rho;
        true
    } else {
        false
    }
}

fn hll_estimate(registers: &[u8]) -> usize {
    let m = HLL_REGISTERS as f64;
    let alpha = 0.7213 / (1.0 + 1.079 / m);
    let mut sum = 0.0f64;
    let mut zeros = 0usize;
    for &r in registers {
        sum += 2.0f64.powi(-(r as i32));
        if r == 0 {
            zeros += 1;
        }
    }
    let raw = alpha * m * m / sum;
    let est = if raw <= 2.5 * m && zeros > 0 {
        m * (m / zeros as f64).ln()
    } else {
        raw
    };
    est.round() as usize
}

pub(super) async fn cmd_pfadd(args: &[Vec<u8>], store: &Store) -> Cow<'static, [u8]> {
    if args.len() < 2 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    let mut db = store.write_shard(&ns, &key);
    db.purge_if_expired(&ns, &key);

    let existed = match db
        .entries
        .get::<str>(ns.as_ref())
        .and_then(|m| m.get::<str>(key.as_ref()))
    {
        None => false,
        Some(e) => match e.value.as_string() {
            Some(b) if is_valid_hll(b) => true,
            _ => return resp_err("WRONGTYPE Key is not a valid HyperLogLog string value."),
        },
    };

    if !existed {
        if !check_oom(&mut db, &ns, &key, HLL_BYTES) {
            return resp_err_oom();
        }
        let mut buf = empty_hll();
        for elem in &args[2..] {
            hll_add_element(&mut buf, elem);
        }
        let m = db.put_deferred(&ns, &key, Entry::new(buf, None));
        drop(db);
        m.emit();
        return resp_int(1);
    }

    let mut changed = false;
    {
        let entry = db
            .entries
            .get_mut::<str>(ns.as_ref())
            .and_then(|m| m.get_mut::<str>(key.as_ref()))
            .expect("entry checked");
        let buf = entry.value_mut().as_string_mut().expect("string checked");
        for elem in &args[2..] {
            if hll_add_element(buf, elem) {
                changed = true;
            }
        }
    }

    if changed {
        let m = db.record_entry_mutation(&ns, &key, Some(HLL_BYTES), Some(HLL_BYTES));
        drop(db);
        m.emit();
        resp_int(1)
    } else {
        resp_int(0)
    }
}

pub(super) async fn cmd_pfcount(args: &[Vec<u8>], store: &Store) -> Cow<'static, [u8]> {
    if args.len() < 2 {
        return wrong_args(&args[0]);
    }
    if args.len() == 2 {
        let (ns, key) = parse_ns_key(&args[1]);
        let db = store.read_shard(&ns, &key);
        return match db
            .entries
            .get::<str>(ns.as_ref())
            .and_then(|m| m.get::<str>(key.as_ref()))
        {
            None => resp_int(0),
            Some(e) if e.is_expired() => resp_int(0),
            Some(e) => match e.value.as_string() {
                Some(b) if is_valid_hll(b) => resp_usize(hll_estimate(&b[HLL_MAGIC.len()..])),
                _ => resp_err("WRONGTYPE Key is not a valid HyperLogLog string value."),
            },
        };
    }

    let guards = store.read_all();
    let mut merged = [0u8; HLL_REGISTERS];
    for raw in &args[1..] {
        let (ns, key) = parse_ns_key(raw);
        let db = &guards[store.shard_index(&ns, &key)];
        match db
            .entries
            .get::<str>(ns.as_ref())
            .and_then(|m| m.get::<str>(key.as_ref()))
        {
            None => {}
            Some(e) if e.is_expired() => {}
            Some(e) => match e.value.as_string() {
                Some(b) if is_valid_hll(b) => {
                    for (dst, &src) in merged.iter_mut().zip(&b[HLL_MAGIC.len()..]) {
                        if src > *dst {
                            *dst = src;
                        }
                    }
                }
                _ => return resp_err("WRONGTYPE Key is not a valid HyperLogLog string value."),
            },
        }
    }
    resp_usize(hll_estimate(&merged))
}

pub(super) async fn cmd_pfmerge(args: &[Vec<u8>], store: &Store) -> Cow<'static, [u8]> {
    if args.len() < 2 {
        return wrong_args(&args[0]);
    }
    let (dst_ns, dst_key) = parse_ns_key(&args[1]);
    let mut guards = store.write_all();
    let mut merged = empty_hll();

    for raw in &args[1..] {
        let (ns, key) = parse_ns_key(raw);
        let db = &mut guards[store.shard_index(&ns, &key)];
        db.purge_if_expired(&ns, &key);
        match db
            .entries
            .get::<str>(ns.as_ref())
            .and_then(|m| m.get::<str>(key.as_ref()))
        {
            None => {}
            Some(e) => match e.value.as_string() {
                Some(b) if is_valid_hll(b) => {
                    for (dst, &src) in merged[HLL_MAGIC.len()..]
                        .iter_mut()
                        .zip(&b[HLL_MAGIC.len()..])
                    {
                        if src > *dst {
                            *dst = src;
                        }
                    }
                }
                _ => return resp_err("WRONGTYPE Key is not a valid HyperLogLog string value."),
            },
        }
    }

    let dst_db = &mut guards[store.shard_index(&dst_ns, &dst_key)];
    let net = dst_db.net_delta(&dst_ns, &dst_key, HLL_BYTES);
    if !check_oom_net(dst_db, &dst_ns, net) {
        return resp_err_oom();
    }
    let m = dst_db.put_deferred(&dst_ns, &dst_key, Entry::new(merged, None));
    drop(guards);
    m.emit();
    resp_ok()
}
