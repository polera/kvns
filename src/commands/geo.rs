use std::borrow::Cow;
use std::sync::atomic::AtomicU64;

use super::{check_oom_net, parse_ns_key};
use crate::resp::{
    append_array_header, append_bulk, append_null, resp_bulk, resp_err, resp_err_not_float,
    resp_err_oom, resp_err_syntax, resp_int, resp_null, resp_usize, resp_wrongtype, wrong_args,
};
use crate::store::{Entry, Store, Value, ValueCell, ZEntry, ZSetData};

const GEO_LON_MIN: f64 = -180.0;
const GEO_LON_MAX: f64 = 180.0;
const GEO_LAT_MIN: f64 = -85.05112878;
const GEO_LAT_MAX: f64 = 85.05112878;
const EARTH_RADIUS_M: f64 = 6372797.560856;
const GEO_STEP: u32 = 26;

fn interleave(lat_bits: u32, lon_bits: u32) -> u64 {
    fn spread(x: u32) -> u64 {
        let mut v = u64::from(x);
        v = (v | (v << 16)) & 0x0000_ffff_0000_ffff;
        v = (v | (v << 8)) & 0x00ff_00ff_00ff_00ff;
        v = (v | (v << 4)) & 0x0f0f_0f0f_0f0f_0f0f;
        v = (v | (v << 2)) & 0x3333_3333_3333_3333;
        v = (v | (v << 1)) & 0x5555_5555_5555_5555;
        v
    }
    spread(lat_bits) | (spread(lon_bits) << 1)
}

fn deinterleave(hash: u64) -> (u32, u32) {
    fn compact(mut v: u64) -> u32 {
        v &= 0x5555_5555_5555_5555;
        v = (v | (v >> 1)) & 0x3333_3333_3333_3333;
        v = (v | (v >> 2)) & 0x0f0f_0f0f_0f0f_0f0f;
        v = (v | (v >> 4)) & 0x00ff_00ff_00ff_00ff;
        v = (v | (v >> 8)) & 0x0000_ffff_0000_ffff;
        v = (v | (v >> 16)) & 0x0000_0000_ffff_ffff;
        v as u32
    }
    (compact(hash), compact(hash >> 1))
}

fn encode_geohash(lon: f64, lat: f64) -> u64 {
    let scale = (1u64 << GEO_STEP) as f64;
    let lon_norm = ((lon - GEO_LON_MIN) / (GEO_LON_MAX - GEO_LON_MIN)).clamp(0.0, 1.0);
    let lat_norm = ((lat - GEO_LAT_MIN) / (GEO_LAT_MAX - GEO_LAT_MIN)).clamp(0.0, 1.0);
    let lon_bits = (lon_norm * scale).min(scale - 1.0) as u32;
    let lat_bits = (lat_norm * scale).min(scale - 1.0) as u32;
    interleave(lat_bits, lon_bits)
}

fn decode_geohash(score: f64) -> (f64, f64) {
    let hash = score as u64;
    let (lat_bits, lon_bits) = deinterleave(hash);
    let scale = (1u64 << GEO_STEP) as f64;
    let lon_min = GEO_LON_MIN + (f64::from(lon_bits) / scale) * (GEO_LON_MAX - GEO_LON_MIN);
    let lon_max = GEO_LON_MIN + (f64::from(lon_bits + 1) / scale) * (GEO_LON_MAX - GEO_LON_MIN);
    let lat_min = GEO_LAT_MIN + (f64::from(lat_bits) / scale) * (GEO_LAT_MAX - GEO_LAT_MIN);
    let lat_max = GEO_LAT_MIN + (f64::from(lat_bits + 1) / scale) * (GEO_LAT_MAX - GEO_LAT_MIN);
    ((lon_min + lon_max) * 0.5, (lat_min + lat_max) * 0.5)
}

fn haversine_m(lon1: f64, lat1: f64, lon2: f64, lat2: f64) -> f64 {
    let lat1_r = lat1.to_radians();
    let lat2_r = lat2.to_radians();
    let dlat = (lat2 - lat1).to_radians();
    let dlon = (lon2 - lon1).to_radians();
    let a = (dlat * 0.5).sin().powi(2) + lat1_r.cos() * lat2_r.cos() * (dlon * 0.5).sin().powi(2);
    2.0 * EARTH_RADIUS_M * a.sqrt().min(1.0).asin()
}

fn parse_unit_meters(raw: &[u8]) -> Option<f64> {
    if raw.eq_ignore_ascii_case(b"M") {
        Some(1.0)
    } else if raw.eq_ignore_ascii_case(b"KM") {
        Some(1000.0)
    } else if raw.eq_ignore_ascii_case(b"MI") {
        Some(1609.34)
    } else if raw.eq_ignore_ascii_case(b"FT") {
        Some(0.3048)
    } else {
        None
    }
}

fn parse_lon_lat(lon_raw: &[u8], lat_raw: &[u8]) -> Result<(f64, f64), Cow<'static, [u8]>> {
    let lon: f64 = std::str::from_utf8(lon_raw)
        .ok()
        .and_then(|s| s.parse().ok())
        .filter(|v: &f64| v.is_finite())
        .ok_or_else(resp_err_not_float)?;
    let lat: f64 = std::str::from_utf8(lat_raw)
        .ok()
        .and_then(|s| s.parse().ok())
        .filter(|v: &f64| v.is_finite())
        .ok_or_else(resp_err_not_float)?;
    if !(GEO_LON_MIN..=GEO_LON_MAX).contains(&lon) || !(GEO_LAT_MIN..=GEO_LAT_MAX).contains(&lat) {
        return Err(resp_err(&format!(
            "invalid longitude,latitude pair {lon:.6},{lat:.6}"
        )));
    }
    Ok((lon, lat))
}

fn zset_upsert(zset: &mut ZSetData, member: Vec<u8>, score: f64) -> (bool, bool) {
    if let Some(&old_score) = zset.index.get(&member) {
        if old_score.to_bits() == score.to_bits() {
            return (false, false);
        }
        if let Ok(pos) = zset.sorted.binary_search_by(|e| {
            e.score
                .total_cmp(&old_score)
                .then_with(|| e.member.cmp(&member))
        }) {
            zset.sorted.remove(pos);
        }
        zset.index.insert(member.clone(), score);
        let ins_pos = zset
            .sorted
            .binary_search_by(|e| {
                e.score
                    .total_cmp(&score)
                    .then_with(|| e.member.cmp(&member))
            })
            .unwrap_or_else(|p| p);
        zset.sorted.insert(ins_pos, ZEntry { score, member });
        (false, true)
    } else {
        zset.index.insert(member.clone(), score);
        let ins_pos = zset
            .sorted
            .binary_search_by(|e| {
                e.score
                    .total_cmp(&score)
                    .then_with(|| e.member.cmp(&member))
            })
            .unwrap_or_else(|p| p);
        zset.sorted.insert(ins_pos, ZEntry { score, member });
        (true, true)
    }
}

pub(super) async fn cmd_geoadd(args: &[Vec<u8>], store: &Store) -> Cow<'static, [u8]> {
    if args.len() < 5 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    let mut i = 2;
    let mut nx = false;
    let mut xx = false;
    let mut ch = false;

    while i < args.len() {
        if args[i].eq_ignore_ascii_case(b"NX") {
            nx = true;
            i += 1;
        } else if args[i].eq_ignore_ascii_case(b"XX") {
            xx = true;
            i += 1;
        } else if args[i].eq_ignore_ascii_case(b"CH") {
            ch = true;
            i += 1;
        } else {
            break;
        }
    }
    if nx && xx {
        return resp_err("XX and NX options at the same time are not compatible");
    }
    let rem = &args[i..];
    if rem.is_empty() || !rem.len().is_multiple_of(3) {
        return resp_err_syntax();
    }

    let mut items = Vec::with_capacity(rem.len() / 3);
    for chunk in rem.as_chunks::<3>().0 {
        let (lon, lat) = match parse_lon_lat(&chunk[0], &chunk[1]) {
            Ok(pair) => pair,
            Err(e) => return e,
        };
        let score = encode_geohash(lon, lat) as f64;
        items.push((score, chunk[2].clone()));
    }

    let mut db = store.write_shard(&ns, &key);
    db.purge_if_expired(&ns, &key);

    let old_val_len = match db
        .entries
        .get::<str>(ns.as_ref())
        .and_then(|m| m.get::<str>(key.as_ref()))
    {
        None => None,
        Some(e) => match e.value.as_zset() {
            Some(_) => Some(e.value.byte_len()),
            None => return resp_wrongtype(),
        },
    };

    let estimated_delta: usize = items.iter().map(|(_, m)| 8 + m.len()).sum();
    let net = if old_val_len.is_none() {
        ns.len() + key.len() + estimated_delta
    } else {
        estimated_delta
    };
    if !check_oom_net(&mut db, &ns, net) {
        return resp_err_oom();
    }

    if old_val_len.is_none() {
        if xx {
            return resp_int(0);
        }
        let mut zset = ZSetData::default();
        let mut count = 0usize;
        for (score, member) in items {
            let (added, changed) = zset_upsert(&mut zset, member, score);
            if added || (ch && changed) {
                count += 1;
            }
        }
        let entry = Entry {
            value: ValueCell::new(Value::ZSet(zset)),
            hits: AtomicU64::new(0),
            expiry: None,
        };
        let m = db.put_deferred(&ns, &key, entry);
        drop(db);
        m.emit();
        return resp_usize(count);
    }

    let (count, new_len) = {
        let entry = db
            .entries
            .get_mut::<str>(ns.as_ref())
            .and_then(|m| m.get_mut::<str>(key.as_ref()))
            .expect("entry checked");
        let zset = entry.value_mut().as_zset_mut().expect("zset checked");
        let mut count = 0usize;
        for (score, member) in items {
            let exists = zset.index.contains_key(&member);
            if (nx && exists) || (xx && !exists) {
                continue;
            }
            let (added, changed) = zset_upsert(zset, member, score);
            if added || (ch && changed) {
                count += 1;
            }
        }
        (count, entry.value.byte_len())
    };

    let m = db.record_entry_mutation(&ns, &key, old_val_len, Some(new_len));
    drop(db);
    m.emit();
    resp_usize(count)
}

pub(super) async fn cmd_geopos(args: &[Vec<u8>], store: &Store) -> Cow<'static, [u8]> {
    if args.len() < 2 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);
    let db = store.read_shard(&ns, &key);
    let zset = match db
        .entries
        .get::<str>(ns.as_ref())
        .and_then(|m| m.get::<str>(key.as_ref()))
    {
        None => None,
        Some(e) if e.is_expired() => None,
        Some(e) => match e.value.as_zset() {
            Some(z) => Some(z),
            None => return resp_wrongtype(),
        },
    };

    let mut out = Vec::new();
    append_array_header(&mut out, args.len() - 2);
    for member in &args[2..] {
        match zset.and_then(|z| z.index.get(member)) {
            Some(&score) => {
                let (lon, lat) = decode_geohash(score);
                append_array_header(&mut out, 2);
                append_bulk(&mut out, format!("{lon:.6}").as_bytes());
                append_bulk(&mut out, format!("{lat:.6}").as_bytes());
            }
            None => append_null(&mut out),
        }
    }
    Cow::Owned(out)
}

pub(super) async fn cmd_geodist(args: &[Vec<u8>], store: &Store) -> Cow<'static, [u8]> {
    if args.len() != 4 && args.len() != 5 {
        return wrong_args(&args[0]);
    }
    let unit_m = if args.len() == 5 {
        match parse_unit_meters(&args[4]) {
            Some(u) => u,
            None => return resp_err("unsupported unit provided. please use M, KM, FT, MI"),
        }
    } else {
        1.0
    };
    let (ns, key) = parse_ns_key(&args[1]);
    let db = store.read_shard(&ns, &key);
    let zset = match db
        .entries
        .get::<str>(ns.as_ref())
        .and_then(|m| m.get::<str>(key.as_ref()))
    {
        None => return resp_null(),
        Some(e) if e.is_expired() => return resp_null(),
        Some(e) => match e.value.as_zset() {
            Some(z) => z,
            None => return resp_wrongtype(),
        },
    };

    let (Some(&s1), Some(&s2)) = (zset.index.get(&args[2]), zset.index.get(&args[3])) else {
        return resp_null();
    };
    let (lon1, lat1) = decode_geohash(s1);
    let (lon2, lat2) = decode_geohash(s2);
    let dist = haversine_m(lon1, lat1, lon2, lat2) / unit_m;
    resp_bulk(format!("{dist:.4}").as_bytes())
}

pub(super) async fn cmd_geosearch(args: &[Vec<u8>], store: &Store) -> Cow<'static, [u8]> {
    if args.len() < 6 {
        return wrong_args(&args[0]);
    }
    let (ns, key) = parse_ns_key(&args[1]);

    enum Origin<'a> {
        Member(&'a [u8]),
        LonLat(f64, f64),
    }
    enum Shape {
        Radius(f64, f64),
        Box(f64, f64, f64),
    }

    let mut origin: Option<Origin<'_>> = None;
    let mut shape: Option<Shape> = None;
    let mut ascending = true;
    let mut sort_explicit = false;
    let mut count_limit: Option<usize> = None;
    let mut with_coord = false;
    let mut with_dist = false;

    let mut i = 2;
    while i < args.len() {
        let opt = args[i].as_slice();
        if opt.eq_ignore_ascii_case(b"FROMMEMBER") {
            if i + 1 >= args.len() {
                return resp_err_syntax();
            }
            origin = Some(Origin::Member(&args[i + 1]));
            i += 2;
        } else if opt.eq_ignore_ascii_case(b"FROMLONLAT") {
            if i + 2 >= args.len() {
                return resp_err_syntax();
            }
            match parse_lon_lat(&args[i + 1], &args[i + 2]) {
                Ok((lon, lat)) => origin = Some(Origin::LonLat(lon, lat)),
                Err(e) => return e,
            }
            i += 3;
        } else if opt.eq_ignore_ascii_case(b"BYRADIUS") {
            if i + 2 >= args.len() {
                return resp_err_syntax();
            }
            let radius: f64 = match std::str::from_utf8(&args[i + 1])
                .ok()
                .and_then(|s| s.parse::<f64>().ok())
            {
                Some(v) if v >= 0.0 && v.is_finite() => v,
                _ => return resp_err_not_float(),
            };
            let Some(unit_m) = parse_unit_meters(&args[i + 2]) else {
                return resp_err("unsupported unit provided. please use M, KM, FT, MI");
            };
            shape = Some(Shape::Radius(radius * unit_m, unit_m));
            i += 3;
        } else if opt.eq_ignore_ascii_case(b"BYBOX") {
            if i + 3 >= args.len() {
                return resp_err_syntax();
            }
            let w: f64 = match std::str::from_utf8(&args[i + 1])
                .ok()
                .and_then(|s| s.parse::<f64>().ok())
            {
                Some(v) if v >= 0.0 && v.is_finite() => v,
                _ => return resp_err_not_float(),
            };
            let h: f64 = match std::str::from_utf8(&args[i + 2])
                .ok()
                .and_then(|s| s.parse::<f64>().ok())
            {
                Some(v) if v >= 0.0 && v.is_finite() => v,
                _ => return resp_err_not_float(),
            };
            let Some(unit_m) = parse_unit_meters(&args[i + 3]) else {
                return resp_err("unsupported unit provided. please use M, KM, FT, MI");
            };
            shape = Some(Shape::Box(w * unit_m, h * unit_m, unit_m));
            i += 4;
        } else if opt.eq_ignore_ascii_case(b"ASC") {
            ascending = true;
            sort_explicit = true;
            i += 1;
        } else if opt.eq_ignore_ascii_case(b"DESC") {
            ascending = false;
            sort_explicit = true;
            i += 1;
        } else if opt.eq_ignore_ascii_case(b"COUNT") {
            if i + 1 >= args.len() {
                return resp_err_syntax();
            }
            let n: usize = match std::str::from_utf8(&args[i + 1])
                .ok()
                .and_then(|s| s.parse().ok())
            {
                Some(v) if v > 0 => v,
                _ => return resp_err("COUNT must be > 0"),
            };
            count_limit = Some(n);
            i += 2;
            if i < args.len() && args[i].eq_ignore_ascii_case(b"ANY") {
                i += 1;
            }
        } else if opt.eq_ignore_ascii_case(b"WITHCOORD") {
            with_coord = true;
            i += 1;
        } else if opt.eq_ignore_ascii_case(b"WITHDIST") {
            with_dist = true;
            i += 1;
        } else {
            return resp_err_syntax();
        }
    }

    let (Some(origin), Some(shape)) = (origin, shape) else {
        return resp_err_syntax();
    };

    let db = store.read_shard(&ns, &key);
    let zset = match db
        .entries
        .get::<str>(ns.as_ref())
        .and_then(|m| m.get::<str>(key.as_ref()))
    {
        None => return Cow::Borrowed(b"*0\r\n"),
        Some(e) if e.is_expired() => return Cow::Borrowed(b"*0\r\n"),
        Some(e) => match e.value.as_zset() {
            Some(z) => z,
            None => return resp_wrongtype(),
        },
    };

    let (center_lon, center_lat) = match origin {
        Origin::LonLat(lon, lat) => (lon, lat),
        Origin::Member(member) => match zset.index.get(member) {
            Some(&score) => decode_geohash(score),
            None => return resp_err("could not decode requested zset member"),
        },
    };

    let unit_m = match shape {
        Shape::Radius(_, u) | Shape::Box(_, _, u) => u,
    };

    let mut matches: Vec<(Vec<u8>, f64, f64, f64)> = Vec::new();
    for entry in &zset.sorted {
        let (lon, lat) = decode_geohash(entry.score);
        let dist_m = haversine_m(center_lon, center_lat, lon, lat);
        let inside = match shape {
            Shape::Radius(r_m, _) => dist_m <= r_m,
            Shape::Box(w_m, h_m, _) => {
                let dx = haversine_m(center_lon, center_lat, lon, center_lat);
                let dy = haversine_m(center_lon, center_lat, center_lon, lat);
                dx <= w_m * 0.5 && dy <= h_m * 0.5
            }
        };
        if inside {
            matches.push((entry.member.clone(), dist_m / unit_m, lon, lat));
        }
    }

    if sort_explicit || count_limit.is_some() {
        matches.sort_by(|a, b| {
            let cmp = a.1.total_cmp(&b.1);
            if ascending { cmp } else { cmp.reverse() }
        });
    }
    if let Some(limit) = count_limit {
        matches.truncate(limit);
    }

    let mut out = Vec::new();
    append_array_header(&mut out, matches.len());
    for (member, dist, lon, lat) in matches {
        if !with_dist && !with_coord {
            append_bulk(&mut out, &member);
        } else {
            let fields = 1 + usize::from(with_dist) + usize::from(with_coord);
            append_array_header(&mut out, fields);
            append_bulk(&mut out, &member);
            if with_dist {
                append_bulk(&mut out, format!("{dist:.4}").as_bytes());
            }
            if with_coord {
                append_array_header(&mut out, 2);
                append_bulk(&mut out, format!("{lon:.6}").as_bytes());
                append_bulk(&mut out, format!("{lat:.6}").as_bytes());
            }
        }
    }
    Cow::Owned(out)
}
