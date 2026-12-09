use std::collections::HashMap;
use std::hint::black_box;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use criterion::{BatchSize, Criterion, Throughput, criterion_group, criterion_main};

#[cfg(all(feature = "jemalloc", unix))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;
use kvns::auth::AuthConfig;
use kvns::cold::ColdStore;
use kvns::commands::{ConnState, dispatch};
use kvns::config::{DEFAULT_MEMORY_LIMIT, WalSyncMode};
use kvns::persist::{decode_entry, encode_entry};
use kvns::pubsub::new_hub;
use kvns::resp::{ArgBuf, RespLimits, parse_resp_sync, resp_bulk};
use kvns::store::{Entry, StoreShards, StreamData, StreamEntry, StreamId, Value, ValueCell};
use tokio::runtime::Runtime;

fn cmd_args(parts: &[&[u8]]) -> Vec<Vec<u8>> {
    parts.iter().map(|p| p.to_vec()).collect()
}

fn bench_resp(c: &mut Criterion) {
    let limits = RespLimits::default();
    let set_cmd = b"*3\r\n$3\r\nSET\r\n$10\r\nns/key:001\r\n$64\r\n0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef\r\n";
    let get_cmd = b"*2\r\n$3\r\nGET\r\n$10\r\nns/key:001\r\n";
    let ping_cmd = b"PING\r\n";

    let mut mget_cmd = b"*17\r\n$4\r\nMGET\r\n".to_vec();
    for i in 0..16 {
        let k = format!("ns/key:{i:03}");
        mget_cmd.extend_from_slice(format!("${}\r\n{k}\r\n", k.len()).as_bytes());
    }

    let mut g = c.benchmark_group("resp");
    g.throughput(Throughput::Elements(1));

    g.bench_function("parse_set_3args", |b| {
        let mut buf = ArgBuf::with_capacity(8);
        b.iter(|| {
            let n = parse_resp_sync(black_box(set_cmd), limits, &mut buf).unwrap();
            black_box(n);
            black_box(buf.as_slice().len())
        });
    });

    g.bench_function("parse_get_2args", |b| {
        let mut buf = ArgBuf::with_capacity(8);
        b.iter(|| {
            let n = parse_resp_sync(black_box(get_cmd), limits, &mut buf).unwrap();
            black_box(n);
            black_box(buf.as_slice().len())
        });
    });

    g.bench_function("parse_ping_inline", |b| {
        let mut buf = ArgBuf::with_capacity(8);
        b.iter(|| {
            let n = parse_resp_sync(black_box(ping_cmd), limits, &mut buf).unwrap();
            black_box(n);
        });
    });

    g.bench_function("parse_mget_16keys", |b| {
        let mut buf = ArgBuf::with_capacity(20);
        b.iter(|| {
            let n = parse_resp_sync(black_box(&mget_cmd), limits, &mut buf).unwrap();
            black_box(n);
        });
    });

    let payload = vec![b'x'; 256];
    g.bench_function("build_bulk_256b", |b| {
        b.iter(|| black_box(resp_bulk(black_box(&payload))));
    });

    g.finish();
}

fn bench_dispatch(c: &mut Criterion) {
    let rt = Runtime::new().unwrap();
    let store = Arc::new(StoreShards::new(DEFAULT_MEMORY_LIMIT, 64));
    let hub = new_hub();
    let mut conn = ConnState::with_config(1, false, Arc::new(AuthConfig::default()));

    let val_256 = vec![b'v'; 256];
    let set_args = cmd_args(&[b"SET", b"app/hot_key", &val_256]);
    let get_args = cmd_args(&[b"GET", b"app/hot_key"]);
    let incr_args = cmd_args(&[b"INCR", b"app/counter"]);
    let hset_args = cmd_args(&[b"HSET", b"app/hash", b"field1", b"value1"]);
    let hget_args = cmd_args(&[b"HGET", b"app/hash", b"field1"]);
    let zadd_args = cmd_args(&[b"ZADD", b"app/zset", b"42.5", b"member1"]);
    let zrange_args = cmd_args(&[b"ZRANGE", b"app/zset", b"0", b"9"]);
    let pfadd_args = cmd_args(&[b"PFADD", b"app/hll", b"elem-1", b"elem-2", b"elem-3"]);
    let geosearch_args = cmd_args(&[
        b"GEOSEARCH",
        b"app/cities",
        b"FROMLONLAT",
        b"15",
        b"37",
        b"BYRADIUS",
        b"200",
        b"km",
        b"ASC",
    ]);

    rt.block_on(async {
        dispatch(&set_args, &store, &mut conn, &hub).await;
        dispatch(&hset_args, &store, &mut conn, &hub).await;
        for i in 0..20 {
            let score = format!("{i}");
            let member = format!("member{i}");
            let a = cmd_args(&[b"ZADD", b"app/zset", score.as_bytes(), member.as_bytes()]);
            dispatch(&a, &store, &mut conn, &hub).await;
        }
        let geoadd = cmd_args(&[
            b"GEOADD",
            b"app/cities",
            b"13.361389",
            b"38.115556",
            b"Palermo",
            b"15.087269",
            b"37.502669",
            b"Catania",
        ]);
        dispatch(&geoadd, &store, &mut conn, &hub).await;
    });

    let mut g = c.benchmark_group("dispatch");
    g.throughput(Throughput::Elements(1));

    g.bench_function("set_256b", |b| {
        b.iter(|| {
            rt.block_on(async {
                black_box(dispatch(black_box(&set_args), &store, &mut conn, &hub).await)
            })
        });
    });

    g.bench_function("get_256b", |b| {
        b.iter(|| {
            rt.block_on(async {
                black_box(dispatch(black_box(&get_args), &store, &mut conn, &hub).await)
            })
        });
    });

    g.bench_function("incr", |b| {
        b.iter(|| {
            rt.block_on(async {
                black_box(dispatch(black_box(&incr_args), &store, &mut conn, &hub).await)
            })
        });
    });

    g.bench_function("hset", |b| {
        b.iter(|| {
            rt.block_on(async {
                black_box(dispatch(black_box(&hset_args), &store, &mut conn, &hub).await)
            })
        });
    });

    g.bench_function("hget", |b| {
        b.iter(|| {
            rt.block_on(async {
                black_box(dispatch(black_box(&hget_args), &store, &mut conn, &hub).await)
            })
        });
    });

    g.bench_function("zadd", |b| {
        b.iter(|| {
            rt.block_on(async {
                black_box(dispatch(black_box(&zadd_args), &store, &mut conn, &hub).await)
            })
        });
    });

    g.bench_function("zrange_10", |b| {
        b.iter(|| {
            rt.block_on(async {
                black_box(dispatch(black_box(&zrange_args), &store, &mut conn, &hub).await)
            })
        });
    });

    g.bench_function("pfadd_3", |b| {
        b.iter(|| {
            rt.block_on(async {
                black_box(dispatch(black_box(&pfadd_args), &store, &mut conn, &hub).await)
            })
        });
    });

    g.bench_function("geosearch_radius", |b| {
        b.iter(|| {
            rt.block_on(async {
                black_box(dispatch(black_box(&geosearch_args), &store, &mut conn, &hub).await)
            })
        });
    });

    let xadd_args = cmd_args(&[
        b"XADD",
        b"app/stream",
        b"MAXLEN",
        b"1000",
        b"*",
        b"kind",
        b"event",
        b"payload",
        b"bench",
    ]);
    g.bench_function("xadd_maxlen_1000", |b| {
        b.iter(|| {
            rt.block_on(async {
                black_box(dispatch(black_box(&xadd_args), &store, &mut conn, &hub).await)
            })
        });
    });

    let mut ns_tokens = HashMap::new();
    ns_tokens.insert("tenant1".to_string(), "secret-token".to_string());
    let auth = Arc::new(AuthConfig::new(None, ns_tokens));
    let mut pinned_conn = ConnState::with_config(2, false, auth);
    let auth_args = cmd_args(&[b"AUTH", b"secret-token"]);
    rt.block_on(async {
        dispatch(&auth_args, &store, &mut pinned_conn, &hub).await;
    });
    let pinned_set = cmd_args(&[b"SET", b"hot_key", &val_256]);
    g.bench_function("set_256b_pinned_ns", |b| {
        b.iter(|| {
            rt.block_on(async {
                black_box(dispatch(black_box(&pinned_set), &store, &mut pinned_conn, &hub).await)
            })
        });
    });

    g.finish();
}

fn bench_persist_rkyv(c: &mut Criterion) {
    let string_entry = Entry::new(vec![b'x'; 256], None);
    let encoded_string = encode_entry(&string_entry).unwrap();

    let mut entries = Vec::with_capacity(10);
    for seq in 0..10u64 {
        entries.push(StreamEntry {
            id: StreamId {
                ms: 1_700_000_000,
                seq,
            },
            fields: vec![
                (b"kind".to_vec(), b"event".to_vec()),
                (b"payload".to_vec(), vec![b'p'; 64]),
            ],
        });
    }
    let stream_entry = Entry {
        value: ValueCell::new(Value::Stream(StreamData {
            entries,
            last_id: StreamId {
                ms: 1_700_000_000,
                seq: 9,
            },
            groups: HashMap::new(),
        })),
        hits: AtomicU64::new(0),
        expiry: None,
    };
    let encoded_stream = encode_entry(&stream_entry).unwrap();

    let mut g = c.benchmark_group("persist_rkyv");
    g.throughput(Throughput::Elements(1));

    g.bench_function("encode_string_256b", |b| {
        b.iter(|| black_box(encode_entry(black_box(&string_entry)).unwrap()));
    });

    g.bench_function("decode_string_256b", |b| {
        b.iter(|| black_box(decode_entry(black_box(&encoded_string)).unwrap()));
    });

    g.bench_function("encode_stream_10", |b| {
        b.iter(|| black_box(encode_entry(black_box(&stream_entry)).unwrap()));
    });

    g.bench_function("decode_stream_10", |b| {
        b.iter(|| black_box(decode_entry(black_box(&encoded_stream)).unwrap()));
    });

    g.finish();
}

fn bench_cold_tier(c: &mut Criterion) {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!("kvns-bench-cold-{}-{nanos}", std::process::id()));
    let cold = ColdStore::open(&dir, WalSyncMode::Buffer).unwrap();
    let entry = Entry::new(vec![b'c'; 256], None);
    cold.put_entry("app", "cold_key", &entry).unwrap();

    let mut g = c.benchmark_group("cold_tier");
    g.throughput(Throughput::Elements(1));

    let counter = AtomicU64::new(0);
    g.bench_function("wal_put_buffer_256b", |b| {
        b.iter_batched(
            || format!("k{}", counter.fetch_add(1, Ordering::Relaxed) % 10_000),
            |key| cold.put_entry("app", &key, black_box(&entry)).unwrap(),
            BatchSize::SmallInput,
        );
    });

    g.bench_function("cold_get_256b", |b| {
        b.iter(|| black_box(cold.get_entry("app", "cold_key").unwrap()));
    });

    g.finish();
    drop(cold);
    let _ = std::fs::remove_dir_all(&dir);
}

criterion_group!(
    benches,
    bench_resp,
    bench_dispatch,
    bench_persist_rkyv,
    bench_cold_tier,
);
criterion_main!(benches);
