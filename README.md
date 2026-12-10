# kvns

A Redis-compatible in-memory key-value store written in Rust, with native `namespace/key` isolation. kvns speaks [RESP2/RESP3](https://redis.io/docs/latest/develop/reference/protocol-spec/) and works with `redis-cli` and standard Redis clients.

Website: [kvns.ipx.dev](https://kvns.ipx.dev)

## Quick start

Run with Podman or Docker:

```sh
podman run --rm --name kvns -p 6480:6480 -p 9090:9090 -v kvns-data:/data ghcr.io/polera/kvns:latest
```

Or build and run from source:

```sh
cargo build --release
./target/release/kvns
```

Connect with `redis-cli` (default port `6480`, metrics/probes on `9090`):

```sh
redis-cli -p 6480 SET db1/x 42
redis-cli -p 6480 SET db2/x 99
redis-cli -p 6480 GET db1/x
redis-cli -p 6480 SCAN 0 MATCH "db1/*" COUNT 50
curl -s http://localhost:9090/metrics | grep -E '^kvns_(keys|memory_used)_'
```

## Key namespacing

Prefix any key with `namespace/` to scope it to a namespace:

- `SET db1/x 42` stores `x` in namespace `db1`.
- Keys without `/` live in the `default` namespace.
- Only the first `/` splits the namespace, so `ns/a/b` stores key `a/b` in `ns`.

Namespaces have isolated keyspaces, independent memory accounting and Prometheus labels, optional per-namespace memory quotas (`KVNS_NS_MEMORY_LIMIT`), scoped eviction policies (`KVNS_NS_EVICTION`), and namespace-pinned authentication tokens (`KVNS_NS_TOKENS`).

## Supported commands

Command names are case-insensitive.

| Family | Commands |
| --- | --- |
| Connection | `AUTH`, `PING`, `QUIT`, `HELLO`, `RESET`, `SELECT` |
| Transactions | `MULTI`, `EXEC`, `DISCARD`, `WATCH`, `UNWATCH` |
| String | `SET`, `GET`, `MGET`, `MSET`, `MSETNX`, `SETNX`, `GETSET`, `GETDEL`, `GETEX`, `APPEND`, `STRLEN`, `INCR`, `INCRBY`, `DECR`, `DECRBY`, `INCRBYFLOAT`, `SETRANGE`, `GETRANGE`, `SUBSTR` |
| Bitmap | `SETBIT`, `GETBIT`, `BITCOUNT`, `BITOP` |
| HyperLogLog | `PFADD`, `PFCOUNT`, `PFMERGE` |
| Geo | `GEOADD`, `GEOPOS`, `GEODIST`, `GEOSEARCH` |
| Stream | `XADD`, `XLEN`, `XRANGE`, `XREVRANGE`, `XDEL`, `XTRIM`, `XREAD` (`BLOCK`), `XGROUP`, `XREADGROUP`, `XACK`, `XPENDING` |
| Parquet | `PQ.SET`, `PQ.GET`, `PQ.SCHEMA`, `PQ.META`, `PQ.SELECT` (`COLUMNS`, `OFFSET`, `LIMIT`, `FORMAT RESP\|PARQUET`), `PQ.APPEND` |
| List | `LPUSH`, `RPUSH`, `LPUSHX`, `RPUSHX`, `LPOP`, `RPOP`, `BLPOP`, `BRPOP`, `LLEN`, `LRANGE`, `LINDEX`, `LSET`, `LREM`, `LTRIM`, `LINSERT`, `LPOS`, `LMOVE` |
| Hash | `HSET`, `HMSET`, `HGET`, `HDEL`, `HEXISTS`, `HGETALL`, `HKEYS`, `HVALS`, `HLEN`, `HMGET`, `HINCRBY`, `HINCRBYFLOAT`, `HRANDFIELD` |
| Set | `SADD`, `SREM`, `SMEMBERS`, `SCARD`, `SISMEMBER`, `SMISMEMBER`, `SUNION`, `SINTER`, `SDIFF`, `SUNIONSTORE`, `SINTERSTORE`, `SDIFFSTORE`, `SMOVE`, `SPOP`, `SRANDMEMBER` |
| Sorted set | `ZADD`, `ZRANGE`, `ZRANGEBYSCORE`, `ZREVRANGEBYSCORE`, `ZREVRANGE`, `ZRANK`, `ZREVRANK`, `ZSCORE`, `ZMSCORE`, `ZREM`, `ZCARD`, `ZCOUNT`, `ZINCRBY`, `ZRANGEBYLEX`, `ZLEXCOUNT`, `ZREMRANGEBYRANK`, `ZREMRANGEBYSCORE`, `ZREMRANGEBYLEX`, `ZPOPMIN`, `ZPOPMAX`, `ZRANDMEMBER` |
| Keyspace | `DEL`, `UNLINK`, `EXISTS`, `TYPE`, `TTL`, `PTTL`, `EXPIRE`, `EXPIREAT`, `PEXPIRE`, `PEXPIREAT`, `PERSIST`, `EXPIRETIME`, `PEXPIRETIME`, `RENAME`, `RENAMENX`, `SCAN`, `KEYS`, `TOUCH`, `COPY`, `OBJECT` |
| Scripting | `EVAL`, `EVALSHA`, `SCRIPT LOAD`, `SCRIPT EXISTS`, `SCRIPT FLUSH` |
| Pub/Sub | `SUBSCRIBE`, `UNSUBSCRIBE`, `PSUBSCRIBE`, `PUNSUBSCRIBE`, `PUBLISH` |
| Server / Replication | `DBSIZE`, `FLUSHDB`, `FLUSHALL`, `SAVE`, `BGSAVE`, `LASTSAVE`, `ROLE`, `REPLICAOF`, `SLAVEOF`, `INFO`, `CONFIG`, `COMMAND`, `CLIENT`, `LATENCY`, `SLOWLOG`, `DEBUG`, `WAIT` |
| Cluster | `CLUSTER` (`INFO`, `NODES`, `SLOTS`, `SHARDS`, `KEYSLOT`, `MYID`, `COUNTKEYSINSLOT`, `GETKEYSINSLOT`), `CLUSTERX` (`VERSION`, `SETNODEID`, `SETNODES`, `SETSLOT`, `MIGRATE`), `ASKING`, `READONLY`, `READWRITE` |

`SELECT` accepts database `0`. `EXPIRE*` and `PEXPIRE*` support `NX`, `XX`, `GT`, and `LT`.

## Configuration

Settings are loaded from environment variables at startup (see `src/config.rs` for the full set of tuning knobs, connection limits, and RESP bounds).

| Variable | Default | Purpose |
| --- | --- | --- |
| `KVNS_HOST` / `KVNS_PORT` | `0.0.0.0` / `6480` | RESP listener bind address and port |
| `KVNS_METRICS_HOST` / `KVNS_METRICS_PORT` | `0.0.0.0` / `9090` | HTTP listener for `/metrics`, `/healthz`, and `/readyz` |
| `KVNS_LOG` | `info` | `tracing` filter (e.g. `debug`, `kvns=debug`) |
| `KVNS_MEMORY_LIMIT` | `1073741824` | Memory cap in bytes, clamped to 70% of host RAM (`0` uses the 70% cap) |
| `KVNS_NS_MEMORY_LIMIT` | *(unset)* | Per-namespace quotas, e.g. `tenantA:256Mi,tenantB:1Gi` |
| `KVNS_EVICTION_POLICY` | `none` | `none`, `lfu`, `mfu`, `ear`, `tier-lfu`, or `tier-mfu` |
| `KVNS_EVICTION_THRESHOLD` | `1.0` | Fraction of memory limit (`0.0`-`1.0`) where eviction starts |
| `KVNS_NS_EVICTION` | *(unset)* | Per-namespace policy overrides, e.g. `cache:lfu,sessions:ear` |
| `KVNS_DATA_DIR` | `kvns-data` | Directory for `fjall` WAL and cold tier (`none` disables persistence) |
| `KVNS_WAL_SYNC` | `buffer` | WAL durability: `buffer`, `sync_data`, or `sync_all` |
| `KVNS_PERSIST_PATH` / `KVNS_PERSIST_INTERVAL` | *(unset)* / `300` | Periodic full `rkyv` snapshot file path and interval in seconds |
| `KVNS_SHARED_VALUES` | `true` | Share entry values via `Arc` to cut snapshot tail latency |
| `KVNS_REQUIREPASS` | *(unset)* | Admin password for `AUTH` / `HELLO ... AUTH` |
| `KVNS_NS_TOKENS` | *(unset)* | Comma-separated `namespace:token` pairs pinned to a single namespace |
| `KVNS_TLS_CERT` / `KVNS_TLS_KEY` | *(unset)* | PEM certificate chain and private key (`SIGHUP` reloads live) |
| `KVNS_REPLICAOF` / `KVNS_REPLICA_AUTH` | *(unset)* | Start as an async replica of `host:port` |
| `KVNS_CLUSTER_ENABLED` | `false` | Enable 16,384-slot Redis Cluster sharding |
| `KVNS_CLUSTER_NODE_ID` | *(auto)* | Stable cluster node ID |
| `KVNS_CLUSTER_ANNOUNCE_IP` / `KVNS_CLUSTER_ANNOUNCE_PORT` | `KVNS_HOST` / `KVNS_PORT` | Address advertised in `CLUSTER SLOTS`/`NODES` and redirects |
| `KVNS_INTERNODE_TLS` / `KVNS_INTERNODE_CA_CERT` | `false` / *(unset)* | TLS for replication and slot migration connections |
| `KVNS_RAFT_CONFIG` / `KVNS_RAFT_NODE_ID` | *(unset)* | Shared Raft layout JSON path and positive numeric voter ID |
| `KVNS_RAFT_LISTEN` / `KVNS_RAFT_TOKEN` | *(unset)* | Raft RPC bind address and shared peer secret (32+ ASCII chars) |
| `KVNS_RAFT_FORWARD` | `false` | Forward follower/cross-shard commands to the shard leader |
| `KVNS_RAFT_TLS_CA` / `KVNS_RAFT_TLS_CERT` / `KVNS_RAFT_TLS_KEY` | *(unset)* | Mutual/server TLS material for HTTPS Raft RPCs |

### Persistence and eviction

By default, mutations are logged incrementally to `KVNS_DATA_DIR` via `fjall` with `rkyv`-encoded values and recovered on startup. Set `KVNS_DATA_DIR=none` to run purely in memory.

Eviction is always namespace-scoped: writes in one namespace only evict keys from that same namespace. The `tier-lfu` and `tier-mfu` policies demote keys to `KVNS_DATA_DIR` instead of deleting them and promote them back on read. An unrecognized eviction policy aborts startup.

### Security

- `KVNS_REQUIREPASS` enables full admin access via `AUTH` or `HELLO <proto> AUTH default <password>`.
- `KVNS_NS_TOKENS` pins authenticated connections to one namespace: keys are transparently prefixed with `<namespace>/`, `KEYS`/`SCAN`/`DBSIZE` stay scoped to that namespace, and admin commands return `-NOPERM`.
- `KVNS_TLS_CERT` and `KVNS_TLS_KEY` enable `tokio-rustls`; send `SIGHUP` to rotate certificates in place.

### Metrics and health probes

The admin HTTP listener on `KVNS_METRICS_PORT` serves:

- `GET /metrics`: Prometheus metrics covering keyspace counts, per-namespace memory, command latency, evictions, cold-tier activity, WAL I/O, connections, pub/sub, replication lag, and cluster slot migrations.
- `GET /healthz`: Liveness probe (`200 OK`).
- `GET /readyz`: Readiness probe (`200 OK` after recovery and topology readiness; `503` during startup, uninitialized cluster state, or shutdown drain).

## Clustering, Raft HA, and Kubernetes

### Local 3-node cluster

Start three sharded primaries with automatic slot assignment using `docker-compose.cluster.yaml`:

```sh
make cluster-up
redis-cli -c -p 6481 CLUSTER INFO
redis-cli -c -p 6481 SET app/hello world
make cluster-down
```

Standard cluster clients (`redis-cli -c`, `redis-py`, `go-redis`, `ioredis`, `fred`) follow `-MOVED` and `-ASK` redirects. Use `{hash-tag}` in keys (such as `tenant/{user:42}/profile`) to co-locate multi-key commands, transactions, and Lua scripts on one slot.

Rebalance or drain slots online after changing cluster membership:

```sh
kvns --rebalance --seed 127.0.0.1:6480
kvns --rebalance --seed 127.0.0.1:6480 --drain node2
```

### Raft high availability

A Raft shard elects its own leader, confirms reads through a quorum read index, and commits writes through a majority of voters. Start a local three-voter shard with `docker-compose.raft.yaml` and `raft.local.json`:

```sh
export KVNS_RAFT_TOKEN=$(openssl rand -hex 32)
make raft-up
redis-cli -c -p 6481 SET counter 0
redis-cli -c -p 6482 INCR counter
make raft-down
```

Operational notes for Raft mode:

- Supported data commands in Raft mode are `GET`, `SET` (`EX`/`PX`/`EXAT`/`PXAT`/`NX`/`XX`/`GET`/`KEEPTTL`), `EXPIRE` (`NX`/`XX`/`GT`/`LT`), `SCAN`, `DEL` (within a shard), `INCR`, `INCRBY`, and `CAS key [expected] value`.
- Set `KVNS_RAFT_FORWARD=true` to forward commands from followers or other shards to the shard leader instead of returning `-MOVED`.
- `TRYAGAIN` indicates an ambiguous outcome; avoid blindly retrying non-idempotent commands like `INCR`.
- Keep each voter's persistent disk across restarts and use HTTPS (`KVNS_RAFT_TLS_*`) outside local development. Membership and slot ranges are static per cluster.
- Regular memory quotas and eviction policies apply to standalone and primary-only cluster mode; size Raft voters to hold both the shard dataset and in-memory snapshot transfers.

### Helm chart

`charts/kvns` supports standalone, sharded cluster, and Raft HA deployments:

```sh
# Standalone
helm install kvns ./charts/kvns --namespace cache --create-namespace

# 3-node sharded cluster
helm install kvns ./charts/kvns --namespace cache --create-namespace \
  --set mode=cluster --set cluster.nodes=3

# Three-voter Raft HA shard
helm install kvns ./charts/kvns --namespace cache --create-namespace \
  --set mode=cluster --set raft.enabled=true --set raft.shards=1 \
  --set raft.existingSecret=kvns-raft
```

## Development, testing, and benchmarks

Run `make help` for all targets.

```sh
cargo test
make checks
make bench
make benchmark
```

Containerized Jepsen workloads verify register linearizability, crash recovery, online slot migration, and Raft leader partitions (set `JEPSEN_COMPOSE='podman compose'` for Podman):

```sh
make jepsen-smoke
make jepsen-migration
make jepsen-ha
make jepsen-down
```

## LLM disclosure

This project is an experiment and in large part uses code generated with models from Anthropic and Google.
