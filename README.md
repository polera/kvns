# kvns

A Redis-compatible in-memory key-value store written in Rust.
kvns speaks [RESP](https://redis.io/docs/latest/develop/reference/protocol-spec/) and works with `redis-cli` and Redis client libraries.

## LLM Disclosure

This project is an experiment and in large part uses code generated with models from Anthropic and Google.

## Features

- RESP2 server with RESP3 handshake support via `HELLO 3`
- Redis-like command surface across strings, bitmaps, HyperLogLog, geo, streams, lists, hashes, sets, and sorted sets
- Key namespacing via `namespace/key` syntax
- TTL/expiry management (`EXPIRE*`, `PEXPIRE*`, `PERSIST`, `EXPIRETIME`, `PEXPIRETIME`)
- Configurable memory limit with OOM rejection or namespace-scoped eviction (`lfu`, `mfu`, `ear`, `tier-lfu`, `tier-mfu`)
- Memory-limit guardrails when configured (`KVNS_MEMORY_LIMIT` is capped at 70% of host RAM)
- Incremental WAL persistence and tiered cold storage backed by `fjall` (enabled by default), plus online checkpoints (`SAVE`, `BGSAVE`, `LASTSAVE`)
- Sandboxed Lua 5.1 scripting (`EVAL`, `EVALSHA`, `SCRIPT`) with namespace-pinned token isolation
- Async primary-replica replication (`REPLICAOF`, `ROLE`, `WAIT`) with initial snapshot sync, streaming deltas, and optional inter-node TLS
- Horizontal write sharding in Redis Cluster mode (16,384 CRC16 hash slots, `-MOVED`/`-ASK`/`-CROSSSLOT` routing, online slot migration, `--rebalance` CLI, 3-node Compose setup, and Helm chart)
- Authentication (`AUTH`, `HELLO ... AUTH`) with admin passwords, namespace-pinned tokens, and live-reloadable TLS
- Prometheus metrics and Kubernetes health probes (`/metrics`, `/healthz`, `/readyz`) with per-namespace labels
- Structured logs via `tracing`

## Key namespacing

Keys may include a namespace prefix separated by `/`:

```text
namespace/localkey
```

- `SET db1/x 42` stores key `x` in namespace `db1`
- `GET db1/x` reads key `x` from namespace `db1`
- Keys with no `/` are stored in the `default` namespace

Only the first `/` is treated as the separator, so local keys may also contain `/` (for example `SET ns/a/b value` uses namespace `ns` and key `a/b`).

Namespaces are isolated: `db1/x` and `db2/x` are different keys with independent memory/accounting metrics.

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
| Stream | `XADD`, `XLEN`, `XRANGE`, `XREVRANGE`, `XDEL`, `XTRIM`, `XREAD` (with `BLOCK`), `XGROUP`, `XREADGROUP`, `XACK`, `XPENDING` |
| Parquet | `PQ.SET` (`EX`/`PX`/`EXAT`/`PXAT`/`NX`/`XX`/`KEEPTTL`), `PQ.GET`, `PQ.SCHEMA`, `PQ.META`, `PQ.SELECT` (`COLUMNS`, `OFFSET`, `LIMIT`, `FORMAT RESP\|PARQUET`), `PQ.APPEND` |
| List | `LPUSH`, `RPUSH`, `LPUSHX`, `RPUSHX`, `LPOP`, `RPOP`, `BLPOP`, `BRPOP`, `LLEN`, `LRANGE`, `LINDEX`, `LSET`, `LREM`, `LTRIM`, `LINSERT`, `LPOS`, `LMOVE` |
| Hash | `HSET`, `HMSET`, `HGET`, `HDEL`, `HEXISTS`, `HGETALL`, `HKEYS`, `HVALS`, `HLEN`, `HMGET`, `HINCRBY`, `HINCRBYFLOAT`, `HRANDFIELD` |
| Set | `SADD`, `SREM`, `SMEMBERS`, `SCARD`, `SISMEMBER`, `SMISMEMBER`, `SUNION`, `SINTER`, `SDIFF`, `SUNIONSTORE`, `SINTERSTORE`, `SDIFFSTORE`, `SMOVE`, `SPOP`, `SRANDMEMBER` |
| Sorted set | `ZADD`, `ZRANGE`, `ZRANGEBYSCORE`, `ZREVRANGEBYSCORE`, `ZREVRANGE`, `ZRANK`, `ZREVRANK`, `ZSCORE`, `ZMSCORE`, `ZREM`, `ZCARD`, `ZCOUNT`, `ZINCRBY`, `ZRANGEBYLEX`, `ZLEXCOUNT`, `ZREMRANGEBYRANK`, `ZREMRANGEBYSCORE`, `ZREMRANGEBYLEX`, `ZPOPMIN`, `ZPOPMAX`, `ZRANDMEMBER` |
| Generic/keyspace | `DEL`, `UNLINK`, `EXISTS`, `TYPE`, `TTL`, `PTTL`, `EXPIRE`, `EXPIREAT`, `PEXPIRE`, `PEXPIREAT`, `PERSIST`, `EXPIRETIME`, `PEXPIRETIME`, `RENAME`, `RENAMENX`, `SCAN`, `KEYS`, `TOUCH`, `COPY`, `OBJECT` |
| Scripting | `EVAL`, `EVALSHA`, `SCRIPT LOAD`, `SCRIPT EXISTS`, `SCRIPT FLUSH` |
| Pub/Sub | `SUBSCRIBE`, `UNSUBSCRIBE`, `PSUBSCRIBE`, `PUNSUBSCRIBE`, `PUBLISH` |
| Server/replication | `DBSIZE`, `FLUSHDB`, `FLUSHALL`, `SAVE`, `BGSAVE`, `LASTSAVE`, `ROLE`, `REPLICAOF`, `SLAVEOF`, `INFO`, `CONFIG`, `COMMAND`, `CLIENT`, `LATENCY`, `SLOWLOG`, `DEBUG`, `WAIT` |
| Cluster | `CLUSTER` (`INFO`, `NODES`, `SLOTS`, `SHARDS`, `KEYSLOT`, `MYID`, `COUNTKEYSINSLOT`, `GETKEYSINSLOT`), `CLUSTERX` (`VERSION`, `SETNODEID`, `SETNODES`, `SETSLOT`, `MIGRATE`), `ASKING`, `READONLY`, `READWRITE` |

Compatibility notes:

- `HMSET` is accepted as an alias for `HSET`.
- `SUBSTR` is accepted as an alias for `GETRANGE`.
- Some server/introspection subcommands are compatibility shims and return static or empty responses.
- `SELECT` only supports database index `0`.
- Transactions (`MULTI`/`EXEC`/`DISCARD`/`WATCH`/`UNWATCH`) are supported. Commands are queued after `MULTI` and run on `EXEC`; a `WATCH`ed key modified before `EXEC` aborts the transaction (`EXEC` returns nil). A command that fails to queue aborts the transaction with `EXECABORT`.

TTL and expiry return semantics match Redis-style integer responses:

- `TTL`/`PTTL` return `-2` for missing keys
- `TTL`/`PTTL` return `-1` for keys without expiry
- `EXPIRE`, `EXPIREAT`, `PEXPIRE`, and `PEXPIREAT` support `NX`, `XX`, `GT`, `LT`

### Pattern syntax (`KEYS`, `SCAN MATCH`)

| Pattern | Matches |
| --- | --- |
| `*` | Any sequence of characters (including none) |
| `?` | Exactly one character |
| `[ae]` | One of the listed characters (`a` or `e`) |
| `[^e]` / `[!e]` | Any character except those listed |
| `[a-z]` | Any character in the range |

Examples:

```sh
KEYS *           # all keys in all namespaces
KEYS ns/*        # all keys in namespace "ns"
SCAN 0 MATCH ns/* COUNT 50
KEYS h[ae]llo    # hello or hallo
```

## Building and running

Development run:

```sh
cargo run
```

Release build and run:

```sh
cargo build --release
./target/release/kvns
```

Or use the `Makefile`:

```sh
make run
make build
make release
```

## Container usage (Podman)

Build a local image:

```sh
make podman-build IMAGE=kvns:local
```

Run directly:

```sh
make podman-run IMAGE=kvns:local
```

Use `podman compose` with `docker-compose.yaml`:

```sh
make podman-compose-up
make podman-compose-logs
make podman-compose-down
```

Push a multi-arch image to GHCR:

```sh
make podman-login-ghcr GHCR_USER="<github-user>" GHCR_TOKEN="<github-token>"
make podman-push-ghcr GHCR_IMAGE="ghcr.io/<owner>/<repo>" TAG="v0.3.0"
```

Notes:

- `podman-push-ghcr` builds and pushes `linux/amd64,linux/arm64` by default
- Set `PLATFORMS` to override target platforms
- Set `PUSH_LATEST=false` to skip publishing `latest`

## Configuration

All settings are read from environment variables at startup.

| Variable | Default | Description |
| --- | --- | --- |
| `KVNS_LOG` | `info` | Log level filter (e.g. `debug`, `warn`, `error`, or `kvns=debug`) |
| `KVNS_HOST` | `0.0.0.0` | Interface to listen on |
| `KVNS_PORT` | `6480` | RESP listener port |
| `KVNS_MEMORY_LIMIT` | `1073741824` | Max memory in bytes (1 GiB). When set, kvns caps it at 70% of detected host RAM |
| `KVNS_NS_MEMORY_LIMIT` | *(unset)* | Per-namespace memory quotas as comma-separated `namespace:size` pairs (e.g. `tenantA:256Mi,tenantB:1Gi`) |
| `KVNS_METRICS_HOST` | `0.0.0.0` | Metrics and probe listener host |
| `KVNS_METRICS_PORT` | `9090` | Metrics and probe listener port (`/metrics`, `/healthz`, `/readyz`) |
| `KVNS_DATA_DIR` | `kvns-data` | Directory for incremental WAL persistence and cold tiered storage via `fjall`. Set to `none`, `off`, or empty to disable WAL persistence. |
| `KVNS_WAL_SYNC` | `buffer` | Durability mode for `KVNS_DATA_DIR`: `buffer` (OS page cache), `sync_data`, or `sync_all`. |
| `KVNS_PERSIST_PATH` | *(unset)* | Optional periodic snapshot file path; used when `KVNS_DATA_DIR` is disabled or unset alongside `KVNS_PERSIST_PATH` |
| `KVNS_PERSIST_INTERVAL` | `300` | Seconds between automatic snapshot flushes when `KVNS_PERSIST_PATH` is used |
| `KVNS_SHARED_VALUES` | `true` | When `true`, entry values are stored via `Arc` so persistence snapshots clone pointers instead of payload bytes. See [Value sharing](#value-sharing). |
| `KVNS_EVICTION_POLICY` | `none` | Global eviction policy: `none`, `lfu`, `mfu`, `ear`, `tier-lfu`, or `tier-mfu`. An unrecognized value aborts startup. |
| `KVNS_EVICTION_THRESHOLD` | `1.0` | Fraction of memory limit (0.0-1.0) at which eviction starts |
| `KVNS_NS_EVICTION` | *(unset)* | Per-namespace policy overrides, e.g. `ns1:lfu,ns2:mfu`. An unrecognized policy aborts startup. |
| `KVNS_SHARD_COUNT` | `4 * CPU cores` | Number of keyspace lock shards |
| `KVNS_MAX_CLIENTS` | `10000` | Maximum concurrent client connections accepted |
| `KVNS_MAX_RESP_ARGS` | `1024` | Maximum number of arguments/elements accepted in one RESP command |
| `KVNS_MAX_RESP_BULK_LEN` | `16777216` | Maximum bytes allowed for a single RESP bulk string |
| `KVNS_MAX_RESP_INLINE_LEN` | `65536` | Maximum bytes allowed for a RESP inline/header line |
| `KVNS_MAX_RESP_CMD_BYTES` | `33554432` | Maximum aggregate payload bytes accepted across all arguments of one RESP command |
| `KVNS_IDLE_TIMEOUT` | `300` | Seconds before an idle non-subscriber connection is closed (`0` disables) |
| `KVNS_WRITE_TIMEOUT` | `30` | Seconds before a stalled client write closes the connection (`0` disables) |
| `KVNS_SHUTDOWN_DRAIN_SECS` | `15` | Seconds to wait for active connections to drain on `SIGTERM`/`SIGINT` (`0` disables draining) |
| `KVNS_ENABLE_DEBUG` | `false` | Opt-in flag to enable the `DEBUG` command |
| `KVNS_REQUIREPASS` | *(unset)* | Admin password for `AUTH` and `HELLO ... AUTH` with access to all namespaces |
| `KVNS_NS_TOKENS` | *(unset)* | Comma-separated `namespace:token` pairs that pin authenticated connections to a single namespace |
| `KVNS_TLS_CERT` | *(unset)* | Path to PEM certificate chain to enable TLS (requires `KVNS_TLS_KEY`) |
| `KVNS_TLS_KEY` | *(unset)* | Path to PEM private key to enable TLS (requires `KVNS_TLS_CERT`) |
| `KVNS_REPLICAOF` | *(unset)* | Start as an async replica of `host:port` (equivalent to running `REPLICAOF host port` on startup) |
| `KVNS_REPLICA_AUTH` | *(unset)* | Password used by a replica to authenticate with its primary (falls back to `KVNS_REQUIREPASS`) |
| `KVNS_REPL_BACKLOG_MAX_BYTES` | `67108864` | Maximum memory size of the primary replication backlog in bytes (`0` disables the byte cap) |
| `KVNS_REPL_BACKLOG_MAX_OPS` | `500000` | Maximum number of operations retained in the primary replication backlog |
| `KVNS_CLUSTER_ENABLED` | `false` | Enable Redis Cluster slot sharding (16,384 CRC16 hash slots, `-MOVED`/`-ASK`/`-CROSSSLOT` routing) |
| `KVNS_CLUSTER_NODE_ID` | *(auto)* | Stable cluster node identifier (defaults to a generated hex ID) |
| `KVNS_CLUSTER_ANNOUNCE_IP` | `KVNS_HOST` | Hostname or IP advertised to clients in `CLUSTER SLOTS`/`NODES` and redirects |
| `KVNS_CLUSTER_ANNOUNCE_PORT` | `KVNS_PORT` | Port advertised to clients in `CLUSTER SLOTS`/`NODES` and redirects |
| `KVNS_MIGRATION_BATCH_KEYS` | `128` | Number of keys transferred per `KVNS.IMPORT_BATCH` during online slot migration |
| `KVNS_MIGRATION_RATE_LIMIT_BYTES` | `0` | Optional per-second byte cap for background slot migration (`0` disables throttling) |
| `KVNS_INTERNODE_TLS` | `false` | Enable TLS for inter-node replication (`KVNS.SYNC`) and slot migration connections |
| `KVNS_INTERNODE_CA_CERT` | *(unset)* | Path to PEM CA certificate bundle used to verify peer nodes when `KVNS_INTERNODE_TLS=true` |
| `KVNS_RAFT_CONFIG` | | Path to the shared JSON cluster layout for Raft HA |
| `KVNS_RAFT_NODE_ID` | | Positive numeric voter ID in the layout |
| `KVNS_RAFT_LISTEN` | | Private address for incoming Raft RPCs, such as `0.0.0.0:7480` |
| `KVNS_RAFT_TOKEN` | | Shared Raft peer secret with at least 32 non-space ASCII characters |
| `KVNS_RAFT_FORWARD` | `false` | Forward Raft data commands from followers or other shards to the shard leader over the Raft RPC channel instead of returning `-MOVED` |
| `KVNS_RAFT_TLS_CA` | | PEM CA bundle for verifying HTTPS Raft peers |
| `KVNS_RAFT_TLS_CERT` | | PEM server certificate for the Raft RPC listener |
| `KVNS_RAFT_TLS_KEY` | | PEM private key for the Raft RPC listener |

Examples:

```sh
# Custom port + memory limit
KVNS_PORT=6379 KVNS_MEMORY_LIMIT=536870912 cargo run

# Enable persistence
KVNS_PERSIST_PATH=/var/lib/kvns/db.rkyv KVNS_PERSIST_INTERVAL=60 cargo run

# Enable LFU eviction at 80% memory usage
KVNS_EVICTION_POLICY=lfu KVNS_EVICTION_THRESHOLD=0.8 cargo run

# Override one namespace to MFU while global policy is LFU
KVNS_EVICTION_POLICY=lfu KVNS_NS_EVICTION=cache:mfu cargo run

# Tune keyspace shard count
KVNS_SHARD_COUNT=64 cargo run
```

Memory limit behavior:

- If `KVNS_MEMORY_LIMIT` is unset, kvns uses the default `1073741824` bytes (1 GiB)
- If `KVNS_MEMORY_LIMIT` is set above 70% of detected host RAM, kvns clamps it to that 70% cap
- If `KVNS_MEMORY_LIMIT=0`, kvns uses the same 70% cap directly
- If host memory cannot be detected, kvns keeps the configured value; `0` falls back to the 1 GiB default

## Eviction

When a write would exceed the effective `KVNS_MEMORY_LIMIT`, kvns either rejects it with OOM or evicts keys depending on policy.

| Policy | Description |
| --- | --- |
| `none` | No eviction (default). Writes beyond limit return an error. |
| `lfu` | Least-frequently-used: evict lowest-hit keys first. |
| `mfu` | Most-frequently-used: evict highest-hit keys first. |
| `ear` | Expire-after-read: keys are deleted on the next background sweep after being read. Aliases: `expire_after_read`, `expireafterread`. |
| `tier-lfu` | Least-frequently-used tiering: demote lowest-hit keys from RAM to disk (`KVNS_DATA_DIR`) instead of deleting them, and promote them back on access. |
| `tier-mfu` | Most-frequently-used tiering: demote highest-hit keys from RAM to disk (`KVNS_DATA_DIR`) instead of deleting them, and promote them back on access. |

`KVNS_EVICTION_THRESHOLD` controls when eviction begins. With `1.0` (default), eviction starts only at full configured capacity. Lower values (for example `0.8`) start eviction earlier.

`KVNS_NS_EVICTION` supports comma-separated `namespace:policy` overrides. Eviction is namespace-scoped: a write in one namespace never evicts keys from another namespace.

An unrecognized policy in `KVNS_EVICTION_POLICY` or `KVNS_NS_EVICTION` is a fatal error: kvns logs the offending value and exits rather than starting up with eviction silently disabled. For example, `KVNS_EVICTION_POLICY=lru` (not a valid policy) aborts startup with:

```
ERROR kvns: invalid configuration: invalid KVNS_EVICTION_POLICY "lru"; expected one of: none, lfu, mfu, ear, tier-lfu, tier-mfu
```

## Persistence

By default, kvns enables incremental WAL persistence and cold-tier storage in `KVNS_DATA_DIR` (`kvns-data` locally, `/data/kvns` in the container image) using [`fjall`](https://github.com/fjall-rs/fjall) with `rkyv`-encoded values.

- Mutations are written incrementally to the WAL; `KVNS_WAL_SYNC` selects `buffer` (default), `sync_data`, or `sync_all`.
- On startup, kvns recovers keys from `KVNS_DATA_DIR` and drops expired entries.
- When `tier-lfu` or `tier-mfu` eviction is active, evicted keys are demoted to disk instead of deleted and promoted transparently on access.
- On clean shutdown (`SIGINT`/`SIGTERM`), kvns flushes the WAL to disk.
- To run purely in memory, set `KVNS_DATA_DIR=none` (or `off` / empty).

Alternatively, if `KVNS_PERSIST_PATH` is set (and `KVNS_DATA_DIR` is not explicitly set), kvns periodically snapshots the full store to a single `rkyv` file every `KVNS_PERSIST_INTERVAL` seconds using atomic rename (`*.tmp`), and flushes on clean shutdown.

## Security

- **Admin password (`KVNS_REQUIREPASS`)**: Requires `AUTH <password>` or `HELLO <proto> AUTH default <password>` before running commands. Grants access to all namespaces and admin commands.
- **Namespace-pinned tokens (`KVNS_NS_TOKENS`)**: Accepts comma-separated `namespace:token` pairs. Clients authenticated with a namespace token are strictly confined to that namespace: all key arguments are transparently prefixed with `<namespace>/`, `KEYS`/`SCAN`/`DBSIZE` are scoped to that namespace, and admin commands (`FLUSHDB`, `FLUSHALL`, `CONFIG`, `DEBUG`) return `-NOPERM`.
- **TLS (`KVNS_TLS_CERT`, `KVNS_TLS_KEY`)**: Both must be set to PEM file paths to enable TLS via `tokio-rustls` (supported on both Linux and macOS; on Linux, enabling TLS automatically selects the Tokio TLS listener). Send `SIGHUP` on Unix to reload rotated certificates without restarting.

### Value sharing

The periodic persistence flush needs a consistent snapshot of the store. By default (`KVNS_SHARED_VALUES=true`), entry values are held via `Arc` so the snapshot step is a pointer-bump rather than a deep byte copy. In exchange each write allocates a small Arc header.

| `KVNS_SHARED_VALUES` | Write throughput | Max latency during snapshot |
| --- | --- | --- |
| `true` *(default)* | ~3–5% lower | Roughly flat regardless of store size |
| `false` | Baseline | Spikes proportional to store size while the snapshot clones |

Set `KVNS_SHARED_VALUES=false` when persistence is disabled or when raw write throughput matters more than snapshot-time tail latency. The flag is read once at startup; changing it requires a restart.

## Metrics and Health Probes

kvns exposes Prometheus metrics and Kubernetes health probes on `http://<KVNS_METRICS_HOST>:<KVNS_METRICS_PORT>`:

- `GET /metrics`: Prometheus scrape endpoint
- `GET /healthz`: Liveness probe (`200 OK`)
- `GET /readyz`: Readiness probe (`200 OK` once recovery finishes, the RESP listener is bound, and cluster topology is healthy when cluster mode is enabled; `503 Service Unavailable` during startup recovery, uninitialized cluster state, and shutdown draining)

| Metric | Type | Labels | Description |
| --- | --- | --- | --- |
| `kvns_keys_total` | Gauge | `namespace` | Current live key count per namespace |
| `kvns_memory_used_bytes` | Gauge | `namespace` | Current memory used per namespace |
| `kvns_memory_used_bytes_total` | Gauge | - | Total memory used across all namespaces |
| `kvns_memory_limit_bytes` | Gauge | - | Configured memory limit |
| `kvns_namespace_memory_limit_bytes` | Gauge | `namespace` | Configured per-namespace memory quota |
| `kvns_commands_total` | Counter | `command`, `status` | Total commands processed (`ok` or `error`) |
| `kvns_command_duration_seconds` | Histogram | `command` | Command processing latency in seconds |
| `kvns_oom_rejections_total` | Counter | - | Write commands rejected due to `KVNS_MEMORY_LIMIT` |
| `kvns_keyspace_lookups_total` | Counter | `namespace`, `result` | Keyspace read lookups (`hit` or `miss`) |
| `kvns_evictions_total` | Counter | `namespace` | Total keys evicted per namespace |
| `kvns_ear_evictions_total` | Counter | `namespace` | Total keys deleted by the ExpireAfterRead background sweep |
| `kvns_expirations_total` | Counter | `namespace`, `mode` | Total keys expired (`active` wheel or `lazy` on access) |
| `kvns_cold_keys_total` | Gauge | `namespace` | Current number of keys spilled to cold disk storage per namespace |
| `kvns_tier_demotions_total` | Counter | `namespace` | Total keys demoted from RAM to cold disk storage |
| `kvns_tier_promotions_total` | Counter | `namespace` | Total keys promoted from cold disk storage back to RAM |
| `kvns_wal_errors_total` | Counter | `op` | WAL and cold-store I/O errors (`put`, `update`, `remove`, `spill`, `get`, `flush`, `clear`) |
| `kvns_wal_operation_duration_seconds` | Histogram | `op` | WAL and cold-store operation latency in seconds |
| `kvns_auth_attempts_total` | Counter | `result` | Authentication attempts (`admin`, `namespace`, `invalid`) |
| `kvns_auth_rejections_total` | Counter | `reason` | Rejected commands due to auth or ACL (`noauth`, `noperm`) |
| `kvns_tls_handshakes_total` | Counter | `result` | TLS handshakes (`ok` or `error`) |
| `kvns_tls_reloads_total` | Counter | `result` | TLS certificate reloads on `SIGHUP` (`ok` or `error`) |
| `kvns_connections_active` | Gauge | - | Current active client connections |
| `kvns_connections_accepted_total` | Counter | - | Total accepted client connections |
| `kvns_connections_rejected_total` | Counter | `reason` | Total rejected connections (`max_clients`) |
| `kvns_connection_errors_total` | Counter | `reason` | Connection errors and disconnects (`parse_error`, `buffer_limit`, `idle_timeout`, `write_timeout`, `read_error`, `write_error`) |
| `kvns_pubsub_channels` | Gauge | - | Current active pub/sub channels |
| `kvns_pubsub_patterns` | Gauge | - | Current active pub/sub patterns |
| `kvns_pubsub_messages_total` | Counter | `status` | Pub/sub messages (`delivered` or `dropped`) |
| `kvns_replication_offset` | Gauge | - | Current monotonic replication offset |
| `kvns_replication_connected` | Gauge | - | Whether this replica is currently connected to its primary (`1` or `0`) |
| `kvns_replication_replicas_connected` | Gauge | - | Number of active replicas currently syncing from this primary |
| `kvns_replication_lag_ops` | Gauge | `replica_id` | Replication lag in operations per connected replica |
| `kvns_replication_backlog_bytes` | Gauge | - | Approximate memory size of the primary replication backlog in bytes |
| `kvns_replication_backlog_ops` | Gauge | - | Number of operations currently retained in the primary replication backlog |
| `kvns_replication_full_syncs_total` | Counter | - | Total full snapshot syncs served to replicas |
| `kvns_replication_partial_syncs_total` | Counter | - | Total partial delta sync batches served to replicas |
| `kvns_cluster_state` | Gauge | - | Cluster health state (`1` = ok, `0` = fail) |
| `kvns_cluster_topology_epoch` | Gauge | - | Current cluster topology version epoch |
| `kvns_cluster_slots_assigned` | Gauge | - | Total hash slots assigned across the cluster (out of 16,384) |
| `kvns_cluster_slots_owned` | Gauge | - | Hash slots owned by this node |
| `kvns_cluster_nodes_total` | Gauge | `role` | Number of known cluster nodes (`primary` or `replica`) |
| `kvns_cluster_redirects_total` | Counter | `type` | Cluster redirects and slot errors (`moved`, `ask`, `crossslot`) |
| `kvns_cluster_slot_migrations_active` | Gauge | - | Number of in-flight slot migrations |
| `kvns_cluster_slot_migrations_total` | Counter | `direction`, `result` | Completed slot migrations (`out`/`in`, `ok`/`error`) |
| `kvns_cluster_slot_migration_keys_total` | Counter | `direction` | Keys transferred during slot migrations (`out`/`in`) |
| `kvns_cluster_slot_migration_bytes_total` | Counter | `direction` | Bytes transferred during slot migrations (`out`/`in`) |
| `kvns_cluster_slot_migration_duration_seconds` | Histogram | `direction` | Individual slot migration duration in seconds (`out`/`in`) |

Per-namespace gauges are created on first write and are set to `0` when the last key in a namespace is removed.

## Cluster Mode and Rebalancing

### Local 3-node cluster with Docker Compose or Podman Compose

Stand up a 3-node sharded cluster locally with `docker-compose.cluster.yaml`:

```sh
# Podman Compose
make cluster-up

# Or Docker Compose
docker compose -f docker-compose.cluster.yaml up -d --build
```

This starts three primary nodes (`node1` on `6481`, `node2` on `6482`, `node3` on `6483`, with Prometheus/probes on `9091`, `9092`, `9093`) and runs a one-shot `kvns-cluster-init` container that waits for all nodes and assigns the 16,384 hash slots evenly across them. Connect with any Redis Cluster client:

```sh
redis-cli -c -p 6481 CLUSTER INFO
redis-cli -c -p 6481 SET app/hello world
```

Tear down the cluster:

```sh
make cluster-down
```

### Kubernetes (Helm)

The chart in `charts/kvns` supports both `standalone` and `cluster` modes:

```sh
# Standalone deployment
helm install kvns ./charts/kvns --namespace cache --create-namespace

# 3-node sharded cluster with automatic slot initialization
helm install kvns ./charts/kvns --namespace cache --create-namespace \
  --set mode=cluster \
  --set cluster.nodes=3

# Three-voter Raft HA shard
helm install kvns ./charts/kvns --namespace cache --create-namespace \
  --set mode=cluster \
  --set raft.enabled=true \
  --set raft.shards=1 \
  --set raft.existingSecret=kvns-raft

# Enable encrypted Raft peer traffic with a CA and server certificate secret
# Add --set raft.tls.enabled=true --set raft.tls.existingSecret=kvns-raft-tls

# Cluster with auth, TLS, inter-node TLS, and Prometheus ServiceMonitor
helm install kvns ./charts/kvns --namespace cache --create-namespace \
  --set mode=cluster \
  --set auth.enabled=true \
  --set auth.existingSecret=kvns-auth \
  --set tls.enabled=true \
  --set tls.existingSecret=kvns-tls \
  --set tls.internodeTls=true \
  --set metrics.serviceMonitor.enabled=true
```

### Manual setup and rebalancing

Enable horizontal write sharding by starting each node with `KVNS_CLUSTER_ENABLED=true`, a unique `KVNS_CLUSTER_NODE_ID`, and its reachable `KVNS_CLUSTER_ANNOUNCE_IP` / `KVNS_CLUSTER_ANNOUNCE_PORT`.

Assign the initial topology across all nodes with `CLUSTERX SETNODES`:

```sh
TOPO=$(cat <<'EOF'
node1 127.0.0.1 6480 master - 0-8191
node2 127.0.0.1 6481 master - 8192-16383
EOF
)
for port in 6480 6481; do
  redis-cli -p "$port" CLUSTERX SETNODES "$TOPO" 1
done
```

Standard Redis Cluster clients (`redis-cli -c`, `redis-py`, `go-redis`, `ioredis`, `fred`) automatically discover the topology via `CLUSTER SLOTS` / `CLUSTER SHARDS` and follow `-MOVED` and `-ASK` redirects. Use `{hash-tag}` in keys (such as `tenant/{user:42}/profile` and `tenant/{user:42}/prefs`) to co-locate multi-key operations, `MULTI`/`EXEC` transactions, and Lua scripts on the same slot.

To scale out after adding a new primary node to the topology, rebalance slots online with zero downtime:

```sh
kvns --rebalance --seed 127.0.0.1:6480
```

To drain all slots off a primary before removing it from the cluster:

```sh
kvns --rebalance --seed 127.0.0.1:6480 --drain node2
```

### Raft high availability

A Raft shard elects its own leader, confirms reads with a majority of its voters, and commits writes through a majority. A three-voter shard can continue after losing one voter. An isolated old leader cannot acknowledge a new write or serve a stale read. A `TRYAGAIN` response means the operation may still commit, so do not blindly retry non-idempotent commands such as `INCR`.

```sh
export KVNS_RAFT_TOKEN=$(openssl rand -hex 32)
make raft-up
redis-cli -c -p 6481 SET counter 0
redis-cli -c -p 6482 INCR counter
make raft-down
```

For your own topology, start from `raft.local.json`. Give each shard a contiguous slot range and an odd number of voters, at least three. Share the layout and peer token across all voters, assign each process its own ID and persistent data directory, and put voters in separate failure domains. Use HTTPS RPC origins with `KVNS_RAFT_TLS_CA`, `KVNS_RAFT_TLS_CERT`, and `KVNS_RAFT_TLS_KEY` to protect the bearer token and replicated data in transit. The certificate must cover the hostname in the voter's RPC origin. Use plain HTTP only on private trusted networks, such as the local Compose setup. Configure client RESP TLS separately.

Keep each voter's disk across restarts. Do not start a voter with a blank or rolled-back disk under an existing node ID. If a disk cannot be recovered, copy data from the surviving quorum into a fresh cluster. Static membership also means endpoint, slot, and membership changes require a new cluster. Move existing data explicitly when upgrading from the legacy controller and replica topologies.

The Raft data commands are `GET`, `SET` (including `EX`, `PX`, `EXAT`, `PXAT`, `NX`, `XX`, `GET`, and `KEEPTTL`), `EXPIRE` (including `NX`, `XX`, `GT`, and `LT`), `SCAN`, `DEL` (single-key or multi-key within the same shard), `INCR`, `INCRBY`, and `CAS key [expected] value`. `CAS` returns `1` if it replaces the expected value (or creates an absent key when `expected` is omitted), otherwise `0`. Set `KVNS_RAFT_FORWARD=true` (or `raft.forward=true` in Helm) to forward commands arriving at followers or non-owning shards to the shard leader instead of returning `-MOVED`, enabling non-cluster clients behind a single Kubernetes Service. Reads use quorum-confirmed read indexes and applied state without appending log entries. The regular memory limits, namespace quotas, and eviction policies do not apply to the Raft state machine. Snapshots are buffered in memory without a size cap and installation can require multiple times the shard's data size, so size each voter for its shard's snapshots as well as its workload. Use primary-only cluster mode for online slot migration and the broader Redis command set.

## Quick smoke test

```sh
# Start kvns (WAL persistence enabled by default in ./kvns-data)
cargo run &

# Write namespaced and default keys
redis-cli -p 6480 SET db1/x 42
redis-cli -p 6480 SET db2/x 99
redis-cli -p 6480 SET counter 0
redis-cli -p 6480 INCR counter

# Query data
redis-cli -p 6480 GET db1/x
redis-cli -p 6480 KEYS "db*/*"
redis-cli -p 6480 SCAN 0 MATCH "db*/*" COUNT 100

# Inspect metrics
curl -s http://localhost:9090/metrics | grep -E '^kvns_(memory|keys|evictions)'
```

## Running tests and checks

```sh
cargo test
make lint
make fmt-check
```

### Jepsen

Run the containerized single-node, slot migration, and Raft HA tests with Docker Compose:

```sh
make jepsen-smoke
make jepsen-migration
make jepsen-ha
make jepsen-down
```

Podman users can set `JEPSEN_COMPOSE='podman compose'`. The harness uses isolated test networks, disposable volumes, and network administration capabilities for fault injection. `jepsen-down` removes those volumes; keep `jepsen/store/` to inspect histories, checker results, and node logs. Set `JEPSEN_SEED` and `JEPSEN_TIME` to vary runs. The crash test uses `SIGKILL`, not a simulated power failure. The HA test isolates a Raft leader from its peers while keeping it reachable by clients. Jepsen reports incomplete fault coverage as inconclusive.

## Benchmarking

Run Criterion hot-path microbenchmarks (RESP parsing, command dispatch, `rkyv` serialization, and `fjall` cold-tier I/O):

```sh
make bench
```

Run end-to-end `memtier_benchmark` profiles against kvns:

```sh
make benchmark
```

Notes:

- Output artifacts are written under `/tmp/kvns-bench-*` (or `BENCH_DIR` if set)

## Benchmark results

### Test environment

| | |
| --- | --- |
| **Machine** | Apple M4 (10-core) |
| **RAM** | 16 GiB |
| **OS** | macOS 26.3 |
| **Profile length** | 60 s per memtier profile |
| **Bench command** | `./scripts/benchmark_kvns.sh` |

Numbers are single-run samples on a development laptop and move ±10% run-to-run with thermal/load state; treat them as order-of-magnitude.

### Value sharing trade-off

`KVNS_SHARED_VALUES` (see [Value sharing](#value-sharing)) controls whether entry values are held via `Arc` so persistence snapshots clone pointers rather than bytes.  Throughput impact is small; the payoff is in tail latency during a snapshot.

Memtier direct profile (`-c 20 -t 8 -d 256 --test-time=60 --ratio 1:0 / 0:1`):

| Config | Direct SET ops/sec | Direct GET ops/sec | Pipe SET ops/sec | Pipe GET ops/sec |
| --- | ---: | ---: | ---: | ---: |
| pre-changes baseline | 137,011 | 165,179 | 446,548 | 1,541,850 |
| `KVNS_SHARED_VALUES=false` | 136,890 | 165,472 | 458,047 | 1,484,701 |
| `KVNS_SHARED_VALUES=true` (default) | 137,392 | 163,713 | 432,061 | 1,434,068 |

Persist-stall scenario (200k × 256-byte keys pre-loaded, `KVNS_PERSIST_INTERVAL=2`, `-c 50 -P 1`, so individual request stalls aren't masked by pipelining):

| Config | SET ops/sec | p50 ms | p99 ms | **max ms** |
| --- | ---: | ---: | ---: | ---: |
| `KVNS_SHARED_VALUES=false` | 101,368 | 0.26 | 0.32 | **16.18** |
| `KVNS_SHARED_VALUES=true`  | 101,420 | 0.26 | 0.32 | **6.94** |

Same throughput either way; max latency during a snapshot flush drops by ~58% with shared values because the persist task deep-copies Arc refcounts instead of payload bytes.

Key takeaways:

- `KVNS_SHARED_VALUES=true` costs about 0-3% direct throughput but cuts persist-snapshot max latency by more than half.
