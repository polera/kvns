mod bitmap;
mod cluster;
mod expiry;
mod generic;
mod geo;
mod glob;
mod hash;
mod hll;
mod list;
mod lua_script;
mod parquet;
mod pubsub;
mod server;
mod set;
mod stream;
mod string;
#[cfg(test)]
mod tests;
mod tx;
mod zset;

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use tokio::sync::mpsc;

use crate::auth::{AuthConfig, AuthOutcome};

pub use expiry::run_ear_sweep;
pub(crate) use glob::glob_match;
pub(crate) use pubsub::encode_pubsub_message;

use bitmap::{cmd_bitcount, cmd_bitop, cmd_getbit, cmd_setbit};
use cluster::{
    cmd_asking, cmd_cluster, cmd_clusterx, cmd_kvns_import_batch, cmd_kvns_migrate_state,
    cmd_readonly, cmd_readwrite,
};
use generic::{
    cmd_copy, cmd_del, cmd_exists, cmd_expire, cmd_expireat, cmd_expiretime, cmd_keys, cmd_object,
    cmd_persist, cmd_pexpire, cmd_pexpireat, cmd_pexpiretime, cmd_pttl, cmd_rename, cmd_renamenx,
    cmd_scan, cmd_touch, cmd_ttl, cmd_type, cmd_unlink,
};
use geo::{cmd_geoadd, cmd_geodist, cmd_geopos, cmd_geosearch};
use hash::{
    cmd_hdel, cmd_hexists, cmd_hget, cmd_hgetall, cmd_hincrby, cmd_hincrbyfloat, cmd_hkeys,
    cmd_hlen, cmd_hmget, cmd_hrandfield, cmd_hset, cmd_hvals,
};
use hll::{cmd_pfadd, cmd_pfcount, cmd_pfmerge};
use list::{
    cmd_blpop, cmd_brpop, cmd_lindex, cmd_linsert, cmd_llen, cmd_lmove, cmd_lpop, cmd_lpos,
    cmd_lpush, cmd_lpushx, cmd_lrange, cmd_lrem, cmd_lset, cmd_ltrim, cmd_rpop, cmd_rpush,
    cmd_rpushx,
};
use lua_script::{cmd_eval, cmd_evalsha, cmd_script};
use parquet::{cmd_pq_append, cmd_pq_get, cmd_pq_meta, cmd_pq_schema, cmd_pq_select, cmd_pq_set};
use pubsub::{cmd_psubscribe, cmd_publish, cmd_punsubscribe, cmd_subscribe, cmd_unsubscribe};
use server::{
    cmd_bgsave, cmd_client, cmd_command, cmd_config, cmd_dbsize, cmd_debug, cmd_flushall,
    cmd_flushdb, cmd_hello, cmd_info, cmd_kvns_sync, cmd_lastsave, cmd_latency, cmd_replicaof,
    cmd_reset, cmd_role, cmd_save, cmd_select, cmd_slowlog, cmd_wait,
};
use set::{
    cmd_sadd, cmd_scard, cmd_sdiff, cmd_sdiffstore, cmd_sinter, cmd_sinterstore, cmd_sismember,
    cmd_smembers, cmd_smismember, cmd_smove, cmd_spop, cmd_srandmember, cmd_srem, cmd_sunion,
    cmd_sunionstore,
};
use stream::{
    cmd_xack, cmd_xadd, cmd_xdel, cmd_xgroup, cmd_xlen, cmd_xpending, cmd_xrange, cmd_xread,
    cmd_xreadgroup, cmd_xrevrange, cmd_xtrim,
};
use string::{
    cmd_append, cmd_decr, cmd_decrby, cmd_get, cmd_getdel, cmd_getex, cmd_getrange, cmd_getset,
    cmd_incr, cmd_incrby, cmd_incrbyfloat, cmd_mget, cmd_mset, cmd_msetnx, cmd_set, cmd_setnx,
    cmd_setrange, cmd_strlen,
};
use tx::{cmd_discard, cmd_exec, cmd_multi, cmd_unwatch, cmd_watch, validate_queue_command};
use zset::{
    cmd_zadd, cmd_zcard, cmd_zcount, cmd_zincrby, cmd_zlexcount, cmd_zmscore, cmd_zpopmax,
    cmd_zpopmin, cmd_zrandmember, cmd_zrange, cmd_zrangebylex, cmd_zrangebyscore, cmd_zrank,
    cmd_zrem, cmd_zremrangebylex, cmd_zremrangebyrank, cmd_zremrangebyscore, cmd_zrevrange,
    cmd_zrevrangebyscore, cmd_zrevrank, cmd_zscore,
};

use crate::pubsub::{PUBSUB_CHANNEL_CAPACITY, PubSubHub, PubSubMessage};
use crate::resp::{
    append_array_header, append_null, resp_err, resp_err_noauth, resp_err_noperm,
    resp_err_wrongpass, resp_ok, resp_pong,
};
use crate::store::{Db, Store, WatchStamp};

const MAX_STRING_SIZE: usize = 512 * 1024 * 1024;
const MAX_RANDMEMBER_COUNT: usize = 100_000;
const MAX_MULTI_QUEUED_CMDS: usize = 10_000;
const MAX_MULTI_QUEUED_BYTES: usize = 32 * 1024 * 1024;
const MAX_CLIENT_NAME_LEN: usize = 1024;
const MAX_DEBUG_SLEEP_SECS: f64 = 300.0;

pub(crate) struct MultiState {
    pub queued: Vec<Vec<Vec<u8>>>,
    pub queued_bytes: usize,
    pub error: bool,
}

impl MultiState {
    pub(super) fn new() -> Self {
        Self {
            queued: Vec::new(),
            queued_bytes: 0,
            error: false,
        }
    }
}

pub struct ConnState {
    pub resp_version: u8,
    pub client_name: Option<Vec<u8>>,
    pub client_id: u64,
    pub enable_debug: bool,
    pub auth: Option<Arc<AuthConfig>>,
    pub authenticated: bool,
    pub pinned_namespace: Option<String>,
    pub(crate) multi_state: Option<MultiState>,
    pub(crate) watched: HashMap<(String, String), WatchStamp>,
    pub(crate) pubsub_tx: Option<mpsc::Sender<PubSubMessage>>,
    pub(crate) pubsub_rx_slot: Option<mpsc::Receiver<PubSubMessage>>,
    pub subscribed_channels: HashSet<String>,
    pub subscribed_patterns: HashSet<String>,
    pub asking: bool,
    pub readonly: bool,
}

impl ConnState {
    #[cfg(test)]
    pub fn new(id: u64) -> Self {
        Self::with_debug(id, false)
    }

    #[cfg(test)]
    pub(crate) fn with_debug(id: u64, enable_debug: bool) -> Self {
        Self {
            resp_version: 2,
            client_name: None,
            client_id: id,
            enable_debug,
            auth: None,
            authenticated: true,
            pinned_namespace: None,
            multi_state: None,
            watched: HashMap::new(),
            pubsub_tx: None,
            pubsub_rx_slot: None,
            subscribed_channels: HashSet::new(),
            subscribed_patterns: HashSet::new(),
            asking: false,
            readonly: false,
        }
    }

    pub(crate) fn for_script(
        id: u64,
        enable_debug: bool,
        auth: Option<Arc<AuthConfig>>,
        pinned_namespace: Option<String>,
    ) -> Self {
        Self {
            resp_version: 2,
            client_name: None,
            client_id: id,
            enable_debug,
            auth,
            authenticated: true,
            pinned_namespace,
            multi_state: None,
            watched: HashMap::new(),
            pubsub_tx: None,
            pubsub_rx_slot: None,
            subscribed_channels: HashSet::new(),
            subscribed_patterns: HashSet::new(),
            asking: false,
            readonly: false,
        }
    }

    pub fn with_config(id: u64, enable_debug: bool, auth: Arc<AuthConfig>) -> Self {
        let authenticated = !auth.is_enabled();
        Self {
            resp_version: 2,
            client_name: None,
            client_id: id,
            enable_debug,
            auth: Some(auth),
            authenticated,
            pinned_namespace: None,
            multi_state: None,
            watched: HashMap::new(),
            pubsub_tx: None,
            pubsub_rx_slot: None,
            subscribed_channels: HashSet::new(),
            subscribed_patterns: HashSet::new(),
            asking: false,
            readonly: false,
        }
    }

    pub(crate) fn pubsub_sender(&mut self) -> mpsc::Sender<PubSubMessage> {
        if let Some(tx) = &self.pubsub_tx {
            return tx.clone();
        }
        let (tx, rx) = mpsc::channel(PUBSUB_CHANNEL_CAPACITY);
        self.pubsub_tx = Some(tx.clone());
        self.pubsub_rx_slot = Some(rx);
        tx
    }

    pub(crate) fn in_pubsub(&self) -> bool {
        !self.subscribed_channels.is_empty() || !self.subscribed_patterns.is_empty()
    }
}

// ── Namespace key parsing ─────────────────────────────────────────────────────

fn parse_ns_key(raw: &[u8]) -> (std::borrow::Cow<'_, str>, std::borrow::Cow<'_, str>) {
    use std::borrow::Cow;
    match std::str::from_utf8(raw) {
        Ok(s) => match s.find('/') {
            Some(pos) => (Cow::Borrowed(&s[..pos]), Cow::Borrowed(&s[pos + 1..])),
            None => (Cow::Borrowed("default"), Cow::Borrowed(s)),
        },
        Err(_) => {
            // Non-UTF-8 key: rare, fall back to lossy conversion.
            let s = String::from_utf8_lossy(raw).into_owned();
            match s.find('/') {
                Some(pos) => {
                    let key = s[pos + 1..].to_owned();
                    let ns = s[..pos].to_owned();
                    (Cow::Owned(ns), Cow::Owned(key))
                }
                None => (Cow::Borrowed("default"), Cow::Owned(s)),
            }
        }
    }
}

/// i64::MIN is 20 chars including the leading '-'; 21 bytes is sufficient.
pub(crate) fn i64_to_bytes(n: i64) -> Vec<u8> {
    use std::io::Write;
    let mut buf = [0u8; 21];
    let mut cur = std::io::Cursor::new(&mut buf[..]);
    write!(cur, "{n}").expect("i64 always formats without error");
    let len = cur.position() as usize;
    buf[..len].to_vec()
}

// ── OOM helper ────────────────────────────────────────────────────────────────

fn normalize_range(len: usize, start_i: i64, stop_i: i64) -> Option<(usize, usize)> {
    if len == 0 {
        return None;
    }
    let len_i = len as i64;
    let start = if start_i < 0 {
        len_i.saturating_add(start_i).max(0)
    } else {
        start_i
    };
    let stop = if stop_i < 0 {
        len_i.saturating_add(stop_i)
    } else {
        stop_i.min(len_i - 1)
    };
    if stop < 0 || start > stop || start >= len_i {
        return None;
    }
    Some((start as usize, stop as usize))
}

fn check_oom_net(db: &mut Db, ns: &str, net: usize) -> bool {
    if !db.should_trigger_eviction(ns, net) {
        return true;
    }
    db.evict_for_write(ns, net)
}

fn check_oom(db: &mut Db, ns: &str, key: &str, new_byte_len: usize) -> bool {
    check_oom_net(db, ns, db.net_delta(ns, key, new_byte_len))
}

fn resp_array_of_nulls(count: usize) -> std::borrow::Cow<'static, [u8]> {
    let mut out = Vec::new();
    append_array_header(&mut out, count);
    for _ in 0..count {
        append_null(&mut out);
    }
    std::borrow::Cow::Owned(out)
}

async fn cleanup_expired_key(store: &Store, ns: &str, key: &str) {
    let mut db = store.write_shard(ns, key);
    let hot_expired = db
        .entries
        .get::<str>(ns.as_ref())
        .and_then(|m| m.get::<str>(key.as_ref()))
        .is_some_and(|e| e.is_expired());
    let cold_expired = !hot_expired
        && db
            .cold_entries
            .get::<str>(ns.as_ref())
            .and_then(|m| m.get::<str>(key.as_ref()))
            .is_some_and(|e| e.is_expired());
    if hot_expired || cold_expired {
        let (_, m) = db.delete_any_deferred(ns, key);
        drop(db);
        m.emit();
        let metric_ns = store.metric_namespace(ns);
        metrics::counter!(
            "kvns_expirations_total",
            "namespace" => metric_ns,
            "mode" => "lazy"
        )
        .increment(1);
    }
}

async fn cleanup_expired_keys(store: &Store, keys: &[(String, String)]) {
    if keys.is_empty() {
        return;
    }
    for (ns, key) in keys {
        cleanup_expired_key(store, ns, key).await;
    }
}

fn cmd_auth(args: &[Vec<u8>], conn: &mut ConnState) -> std::borrow::Cow<'static, [u8]> {
    let password = match args.len() {
        2 => &args[1],
        3 => &args[2],
        _ => return crate::resp::wrong_args(&args[0]),
    };
    let Some(auth) = conn.auth.as_ref() else {
        return resp_err("Client sent AUTH, but no password is set");
    };
    if !auth.is_enabled() {
        return resp_err("Client sent AUTH, but no password is set");
    }
    match auth.authenticate(password) {
        AuthOutcome::Admin => {
            conn.authenticated = true;
            conn.pinned_namespace = None;
            metrics::counter!("kvns_auth_attempts_total", "result" => "admin").increment(1);
            resp_ok()
        }
        AuthOutcome::Namespace(ns) => {
            conn.authenticated = true;
            conn.pinned_namespace = Some(ns);
            metrics::counter!("kvns_auth_attempts_total", "result" => "namespace").increment(1);
            resp_ok()
        }
        AuthOutcome::Invalid => {
            metrics::counter!("kvns_auth_attempts_total", "result" => "invalid").increment(1);
            tracing::warn!(client_id = conn.client_id, "AUTH authentication failed");
            resp_err_wrongpass()
        }
    }
}

fn prefix_key(ns: &str, raw: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(ns.len() + 1 + raw.len());
    out.extend_from_slice(ns.as_bytes());
    out.push(b'/');
    out.extend_from_slice(raw);
    out
}

fn rewrite_pinned_args(cmd: &[u8], args: &[Vec<u8>], pinned_ns: &str) -> Vec<Vec<u8>> {
    let mut out = args.to_vec();
    if out.len() < 2 {
        return out;
    }
    match cmd {
        b"SET" | b"GET" | b"SETNX" | b"GETSET" | b"GETDEL" | b"GETEX" | b"APPEND" | b"STRLEN"
        | b"INCR" | b"INCRBY" | b"DECR" | b"DECRBY" | b"INCRBYFLOAT" | b"SETRANGE"
        | b"GETRANGE" | b"SUBSTR" | b"LPUSH" | b"RPUSH" | b"LPUSHX" | b"RPUSHX" | b"LPOP"
        | b"RPOP" | b"LLEN" | b"LRANGE" | b"LINDEX" | b"LSET" | b"LREM" | b"LTRIM" | b"LINSERT"
        | b"LPOS" | b"HSET" | b"HMSET" | b"HGET" | b"HDEL" | b"HEXISTS" | b"HGETALL" | b"HKEYS"
        | b"HVALS" | b"HLEN" | b"HMGET" | b"HINCRBY" | b"HINCRBYFLOAT" | b"HRANDFIELD"
        | b"SADD" | b"SREM" | b"SMEMBERS" | b"SCARD" | b"SISMEMBER" | b"SMISMEMBER" | b"SPOP"
        | b"SRANDMEMBER" | b"ZADD" | b"ZRANGE" | b"ZRANGEBYSCORE" | b"ZREVRANGEBYSCORE"
        | b"ZREVRANGE" | b"ZRANK" | b"ZREVRANK" | b"ZSCORE" | b"ZMSCORE" | b"ZREM" | b"ZCARD"
        | b"ZCOUNT" | b"ZINCRBY" | b"ZRANGEBYLEX" | b"ZLEXCOUNT" | b"ZREMRANGEBYRANK"
        | b"ZREMRANGEBYSCORE" | b"ZREMRANGEBYLEX" | b"ZPOPMIN" | b"ZPOPMAX" | b"ZRANDMEMBER"
        | b"TYPE" | b"TTL" | b"PTTL" | b"EXPIRE" | b"EXPIREAT" | b"PEXPIRE" | b"PEXPIREAT"
        | b"PERSIST" | b"EXPIRETIME" | b"PEXPIRETIME" | b"SETBIT" | b"GETBIT" | b"BITCOUNT"
        | b"PFADD" | b"GEOADD" | b"GEOPOS" | b"GEODIST" | b"GEOSEARCH" | b"XADD" | b"XLEN"
        | b"XRANGE" | b"XREVRANGE" | b"XDEL" | b"XTRIM" | b"XACK" | b"XPENDING" | b"PQ.SET"
        | b"PQ.GET" | b"PQ.SCHEMA" | b"PQ.META" | b"PQ.SELECT" | b"PQ.APPEND" => {
            out[1] = prefix_key(pinned_ns, &out[1]);
        }
        b"XGROUP" if out.len() >= 3 => {
            out[2] = prefix_key(pinned_ns, &out[2]);
        }
        b"BLPOP" | b"BRPOP" if out.len() >= 3 => {
            let end = out.len() - 1;
            for item in &mut out[1..end] {
                *item = prefix_key(pinned_ns, item);
            }
        }
        b"RENAME" | b"RENAMENX" | b"COPY" | b"LMOVE" | b"SMOVE" => {
            out[1] = prefix_key(pinned_ns, &out[1]);
            if out.len() >= 3 {
                out[2] = prefix_key(pinned_ns, &out[2]);
            }
        }
        b"DEL" | b"UNLINK" | b"EXISTS" | b"MGET" | b"SUNION" | b"SINTER" | b"SDIFF"
        | b"SUNIONSTORE" | b"SINTERSTORE" | b"SDIFFSTORE" | b"TOUCH" | b"WATCH" | b"PFCOUNT"
        | b"PFMERGE" => {
            for item in &mut out[1..] {
                *item = prefix_key(pinned_ns, item);
            }
        }
        b"BITOP" if out.len() >= 4 => {
            for item in &mut out[2..] {
                *item = prefix_key(pinned_ns, item);
            }
        }
        b"XREAD" | b"XREADGROUP" => {
            if let Some(pos) = out.iter().position(|a| a.eq_ignore_ascii_case(b"STREAMS")) {
                let rem = out.len().saturating_sub(pos + 1);
                if rem >= 2 && rem.is_multiple_of(2) {
                    let half = rem / 2;
                    for item in &mut out[pos + 1..pos + 1 + half] {
                        *item = prefix_key(pinned_ns, item);
                    }
                }
            }
        }
        b"MSET" | b"MSETNX" => {
            for item in out[1..].iter_mut().step_by(2) {
                *item = prefix_key(pinned_ns, item);
            }
        }
        b"OBJECT" if out.len() >= 3 => {
            out[2] = prefix_key(pinned_ns, &out[2]);
        }
        _ => {}
    }
    out
}

fn extract_command_keys<'a>(cmd: &[u8], args: &'a [Vec<u8>]) -> Vec<&'a [u8]> {
    if args.len() < 2 {
        return Vec::new();
    }
    match cmd {
        b"SET" | b"GET" | b"SETNX" | b"GETSET" | b"GETDEL" | b"GETEX" | b"APPEND" | b"STRLEN"
        | b"INCR" | b"INCRBY" | b"DECR" | b"DECRBY" | b"INCRBYFLOAT" | b"SETRANGE"
        | b"GETRANGE" | b"SUBSTR" | b"LPUSH" | b"RPUSH" | b"LPUSHX" | b"RPUSHX" | b"LPOP"
        | b"RPOP" | b"LLEN" | b"LRANGE" | b"LINDEX" | b"LSET" | b"LREM" | b"LTRIM" | b"LINSERT"
        | b"LPOS" | b"HSET" | b"HMSET" | b"HGET" | b"HDEL" | b"HEXISTS" | b"HGETALL" | b"HKEYS"
        | b"HVALS" | b"HLEN" | b"HMGET" | b"HINCRBY" | b"HINCRBYFLOAT" | b"HRANDFIELD"
        | b"SADD" | b"SREM" | b"SMEMBERS" | b"SCARD" | b"SISMEMBER" | b"SMISMEMBER" | b"SPOP"
        | b"SRANDMEMBER" | b"ZADD" | b"ZRANGE" | b"ZRANGEBYSCORE" | b"ZREVRANGEBYSCORE"
        | b"ZREVRANGE" | b"ZRANK" | b"ZREVRANK" | b"ZSCORE" | b"ZMSCORE" | b"ZREM" | b"ZCARD"
        | b"ZCOUNT" | b"ZINCRBY" | b"ZRANGEBYLEX" | b"ZLEXCOUNT" | b"ZREMRANGEBYRANK"
        | b"ZREMRANGEBYSCORE" | b"ZREMRANGEBYLEX" | b"ZPOPMIN" | b"ZPOPMAX" | b"ZRANDMEMBER"
        | b"TYPE" | b"TTL" | b"PTTL" | b"EXPIRE" | b"EXPIREAT" | b"PEXPIRE" | b"PEXPIREAT"
        | b"PERSIST" | b"EXPIRETIME" | b"PEXPIRETIME" | b"SETBIT" | b"GETBIT" | b"BITCOUNT"
        | b"PFADD" | b"GEOADD" | b"GEOPOS" | b"GEODIST" | b"GEOSEARCH" | b"XADD" | b"XLEN"
        | b"XRANGE" | b"XREVRANGE" | b"XDEL" | b"XTRIM" | b"XACK" | b"XPENDING" | b"PQ.SET"
        | b"PQ.GET" | b"PQ.SCHEMA" | b"PQ.META" | b"PQ.SELECT" | b"PQ.APPEND" => {
            vec![args[1].as_slice()]
        }
        b"XGROUP" | b"OBJECT" if args.len() >= 3 => vec![args[2].as_slice()],
        b"BLPOP" | b"BRPOP" if args.len() >= 3 => {
            args[1..args.len() - 1].iter().map(Vec::as_slice).collect()
        }
        b"RENAME" | b"RENAMENX" | b"COPY" | b"LMOVE" | b"SMOVE" => {
            args.iter().skip(1).take(2).map(Vec::as_slice).collect()
        }
        b"DEL" | b"UNLINK" | b"EXISTS" | b"MGET" | b"SUNION" | b"SINTER" | b"SDIFF"
        | b"SUNIONSTORE" | b"SINTERSTORE" | b"SDIFFSTORE" | b"TOUCH" | b"WATCH" | b"PFCOUNT"
        | b"PFMERGE" => args[1..].iter().map(Vec::as_slice).collect(),
        b"BITOP" if args.len() >= 4 => args[2..].iter().map(Vec::as_slice).collect(),
        b"XREAD" | b"XREADGROUP" => {
            if let Some(pos) = args.iter().position(|a| a.eq_ignore_ascii_case(b"STREAMS")) {
                let rem = args.len().saturating_sub(pos + 1);
                if rem >= 2 && rem.is_multiple_of(2) {
                    let half = rem / 2;
                    return args[pos + 1..pos + 1 + half]
                        .iter()
                        .map(Vec::as_slice)
                        .collect();
                }
            }
            Vec::new()
        }
        b"MSET" | b"MSETNX" => args[1..].iter().step_by(2).map(Vec::as_slice).collect(),
        b"EVAL" | b"EVALSHA" if args.len() >= 3 => {
            let numkeys = std::str::from_utf8(&args[2])
                .ok()
                .and_then(|s| s.parse::<usize>().ok())
                .unwrap_or(0);
            let end = (3 + numkeys).min(args.len());
            args[3..end].iter().map(Vec::as_slice).collect()
        }
        _ => Vec::new(),
    }
}

fn is_write_command(cmd: &[u8]) -> bool {
    !matches!(
        cmd,
        b"GET"
            | b"MGET"
            | b"STRLEN"
            | b"GETRANGE"
            | b"SUBSTR"
            | b"GETBIT"
            | b"BITCOUNT"
            | b"PFCOUNT"
            | b"GEOPOS"
            | b"GEODIST"
            | b"GEOSEARCH"
            | b"LLEN"
            | b"LRANGE"
            | b"LINDEX"
            | b"LPOS"
            | b"HGET"
            | b"HEXISTS"
            | b"HGETALL"
            | b"HKEYS"
            | b"HVALS"
            | b"HLEN"
            | b"HMGET"
            | b"HRANDFIELD"
            | b"SMEMBERS"
            | b"SCARD"
            | b"SISMEMBER"
            | b"SMISMEMBER"
            | b"SUNION"
            | b"SINTER"
            | b"SDIFF"
            | b"SRANDMEMBER"
            | b"ZRANGE"
            | b"ZRANGEBYSCORE"
            | b"ZREVRANGEBYSCORE"
            | b"ZREVRANGE"
            | b"ZRANK"
            | b"ZREVRANK"
            | b"ZSCORE"
            | b"ZMSCORE"
            | b"ZCARD"
            | b"ZCOUNT"
            | b"ZRANGEBYLEX"
            | b"ZLEXCOUNT"
            | b"ZRANDMEMBER"
            | b"EXISTS"
            | b"TYPE"
            | b"TTL"
            | b"PTTL"
            | b"EXPIRETIME"
            | b"PEXPIRETIME"
            | b"TOUCH"
            | b"OBJECT"
            | b"XLEN"
            | b"XRANGE"
            | b"XREVRANGE"
            | b"XREAD"
            | b"XPENDING"
            | b"PQ.GET"
            | b"PQ.SCHEMA"
            | b"PQ.META"
            | b"PQ.SELECT"
            | b"WATCH"
    )
}

pub(super) fn route_decision_to_resp(
    decision: crate::cluster::RouteDecision,
) -> Option<std::borrow::Cow<'static, [u8]>> {
    use crate::cluster::RouteDecision;
    match decision {
        RouteDecision::Local => None,
        RouteDecision::Moved { slot, host, port } => Some(std::borrow::Cow::Owned(
            format!("-MOVED {slot} {host}:{port}\r\n").into_bytes(),
        )),
        RouteDecision::Ask { slot, host, port } => Some(std::borrow::Cow::Owned(
            format!("-ASK {slot} {host}:{port}\r\n").into_bytes(),
        )),
        RouteDecision::CrossSlot => Some(std::borrow::Cow::Borrowed(
            b"-CROSSSLOT Keys in request don't hash to the same slot\r\n",
        )),
        RouteDecision::ClusterDown => Some(std::borrow::Cow::Borrowed(
            b"-CLUSTERDOWN Hash slot not served\r\n",
        )),
    }
}

async fn promote_command_keys(cmd: &[u8], args: &[Vec<u8>], store: &Store) {
    if !store.has_cold_keys() || args.len() < 2 {
        return;
    }
    match cmd {
        b"SET" if args.len() > 3 => {
            let (ns, key) = parse_ns_key(&args[1]);
            store.promote_if_cold(&ns, &key).await;
        }
        b"GET" | b"SETNX" | b"GETSET" | b"GETDEL" | b"GETEX" | b"APPEND" | b"STRLEN" | b"INCR"
        | b"INCRBY" | b"DECR" | b"DECRBY" | b"INCRBYFLOAT" | b"SETRANGE" | b"GETRANGE"
        | b"SUBSTR" | b"LPUSH" | b"RPUSH" | b"LPUSHX" | b"RPUSHX" | b"LPOP" | b"RPOP" | b"LLEN"
        | b"LRANGE" | b"LINDEX" | b"LSET" | b"LREM" | b"LTRIM" | b"LINSERT" | b"LPOS" | b"HSET"
        | b"HMSET" | b"HGET" | b"HDEL" | b"HEXISTS" | b"HGETALL" | b"HKEYS" | b"HVALS"
        | b"HLEN" | b"HMGET" | b"HINCRBY" | b"HINCRBYFLOAT" | b"HRANDFIELD" | b"SADD" | b"SREM"
        | b"SMEMBERS" | b"SCARD" | b"SISMEMBER" | b"SMISMEMBER" | b"SPOP" | b"SRANDMEMBER"
        | b"ZADD" | b"ZRANGE" | b"ZRANGEBYSCORE" | b"ZREVRANGEBYSCORE" | b"ZREVRANGE"
        | b"ZRANK" | b"ZREVRANK" | b"ZSCORE" | b"ZMSCORE" | b"ZREM" | b"ZCARD" | b"ZCOUNT"
        | b"ZINCRBY" | b"ZRANGEBYLEX" | b"ZLEXCOUNT" | b"ZREMRANGEBYRANK" | b"ZREMRANGEBYSCORE"
        | b"ZREMRANGEBYLEX" | b"ZPOPMIN" | b"ZPOPMAX" | b"ZRANDMEMBER" | b"EXPIRE"
        | b"EXPIREAT" | b"PEXPIRE" | b"PEXPIREAT" | b"PERSIST" | b"SETBIT" | b"GETBIT"
        | b"BITCOUNT" | b"PFADD" | b"GEOADD" | b"GEOPOS" | b"GEODIST" | b"GEOSEARCH" | b"XADD"
        | b"XLEN" | b"XRANGE" | b"XREVRANGE" | b"XDEL" | b"XTRIM" | b"XACK" | b"XPENDING"
        | b"PQ.SET" | b"PQ.GET" | b"PQ.SCHEMA" | b"PQ.META" | b"PQ.SELECT" | b"PQ.APPEND" => {
            let (ns, key) = parse_ns_key(&args[1]);
            store.promote_if_cold(&ns, &key).await;
        }
        b"XGROUP" if args.len() >= 3 => {
            let (ns, key) = parse_ns_key(&args[2]);
            store.promote_if_cold(&ns, &key).await;
        }
        b"BLPOP" | b"BRPOP" if args.len() >= 3 => {
            for raw in &args[1..args.len() - 1] {
                let (ns, key) = parse_ns_key(raw);
                store.promote_if_cold(&ns, &key).await;
            }
        }
        b"RENAME" | b"RENAMENX" | b"COPY" | b"LMOVE" | b"SMOVE" => {
            for raw in args.iter().skip(1).take(2) {
                let (ns, key) = parse_ns_key(raw);
                store.promote_if_cold(&ns, &key).await;
            }
        }
        b"MGET" | b"SUNION" | b"SINTER" | b"SDIFF" | b"SUNIONSTORE" | b"SINTERSTORE"
        | b"SDIFFSTORE" | b"TOUCH" | b"PFCOUNT" | b"PFMERGE" => {
            for raw in &args[1..] {
                let (ns, key) = parse_ns_key(raw);
                store.promote_if_cold(&ns, &key).await;
            }
        }
        b"BITOP" if args.len() >= 4 => {
            for raw in &args[2..] {
                let (ns, key) = parse_ns_key(raw);
                store.promote_if_cold(&ns, &key).await;
            }
        }
        b"XREAD" | b"XREADGROUP" => {
            if let Some(pos) = args.iter().position(|a| a.eq_ignore_ascii_case(b"STREAMS")) {
                let rem = args.len().saturating_sub(pos + 1);
                if rem >= 2 && rem.is_multiple_of(2) {
                    let half = rem / 2;
                    for raw in &args[pos + 1..pos + 1 + half] {
                        let (ns, key) = parse_ns_key(raw);
                        store.promote_if_cold(&ns, &key).await;
                    }
                }
            }
        }
        b"MSETNX" => {
            for raw in args[1..].iter().step_by(2) {
                let (ns, key) = parse_ns_key(raw);
                store.promote_if_cold(&ns, &key).await;
            }
        }
        b"OBJECT" if args.len() >= 3 => {
            let (ns, key) = parse_ns_key(&args[2]);
            store.promote_if_cold(&ns, &key).await;
        }
        _ => {}
    }
}

// ═══════════════════════════════════════════════════════════════════════════════

fn canonical_command_name(cmd: &[u8]) -> &'static str {
    match cmd {
        b"AUTH" => "auth",
        b"PING" => "ping",
        b"QUIT" => "quit",
        b"HELLO" => "hello",
        b"RESET" => "reset",
        b"SELECT" => "select",
        b"MULTI" => "multi",
        b"EXEC" => "exec",
        b"DISCARD" => "discard",
        b"WATCH" => "watch",
        b"UNWATCH" => "unwatch",
        b"SUBSCRIBE" => "subscribe",
        b"UNSUBSCRIBE" => "unsubscribe",
        b"PSUBSCRIBE" => "psubscribe",
        b"PUNSUBSCRIBE" => "punsubscribe",
        b"PUBLISH" => "publish",
        b"SET" => "set",
        b"GET" => "get",
        b"MGET" => "mget",
        b"MSET" => "mset",
        b"MSETNX" => "msetnx",
        b"SETNX" => "setnx",
        b"GETSET" => "getset",
        b"GETDEL" => "getdel",
        b"GETEX" => "getex",
        b"APPEND" => "append",
        b"STRLEN" => "strlen",
        b"INCR" => "incr",
        b"INCRBY" => "incrby",
        b"DECR" => "decr",
        b"DECRBY" => "decrby",
        b"INCRBYFLOAT" => "incrbyfloat",
        b"SETRANGE" => "setrange",
        b"GETRANGE" | b"SUBSTR" => "getrange",
        b"LPUSH" => "lpush",
        b"RPUSH" => "rpush",
        b"LPUSHX" => "lpushx",
        b"RPUSHX" => "rpushx",
        b"LPOP" => "lpop",
        b"RPOP" => "rpop",
        b"LLEN" => "llen",
        b"LRANGE" => "lrange",
        b"LINDEX" => "lindex",
        b"LSET" => "lset",
        b"LREM" => "lrem",
        b"LTRIM" => "ltrim",
        b"LINSERT" => "linsert",
        b"LPOS" => "lpos",
        b"LMOVE" => "lmove",
        b"HSET" => "hset",
        b"HMSET" => "hmset",
        b"HGET" => "hget",
        b"HDEL" => "hdel",
        b"HEXISTS" => "hexists",
        b"HGETALL" => "hgetall",
        b"HKEYS" => "hkeys",
        b"HVALS" => "hvals",
        b"HLEN" => "hlen",
        b"HMGET" => "hmget",
        b"HINCRBY" => "hincrby",
        b"HINCRBYFLOAT" => "hincrbyfloat",
        b"HRANDFIELD" => "hrandfield",
        b"SADD" => "sadd",
        b"SREM" => "srem",
        b"SMEMBERS" => "smembers",
        b"SCARD" => "scard",
        b"SISMEMBER" => "sismember",
        b"SMISMEMBER" => "smismember",
        b"SUNION" => "sunion",
        b"SINTER" => "sinter",
        b"SDIFF" => "sdiff",
        b"SUNIONSTORE" => "sunionstore",
        b"SINTERSTORE" => "sinterstore",
        b"SDIFFSTORE" => "sdiffstore",
        b"SMOVE" => "smove",
        b"SPOP" => "spop",
        b"SRANDMEMBER" => "srandmember",
        b"ZADD" => "zadd",
        b"ZRANGE" => "zrange",
        b"ZRANGEBYSCORE" => "zrangebyscore",
        b"ZREVRANGEBYSCORE" => "zrevrangebyscore",
        b"ZREVRANGE" => "zrevrange",
        b"ZRANK" => "zrank",
        b"ZREVRANK" => "zrevrank",
        b"ZSCORE" => "zscore",
        b"ZMSCORE" => "zmscore",
        b"ZREM" => "zrem",
        b"ZCARD" => "zcard",
        b"ZCOUNT" => "zcount",
        b"ZINCRBY" => "zincrby",
        b"ZRANGEBYLEX" => "zrangebylex",
        b"ZLEXCOUNT" => "zlexcount",
        b"ZREMRANGEBYRANK" => "zremrangebyrank",
        b"ZREMRANGEBYSCORE" => "zremrangebyscore",
        b"ZREMRANGEBYLEX" => "zremrangebylex",
        b"ZPOPMIN" => "zpopmin",
        b"ZPOPMAX" => "zpopmax",
        b"ZRANDMEMBER" => "zrandmember",
        b"DEL" => "del",
        b"UNLINK" => "unlink",
        b"EXISTS" => "exists",
        b"TYPE" => "type",
        b"TTL" => "ttl",
        b"PTTL" => "pttl",
        b"EXPIRE" => "expire",
        b"EXPIREAT" => "expireat",
        b"PEXPIRE" => "pexpire",
        b"PEXPIREAT" => "pexpireat",
        b"PERSIST" => "persist",
        b"EXPIRETIME" => "expiretime",
        b"PEXPIRETIME" => "pexpiretime",
        b"RENAME" => "rename",
        b"RENAMENX" => "renamenx",
        b"SCAN" => "scan",
        b"KEYS" => "keys",
        b"TOUCH" => "touch",
        b"COPY" => "copy",
        b"OBJECT" => "object",
        b"DBSIZE" => "dbsize",
        b"FLUSHDB" => "flushdb",
        b"FLUSHALL" => "flushall",
        b"INFO" => "info",
        b"CONFIG" => "config",
        b"COMMAND" => "command",
        b"CLIENT" => "client",
        b"LATENCY" => "latency",
        b"SLOWLOG" => "slowlog",
        b"DEBUG" => "debug",
        b"WAIT" => "wait",
        b"SETBIT" => "setbit",
        b"GETBIT" => "getbit",
        b"BITCOUNT" => "bitcount",
        b"BITOP" => "bitop",
        b"PFADD" => "pfadd",
        b"PFCOUNT" => "pfcount",
        b"PFMERGE" => "pfmerge",
        b"GEOADD" => "geoadd",
        b"GEOPOS" => "geopos",
        b"GEODIST" => "geodist",
        b"GEOSEARCH" => "geosearch",
        b"XADD" => "xadd",
        b"XLEN" => "xlen",
        b"XRANGE" => "xrange",
        b"XREVRANGE" => "xrevrange",
        b"XDEL" => "xdel",
        b"XTRIM" => "xtrim",
        b"XREAD" => "xread",
        b"XGROUP" => "xgroup",
        b"XREADGROUP" => "xreadgroup",
        b"XACK" => "xack",
        b"XPENDING" => "xpending",
        b"BLPOP" => "blpop",
        b"BRPOP" => "brpop",
        b"EVAL" => "eval",
        b"EVALSHA" => "evalsha",
        b"SCRIPT" => "script",
        b"ROLE" => "role",
        b"REPLICAOF" | b"SLAVEOF" => "replicaof",
        b"KVNS.SYNC" => "kvns_sync",
        b"SAVE" => "save",
        b"BGSAVE" => "bgsave",
        b"LASTSAVE" => "lastsave",
        b"CLUSTER" => "cluster",
        b"CLUSTERX" => "clusterx",
        b"ASKING" => "asking",
        b"READONLY" => "readonly",
        b"READWRITE" => "readwrite",
        b"KVNS.MIGRATE_STATE" => "kvns_migrate_state",
        b"KVNS.IMPORT_BATCH" => "kvns_import_batch",
        b"PQ.SET" => "pq_set",
        b"PQ.GET" => "pq_get",
        b"PQ.SCHEMA" => "pq_schema",
        b"PQ.META" => "pq_meta",
        b"PQ.SELECT" => "pq_select",
        b"PQ.APPEND" => "pq_append",
        _ => "unknown",
    }
}

pub(crate) async fn dispatch_consensus(
    args: &[Vec<u8>],
    consensus: &crate::consensus::Consensus,
    store: &Store,
    conn: &mut ConnState,
    hub: &PubSubHub,
) -> (std::borrow::Cow<'static, [u8]>, bool) {
    let Some(name) = args.first() else {
        return (resp_err("empty command"), false);
    };
    let cmd = name.to_ascii_uppercase();
    let cmd = cmd.as_slice();
    if cmd == b"HELLO" {
        return (
            cmd_hello(args, conn, b"cluster", consensus.role_name()),
            false,
        );
    }
    if matches!(cmd, b"AUTH" | b"PING" | b"CLIENT" | b"QUIT" | b"RESET") {
        return dispatch(args, store, conn, hub).await;
    }
    if !conn.authenticated {
        metrics::counter!("kvns_auth_rejections_total", "reason" => "noauth").increment(1);
        return (resp_err_noauth(), false);
    }
    let start = std::time::Instant::now();
    let response = consensus
        .dispatch(cmd, args, conn.pinned_namespace.as_deref())
        .await;
    let command = if cmd == b"CAS" {
        "cas"
    } else {
        canonical_command_name(cmd)
    };
    let status = if response.starts_with(b"-") {
        "error"
    } else {
        "ok"
    };
    metrics::counter!("kvns_commands_total", "command" => command, "status" => status).increment(1);
    metrics::histogram!("kvns_command_duration_seconds", "command" => command)
        .record(start.elapsed().as_secs_f64());
    (response, false)
}

pub async fn dispatch(
    args: &[Vec<u8>],
    store: &Store,
    conn: &mut ConnState,
    hub: &PubSubHub,
) -> (std::borrow::Cow<'static, [u8]>, bool) {
    if args.is_empty() {
        metrics::counter!("kvns_commands_total", "command" => "empty", "status" => "error")
            .increment(1);
        return (resp_err("empty command"), false);
    }
    let start = std::time::Instant::now();
    let mut cmd_upper = [0u8; 20];
    let cmd_len = args[0].len().min(cmd_upper.len());
    for (dst, &src) in cmd_upper[..cmd_len].iter_mut().zip(&args[0][..cmd_len]) {
        *dst = src.to_ascii_uppercase();
    }
    let cmd = &cmd_upper[..cmd_len];
    let metric_cmd = canonical_command_name(cmd);

    let (resp, quit) = if !conn.in_pubsub() && cmd == b"EXEC" {
        cmd_exec(store, conn, hub).await
    } else if !conn.in_pubsub()
        && conn.multi_state.is_none()
        && matches!(
            cmd,
            b"BLPOP"
                | b"BRPOP"
                | b"XREAD"
                | b"XREADGROUP"
                | b"EVAL"
                | b"EVALSHA"
                | b"KVNS.SYNC"
                | b"CLUSTERX"
                | b"WAIT"
        )
    {
        dispatch_inner(args, store, conn, hub, false).await
    } else {
        let _cmd_guard = store.enter_command().await;
        dispatch_inner(args, store, conn, hub, false).await
    };

    let status = if resp.starts_with(b"-") {
        if resp.starts_with(b"-ERR OOM ") {
            metrics::counter!("kvns_oom_rejections_total").increment(1);
        }
        "error"
    } else {
        "ok"
    };
    metrics::counter!("kvns_commands_total", "command" => metric_cmd, "status" => status)
        .increment(1);
    metrics::histogram!("kvns_command_duration_seconds", "command" => metric_cmd)
        .record(start.elapsed().as_secs_f64());

    (resp, quit)
}

async fn dispatch_inner(
    args: &[Vec<u8>],
    store: &Store,
    conn: &mut ConnState,
    hub: &PubSubHub,
    in_tx: bool,
) -> (std::borrow::Cow<'static, [u8]>, bool) {
    if args.is_empty() {
        return (resp_err("empty command"), false);
    }
    let mut cmd_upper = [0u8; 20];
    let cmd_len = args[0].len().min(cmd_upper.len());
    for (dst, &src) in cmd_upper[..cmd_len].iter_mut().zip(&args[0][..cmd_len]) {
        *dst = src.to_ascii_uppercase();
    }
    let cmd = &cmd_upper[..cmd_len];

    if !conn.authenticated && !matches!(cmd, b"AUTH" | b"HELLO" | b"QUIT" | b"RESET") {
        metrics::counter!("kvns_auth_rejections_total", "reason" => "noauth").increment(1);
        return (resp_err_noauth(), false);
    }

    if conn.in_pubsub() {
        let allowed = matches!(
            cmd,
            b"SUBSCRIBE"
                | b"UNSUBSCRIBE"
                | b"PSUBSCRIBE"
                | b"PUNSUBSCRIBE"
                | b"PING"
                | b"RESET"
                | b"QUIT"
        );
        if !allowed {
            return (
                resp_err(
                    "Command not allowed in pub/sub mode. \
                     Use SUBSCRIBE/UNSUBSCRIBE/PSUBSCRIBE/PUNSUBSCRIBE/PING/RESET/QUIT.",
                ),
                false,
            );
        }
    }

    if let Some(multi) = conn.multi_state.as_mut()
        && !matches!(cmd, b"EXEC" | b"DISCARD" | b"MULTI" | b"WATCH" | b"UNWATCH")
    {
        if let Some(err) = validate_queue_command(cmd, args) {
            multi.error = true;
            return (err, false);
        }
        let cmd_bytes: usize = args.iter().map(|a| a.len()).sum();
        if multi.queued.len() >= MAX_MULTI_QUEUED_CMDS
            || multi.queued_bytes.saturating_add(cmd_bytes) > MAX_MULTI_QUEUED_BYTES
        {
            multi.error = true;
            return (resp_err("transaction queue limit exceeded"), false);
        }
        multi.queued_bytes = multi.queued_bytes.saturating_add(cmd_bytes);
        multi.queued.push(args.to_vec());
        return (std::borrow::Cow::Borrowed(b"+QUEUED\r\n"), false);
    }

    let pinned_args = if let Some(pinned) = conn.pinned_namespace.as_deref() {
        if matches!(cmd, b"FLUSHDB" | b"FLUSHALL" | b"CONFIG" | b"DEBUG") {
            metrics::counter!("kvns_auth_rejections_total", "reason" => "noperm").increment(1);
            tracing::warn!(
                client_id = conn.client_id,
                namespace = pinned,
                command = canonical_command_name(cmd),
                "permission denied for namespace-pinned client"
            );
            return (resp_err_noperm(), false);
        }
        Some(rewrite_pinned_args(cmd, args, pinned))
    } else {
        None
    };
    let args = pinned_args.as_deref().unwrap_or(args);

    let was_asking = if cmd == b"ASKING" {
        false
    } else {
        std::mem::take(&mut conn.asking)
    };

    if store.cluster().is_enabled() {
        let keys = extract_command_keys(cmd, args);
        if !keys.is_empty() {
            let owned_eval_keys: Vec<Vec<u8>> = if matches!(cmd, b"EVAL" | b"EVALSHA")
                && let Some(pinned) = conn.pinned_namespace.as_deref()
            {
                keys.iter().map(|k| prefix_key(pinned, k)).collect()
            } else {
                Vec::new()
            };
            let check_keys: Vec<&[u8]> = if owned_eval_keys.is_empty() {
                keys
            } else {
                owned_eval_keys.iter().map(Vec::as_slice).collect()
            };
            let decision = store.cluster().route_keys(
                &check_keys,
                is_write_command(cmd),
                conn.readonly,
                was_asking,
                |raw| {
                    let (ns, k) = parse_ns_key(raw);
                    store.key_exists_locally(&ns, &k)
                },
            );
            if let Some(err_resp) = route_decision_to_resp(decision) {
                return (err_resp, false);
            }
        }
    }

    promote_command_keys(cmd, args, store).await;

    let resp = match cmd {
        b"AUTH" => cmd_auth(args, conn),
        b"PING" => resp_pong(),
        b"QUIT" => return (resp_ok(), true),
        b"HELLO" => cmd_hello(args, conn, b"standalone", b"master"),
        b"RESET" => {
            if let Some(ms) = conn.multi_state.take() {
                drop(ms);
            }
            conn.watched.clear();
            if conn.in_pubsub() {
                let mut hub_guard = hub.write().await;
                hub_guard.remove_client(conn.client_id);
                drop(hub_guard);
                conn.subscribed_channels.clear();
                conn.subscribed_patterns.clear();
            }
            cmd_reset(conn)
        }
        b"SELECT" => cmd_select(args, store).await,

        b"MULTI" => cmd_multi(conn),
        b"EXEC" => return (resp_err("EXEC without MULTI"), false),
        b"DISCARD" => cmd_discard(conn),
        b"WATCH" => cmd_watch(args, store, conn).await,
        b"UNWATCH" => cmd_unwatch(conn),

        // Pub-sub
        b"SUBSCRIBE" => cmd_subscribe(args, conn, hub).await,
        b"UNSUBSCRIBE" => cmd_unsubscribe(args, conn, hub).await,
        b"PSUBSCRIBE" => cmd_psubscribe(args, conn, hub).await,
        b"PUNSUBSCRIBE" => cmd_punsubscribe(args, conn, hub).await,
        b"PUBLISH" => cmd_publish(args, hub).await,

        // String
        b"SET" => cmd_set(args, store).await,
        b"GET" => cmd_get(args, store).await,
        b"MGET" => cmd_mget(args, store).await,
        b"MSET" => cmd_mset(args, store).await,
        b"MSETNX" => cmd_msetnx(args, store).await,
        b"SETNX" => cmd_setnx(args, store).await,
        b"GETSET" => cmd_getset(args, store).await,
        b"GETDEL" => cmd_getdel(args, store).await,
        b"GETEX" => cmd_getex(args, store).await,
        b"APPEND" => cmd_append(args, store).await,
        b"STRLEN" => cmd_strlen(args, store).await,
        b"INCR" => cmd_incr(args, store).await,
        b"INCRBY" => cmd_incrby(args, store).await,
        b"DECR" => cmd_decr(args, store).await,
        b"DECRBY" => cmd_decrby(args, store).await,
        b"INCRBYFLOAT" => cmd_incrbyfloat(args, store).await,
        b"SETRANGE" => cmd_setrange(args, store).await,
        b"GETRANGE" | b"SUBSTR" => cmd_getrange(args, store).await,

        // List
        b"LPUSH" => cmd_lpush(args, store).await,
        b"RPUSH" => cmd_rpush(args, store).await,
        b"LPUSHX" => cmd_lpushx(args, store).await,
        b"RPUSHX" => cmd_rpushx(args, store).await,
        b"LPOP" => cmd_lpop(args, store).await,
        b"RPOP" => cmd_rpop(args, store).await,
        b"LLEN" => cmd_llen(args, store).await,
        b"LRANGE" => cmd_lrange(args, store).await,
        b"LINDEX" => cmd_lindex(args, store).await,
        b"LSET" => cmd_lset(args, store).await,
        b"LREM" => cmd_lrem(args, store).await,
        b"LTRIM" => cmd_ltrim(args, store).await,
        b"LINSERT" => cmd_linsert(args, store).await,
        b"LPOS" => cmd_lpos(args, store).await,
        b"LMOVE" => cmd_lmove(args, store).await,

        // Hash
        b"HSET" => cmd_hset(args, store).await,
        b"HMSET" => {
            let r = cmd_hset(args, store).await;
            if r.starts_with(b":") { resp_ok() } else { r }
        }
        b"HGET" => cmd_hget(args, store).await,
        b"HDEL" => cmd_hdel(args, store).await,
        b"HEXISTS" => cmd_hexists(args, store).await,
        b"HGETALL" => cmd_hgetall(args, store, conn).await,
        b"HKEYS" => cmd_hkeys(args, store).await,
        b"HVALS" => cmd_hvals(args, store).await,
        b"HLEN" => cmd_hlen(args, store).await,
        b"HMGET" => cmd_hmget(args, store).await,
        b"HINCRBY" => cmd_hincrby(args, store).await,
        b"HINCRBYFLOAT" => cmd_hincrbyfloat(args, store).await,
        b"HRANDFIELD" => cmd_hrandfield(args, store).await,

        // Set
        b"SADD" => cmd_sadd(args, store).await,
        b"SREM" => cmd_srem(args, store).await,
        b"SMEMBERS" => cmd_smembers(args, store).await,
        b"SCARD" => cmd_scard(args, store).await,
        b"SISMEMBER" => cmd_sismember(args, store).await,
        b"SMISMEMBER" => cmd_smismember(args, store).await,
        b"SUNION" => cmd_sunion(args, store).await,
        b"SINTER" => cmd_sinter(args, store).await,
        b"SDIFF" => cmd_sdiff(args, store).await,
        b"SUNIONSTORE" => cmd_sunionstore(args, store).await,
        b"SINTERSTORE" => cmd_sinterstore(args, store).await,
        b"SDIFFSTORE" => cmd_sdiffstore(args, store).await,
        b"SMOVE" => cmd_smove(args, store).await,
        b"SPOP" => cmd_spop(args, store).await,
        b"SRANDMEMBER" => cmd_srandmember(args, store).await,

        // ZSet
        b"ZADD" => cmd_zadd(args, store).await,
        b"ZRANGE" => cmd_zrange(args, store).await,
        b"ZRANGEBYSCORE" => cmd_zrangebyscore(args, store).await,
        b"ZREVRANGEBYSCORE" => cmd_zrevrangebyscore(args, store).await,
        b"ZREVRANGE" => cmd_zrevrange(args, store).await,
        b"ZRANK" => cmd_zrank(args, store).await,
        b"ZREVRANK" => cmd_zrevrank(args, store).await,
        b"ZSCORE" => cmd_zscore(args, store).await,
        b"ZMSCORE" => cmd_zmscore(args, store).await,
        b"ZREM" => cmd_zrem(args, store).await,
        b"ZCARD" => cmd_zcard(args, store).await,
        b"ZCOUNT" => cmd_zcount(args, store).await,
        b"ZINCRBY" => cmd_zincrby(args, store).await,
        b"ZRANGEBYLEX" => cmd_zrangebylex(args, store).await,
        b"ZLEXCOUNT" => cmd_zlexcount(args, store).await,
        b"ZREMRANGEBYRANK" => cmd_zremrangebyrank(args, store).await,
        b"ZREMRANGEBYSCORE" => cmd_zremrangebyscore(args, store).await,
        b"ZREMRANGEBYLEX" => cmd_zremrangebylex(args, store).await,
        b"ZPOPMIN" => cmd_zpopmin(args, store).await,
        b"ZPOPMAX" => cmd_zpopmax(args, store).await,
        b"ZRANDMEMBER" => cmd_zrandmember(args, store).await,

        // Generic
        b"DEL" => cmd_del(args, store).await,
        b"UNLINK" => cmd_unlink(args, store).await,
        b"EXISTS" => cmd_exists(args, store).await,
        b"TYPE" => cmd_type(args, store).await,
        b"TTL" => cmd_ttl(args, store).await,
        b"PTTL" => cmd_pttl(args, store).await,
        b"EXPIRE" => cmd_expire(args, store).await,
        b"EXPIREAT" => cmd_expireat(args, store).await,
        b"PEXPIRE" => cmd_pexpire(args, store).await,
        b"PEXPIREAT" => cmd_pexpireat(args, store).await,
        b"PERSIST" => cmd_persist(args, store).await,
        b"EXPIRETIME" => cmd_expiretime(args, store).await,
        b"PEXPIRETIME" => cmd_pexpiretime(args, store).await,
        b"RENAME" => cmd_rename(args, store).await,
        b"RENAMENX" => cmd_renamenx(args, store).await,
        b"SCAN" => cmd_scan(args, store, conn.pinned_namespace.as_deref()).await,
        b"KEYS" => cmd_keys(args, store, conn.pinned_namespace.as_deref()).await,
        b"TOUCH" => cmd_touch(args, store).await,
        b"COPY" => cmd_copy(args, store).await,
        b"OBJECT" => cmd_object(args, store).await,

        // Server
        b"DBSIZE" => cmd_dbsize(args, store, conn.pinned_namespace.as_deref()).await,
        b"FLUSHDB" => cmd_flushdb(args, store).await,
        b"FLUSHALL" => cmd_flushall(args, store).await,
        b"INFO" => cmd_info(args, store, conn).await,
        b"CONFIG" => cmd_config(args, store).await,
        b"COMMAND" => cmd_command(args, store).await,
        b"CLIENT" => cmd_client(args, store, conn).await,
        b"LATENCY" => cmd_latency(args, store).await,
        b"SLOWLOG" => cmd_slowlog(args, store).await,
        b"DEBUG" => cmd_debug(args, store, conn).await,
        b"WAIT" => cmd_wait(args, store).await,
        b"ROLE" => cmd_role(args, store).await,
        b"REPLICAOF" | b"SLAVEOF" => cmd_replicaof(args, store, conn).await,
        b"KVNS.SYNC" => cmd_kvns_sync(args, store, conn).await,
        b"SAVE" => cmd_save(args, store, conn).await,
        b"BGSAVE" => cmd_bgsave(args, store, conn).await,
        b"LASTSAVE" => cmd_lastsave(args, store).await,
        b"CLUSTER" => cmd_cluster(args, store).await,
        b"CLUSTERX" => cmd_clusterx(args, store, conn).await,
        b"ASKING" => cmd_asking(args, conn).await,
        b"READONLY" => cmd_readonly(args, conn).await,
        b"READWRITE" => cmd_readwrite(args, conn).await,
        b"KVNS.MIGRATE_STATE" => cmd_kvns_migrate_state(args, store, conn).await,
        b"KVNS.IMPORT_BATCH" => cmd_kvns_import_batch(args, store, conn).await,

        b"SETBIT" => cmd_setbit(args, store).await,
        b"GETBIT" => cmd_getbit(args, store).await,
        b"BITCOUNT" => cmd_bitcount(args, store).await,
        b"BITOP" => cmd_bitop(args, store).await,

        b"PFADD" => cmd_pfadd(args, store).await,
        b"PFCOUNT" => cmd_pfcount(args, store).await,
        b"PFMERGE" => cmd_pfmerge(args, store).await,

        b"GEOADD" => cmd_geoadd(args, store).await,
        b"GEOPOS" => cmd_geopos(args, store).await,
        b"GEODIST" => cmd_geodist(args, store).await,
        b"GEOSEARCH" => cmd_geosearch(args, store).await,

        b"XADD" => cmd_xadd(args, store).await,
        b"XLEN" => cmd_xlen(args, store).await,
        b"XRANGE" => cmd_xrange(args, store).await,
        b"XREVRANGE" => cmd_xrevrange(args, store).await,
        b"XDEL" => cmd_xdel(args, store).await,
        b"XTRIM" => cmd_xtrim(args, store).await,
        b"XREAD" => cmd_xread(args, store, conn.pinned_namespace.as_deref(), in_tx).await,
        b"XGROUP" => cmd_xgroup(args, store).await,
        b"XREADGROUP" => cmd_xreadgroup(args, store, conn.pinned_namespace.as_deref(), in_tx).await,
        b"XACK" => cmd_xack(args, store).await,
        b"XPENDING" => cmd_xpending(args, store).await,
        b"BLPOP" => cmd_blpop(args, store, conn.pinned_namespace.as_deref(), in_tx).await,
        b"BRPOP" => cmd_brpop(args, store, conn.pinned_namespace.as_deref(), in_tx).await,
        b"EVAL" => Box::pin(cmd_eval(args, store, conn, hub, in_tx)).await,
        b"EVALSHA" => Box::pin(cmd_evalsha(args, store, conn, hub, in_tx)).await,
        b"SCRIPT" => cmd_script(args, store).await,

        b"PQ.SET" => cmd_pq_set(args, store).await,
        b"PQ.GET" => cmd_pq_get(args, store).await,
        b"PQ.SCHEMA" => cmd_pq_schema(args, store).await,
        b"PQ.META" => cmd_pq_meta(args, store).await,
        b"PQ.SELECT" => cmd_pq_select(args, store).await,
        b"PQ.APPEND" => cmd_pq_append(args, store).await,

        _ => {
            let truncated = &args[0][..args[0].len().min(64)];
            resp_err(&format!(
                "unknown command {}",
                String::from_utf8_lossy(truncated)
            ))
        }
    };
    (resp, false)
}

// ═══════════════════════════════════════════════════════════════════════════════
// TESTS
// ═══════════════════════════════════════════════════════════════════════════════
