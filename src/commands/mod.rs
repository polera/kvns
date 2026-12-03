mod expiry;
mod generic;
mod glob;
mod hash;
mod list;
mod pubsub;
mod server;
mod set;
mod string;
#[cfg(test)]
mod tests;
mod tx;
mod zset;

use std::collections::{HashMap, HashSet};

use tokio::sync::mpsc;

pub(crate) use expiry::run_ear_sweep;
pub(crate) use glob::glob_match;
pub(crate) use pubsub::encode_pubsub_message;

use generic::{
    cmd_copy, cmd_del, cmd_exists, cmd_expire, cmd_expireat, cmd_expiretime, cmd_keys, cmd_object,
    cmd_persist, cmd_pexpire, cmd_pexpireat, cmd_pexpiretime, cmd_pttl, cmd_rename, cmd_renamenx,
    cmd_scan, cmd_touch, cmd_ttl, cmd_type, cmd_unlink,
};
use hash::{
    cmd_hdel, cmd_hexists, cmd_hget, cmd_hgetall, cmd_hincrby, cmd_hincrbyfloat, cmd_hkeys,
    cmd_hlen, cmd_hmget, cmd_hrandfield, cmd_hset, cmd_hvals,
};
use list::{
    cmd_lindex, cmd_linsert, cmd_llen, cmd_lmove, cmd_lpop, cmd_lpos, cmd_lpush, cmd_lpushx,
    cmd_lrange, cmd_lrem, cmd_lset, cmd_ltrim, cmd_rpop, cmd_rpush, cmd_rpushx,
};
use pubsub::{cmd_psubscribe, cmd_publish, cmd_punsubscribe, cmd_subscribe, cmd_unsubscribe};
use server::{
    cmd_client, cmd_command, cmd_config, cmd_dbsize, cmd_debug, cmd_flushall, cmd_flushdb,
    cmd_hello, cmd_info, cmd_latency, cmd_reset, cmd_select, cmd_slowlog, cmd_wait, cmd_xadd,
};
use set::{
    cmd_sadd, cmd_scard, cmd_sdiff, cmd_sdiffstore, cmd_sinter, cmd_sinterstore, cmd_sismember,
    cmd_smembers, cmd_smismember, cmd_smove, cmd_spop, cmd_srandmember, cmd_srem, cmd_sunion,
    cmd_sunionstore,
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
use crate::resp::{append_array_header, append_null, resp_err, resp_ok, resp_pong};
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

pub(crate) struct ConnState {
    pub resp_version: u8,
    pub client_name: Option<Vec<u8>>,
    pub client_id: u64,
    pub enable_debug: bool,
    pub multi_state: Option<MultiState>,
    pub watched: HashMap<(String, String), WatchStamp>,
    pub pubsub_tx: Option<mpsc::Sender<PubSubMessage>>,
    pub pubsub_rx_slot: Option<mpsc::Receiver<PubSubMessage>>,
    pub subscribed_channels: HashSet<String>,
    pub subscribed_patterns: HashSet<String>,
}

impl ConnState {
    #[cfg(test)]
    pub(crate) fn new(id: u64) -> Self {
        Self::with_debug(id, false)
    }

    pub(crate) fn with_debug(id: u64, enable_debug: bool) -> Self {
        Self {
            resp_version: 2,
            client_name: None,
            client_id: id,
            enable_debug,
            multi_state: None,
            watched: HashMap::new(),
            pubsub_tx: None,
            pubsub_rx_slot: None,
            subscribed_channels: HashSet::new(),
            subscribed_patterns: HashSet::new(),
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
    if db
        .entries
        .get::<str>(ns.as_ref())
        .and_then(|m| m.get::<str>(key.as_ref()))
        .is_some_and(|e| e.is_expired())
    {
        db.delete(ns, key);
    }
}

async fn cleanup_expired_keys(store: &Store, keys: &[(String, String)]) {
    if keys.is_empty() {
        return;
    }
    for (ns, key) in keys {
        let mut db = store.write_shard(ns, key);
        if db
            .entries
            .get::<str>(ns.as_ref())
            .and_then(|m| m.get::<str>(key.as_ref()))
            .is_some_and(|e| e.is_expired())
        {
            db.delete(ns, key);
        }
    }
}

// ═══════════════════════════════════════════════════════════════════════════════

pub(crate) async fn dispatch(
    args: &[Vec<u8>],
    store: &Store,
    conn: &mut ConnState,
    hub: &PubSubHub,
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

    if !conn.in_pubsub() && cmd == b"EXEC" {
        return cmd_exec(store, conn, hub).await;
    }

    let _cmd_guard = store.enter_command().await;
    dispatch_inner(args, store, conn, hub).await
}

async fn dispatch_inner(
    args: &[Vec<u8>],
    store: &Store,
    conn: &mut ConnState,
    hub: &PubSubHub,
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

    let resp = match cmd {
        b"PING" => resp_pong(),
        b"QUIT" => return (resp_ok(), true),
        b"HELLO" => cmd_hello(args, store, conn).await,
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
        b"SCAN" => cmd_scan(args, store).await,
        b"KEYS" => cmd_keys(args, store).await,
        b"TOUCH" => cmd_touch(args, store).await,
        b"COPY" => cmd_copy(args, store).await,
        b"OBJECT" => cmd_object(args, store).await,

        // Server
        b"DBSIZE" => cmd_dbsize(args, store).await,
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
        b"XADD" => cmd_xadd(args, store).await,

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
