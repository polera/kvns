use super::{
    ConnState, MultiState, dispatch_inner, extract_command_keys, is_write_command, parse_ns_key,
    rewrite_pinned_args, route_decision_to_resp,
};
use crate::pubsub::PubSubHub;
use crate::resp::{append_array_header, resp_err, resp_null_array, resp_ok, wrong_args};
use crate::store::Store;

pub(super) fn cmd_multi(conn: &mut ConnState) -> std::borrow::Cow<'static, [u8]> {
    if conn.multi_state.is_some() {
        return resp_err("MULTI calls can not be nested");
    }
    conn.multi_state = Some(MultiState::new());
    resp_ok()
}

pub(super) fn cmd_discard(conn: &mut ConnState) -> std::borrow::Cow<'static, [u8]> {
    if conn.multi_state.is_none() {
        return resp_err("DISCARD without MULTI");
    }
    conn.multi_state = None;
    conn.watched.clear();
    resp_ok()
}

pub(super) fn validate_queue_command(
    cmd: &[u8],
    args: &[Vec<u8>],
) -> Option<std::borrow::Cow<'static, [u8]>> {
    let valid_arity = match cmd {
        b"PING" | b"QUIT" | b"RESET" | b"FLUSHDB" | b"FLUSHALL" | b"INFO" | b"WAIT" | b"XADD"
        | b"HELLO" | b"COMMAND" => true,
        b"DBSIZE" => args.len() == 1,
        b"SELECT" | b"GET" | b"STRLEN" | b"INCR" | b"DECR" | b"LLEN" | b"HGETALL" | b"HKEYS"
        | b"HVALS" | b"HLEN" | b"SMEMBERS" | b"SCARD" | b"TYPE" | b"TTL" | b"PTTL" | b"PERSIST"
        | b"EXPIRETIME" | b"PEXPIRETIME" | b"KEYS" | b"GETDEL" | b"PQ.GET" | b"PQ.SCHEMA"
        | b"PQ.META" => args.len() == 2,
        b"SETNX" | b"GETSET" | b"APPEND" | b"INCRBY" | b"DECRBY" | b"INCRBYFLOAT" | b"LINDEX"
        | b"HGET" | b"HEXISTS" | b"SISMEMBER" | b"ZSCORE" | b"RENAME" | b"RENAMENX"
        | b"PUBLISH" | b"PQ.APPEND" => args.len() == 3,
        b"SETRANGE" | b"GETRANGE" | b"SUBSTR" | b"LRANGE" | b"LSET" | b"LREM" | b"LTRIM"
        | b"HINCRBY" | b"HINCRBYFLOAT" | b"SMOVE" | b"ZCOUNT" | b"ZINCRBY" | b"ZLEXCOUNT"
        | b"ZREMRANGEBYRANK" | b"ZREMRANGEBYSCORE" | b"ZREMRANGEBYLEX" => args.len() == 4,
        b"LINSERT" | b"LMOVE" => args.len() == 5,
        b"SET" | b"PQ.SET" => args.len() >= 3,
        b"PQ.SELECT" => args.len() >= 2,
        b"LPOP" | b"RPOP" | b"SPOP" | b"SRANDMEMBER" | b"ZPOPMIN" | b"ZPOPMAX" => {
            args.len() == 2 || args.len() == 3
        }
        b"ZRANK" | b"ZREVRANK" => args.len() == 3 || args.len() == 4,
        b"HRANDFIELD" | b"ZRANDMEMBER" => (2..=4).contains(&args.len()),
        b"EXPIRE" | b"EXPIREAT" | b"PEXPIRE" | b"PEXPIREAT" => args.len() == 3 || args.len() == 4,
        b"MGET" | b"GETEX" | b"SUNION" | b"SINTER" | b"SDIFF" | b"DEL" | b"UNLINK" | b"EXISTS"
        | b"SCAN" | b"TOUCH" | b"OBJECT" | b"CONFIG" | b"CLIENT" | b"LATENCY" | b"SLOWLOG"
        | b"DEBUG" | b"SUBSCRIBE" | b"PSUBSCRIBE" | b"SCRIPT" => args.len() >= 2,
        b"UNSUBSCRIBE" | b"PUNSUBSCRIBE" => true,
        b"MSET" | b"MSETNX" => args.len() >= 3 && (args.len() - 1).is_multiple_of(2),
        b"LPUSH" | b"RPUSH" | b"LPUSHX" | b"RPUSHX" | b"LPOS" | b"BLPOP" | b"BRPOP" | b"HMGET"
        | b"SADD" | b"SREM" | b"SMISMEMBER" | b"SUNIONSTORE" | b"SINTERSTORE" | b"SDIFFSTORE"
        | b"ZMSCORE" | b"ZREM" | b"COPY" | b"XPENDING" | b"EVAL" | b"EVALSHA" => args.len() >= 3,
        b"HSET" | b"HMSET" => args.len() >= 4 && (args.len() - 2).is_multiple_of(2),
        b"ZADD" | b"ZRANGE" | b"ZRANGEBYSCORE" | b"ZREVRANGEBYSCORE" | b"ZREVRANGE"
        | b"ZRANGEBYLEX" | b"XGROUP" | b"XACK" | b"XREAD" => args.len() >= 4,
        b"XREADGROUP" => args.len() >= 7,
        _ => {
            let truncated = &args[0][..args[0].len().min(64)];
            return Some(resp_err(&format!(
                "unknown command {}",
                String::from_utf8_lossy(truncated)
            )));
        }
    };
    if !valid_arity {
        return Some(wrong_args(&args[0]));
    }
    None
}

pub(super) async fn cmd_exec(
    store: &Store,
    conn: &mut ConnState,
    hub: &PubSubHub,
) -> (std::borrow::Cow<'static, [u8]>, bool) {
    let Some(ms) = conn.multi_state.take() else {
        return (resp_err("EXEC without MULTI"), false);
    };
    let watched = std::mem::take(&mut conn.watched);

    if ms.error {
        return (
            std::borrow::Cow::Borrowed(
                b"-EXECABORT Transaction discarded because of previous errors.\r\n",
            ),
            false,
        );
    }

    let _exec_guard = store.enter_exec().await;

    if store.cluster().is_enabled() {
        let mut owned_keys: Vec<Vec<u8>> = Vec::new();
        let mut any_write = false;
        for cmd_args in &ms.queued {
            if cmd_args.is_empty() {
                continue;
            }
            let cmd_upper: Vec<u8> = cmd_args[0].iter().map(|b| b.to_ascii_uppercase()).collect();
            if is_write_command(&cmd_upper) {
                any_write = true;
            }
            let effective = conn
                .pinned_namespace
                .as_deref()
                .map(|pinned| rewrite_pinned_args(&cmd_upper, cmd_args, pinned));
            let slice = effective.as_deref().unwrap_or(cmd_args);
            for k in extract_command_keys(&cmd_upper, slice) {
                owned_keys.push(k.to_vec());
            }
        }
        if !owned_keys.is_empty() {
            let key_refs: Vec<&[u8]> = owned_keys.iter().map(Vec::as_slice).collect();
            let was_asking = std::mem::take(&mut conn.asking);
            let decision = store.cluster().route_keys(
                &key_refs,
                any_write,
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

    if !watched.is_empty() {
        let dirty = watched
            .iter()
            .any(|((ns, key), &stamp)| store.watch_stamp(ns, key) != stamp);
        if dirty {
            return (resp_null_array(), false);
        }
    }

    let count = ms.queued.len();
    let mut buf: Vec<u8> = Vec::new();
    let mut should_quit = false;
    append_array_header(&mut buf, count);
    for cmd_args in ms.queued {
        let (resp, quit) = Box::pin(dispatch_inner(&cmd_args, store, conn, hub, true)).await;
        buf.extend_from_slice(&resp);
        if quit {
            should_quit = true;
        }
    }
    (std::borrow::Cow::Owned(buf), should_quit)
}

pub(super) async fn cmd_watch(
    args: &[Vec<u8>],
    store: &Store,
    conn: &mut ConnState,
) -> std::borrow::Cow<'static, [u8]> {
    if args.len() < 2 {
        return wrong_args(&args[0]);
    }
    if conn.multi_state.is_some() {
        return resp_err("WATCH inside MULTI is not allowed");
    }
    for raw_key in &args[1..] {
        let (ns, key) = parse_ns_key(raw_key);
        let stamp = store.watch_stamp(&ns, &key);
        conn.watched
            .insert((ns.into_owned(), key.into_owned()), stamp);
    }
    resp_ok()
}

pub(super) fn cmd_unwatch(conn: &mut ConnState) -> std::borrow::Cow<'static, [u8]> {
    conn.watched.clear();
    resp_ok()
}

// ═══════════════════════════════════════════════════════════════════════════════
// PUB-SUB COMMANDS (SUBSCRIBE / UNSUBSCRIBE / PSUBSCRIBE / PUNSUBSCRIBE / PUBLISH)
// ═══════════════════════════════════════════════════════════════════════════════
