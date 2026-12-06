use super::generic::*;
use super::hash::*;
use super::list::*;
use super::set::*;
use super::string::*;
use super::zset::*;
use super::*;
use crate::config;
use crate::store::StoreShards;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

fn make_store() -> Store {
    Arc::new(StoreShards::new(config::DEFAULT_MEMORY_LIMIT, 8))
}

fn make_conn() -> ConnState {
    ConnState::new(0)
}

fn make_hub() -> crate::pubsub::PubSubHub {
    crate::pubsub::new_hub()
}

fn args(parts: &[&str]) -> Vec<Vec<u8>> {
    parts.iter().map(|s| s.as_bytes().to_vec()).collect()
}

fn parse_int_resp(resp: &[u8]) -> i64 {
    assert!(
        resp.starts_with(b":"),
        "expected integer, got {:?}",
        std::str::from_utf8(resp)
    );
    std::str::from_utf8(&resp[1..resp.len() - 2])
        .unwrap()
        .parse()
        .unwrap()
}

fn parse_keys_resp(resp: &[u8]) -> Vec<String> {
    let s = std::str::from_utf8(resp).unwrap();
    let mut lines = s.split("\r\n");
    let header = lines.next().unwrap();
    assert!(header.starts_with('*'));
    let count: usize = header[1..].parse().unwrap();
    let mut keys = Vec::with_capacity(count);
    for _ in 0..count {
        let len_line = lines.next().unwrap();
        assert!(len_line.starts_with('$'));
        keys.push(lines.next().unwrap().to_string());
    }
    keys.sort();
    keys
}

// ── Namespace parsing ─────────────────────────────────────────────────────

#[test]
fn parse_ns_key_with_slash() {
    let (ns, key) = parse_ns_key(b"db1/foo");
    assert_eq!(ns, "db1");
    assert_eq!(key, "foo");
}

#[test]
fn parse_ns_key_without_slash_uses_default() {
    let (ns, key) = parse_ns_key(b"foo");
    assert_eq!(ns, "default");
    assert_eq!(key, "foo");
}

#[test]
fn parse_ns_key_splits_on_first_slash_only() {
    let (ns, key) = parse_ns_key(b"db1/sub/x");
    assert_eq!(ns, "db1");
    assert_eq!(key, "sub/x");
}

// ── PING / QUIT ───────────────────────────────────────────────────────────

#[tokio::test]
async fn ping_returns_pong() {
    let store = make_store();
    let mut conn = make_conn();
    let (resp, quit) = dispatch(&args(&["PING"]), &store, &mut conn, &make_hub()).await;
    assert_eq!(&*resp, b"+PONG\r\n");
    assert!(!quit);
}

#[tokio::test]
async fn ping_case_insensitive() {
    let store = make_store();
    let mut conn = make_conn();
    let (resp, _) = dispatch(&args(&["ping"]), &store, &mut conn, &make_hub()).await;
    assert_eq!(&*resp, b"+PONG\r\n");
}

#[tokio::test]
async fn quit_returns_ok_and_sets_quit_flag() {
    let store = make_store();
    let mut conn = make_conn();
    let (resp, quit) = dispatch(&args(&["QUIT"]), &store, &mut conn, &make_hub()).await;
    assert_eq!(&*resp, b"+OK\r\n");
    assert!(quit);
}

#[tokio::test]
async fn unknown_command_returns_error() {
    let store = make_store();
    let mut conn = make_conn();
    let (resp, quit) = dispatch(&args(&["BLORP"]), &store, &mut conn, &make_hub()).await;
    assert!(resp.starts_with(b"-ERR unknown command BLORP"));
    assert!(!quit);
}

// ── SET ───────────────────────────────────────────────────────────────────

#[tokio::test]
async fn set_and_get_roundtrip() {
    let store = make_store();
    assert_eq!(
        &*(cmd_set(&args(&["SET", "k", "hello"]), &store).await),
        b"+OK\r\n"
    );
    assert_eq!(
        &*(cmd_get(&args(&["GET", "k"]), &store).await),
        b"$5\r\nhello\r\n"
    );
}

#[tokio::test]
async fn set_overwrites_existing_key() {
    let store = make_store();
    cmd_set(&args(&["SET", "k", "first"]), &store).await;
    cmd_set(&args(&["SET", "k", "second"]), &store).await;
    assert_eq!(
        &*(cmd_get(&args(&["GET", "k"]), &store).await),
        b"$6\r\nsecond\r\n"
    );
}

#[tokio::test]
async fn set_too_few_args_returns_error() {
    let store = make_store();
    let resp = cmd_set(&args(&["SET", "k"]), &store).await;
    assert!(resp.starts_with(b"-ERR"));
}

#[tokio::test]
async fn set_four_args_returns_error() {
    let store = make_store();
    let resp = cmd_set(&args(&["SET", "k", "v", "EX"]), &store).await;
    assert!(resp.starts_with(b"-ERR"));
}

#[tokio::test]
async fn set_ex_stores_ttl_in_seconds() {
    let store = make_store();
    cmd_set(&args(&["SET", "k", "v", "EX", "100"]), &store).await;
    let secs = parse_int_resp(&cmd_ttl(&args(&["TTL", "k"]), &store).await);
    assert!(secs > 90 && secs <= 100, "unexpected TTL: {secs}");
}

#[tokio::test]
async fn set_px_stores_ttl_in_milliseconds() {
    let store = make_store();
    cmd_set(&args(&["SET", "k", "v", "PX", "5000"]), &store).await;
    let secs = parse_int_resp(&cmd_ttl(&args(&["TTL", "k"]), &store).await);
    assert!((4..=5).contains(&secs), "unexpected TTL: {secs}");
}

#[tokio::test]
async fn set_ex_case_insensitive() {
    let store = make_store();
    cmd_set(&args(&["SET", "k", "v", "ex", "60"]), &store).await;
    let secs = parse_int_resp(&cmd_ttl(&args(&["TTL", "k"]), &store).await);
    assert!(secs > 50 && secs <= 60);
}

// ── GET ───────────────────────────────────────────────────────────────────

#[tokio::test]
async fn get_missing_key_returns_null() {
    let store = make_store();
    assert_eq!(
        &*(cmd_get(&args(&["GET", "missing"]), &store).await),
        b"$-1\r\n"
    );
}

#[tokio::test]
async fn get_wrong_args_returns_error() {
    let store = make_store();
    let resp = cmd_get(&args(&["GET"]), &store).await;
    assert!(resp.starts_with(b"-ERR"));
}

#[tokio::test]
async fn get_increments_hit_counter() {
    let store = Arc::new(
        StoreShards::new(config::DEFAULT_MEMORY_LIMIT, 8).with_eviction(
            1.0,
            config::EvictionPolicy::Lfu,
            HashMap::new(),
        ),
    );
    cmd_set(&args(&["SET", "k", "v"]), &store).await;
    cmd_get(&args(&["GET", "k"]), &store).await;
    cmd_get(&args(&["GET", "k"]), &store).await;
    cmd_get(&args(&["GET", "k"]), &store).await;
    assert_eq!(
        store
            .read_shard("default", "k")
            .entries
            .get("default")
            .and_then(|ns| ns.get("k"))
            .unwrap()
            .hits
            .load(std::sync::atomic::Ordering::Relaxed),
        3
    );
}

// ── DEL (single) ─────────────────────────────────────────────────────────

#[tokio::test]
async fn del_existing_key_returns_1() {
    let store = make_store();
    cmd_set(&args(&["SET", "k", "v"]), &store).await;
    assert_eq!(&*(cmd_del(&args(&["DEL", "k"]), &store).await), b":1\r\n");
}

#[tokio::test]
async fn del_removes_key() {
    let store = make_store();
    cmd_set(&args(&["SET", "k", "v"]), &store).await;
    cmd_del(&args(&["DEL", "k"]), &store).await;
    assert_eq!(&*(cmd_get(&args(&["GET", "k"]), &store).await), b"$-1\r\n");
}

#[tokio::test]
async fn del_missing_key_returns_0() {
    let store = make_store();
    assert_eq!(
        &*(cmd_del(&args(&["DEL", "nope"]), &store).await),
        b":0\r\n"
    );
}

#[tokio::test]
async fn del_wrong_args_returns_error() {
    let store = make_store();
    let resp = cmd_del(&args(&["DEL"]), &store).await;
    assert!(resp.starts_with(b"-ERR"));
}

// ── DEL multiple keys ─────────────────────────────────────────────────────

#[tokio::test]
async fn del_multiple_keys_returns_count() {
    let store = make_store();
    cmd_set(&args(&["SET", "a", "1"]), &store).await;
    cmd_set(&args(&["SET", "b", "2"]), &store).await;
    cmd_set(&args(&["SET", "c", "3"]), &store).await;
    let resp = cmd_del(&args(&["DEL", "a", "b", "missing"]), &store).await;
    assert_eq!(parse_int_resp(&resp), 2);
}

// ── TTL ───────────────────────────────────────────────────────────────────

#[tokio::test]
async fn ttl_missing_key_returns_minus2() {
    let store = make_store();
    assert_eq!(
        &*(cmd_ttl(&args(&["TTL", "nope"]), &store).await),
        b":-2\r\n"
    );
}

#[tokio::test]
async fn ttl_key_without_expiry_returns_minus1() {
    let store = make_store();
    cmd_set(&args(&["SET", "k", "v"]), &store).await;
    assert_eq!(&*(cmd_ttl(&args(&["TTL", "k"]), &store).await), b":-1\r\n");
}

#[tokio::test]
async fn ttl_wrong_args_returns_error() {
    let store = make_store();
    let resp = cmd_ttl(&args(&["TTL"]), &store).await;
    assert!(resp.starts_with(b"-ERR"));
}

// ── INCR ─────────────────────────────────────────────────────────────────

#[tokio::test]
async fn incr_creates_key_with_value_1() {
    let store = make_store();
    assert_eq!(
        &*(cmd_incr(&args(&["INCR", "counter"]), &store).await),
        b":1\r\n"
    );
}

#[tokio::test]
async fn incr_increments_existing_value() {
    let store = make_store();
    cmd_set(&args(&["SET", "counter", "5"]), &store).await;
    assert_eq!(
        &*(cmd_incr(&args(&["INCR", "counter"]), &store).await),
        b":6\r\n"
    );
}

#[tokio::test]
async fn incr_wrong_type_returns_error() {
    let store = make_store();
    cmd_lpush(&args(&["LPUSH", "mylist", "v"]), &store).await;
    let resp = cmd_incr(&args(&["INCR", "mylist"]), &store).await;
    assert!(resp.starts_with(b"-WRONGTYPE"));
}

// ── INCRBY ───────────────────────────────────────────────────────────────

#[tokio::test]
async fn incrby_increments_by_amount() {
    let store = make_store();
    cmd_set(&args(&["SET", "k", "10"]), &store).await;
    let resp = cmd_incrby(&args(&["INCRBY", "k", "5"]), &store).await;
    assert_eq!(parse_int_resp(&resp), 15);
}

// ── APPEND / STRLEN ───────────────────────────────────────────────────────

#[tokio::test]
async fn append_creates_and_extends() {
    let store = make_store();
    let r1 = cmd_append(&args(&["APPEND", "k", "hello"]), &store).await;
    assert_eq!(parse_int_resp(&r1), 5);
    let r2 = cmd_append(&args(&["APPEND", "k", " world"]), &store).await;
    assert_eq!(parse_int_resp(&r2), 11);
    assert_eq!(
        &*(cmd_get(&args(&["GET", "k"]), &store).await),
        b"$11\r\nhello world\r\n"
    );
}

#[tokio::test]
async fn strlen_returns_length() {
    let store = make_store();
    cmd_set(&args(&["SET", "k", "hello"]), &store).await;
    let resp = cmd_strlen(&args(&["STRLEN", "k"]), &store).await;
    assert_eq!(parse_int_resp(&resp), 5);
}

#[tokio::test]
async fn strlen_missing_key_returns_0() {
    let store = make_store();
    let resp = cmd_strlen(&args(&["STRLEN", "missing"]), &store).await;
    assert_eq!(parse_int_resp(&resp), 0);
}

// ── LPUSH ────────────────────────────────────────────────────────────────

#[tokio::test]
async fn lpush_creates_list() {
    let store = make_store();
    assert_eq!(
        &*(cmd_lpush(&args(&["LPUSH", "mylist", "a"]), &store).await),
        b":1\r\n"
    );
}

#[tokio::test]
async fn lpush_multiple_values() {
    let store = make_store();
    let resp = cmd_lpush(&args(&["LPUSH", "mylist", "a", "b", "c"]), &store).await;
    assert_eq!(parse_int_resp(&resp), 3);
}

// ── RPUSH / RPOP ─────────────────────────────────────────────────────────

#[tokio::test]
async fn rpush_and_rpop() {
    let store = make_store();
    cmd_rpush(&args(&["RPUSH", "list", "a", "b", "c"]), &store).await;
    let resp = cmd_rpop(&args(&["RPOP", "list"]), &store).await;
    assert_eq!(&*resp, b"$1\r\nc\r\n");
}

#[tokio::test]
async fn rpush_returns_length() {
    let store = make_store();
    let resp = cmd_rpush(&args(&["RPUSH", "list", "x", "y"]), &store).await;
    assert_eq!(parse_int_resp(&resp), 2);
}

// ── MGET / MSET ──────────────────────────────────────────────────────────

#[tokio::test]
async fn mset_and_mget_roundtrip() {
    let store = make_store();
    cmd_mset(&args(&["MSET", "a", "1", "b", "2", "c", "3"]), &store).await;
    let resp = cmd_mget(&args(&["MGET", "a", "b", "c", "missing"]), &store).await;
    assert!(resp.starts_with(b"*4\r\n"), "expected *4 array");
    // value "1" encoded as bulk string
    let needle: &[u8] = b"$1\r\n1\r\n";
    assert!(
        resp.windows(needle.len()).any(|w| w == needle),
        "mget missing value 1"
    );
    let null_suffix: &[u8] = b"$-1\r\n";
    assert!(
        resp.ends_with(null_suffix),
        "mget missing null for missing key"
    );
}

// ── HSET / HGET / HGETALL ────────────────────────────────────────────────

#[tokio::test]
async fn hset_and_hget() {
    let store = make_store();
    let resp = cmd_hset(&args(&["HSET", "myhash", "field1", "value1"]), &store).await;
    assert_eq!(parse_int_resp(&resp), 1);
    let resp = cmd_hget(&args(&["HGET", "myhash", "field1"]), &store).await;
    assert_eq!(&*resp, b"$6\r\nvalue1\r\n");
}

#[tokio::test]
async fn hset_multiple_fields() {
    let store = make_store();
    let resp = cmd_hset(&args(&["HSET", "h", "f1", "v1", "f2", "v2"]), &store).await;
    assert_eq!(parse_int_resp(&resp), 2);
}

#[tokio::test]
async fn hgetall_resp2_flat_array() {
    let store = make_store();
    cmd_hset(&args(&["HSET", "h", "k", "v"]), &store).await;
    let mut conn = make_conn();
    conn.resp_version = 2;
    let resp = cmd_hgetall(&args(&["HGETALL", "h"]), &store, &conn).await;
    assert!(resp.starts_with(b"*2\r\n"));
}

#[tokio::test]
async fn hget_missing_field_returns_null() {
    let store = make_store();
    cmd_hset(&args(&["HSET", "h", "f", "v"]), &store).await;
    let resp = cmd_hget(&args(&["HGET", "h", "nofield"]), &store).await;
    assert_eq!(&*resp, b"$-1\r\n");
}

// ── SADD / SMEMBERS ──────────────────────────────────────────────────────

#[tokio::test]
async fn sadd_and_smembers() {
    let store = make_store();
    cmd_sadd(&args(&["SADD", "myset", "a", "b", "c"]), &store).await;
    let resp = cmd_smembers(&args(&["SMEMBERS", "myset"]), &store).await;
    let keys = parse_keys_resp(&resp);
    assert_eq!(keys, vec!["a", "b", "c"]);
}

#[tokio::test]
async fn sadd_returns_new_count() {
    let store = make_store();
    let r1 = cmd_sadd(&args(&["SADD", "s", "a", "b"]), &store).await;
    assert_eq!(parse_int_resp(&r1), 2);
    let r2 = cmd_sadd(&args(&["SADD", "s", "b", "c"]), &store).await;
    assert_eq!(parse_int_resp(&r2), 1); // only c is new
}

// ── ZADD / ZRANGE ────────────────────────────────────────────────────────

#[tokio::test]
async fn zadd_and_zrange() {
    let store = make_store();
    cmd_zadd(&args(&["ZADD", "z", "1", "a", "2", "b", "3", "c"]), &store).await;
    let resp = cmd_zrange(&args(&["ZRANGE", "z", "0", "-1"]), &store).await;
    let keys = parse_keys_resp(&resp);
    assert_eq!(keys, vec!["a", "b", "c"]);
}

#[tokio::test]
async fn zadd_returns_added_count() {
    let store = make_store();
    let resp = cmd_zadd(&args(&["ZADD", "z", "1", "a", "2", "b"]), &store).await;
    assert_eq!(parse_int_resp(&resp), 2);
}

#[tokio::test]
async fn zrange_withscores() {
    let store = make_store();
    cmd_zadd(&args(&["ZADD", "z", "1.5", "a"]), &store).await;
    let resp = cmd_zrange(&args(&["ZRANGE", "z", "0", "-1", "WITHSCORES"]), &store).await;
    assert!(resp.contains(&b'a'));
    assert!(resp.windows(3).any(|w| w == b"1.5"));
}

// ── TYPE ─────────────────────────────────────────────────────────────────

#[tokio::test]
async fn type_returns_correct_types() {
    let store = make_store();
    cmd_set(&args(&["SET", "s", "v"]), &store).await;
    cmd_lpush(&args(&["LPUSH", "l", "v"]), &store).await;
    cmd_hset(&args(&["HSET", "h", "f", "v"]), &store).await;
    cmd_sadd(&args(&["SADD", "st", "v"]), &store).await;
    cmd_zadd(&args(&["ZADD", "z", "1", "v"]), &store).await;

    assert_eq!(
        &*(cmd_type(&args(&["TYPE", "s"]), &store).await),
        b"+string\r\n"
    );
    assert_eq!(
        &*(cmd_type(&args(&["TYPE", "l"]), &store).await),
        b"+list\r\n"
    );
    assert_eq!(
        &*(cmd_type(&args(&["TYPE", "h"]), &store).await),
        b"+hash\r\n"
    );
    assert_eq!(
        &*(cmd_type(&args(&["TYPE", "st"]), &store).await),
        b"+set\r\n"
    );
    assert_eq!(
        &*(cmd_type(&args(&["TYPE", "z"]), &store).await),
        b"+zset\r\n"
    );
    assert_eq!(
        &*(cmd_type(&args(&["TYPE", "missing"]), &store).await),
        b"+none\r\n"
    );
}

// ── DBSIZE ───────────────────────────────────────────────────────────────

#[tokio::test]
async fn dbsize_counts_all_keys() {
    let store = make_store();
    cmd_set(&args(&["SET", "a", "1"]), &store).await;
    cmd_set(&args(&["SET", "b", "2"]), &store).await;
    cmd_set(&args(&["SET", "ns/c", "3"]), &store).await;
    let resp = cmd_dbsize(&args(&["DBSIZE"]), &store, None).await;
    assert_eq!(parse_int_resp(&resp), 3);
}

// ── EXISTS ───────────────────────────────────────────────────────────────

#[tokio::test]
async fn exists_returns_count() {
    let store = make_store();
    cmd_set(&args(&["SET", "a", "1"]), &store).await;
    cmd_set(&args(&["SET", "b", "2"]), &store).await;
    let resp = cmd_exists(&args(&["EXISTS", "a", "b", "missing"]), &store).await;
    assert_eq!(parse_int_resp(&resp), 2);
}

// ── EXPIRE ───────────────────────────────────────────────────────────────

#[tokio::test]
async fn expire_sets_ttl() {
    let store = make_store();
    cmd_set(&args(&["SET", "k", "v"]), &store).await;
    let resp = cmd_expire(&args(&["EXPIRE", "k", "100"]), &store).await;
    assert_eq!(parse_int_resp(&resp), 1);
    let ttl = parse_int_resp(&cmd_ttl(&args(&["TTL", "k"]), &store).await);
    assert!(ttl > 90 && ttl <= 100);
}

#[tokio::test]
async fn expire_missing_key_returns_0() {
    let store = make_store();
    let resp = cmd_expire(&args(&["EXPIRE", "missing", "100"]), &store).await;
    assert_eq!(parse_int_resp(&resp), 0);
}

#[tokio::test]
async fn scheduler_expires_key_without_followup_access() {
    let store = make_store();
    cmd_set(&args(&["SET", "k", "v", "PX", "20"]), &store).await;

    // Poll for asynchronous scheduler-driven expiration.
    for _ in 0..30 {
        let exists = store
            .read_shard("default", "k")
            .entries
            .get("default")
            .and_then(|ns| ns.get("k"))
            .is_some();
        if !exists {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    let exists = store
        .read_shard("default", "k")
        .entries
        .get("default")
        .and_then(|ns| ns.get("k"))
        .is_some();
    assert!(!exists, "key should be removed by expiry scheduler");
}

#[tokio::test]
async fn stale_expiry_events_do_not_delete_after_persist() {
    let store = make_store();
    cmd_set(&args(&["SET", "k", "v", "PX", "20"]), &store).await;
    assert_eq!(
        &*(cmd_persist(&args(&["PERSIST", "k"]), &store).await),
        b":1\r\n"
    );

    tokio::time::sleep(Duration::from_millis(60)).await;

    assert_eq!(
        &*(cmd_get(&args(&["GET", "k"]), &store).await),
        b"$1\r\nv\r\n"
    );
}

#[tokio::test]
async fn stale_shorter_expiry_does_not_override_longer_one() {
    let store = make_store();
    cmd_set(&args(&["SET", "k", "v", "PX", "20"]), &store).await;
    assert_eq!(
        &*(cmd_pexpire(&args(&["PEXPIRE", "k", "120"]), &store).await),
        b":1\r\n"
    );

    tokio::time::sleep(Duration::from_millis(50)).await;

    assert_eq!(
        &*(cmd_get(&args(&["GET", "k"]), &store).await),
        b"$1\r\nv\r\n"
    );
}

// ── Namespace tests ───────────────────────────────────────────────────────

#[tokio::test]
async fn namespaced_keys_are_isolated() {
    let store = make_store();
    cmd_set(&args(&["SET", "ns1/k", "v1"]), &store).await;
    cmd_set(&args(&["SET", "ns2/k", "v2"]), &store).await;
    assert_eq!(
        &*(cmd_get(&args(&["GET", "ns1/k"]), &store).await),
        b"$2\r\nv1\r\n"
    );
    assert_eq!(
        &*(cmd_get(&args(&["GET", "ns2/k"]), &store).await),
        b"$2\r\nv2\r\n"
    );
}

#[tokio::test]
async fn namespaced_del_only_affects_its_namespace() {
    let store = make_store();
    cmd_set(&args(&["SET", "ns1/k", "v1"]), &store).await;
    cmd_set(&args(&["SET", "ns2/k", "v2"]), &store).await;
    cmd_del(&args(&["DEL", "ns1/k"]), &store).await;
    assert_eq!(
        &*(cmd_get(&args(&["GET", "ns1/k"]), &store).await),
        b"$-1\r\n"
    );
    assert_eq!(
        &*(cmd_get(&args(&["GET", "ns2/k"]), &store).await),
        b"$2\r\nv2\r\n"
    );
}

#[tokio::test]
async fn namespaced_incr_counters_are_isolated() {
    let store = make_store();
    cmd_incr(&args(&["INCR", "ns1/counter"]), &store).await;
    cmd_incr(&args(&["INCR", "ns1/counter"]), &store).await;
    cmd_incr(&args(&["INCR", "ns2/counter"]), &store).await;
    assert_eq!(
        &*(cmd_incr(&args(&["INCR", "ns1/counter"]), &store).await),
        b":3\r\n"
    );
    assert_eq!(
        &*(cmd_incr(&args(&["INCR", "ns2/counter"]), &store).await),
        b":2\r\n"
    );
}

#[tokio::test]
async fn namespaced_lpush_lists_are_isolated() {
    let store = make_store();
    cmd_lpush(&args(&["LPUSH", "ns1/list", "a"]), &store).await;
    cmd_lpush(&args(&["LPUSH", "ns2/list", "b"]), &store).await;
    assert_eq!(
        &*(cmd_lpush(&args(&["LPUSH", "ns1/list", "c"]), &store).await),
        b":2\r\n"
    );
    assert_eq!(
        &*(cmd_lpush(&args(&["LPUSH", "ns2/list", "d"]), &store).await),
        b":2\r\n"
    );
}

#[tokio::test]
async fn namespaced_ttl_is_per_namespace() {
    let store = make_store();
    cmd_set(&args(&["SET", "ns1/k", "v", "EX", "100"]), &store).await;
    cmd_set(&args(&["SET", "ns2/k", "v"]), &store).await;
    let secs = parse_int_resp(&cmd_ttl(&args(&["TTL", "ns1/k"]), &store).await);
    assert!(secs > 0, "ns1/k should have TTL");
    // ns2/k has no expiry -> -1
    assert_eq!(
        &*(cmd_ttl(&args(&["TTL", "ns2/k"]), &store).await),
        b":-1\r\n"
    );
}

#[tokio::test]
async fn del_last_key_in_namespace_cleans_up_namespace_map() {
    let store = make_store();
    cmd_set(&args(&["SET", "ns/k", "v"]), &store).await;
    cmd_del(&args(&["DEL", "ns/k"]), &store).await;
    assert!(!store.read_shard("ns", "k").entries.contains_key("ns"));
}

#[tokio::test]
async fn namespaced_memory_accounting() {
    let store = make_store();
    // "ns" (2) + "k" (1) + "v" (1) = 4
    cmd_set(&args(&["SET", "ns/k", "v"]), &store).await;
    assert_eq!(store.used_bytes(), 4);
}

// ── glob_match unit tests ─────────────────────────────────────────────────

#[test]
fn glob_star_matches_anything() {
    assert!(glob_match(b"*", b"hello"));
    assert!(glob_match(b"*", b""));
    assert!(glob_match(b"h*", b"hello"));
    assert!(glob_match(b"*o", b"hello"));
    assert!(glob_match(b"h*o", b"hello"));
    assert!(!glob_match(b"h*x", b"hello"));
}

#[test]
fn glob_question_mark_matches_one_char() {
    assert!(glob_match(b"h?llo", b"hello"));
    assert!(glob_match(b"h?llo", b"hallo"));
    assert!(!glob_match(b"h?llo", b"hllo"));
    assert!(!glob_match(b"h?llo", b"heello"));
}

#[test]
fn glob_bracket_class() {
    assert!(glob_match(b"h[ae]llo", b"hello"));
    assert!(glob_match(b"h[ae]llo", b"hallo"));
    assert!(!glob_match(b"h[ae]llo", b"hillo"));
}

#[test]
fn glob_bracket_negate() {
    assert!(glob_match(b"h[^e]llo", b"hallo"));
    assert!(!glob_match(b"h[^e]llo", b"hello"));
    assert!(glob_match(b"h[!e]llo", b"hbllo"));
}

#[test]
fn glob_bracket_range() {
    assert!(glob_match(b"h[a-b]llo", b"hallo"));
    assert!(glob_match(b"h[a-b]llo", b"hbllo"));
    assert!(!glob_match(b"h[a-b]llo", b"hcllo"));
}

// ── KEYS command tests ────────────────────────────────────────────────────

#[tokio::test]
async fn keys_wildcard_returns_all_keys() {
    let store = make_store();
    cmd_set(&args(&["SET", "foo", "1"]), &store).await;
    cmd_set(&args(&["SET", "bar", "2"]), &store).await;
    let resp = cmd_keys(&args(&["KEYS", "*"]), &store, None).await;
    let keys = parse_keys_resp(&resp);
    assert_eq!(keys, vec!["bar", "foo"]);
}

#[tokio::test]
async fn keys_empty_store_returns_empty_array() {
    let store = make_store();
    assert_eq!(
        &*(cmd_keys(&args(&["KEYS", "*"]), &store, None).await),
        b"*0\r\n"
    );
}

#[tokio::test]
async fn keys_prefix_pattern() {
    let store = make_store();
    cmd_set(&args(&["SET", "foo", "1"]), &store).await;
    cmd_set(&args(&["SET", "foobar", "2"]), &store).await;
    cmd_set(&args(&["SET", "baz", "3"]), &store).await;
    let keys = parse_keys_resp(&cmd_keys(&args(&["KEYS", "foo*"]), &store, None).await);
    assert_eq!(keys, vec!["foo", "foobar"]);
}

#[tokio::test]
async fn keys_question_mark_pattern() {
    let store = make_store();
    cmd_set(&args(&["SET", "hello", "1"]), &store).await;
    cmd_set(&args(&["SET", "hallo", "2"]), &store).await;
    cmd_set(&args(&["SET", "hillo", "3"]), &store).await;
    cmd_set(&args(&["SET", "world", "4"]), &store).await;
    let keys = parse_keys_resp(&cmd_keys(&args(&["KEYS", "h?llo"]), &store, None).await);
    assert_eq!(keys, vec!["hallo", "hello", "hillo"]);
}

#[tokio::test]
async fn keys_bracket_pattern() {
    let store = make_store();
    cmd_set(&args(&["SET", "hello", "1"]), &store).await;
    cmd_set(&args(&["SET", "hallo", "2"]), &store).await;
    cmd_set(&args(&["SET", "hillo", "3"]), &store).await;
    let keys = parse_keys_resp(&cmd_keys(&args(&["KEYS", "h[ae]llo"]), &store, None).await);
    assert_eq!(keys, vec!["hallo", "hello"]);
}

#[tokio::test]
async fn keys_no_match_returns_empty_array() {
    let store = make_store();
    cmd_set(&args(&["SET", "foo", "1"]), &store).await;
    assert_eq!(
        &*(cmd_keys(&args(&["KEYS", "z*"]), &store, None).await),
        b"*0\r\n"
    );
}

// Degenerate glob pattern that was exponential in the recursive implementation.
// Verifies the iterative O(N·M) implementation completes promptly.
#[test]
fn glob_match_degenerate_star_pattern_is_linear() {
    // Pattern: *a*a*a*a*a against a string of 30 'b's — no match, worst case for backtracking.
    let pattern = b"*a*a*a*a*a";
    let text = b"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    assert!(!glob_match(pattern, text));
}

#[test]
fn glob_match_star_matches_empty() {
    assert!(glob_match(b"*", b""));
    assert!(glob_match(b"a*", b"a"));
    assert!(glob_match(b"*b", b"b"));
}

#[test]
fn glob_match_multiple_stars() {
    assert!(glob_match(b"a*b*c", b"aXbYc"));
    assert!(glob_match(b"a*b*c", b"abc"));
    assert!(glob_match(b"a*b*c", b"abXc")); // * matches empty, b matches b, * matches X
    assert!(!glob_match(b"a*b*c", b"aXYZ")); // no 'c' at end
}

#[test]
fn glob_match_class_negation() {
    assert!(glob_match(b"h[^e]llo", b"hallo"));
    assert!(!glob_match(b"h[^e]llo", b"hello"));
}

#[tokio::test]
async fn keys_skips_expired_entries() {
    let store = make_store();
    cmd_set(&args(&["SET", "live", "1"]), &store).await;
    cmd_set(&args(&["SET", "dying", "2", "PX", "1"]), &store).await;
    tokio::time::sleep(Duration::from_millis(10)).await;
    let keys = parse_keys_resp(&cmd_keys(&args(&["KEYS", "*"]), &store, None).await);
    assert_eq!(keys, vec!["live"]);
}

#[tokio::test]
async fn keys_namespaced_wildcard() {
    let store = make_store();
    cmd_set(&args(&["SET", "ns1/a", "1"]), &store).await;
    cmd_set(&args(&["SET", "ns1/b", "2"]), &store).await;
    cmd_set(&args(&["SET", "ns2/c", "3"]), &store).await;
    cmd_set(&args(&["SET", "plain", "4"]), &store).await;
    let all = parse_keys_resp(&cmd_keys(&args(&["KEYS", "*"]), &store, None).await);
    assert!(all.contains(&"ns1/a".to_string()));
    assert!(all.contains(&"ns1/b".to_string()));
    assert!(all.contains(&"ns2/c".to_string()));
    assert!(all.contains(&"plain".to_string()));
    let ns1 = parse_keys_resp(&cmd_keys(&args(&["KEYS", "ns1/*"]), &store, None).await);
    assert_eq!(ns1, vec!["ns1/a", "ns1/b"]);
}

#[tokio::test]
async fn keys_wrong_args_returns_error() {
    let store = make_store();
    assert!(
        cmd_keys(&args(&["KEYS"]), &store, None)
            .await
            .starts_with(b"-ERR")
    );
}

// ── Memory limit tests ────────────────────────────────────────────────────

#[tokio::test]
async fn set_rejected_when_memory_limit_exceeded() {
    let store = Arc::new(StoreShards::new(1, 8));
    let resp = cmd_set(&args(&["SET", "k", "toolarge"]), &store).await;
    assert!(resp.starts_with(b"-ERR OOM"));
}

// ── EAR tests ─────────────────────────────────────────────────────────────

fn make_ear_store() -> Store {
    let mut ns_policies = HashMap::new();
    ns_policies.insert(
        "session".to_string(),
        config::EvictionPolicy::ExpireAfterRead,
    );
    Arc::new(
        StoreShards::new(config::DEFAULT_MEMORY_LIMIT, 8).with_eviction(
            1.0,
            config::EvictionPolicy::None,
            ns_policies,
        ),
    )
}

#[tokio::test]
async fn get_on_ear_namespace_marks_key_pending() {
    let store = make_ear_store();
    cmd_set(&args(&["SET", "session/token", "abc"]), &store).await;
    cmd_get(&args(&["GET", "session/token"]), &store).await;
    assert!(
        store
            .read_shard("session", "token")
            .ear_pending
            .contains(&("session".to_string(), "token".to_string()))
    );
}

#[tokio::test]
async fn get_on_non_ear_namespace_does_not_mark() {
    let store = make_ear_store();
    cmd_set(&args(&["SET", "default/foo", "bar"]), &store).await;
    cmd_get(&args(&["GET", "default/foo"]), &store).await;
    assert!(
        !store
            .read_shard("default", "foo")
            .ear_pending
            .contains(&("default".to_string(), "foo".to_string()))
    );
}

#[tokio::test]
async fn get_on_missing_key_does_not_mark() {
    let store = make_ear_store();
    cmd_get(&args(&["GET", "session/missing"]), &store).await;
    assert!(store.read_all().iter().all(|db| db.ear_pending.is_empty()));
}

#[tokio::test]
async fn ear_sweep_deletes_marked_keys() {
    let store = make_ear_store();
    cmd_set(&args(&["SET", "session/token", "abc"]), &store).await;
    // Mark the key for EAR eviction.
    store
        .write_shard("session", "token")
        .mark_ear("session", "token");
    // Simulate a single sweep cycle.
    let pending: Vec<(String, String)> = store
        .read_all()
        .iter()
        .flat_map(|db| db.ear_pending.iter().cloned())
        .collect();
    for (ns, key) in &pending {
        let mut db = store.write_shard(ns, key);
        if db.ear_pending.contains(&(ns.clone(), key.clone()))
            && db
                .entries
                .get::<str>(ns.as_ref())
                .and_then(|m| m.get::<str>(key.as_ref()))
                .is_some_and(|e| !e.is_expired())
        {
            db.delete(ns, key);
        }
    }
    assert!(
        store
            .read_shard("session", "token")
            .entries
            .get("session")
            .and_then(|ns| ns.get("token"))
            .is_none()
    );
}

#[tokio::test]
async fn ear_write_after_mark_cancels_eviction() {
    let store = make_ear_store();
    cmd_set(&args(&["SET", "session/token", "abc"]), &store).await;
    // Mark for eviction.
    store
        .write_shard("session", "token")
        .mark_ear("session", "token");
    assert!(
        store
            .read_shard("session", "token")
            .ear_pending
            .contains(&("session".to_string(), "token".to_string()))
    );
    // A write clears the EAR mark.
    cmd_set(&args(&["SET", "session/token", "new"]), &store).await;
    assert!(
        !store
            .read_shard("session", "token")
            .ear_pending
            .contains(&("session".to_string(), "token".to_string()))
    );
}

#[tokio::test]
async fn hget_found_field_marks_hash_key() {
    let store = make_ear_store();
    cmd_hset(&args(&["HSET", "session/h", "f1", "v1"]), &store).await;
    cmd_hget(&args(&["HGET", "session/h", "f1"]), &store).await;
    assert!(
        store
            .read_shard("session", "h")
            .ear_pending
            .contains(&("session".to_string(), "h".to_string()))
    );
}

#[tokio::test]
async fn hget_missing_field_does_not_mark_hash_key() {
    let store = make_ear_store();
    cmd_hset(&args(&["HSET", "session/h", "f1", "v1"]), &store).await;
    cmd_hget(&args(&["HGET", "session/h", "missing"]), &store).await;
    assert!(
        !store
            .read_shard("session", "h")
            .ear_pending
            .contains(&("session".to_string(), "h".to_string()))
    );
}

#[tokio::test]
async fn run_ear_sweep_task_deletes_keys() {
    let store = make_ear_store();
    cmd_set(&args(&["SET", "session/tok", "val"]), &store).await;
    // GET marks the key for EAR eviction.
    cmd_get(&args(&["GET", "session/tok"]), &store).await;
    assert!(
        store
            .read_shard("session", "tok")
            .ear_pending
            .contains(&("session".to_string(), "tok".to_string()))
    );
    // Spawn the sweep task.
    tokio::spawn(run_ear_sweep(Arc::clone(&store)));
    // Wait for the sweep to run (interval is 1 s, but give it headroom).
    for _ in 0..20 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        if store
            .read_shard("session", "tok")
            .entries
            .get("session")
            .and_then(|ns| ns.get("tok"))
            .is_none()
        {
            return;
        }
    }
    panic!("EAR sweep did not delete the key within 2 seconds");
}

// ── MULTI / EXEC / DISCARD ────────────────────────────────────────────────

fn make_conn_with_pubsub() -> ConnState {
    let (tx, _rx) = tokio::sync::mpsc::channel(PUBSUB_CHANNEL_CAPACITY);
    let mut conn = ConnState::new(0);
    conn.pubsub_tx = Some(tx);
    conn
}

#[tokio::test]
async fn multi_exec_empty_transaction() {
    let store = make_store();
    let hub = make_hub();
    let mut conn = make_conn();
    let (r, _) = dispatch(&args(&["MULTI"]), &store, &mut conn, &hub).await;
    assert_eq!(&*r, b"+OK\r\n");
    let (r, _) = dispatch(&args(&["EXEC"]), &store, &mut conn, &hub).await;
    assert_eq!(&*r, b"*0\r\n");
}

#[tokio::test]
async fn multi_exec_queues_and_executes() {
    let store = make_store();
    let hub = make_hub();
    let mut conn = make_conn();
    dispatch(&args(&["MULTI"]), &store, &mut conn, &hub).await;
    let (r, _) = dispatch(&args(&["SET", "k", "v"]), &store, &mut conn, &hub).await;
    assert_eq!(&*r, b"+QUEUED\r\n");
    let (r, _) = dispatch(&args(&["GET", "k"]), &store, &mut conn, &hub).await;
    assert_eq!(&*r, b"+QUEUED\r\n");
    let (resp, _) = dispatch(&args(&["EXEC"]), &store, &mut conn, &hub).await;
    // Should be *2 array containing +OK and $1\r\nv
    assert!(resp.starts_with(b"*2\r\n"));
    assert!(resp.windows(4).any(|w| w == b"+OK\r"));
    assert!(resp.windows(2).any(|w| w == b"$1"));
}

#[tokio::test]
async fn multi_nested_returns_error() {
    let store = make_store();
    let hub = make_hub();
    let mut conn = make_conn();
    dispatch(&args(&["MULTI"]), &store, &mut conn, &hub).await;
    let (r, _) = dispatch(&args(&["MULTI"]), &store, &mut conn, &hub).await;
    assert!(r.starts_with(b"-ERR MULTI calls can not be nested"));
}

#[tokio::test]
async fn discard_clears_queue() {
    let store = make_store();
    let hub = make_hub();
    let mut conn = make_conn();
    dispatch(&args(&["MULTI"]), &store, &mut conn, &hub).await;
    dispatch(&args(&["SET", "k", "v"]), &store, &mut conn, &hub).await;
    let (r, _) = dispatch(&args(&["DISCARD"]), &store, &mut conn, &hub).await;
    assert_eq!(&*r, b"+OK\r\n");
    assert!(conn.multi_state.is_none());
    // Key should not exist since transaction was discarded.
    let (r, _) = dispatch(&args(&["GET", "k"]), &store, &mut conn, &hub).await;
    assert_eq!(&*r, b"$-1\r\n");
}

#[tokio::test]
async fn exec_without_multi_returns_error() {
    let store = make_store();
    let hub = make_hub();
    let mut conn = make_conn();
    let (r, _) = dispatch(&args(&["EXEC"]), &store, &mut conn, &hub).await;
    assert!(r.starts_with(b"-ERR EXEC without MULTI"));
}

#[tokio::test]
async fn discard_without_multi_returns_error() {
    let store = make_store();
    let hub = make_hub();
    let mut conn = make_conn();
    let (r, _) = dispatch(&args(&["DISCARD"]), &store, &mut conn, &hub).await;
    assert!(r.starts_with(b"-ERR DISCARD without MULTI"));
}

// ── WATCH / UNWATCH ───────────────────────────────────────────────────────

#[tokio::test]
async fn watch_exec_succeeds_when_key_unchanged() {
    let store = make_store();
    let hub = make_hub();
    let mut conn = make_conn();
    // Set key first.
    cmd_set(&args(&["SET", "k", "1"]), &store).await;
    // WATCH then MULTI+EXEC: no one else changed k.
    dispatch(&args(&["WATCH", "k"]), &store, &mut conn, &hub).await;
    dispatch(&args(&["MULTI"]), &store, &mut conn, &hub).await;
    dispatch(&args(&["GET", "k"]), &store, &mut conn, &hub).await;
    let (resp, _) = dispatch(&args(&["EXEC"]), &store, &mut conn, &hub).await;
    // Should return array (not nil).
    assert!(resp.starts_with(b"*1\r\n"));
}

#[tokio::test]
async fn watch_exec_returns_nil_when_key_modified() {
    let store = make_store();
    let hub = make_hub();
    let mut conn = make_conn();
    cmd_set(&args(&["SET", "k", "1"]), &store).await;
    dispatch(&args(&["WATCH", "k"]), &store, &mut conn, &hub).await;
    // Simulate another client modifying k.
    cmd_set(&args(&["SET", "k", "2"]), &store).await;
    dispatch(&args(&["MULTI"]), &store, &mut conn, &hub).await;
    dispatch(&args(&["GET", "k"]), &store, &mut conn, &hub).await;
    let (resp, _) = dispatch(&args(&["EXEC"]), &store, &mut conn, &hub).await;
    // Optimistic lock failure → null array.
    assert_eq!(&*resp, b"*-1\r\n");
}

#[tokio::test]
async fn watch_inside_multi_returns_error() {
    let store = make_store();
    let hub = make_hub();
    let mut conn = make_conn();
    dispatch(&args(&["MULTI"]), &store, &mut conn, &hub).await;
    let (r, _) = dispatch(&args(&["WATCH", "k"]), &store, &mut conn, &hub).await;
    assert!(r.starts_with(b"-ERR WATCH inside MULTI is not allowed"));
}

#[tokio::test]
async fn unwatch_clears_watched_keys() {
    let store = make_store();
    let hub = make_hub();
    let mut conn = make_conn();
    dispatch(&args(&["WATCH", "k"]), &store, &mut conn, &hub).await;
    assert!(!conn.watched.is_empty());
    dispatch(&args(&["UNWATCH"]), &store, &mut conn, &hub).await;
    assert!(conn.watched.is_empty());
}

// ── PUBLISH / SUBSCRIBE ───────────────────────────────────────────────────

#[tokio::test]
async fn publish_with_no_subscribers_returns_zero() {
    let store = make_store();
    let hub = make_hub();
    let mut conn = make_conn();
    let (r, _) = dispatch(
        &args(&["PUBLISH", "chan", "hello"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    assert_eq!(&*r, b":0\r\n");
}

#[tokio::test]
async fn subscribe_reply_format() {
    let store = make_store();
    let hub = make_hub();
    let mut conn = make_conn_with_pubsub();
    let (r, _) = dispatch(&args(&["SUBSCRIBE", "news"]), &store, &mut conn, &hub).await;
    // *3\r\n$9\r\nsubscribe\r\n$4\r\nnews\r\n:1\r\n
    assert!(r.starts_with(b"*3\r\n"));
    assert!(r.windows(9).any(|w| w == b"subscribe"));
    assert!(conn.subscribed_channels.contains("news"));
}

#[tokio::test]
async fn publish_delivers_to_subscriber() {
    let hub = make_hub();
    let store = make_store();

    // Subscriber connection.
    let (sub_tx, mut sub_rx) = tokio::sync::mpsc::channel::<PubSubMessage>(PUBSUB_CHANNEL_CAPACITY);
    let mut sub_conn = ConnState::new(1);
    sub_conn.pubsub_tx = Some(sub_tx);

    // Publisher connection (no pubsub channel needed).
    let mut pub_conn = make_conn();

    dispatch(&args(&["SUBSCRIBE", "events"]), &store, &mut sub_conn, &hub).await;

    let (r, _) = dispatch(
        &args(&["PUBLISH", "events", "ping"]),
        &store,
        &mut pub_conn,
        &hub,
    )
    .await;
    assert_eq!(&*r, b":1\r\n"); // 1 subscriber received it

    let msg = sub_rx.try_recv().expect("message should be in channel");
    match msg {
        PubSubMessage::Message { channel, data } => {
            assert_eq!(channel, "events");
            assert_eq!(&data[..], b"ping");
        }
        other => panic!("unexpected message type: {other:?}"),
    }
}

#[tokio::test]
async fn psubscribe_matches_pattern() {
    let hub = make_hub();
    let store = make_store();

    let (sub_tx, mut sub_rx) = tokio::sync::mpsc::channel::<PubSubMessage>(PUBSUB_CHANNEL_CAPACITY);
    let mut sub_conn = ConnState::new(2);
    sub_conn.pubsub_tx = Some(sub_tx);

    let mut pub_conn = make_conn();

    dispatch(
        &args(&["PSUBSCRIBE", "news.*"]),
        &store,
        &mut sub_conn,
        &hub,
    )
    .await;
    assert!(sub_conn.subscribed_patterns.contains("news.*"));

    dispatch(
        &args(&["PUBLISH", "news.sports", "goal"]),
        &store,
        &mut pub_conn,
        &hub,
    )
    .await;

    let msg = sub_rx.try_recv().expect("pmessage should be in channel");
    match msg {
        PubSubMessage::PMessage {
            pattern,
            channel,
            data,
        } => {
            assert_eq!(pattern, "news.*");
            assert_eq!(channel, "news.sports");
            assert_eq!(&data[..], b"goal");
        }
        other => panic!("unexpected message type: {other:?}"),
    }
}

#[tokio::test]
async fn command_rejected_in_pubsub_mode() {
    let store = make_store();
    let hub = make_hub();
    let mut conn = make_conn_with_pubsub();
    dispatch(&args(&["SUBSCRIBE", "ch"]), &store, &mut conn, &hub).await;
    let (r, _) = dispatch(&args(&["SET", "k", "v"]), &store, &mut conn, &hub).await;
    assert!(r.starts_with(b"-ERR Command not allowed in pub/sub mode"));
}

// ── HDEL ─────────────────────────────────────────────────────────────────

#[tokio::test]
async fn hdel_returns_count_of_deleted_fields() {
    let store = make_store();
    cmd_hset(
        &args(&["HSET", "h", "f1", "v1", "f2", "v2", "f3", "v3"]),
        &store,
    )
    .await;
    // delete two existing fields and one missing — should return 2
    let resp = cmd_hdel(&args(&["HDEL", "h", "f1", "f3", "nope"]), &store).await;
    assert_eq!(parse_int_resp(&resp), 2);
    // f2 should still be present
    let resp = cmd_hget(&args(&["HGET", "h", "f2"]), &store).await;
    assert_eq!(&*resp, b"$2\r\nv2\r\n");
}

#[tokio::test]
async fn hdel_missing_key_returns_0() {
    let store = make_store();
    let resp = cmd_hdel(&args(&["HDEL", "nokey", "f"]), &store).await;
    assert_eq!(parse_int_resp(&resp), 0);
}

// ── HEXISTS ───────────────────────────────────────────────────────────────

#[tokio::test]
async fn hexists_returns_1_for_existing_field() {
    let store = make_store();
    cmd_hset(&args(&["HSET", "h", "field", "val"]), &store).await;
    let resp = cmd_hexists(&args(&["HEXISTS", "h", "field"]), &store).await;
    assert_eq!(parse_int_resp(&resp), 1);
}

#[tokio::test]
async fn hexists_returns_0_for_missing_field_and_missing_key() {
    let store = make_store();
    cmd_hset(&args(&["HSET", "h", "field", "val"]), &store).await;
    // existing hash, missing field
    let resp = cmd_hexists(&args(&["HEXISTS", "h", "nope"]), &store).await;
    assert_eq!(parse_int_resp(&resp), 0);
    // missing key entirely
    let resp = cmd_hexists(&args(&["HEXISTS", "nokey", "f"]), &store).await;
    assert_eq!(parse_int_resp(&resp), 0);
}

// ── HKEYS ─────────────────────────────────────────────────────────────────

#[tokio::test]
async fn hkeys_returns_all_field_names() {
    let store = make_store();
    cmd_hset(
        &args(&["HSET", "h", "alpha", "1", "beta", "2", "gamma", "3"]),
        &store,
    )
    .await;
    let resp = cmd_hkeys(&args(&["HKEYS", "h"]), &store).await;
    let keys = parse_keys_resp(&resp);
    assert_eq!(keys, vec!["alpha", "beta", "gamma"]);
}

#[tokio::test]
async fn hkeys_missing_key_returns_empty_array() {
    let store = make_store();
    let resp = cmd_hkeys(&args(&["HKEYS", "nokey"]), &store).await;
    assert_eq!(&*resp, b"*0\r\n");
}

// ── HVALS ─────────────────────────────────────────────────────────────────

#[tokio::test]
async fn hvals_returns_all_values() {
    let store = make_store();
    cmd_hset(&args(&["HSET", "h", "f1", "apple", "f2", "banana"]), &store).await;
    let resp = cmd_hvals(&args(&["HVALS", "h"]), &store).await;
    let vals = parse_keys_resp(&resp);
    assert_eq!(vals, vec!["apple", "banana"]);
}

#[tokio::test]
async fn hvals_missing_key_returns_empty_array() {
    let store = make_store();
    let resp = cmd_hvals(&args(&["HVALS", "nokey"]), &store).await;
    assert_eq!(&*resp, b"*0\r\n");
}

// ── HLEN ──────────────────────────────────────────────────────────────────

#[tokio::test]
async fn hlen_returns_number_of_fields() {
    let store = make_store();
    cmd_hset(&args(&["HSET", "h", "a", "1", "b", "2", "c", "3"]), &store).await;
    let resp = cmd_hlen(&args(&["HLEN", "h"]), &store).await;
    assert_eq!(parse_int_resp(&resp), 3);
}

#[tokio::test]
async fn hlen_missing_key_returns_0() {
    let store = make_store();
    let resp = cmd_hlen(&args(&["HLEN", "nokey"]), &store).await;
    assert_eq!(parse_int_resp(&resp), 0);
}

// ── HMGET ─────────────────────────────────────────────────────────────────

#[tokio::test]
async fn hmget_returns_values_with_nulls_for_missing() {
    let store = make_store();
    cmd_hset(&args(&["HSET", "h", "f1", "val1", "f2", "val2"]), &store).await;
    let resp = cmd_hmget(&args(&["HMGET", "h", "f1", "missing", "f2"]), &store).await;
    // expect *3 array: val1, null bulk string, val2
    assert!(resp.starts_with(b"*3\r\n"));
    let s = std::str::from_utf8(&resp).unwrap();
    assert!(s.contains("val1"));
    assert!(
        s.contains("$-1\r\n"),
        "expected null bulk string for missing field"
    );
    assert!(s.contains("val2"));
}

#[tokio::test]
async fn hmget_missing_key_returns_all_nulls() {
    let store = make_store();
    let resp = cmd_hmget(&args(&["HMGET", "nokey", "f1", "f2"]), &store).await;
    // *2 array of two null bulk strings
    assert!(resp.starts_with(b"*2\r\n"));
    // both entries should be $-1\r\n
    let s = std::str::from_utf8(&resp).unwrap();
    assert_eq!(s.matches("$-1\r\n").count(), 2);
}

// ── HINCRBY ───────────────────────────────────────────────────────────────

#[tokio::test]
async fn hincrby_creates_field_and_increments() {
    let store = make_store();
    // field does not exist — should be created with value = increment
    let resp = cmd_hincrby(&args(&["HINCRBY", "h", "counter", "5"]), &store).await;
    assert_eq!(parse_int_resp(&resp), 5);
    // increment again
    let resp = cmd_hincrby(&args(&["HINCRBY", "h", "counter", "3"]), &store).await;
    assert_eq!(parse_int_resp(&resp), 8);
}

#[tokio::test]
async fn hincrby_negative_increment() {
    let store = make_store();
    cmd_hset(&args(&["HSET", "h", "n", "10"]), &store).await;
    let resp = cmd_hincrby(&args(&["HINCRBY", "h", "n", "-4"]), &store).await;
    assert_eq!(parse_int_resp(&resp), 6);
}

// ── HINCRBYFLOAT ─────────────────────────────────────────────────────────

#[tokio::test]
async fn hincrbyfloat_creates_field_and_increments() {
    let store = make_store();
    // field absent — created with value = increment
    let resp = cmd_hincrbyfloat(&args(&["HINCRBYFLOAT", "h", "score", "1.5"]), &store).await;
    let val: f64 = std::str::from_utf8(&resp[1..resp.len() - 2])
        .unwrap()
        .split("\r\n")
        .nth(1)
        .unwrap_or_else(|| {
            // resp_bulk format: $N\r\nDATA\r\n — extract DATA portion
            std::str::from_utf8(&resp)
                .unwrap()
                .split("\r\n")
                .nth(1)
                .unwrap()
        })
        .parse()
        .unwrap_or_else(|_| {
            // simpler parse: strip RESP bulk framing
            let s = std::str::from_utf8(&resp).unwrap();
            let data = s.split("\r\n").nth(1).unwrap();
            data.parse().unwrap()
        });
    assert!((val - 1.5).abs() < 1e-9, "expected 1.5, got {val}");
}

#[tokio::test]
async fn hincrbyfloat_accumulates_on_existing_field() {
    let store = make_store();
    cmd_hset(&args(&["HSET", "h", "rate", "2.5"]), &store).await;
    let resp = cmd_hincrbyfloat(&args(&["HINCRBYFLOAT", "h", "rate", "0.5"]), &store).await;
    // result is a bulk string containing the new float value
    let s = std::str::from_utf8(&resp).unwrap();
    let data = s.split("\r\n").nth(1).unwrap();
    let val: f64 = data.parse().unwrap();
    assert!((val - 3.0).abs() < 1e-9, "expected 3.0, got {val}");
}

// ── GETSET ────────────────────────────────────────────────────────────────

#[tokio::test]
async fn getset_absent_key_returns_null_and_stores_value() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();
    let (resp, _) = dispatch(&args(&["GETSET", "k", "hello"]), &store, &mut conn, &hub).await;
    assert_eq!(&*resp, b"$-1\r\n");
    assert_eq!(
        &*(cmd_get(&args(&["GET", "k"]), &store).await),
        b"$5\r\nhello\r\n"
    );
}

#[tokio::test]
async fn getset_existing_key_returns_old_value_and_stores_new() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();
    cmd_set(&args(&["SET", "k", "old"]), &store).await;
    let (resp, _) = dispatch(&args(&["GETSET", "k", "new"]), &store, &mut conn, &hub).await;
    assert_eq!(&*resp, b"$3\r\nold\r\n");
    assert_eq!(
        &*(cmd_get(&args(&["GET", "k"]), &store).await),
        b"$3\r\nnew\r\n"
    );
}

// ── GETDEL ────────────────────────────────────────────────────────────────

#[tokio::test]
async fn getdel_existing_key_returns_value_and_removes_key() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();
    cmd_set(&args(&["SET", "k", "hello"]), &store).await;
    let (resp, _) = dispatch(&args(&["GETDEL", "k"]), &store, &mut conn, &hub).await;
    assert_eq!(&*resp, b"$5\r\nhello\r\n");
    assert_eq!(&*(cmd_get(&args(&["GET", "k"]), &store).await), b"$-1\r\n");
}

#[tokio::test]
async fn getdel_absent_key_returns_null() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();
    let (resp, _) = dispatch(&args(&["GETDEL", "missing"]), &store, &mut conn, &hub).await;
    assert_eq!(&*resp, b"$-1\r\n");
}

// ── GETEX ─────────────────────────────────────────────────────────────────

#[tokio::test]
async fn getex_without_options_returns_value_and_leaves_ttl_unchanged() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();
    cmd_set(&args(&["SET", "k", "v", "EX", "100"]), &store).await;
    let (resp, _) = dispatch(&args(&["GETEX", "k"]), &store, &mut conn, &hub).await;
    assert_eq!(&*resp, b"$1\r\nv\r\n");
    let ttl = parse_int_resp(&cmd_ttl(&args(&["TTL", "k"]), &store).await);
    assert!(ttl > 90 && ttl <= 100, "TTL should be unchanged: {ttl}");
}

#[tokio::test]
async fn getex_with_ex_option_sets_ttl() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();
    cmd_set(&args(&["SET", "k", "v"]), &store).await;
    // Confirm no TTL initially.
    assert_eq!(&*(cmd_ttl(&args(&["TTL", "k"]), &store).await), b":-1\r\n");
    let (resp, _) = dispatch(&args(&["GETEX", "k", "EX", "60"]), &store, &mut conn, &hub).await;
    assert_eq!(&*resp, b"$1\r\nv\r\n");
    let ttl = parse_int_resp(&cmd_ttl(&args(&["TTL", "k"]), &store).await);
    assert!(ttl > 50 && ttl <= 60, "expected TTL ~60, got {ttl}");
}

#[tokio::test]
async fn getex_with_persist_removes_ttl() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();
    cmd_set(&args(&["SET", "k", "v", "EX", "100"]), &store).await;
    let (resp, _) = dispatch(&args(&["GETEX", "k", "PERSIST"]), &store, &mut conn, &hub).await;
    assert_eq!(&*resp, b"$1\r\nv\r\n");
    assert_eq!(&*(cmd_ttl(&args(&["TTL", "k"]), &store).await), b":-1\r\n");
}

// ── DECR ─────────────────────────────────────────────────────────────────

#[tokio::test]
async fn decr_absent_key_creates_with_minus1() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();
    let (resp, _) = dispatch(&args(&["DECR", "counter"]), &store, &mut conn, &hub).await;
    assert_eq!(&*resp, b":-1\r\n");
}

#[tokio::test]
async fn decr_existing_value_decrements_by_1() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();
    cmd_set(&args(&["SET", "counter", "10"]), &store).await;
    let (resp, _) = dispatch(&args(&["DECR", "counter"]), &store, &mut conn, &hub).await;
    assert_eq!(&*resp, b":9\r\n");
}

// ── DECRBY ───────────────────────────────────────────────────────────────

#[tokio::test]
async fn decrby_decrements_by_given_amount() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();
    cmd_set(&args(&["SET", "k", "20"]), &store).await;
    let (resp, _) = dispatch(&args(&["DECRBY", "k", "7"]), &store, &mut conn, &hub).await;
    assert_eq!(parse_int_resp(&resp), 13);
}

#[tokio::test]
async fn decrby_absent_key_creates_with_negative_amount() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();
    let (resp, _) = dispatch(&args(&["DECRBY", "k", "5"]), &store, &mut conn, &hub).await;
    assert_eq!(parse_int_resp(&resp), -5);
}

// ── INCRBYFLOAT ──────────────────────────────────────────────────────────

#[tokio::test]
async fn incrbyfloat_absent_key_creates_with_amount() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();
    let (resp, _) = dispatch(
        &args(&["INCRBYFLOAT", "f", "3.14"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    // Response is a bulk string containing the new value.
    assert!(
        resp.starts_with(b"$"),
        "expected bulk string, got {:?}",
        std::str::from_utf8(&resp)
    );
    assert!(
        resp.windows(4).any(|w| w == b"3.14"),
        "expected 3.14 in response"
    );
}

#[tokio::test]
async fn incrbyfloat_existing_value_adds_amount() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();
    cmd_set(&args(&["SET", "f", "10.5"]), &store).await;
    let (resp, _) = dispatch(&args(&["INCRBYFLOAT", "f", "0.1"]), &store, &mut conn, &hub).await;
    assert!(resp.starts_with(b"$"), "expected bulk string");
    let raw = std::str::from_utf8(&resp).unwrap();
    // Bulk string format: $len\r\n<data>\r\n — data is the second field.
    let value: f64 = raw
        .split("\r\n")
        .nth(1)
        .unwrap()
        .parse()
        .expect("response body should be a float");
    assert!((value - 10.6).abs() < 1e-9, "expected ~10.6, got {value}");
}

// ── SETRANGE ─────────────────────────────────────────────────────────────

#[tokio::test]
async fn setrange_overwrites_bytes_at_offset() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();
    cmd_set(&args(&["SET", "k", "Hello World"]), &store).await;
    let (resp, _) = dispatch(
        &args(&["SETRANGE", "k", "6", "Redis"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    assert_eq!(parse_int_resp(&resp), 11);
    assert_eq!(
        &*(cmd_get(&args(&["GET", "k"]), &store).await),
        b"$11\r\nHello Redis\r\n"
    );
}

#[tokio::test]
async fn setrange_zero_pads_when_offset_exceeds_length() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();
    // Key does not exist; writing "hi" at offset 5 should produce 7 bytes total.
    let (resp, _) = dispatch(
        &args(&["SETRANGE", "k", "5", "hi"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    assert_eq!(parse_int_resp(&resp), 7);
    let got = cmd_get(&args(&["GET", "k"]), &store).await;
    // Encoded as $7\r\n<5 zero bytes>hi\r\n
    assert_eq!(&got[..4], b"$7\r\n");
    assert_eq!(&got[4..9], b"\x00\x00\x00\x00\x00");
    assert_eq!(&got[9..13], b"hi\r\n");
}

// ── GETRANGE ─────────────────────────────────────────────────────────────

#[tokio::test]
async fn getrange_returns_substring() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();
    cmd_set(&args(&["SET", "k", "Hello, World!"]), &store).await;
    let (resp, _) = dispatch(&args(&["GETRANGE", "k", "0", "4"]), &store, &mut conn, &hub).await;
    assert_eq!(&*resp, b"$5\r\nHello\r\n");
}

#[tokio::test]
async fn getrange_negative_indices_count_from_end() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();
    cmd_set(&args(&["SET", "k", "Hello"]), &store).await;
    // -3 to -1 = last three characters = "llo"
    let (resp, _) = dispatch(
        &args(&["GETRANGE", "k", "-3", "-1"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    assert_eq!(&*resp, b"$3\r\nllo\r\n");
}

// ── MSETNX ────────────────────────────────────────────────────────────────

#[tokio::test]
async fn msetnx_sets_all_keys_when_none_exist() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();
    let (resp, _) = dispatch(
        &args(&["MSETNX", "k1", "v1", "k2", "v2"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    assert_eq!(&*resp, b":1\r\n");
    assert_eq!(
        &*(cmd_get(&args(&["GET", "k1"]), &store).await),
        b"$2\r\nv1\r\n"
    );
    assert_eq!(
        &*(cmd_get(&args(&["GET", "k2"]), &store).await),
        b"$2\r\nv2\r\n"
    );
}

#[tokio::test]
async fn msetnx_does_nothing_when_any_key_exists() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();
    cmd_set(&args(&["SET", "k1", "existing"]), &store).await;
    let (resp, _) = dispatch(
        &args(&["MSETNX", "k1", "new1", "k2", "new2"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    assert_eq!(&*resp, b":0\r\n");
    // k1 must be untouched; k2 must not have been created.
    assert_eq!(
        &*(cmd_get(&args(&["GET", "k1"]), &store).await),
        b"$8\r\nexisting\r\n"
    );
    assert_eq!(&*(cmd_get(&args(&["GET", "k2"]), &store).await), b"$-1\r\n");
}

// ── ZREM ─────────────────────────────────────────────────────────────────

#[tokio::test]
async fn zrem_removes_members_and_returns_count() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();
    dispatch(
        &args(&["ZADD", "zs", "1", "a", "2", "b", "3", "c"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    let resp = dispatch(
        &args(&["ZREM", "zs", "a", "c", "missing"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    // removes "a" and "c"; "missing" is a no-op => count 2
    assert_eq!(parse_int_resp(&resp.0), 2);
    // confirm "b" is still present and cardinality is 1
    let card = dispatch(&args(&["ZCARD", "zs"]), &store, &mut conn, &hub).await;
    assert_eq!(parse_int_resp(&card.0), 1);
}

// ── ZCARD ────────────────────────────────────────────────────────────────

#[tokio::test]
async fn zcard_returns_cardinality() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();
    dispatch(
        &args(&["ZADD", "zs", "1", "a", "2", "b", "3", "c"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    let resp = dispatch(&args(&["ZCARD", "zs"]), &store, &mut conn, &hub).await;
    assert_eq!(parse_int_resp(&resp.0), 3);
}

// ── ZCOUNT ───────────────────────────────────────────────────────────────

#[tokio::test]
async fn zcount_returns_members_in_score_range() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();
    dispatch(
        &args(&["ZADD", "zs", "1", "a", "2", "b", "3", "c"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    // inclusive range 1..=2 => "a" and "b"
    let resp = dispatch(&args(&["ZCOUNT", "zs", "1", "2"]), &store, &mut conn, &hub).await;
    assert_eq!(parse_int_resp(&resp.0), 2);
    // exclusive lower bound (1,3] => only "b" and "c"
    let resp2 = dispatch(&args(&["ZCOUNT", "zs", "(1", "3"]), &store, &mut conn, &hub).await;
    assert_eq!(parse_int_resp(&resp2.0), 2);
    // -inf to +inf => all 3
    let resp3 = dispatch(
        &args(&["ZCOUNT", "zs", "-inf", "+inf"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    assert_eq!(parse_int_resp(&resp3.0), 3);
}

// ── ZINCRBY ──────────────────────────────────────────────────────────────

#[tokio::test]
async fn zincrby_increments_score_and_returns_new_value() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();
    dispatch(
        &args(&["ZADD", "zs", "1", "a", "2", "b", "3", "c"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    let resp = dispatch(&args(&["ZINCRBY", "zs", "2", "b"]), &store, &mut conn, &hub).await;
    // "b" had score 2, +2 => 4; returned as bulk string
    assert!(
        resp.0.starts_with(b"$"),
        "expected bulk string, got {:?}",
        std::str::from_utf8(&resp.0)
    );
    let s = std::str::from_utf8(&resp.0).unwrap();
    let score_str = s.split("\r\n").nth(1).unwrap();
    let score: f64 = score_str.parse().unwrap();
    assert!((score - 4.0).abs() < 1e-9, "expected 4.0, got {score}");
}

// ── ZRANGEBYSCORE ────────────────────────────────────────────────────────

#[tokio::test]
async fn zrangebyscore_returns_members_in_score_range() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();
    dispatch(
        &args(&["ZADD", "zs", "1", "a", "2", "b", "3", "c"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    let resp = dispatch(
        &args(&["ZRANGEBYSCORE", "zs", "1", "2"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    // expect array ["a", "b"]
    assert!(
        resp.0.starts_with(b"*2\r\n"),
        "expected *2 array, got {:?}",
        std::str::from_utf8(&resp.0)
    );
    assert!(
        resp.0
            .windows(b"$1\r\na\r\n".len())
            .any(|w| w == b"$1\r\na\r\n"),
        "missing 'a'"
    );
    assert!(
        resp.0
            .windows(b"$1\r\nb\r\n".len())
            .any(|w| w == b"$1\r\nb\r\n"),
        "missing 'b'"
    );
    // WITHSCORES variant: 3 members x 2 entries each = 6 elements
    let resp2 = dispatch(
        &args(&["ZRANGEBYSCORE", "zs", "-inf", "+inf", "WITHSCORES"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    assert!(
        resp2.0.starts_with(b"*6\r\n"),
        "expected *6 with scores, got {:?}",
        std::str::from_utf8(&resp2.0)
    );
}

// ── ZREVRANGEBYSCORE ─────────────────────────────────────────────────────

#[tokio::test]
async fn zrevrangebyscore_returns_members_in_reverse_score_order() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();
    dispatch(
        &args(&["ZADD", "zs", "1", "a", "2", "b", "3", "c"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    // ZREVRANGEBYSCORE key max min
    let resp = dispatch(
        &args(&["ZREVRANGEBYSCORE", "zs", "3", "1"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    // expect *3 array; verify "c" appears before "a" in raw bytes
    assert!(
        resp.0.starts_with(b"*3\r\n"),
        "expected *3 array, got {:?}",
        std::str::from_utf8(&resp.0)
    );
    let raw = std::str::from_utf8(&resp.0).unwrap();
    let pos_c = raw.find("\r\nc\r\n").unwrap_or(usize::MAX);
    let pos_a = raw.find("\r\na\r\n").unwrap_or(usize::MAX);
    assert!(pos_c < pos_a, "expected c before a (high to low order)");
}

// ── ZREVRANGE ────────────────────────────────────────────────────────────

#[tokio::test]
async fn zrevrange_returns_range_in_reverse_order() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();
    dispatch(
        &args(&["ZADD", "zs", "1", "a", "2", "b", "3", "c"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    // ZREVRANGE key 0 -1 => all members, highest score first
    let resp = dispatch(
        &args(&["ZREVRANGE", "zs", "0", "-1"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    assert!(resp.0.starts_with(b"*3\r\n"), "expected *3 array");
    let raw = std::str::from_utf8(&resp.0).unwrap();
    let pos_c = raw.find("\r\nc\r\n").unwrap_or(usize::MAX);
    let pos_a = raw.find("\r\na\r\n").unwrap_or(usize::MAX);
    assert!(pos_c < pos_a, "expected c before a in reverse range");
}

// ── ZRANK ────────────────────────────────────────────────────────────────

#[tokio::test]
async fn zrank_returns_zero_based_rank() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();
    dispatch(
        &args(&["ZADD", "zs", "1", "a", "2", "b", "3", "c"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    // "a" has score 1 => rank 0 (lowest)
    let resp = dispatch(&args(&["ZRANK", "zs", "a"]), &store, &mut conn, &hub).await;
    assert_eq!(parse_int_resp(&resp.0), 0);
    // "c" has score 3 => rank 2 (highest)
    let resp2 = dispatch(&args(&["ZRANK", "zs", "c"]), &store, &mut conn, &hub).await;
    assert_eq!(parse_int_resp(&resp2.0), 2);
    // missing member => null
    let resp3 = dispatch(&args(&["ZRANK", "zs", "missing"]), &store, &mut conn, &hub).await;
    assert_eq!(&*resp3.0, b"$-1\r\n");
}

// ── ZREVRANK ─────────────────────────────────────────────────────────────

#[tokio::test]
async fn zrevrank_returns_reverse_rank() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();
    dispatch(
        &args(&["ZADD", "zs", "1", "a", "2", "b", "3", "c"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    // "c" has score 3 => revrank 0 (highest score = rank 0 in reverse)
    let resp = dispatch(&args(&["ZREVRANK", "zs", "c"]), &store, &mut conn, &hub).await;
    assert_eq!(parse_int_resp(&resp.0), 0);
    // "a" has score 1 => revrank 2
    let resp2 = dispatch(&args(&["ZREVRANK", "zs", "a"]), &store, &mut conn, &hub).await;
    assert_eq!(parse_int_resp(&resp2.0), 2);
    // missing member => null
    let resp3 = dispatch(
        &args(&["ZREVRANK", "zs", "missing"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    assert_eq!(&*resp3.0, b"$-1\r\n");
}

// ── ZSCORE ───────────────────────────────────────────────────────────────

#[tokio::test]
async fn zscore_returns_score_as_bulk_string() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();
    dispatch(
        &args(&["ZADD", "zs", "1", "a", "2", "b", "3", "c"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    let resp = dispatch(&args(&["ZSCORE", "zs", "b"]), &store, &mut conn, &hub).await;
    // score 2 => bulk string "2"
    assert_eq!(&*resp.0, b"$1\r\n2\r\n");
    // missing member => null
    let resp2 = dispatch(&args(&["ZSCORE", "zs", "missing"]), &store, &mut conn, &hub).await;
    assert_eq!(&*resp2.0, b"$-1\r\n");
}

// ── ZMSCORE ──────────────────────────────────────────────────────────────

#[tokio::test]
async fn zmscore_returns_array_of_scores_with_nulls_for_missing() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();
    dispatch(
        &args(&["ZADD", "zs", "1", "a", "2", "b", "3", "c"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    let resp = dispatch(
        &args(&["ZMSCORE", "zs", "a", "missing", "c"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    // expect *3 array: "1", null, "3"
    assert!(
        resp.0.starts_with(b"*3\r\n"),
        "expected *3 array, got {:?}",
        std::str::from_utf8(&resp.0)
    );
    assert!(
        resp.0
            .windows(b"$1\r\n1\r\n".len())
            .any(|w| w == b"$1\r\n1\r\n"),
        "missing score for 'a'"
    );
    assert!(
        resp.0.windows(b"$-1\r\n".len()).any(|w| w == b"$-1\r\n"),
        "missing null for missing member"
    );
    assert!(
        resp.0
            .windows(b"$1\r\n3\r\n".len())
            .any(|w| w == b"$1\r\n3\r\n"),
        "missing score for 'c'"
    );
}

// ── ZRANGEBYLEX ──────────────────────────────────────────────────────────

#[tokio::test]
async fn zrangebylex_returns_members_in_lex_range() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();
    // All members must have the same score for lex ordering to be meaningful
    dispatch(
        &args(&["ZADD", "zs", "0", "a", "0", "b", "0", "c", "0", "d"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    // [a, (c] => "a", "b" (inclusive a, exclusive c)
    let resp = dispatch(
        &args(&["ZRANGEBYLEX", "zs", "[a", "(c"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    assert!(
        resp.0.starts_with(b"*2\r\n"),
        "expected *2 array, got {:?}",
        std::str::from_utf8(&resp.0)
    );
    assert!(
        resp.0
            .windows(b"$1\r\na\r\n".len())
            .any(|w| w == b"$1\r\na\r\n"),
        "missing 'a'"
    );
    assert!(
        resp.0
            .windows(b"$1\r\nb\r\n".len())
            .any(|w| w == b"$1\r\nb\r\n"),
        "missing 'b'"
    );
    // - to + => all 4 members
    let resp2 = dispatch(
        &args(&["ZRANGEBYLEX", "zs", "-", "+"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    assert!(
        resp2.0.starts_with(b"*4\r\n"),
        "expected *4 for unbounded range"
    );
}

// ── ZLEXCOUNT ────────────────────────────────────────────────────────────

#[tokio::test]
async fn zlexcount_returns_count_in_lex_range() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();
    dispatch(
        &args(&["ZADD", "zs", "0", "a", "0", "b", "0", "c", "0", "d"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    // [a, [c] => "a", "b", "c" => 3
    let resp = dispatch(
        &args(&["ZLEXCOUNT", "zs", "[a", "[c"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    assert_eq!(parse_int_resp(&resp.0), 3);
    // - to + => 4
    let resp2 = dispatch(
        &args(&["ZLEXCOUNT", "zs", "-", "+"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    assert_eq!(parse_int_resp(&resp2.0), 4);
}

// ── ZREMRANGEBYRANK ──────────────────────────────────────────────────────

#[tokio::test]
async fn zremrangebyrank_removes_by_rank_range_and_returns_count() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();
    dispatch(
        &args(&["ZADD", "zs", "1", "a", "2", "b", "3", "c"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    // remove ranks 0..=1 => removes "a" and "b" (2 members)
    let resp = dispatch(
        &args(&["ZREMRANGEBYRANK", "zs", "0", "1"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    assert_eq!(parse_int_resp(&resp.0), 2);
    // only "c" should remain
    let card = dispatch(&args(&["ZCARD", "zs"]), &store, &mut conn, &hub).await;
    assert_eq!(parse_int_resp(&card.0), 1);
}

// ── ZREMRANGEBYSCORE ─────────────────────────────────────────────────────

#[tokio::test]
async fn zremrangebyscore_removes_by_score_range_and_returns_count() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();
    dispatch(
        &args(&["ZADD", "zs", "1", "a", "2", "b", "3", "c"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    // remove scores 1..=2 => removes "a" and "b"
    let resp = dispatch(
        &args(&["ZREMRANGEBYSCORE", "zs", "1", "2"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    assert_eq!(parse_int_resp(&resp.0), 2);
    let card = dispatch(&args(&["ZCARD", "zs"]), &store, &mut conn, &hub).await;
    assert_eq!(parse_int_resp(&card.0), 1);
}

// ── ZREMRANGEBYLEX ───────────────────────────────────────────────────────

#[tokio::test]
async fn zremrangebylex_removes_by_lex_range_and_returns_count() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();
    dispatch(
        &args(&["ZADD", "zs", "0", "a", "0", "b", "0", "c", "0", "d"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    // remove [a, [b] => removes "a" and "b"
    let resp = dispatch(
        &args(&["ZREMRANGEBYLEX", "zs", "[a", "[b"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    assert_eq!(parse_int_resp(&resp.0), 2);
    let card = dispatch(&args(&["ZCARD", "zs"]), &store, &mut conn, &hub).await;
    assert_eq!(parse_int_resp(&card.0), 2);
}

// ── ZPOPMIN ──────────────────────────────────────────────────────────────

#[tokio::test]
async fn zpopmin_removes_and_returns_lowest_score_member() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();
    dispatch(
        &args(&["ZADD", "zs", "1", "a", "2", "b", "3", "c"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    // ZPOPMIN without count => returns [member, score] for the lowest
    let resp = dispatch(&args(&["ZPOPMIN", "zs"]), &store, &mut conn, &hub).await;
    // expect *2 array: "a", "1"
    assert!(
        resp.0.starts_with(b"*2\r\n"),
        "expected *2 array, got {:?}",
        std::str::from_utf8(&resp.0)
    );
    assert!(
        resp.0
            .windows(b"$1\r\na\r\n".len())
            .any(|w| w == b"$1\r\na\r\n"),
        "expected member 'a'"
    );
    // cardinality should now be 2
    let card = dispatch(&args(&["ZCARD", "zs"]), &store, &mut conn, &hub).await;
    assert_eq!(parse_int_resp(&card.0), 2);
}

// ── ZPOPMAX ──────────────────────────────────────────────────────────────

#[tokio::test]
async fn zpopmax_removes_and_returns_highest_score_member() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();
    dispatch(
        &args(&["ZADD", "zs", "1", "a", "2", "b", "3", "c"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    // ZPOPMAX without count => returns [member, score] for the highest
    let resp = dispatch(&args(&["ZPOPMAX", "zs"]), &store, &mut conn, &hub).await;
    // expect *2 array: "c", "3"
    assert!(
        resp.0.starts_with(b"*2\r\n"),
        "expected *2 array, got {:?}",
        std::str::from_utf8(&resp.0)
    );
    assert!(
        resp.0
            .windows(b"$1\r\nc\r\n".len())
            .any(|w| w == b"$1\r\nc\r\n"),
        "expected member 'c'"
    );
    // cardinality should now be 2
    let card = dispatch(&args(&["ZCARD", "zs"]), &store, &mut conn, &hub).await;
    assert_eq!(parse_int_resp(&card.0), 2);
}

// ── ZRANDMEMBER ──────────────────────────────────────────────────────────

#[tokio::test]
async fn zrandmember_returns_member_or_array() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();
    dispatch(
        &args(&["ZADD", "zs", "1", "a", "2", "b", "3", "c"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    // Without count => single bulk string (one of a/b/c)
    let resp = dispatch(&args(&["ZRANDMEMBER", "zs"]), &store, &mut conn, &hub).await;
    assert!(
        resp.0.starts_with(b"$"),
        "expected bulk string, got {:?}",
        std::str::from_utf8(&resp.0)
    );
    // With count 2 => array of 2 distinct members
    let resp2 = dispatch(&args(&["ZRANDMEMBER", "zs", "2"]), &store, &mut conn, &hub).await;
    assert!(
        resp2.0.starts_with(b"*2\r\n"),
        "expected *2 array, got {:?}",
        std::str::from_utf8(&resp2.0)
    );
    // Negative count allows repeats; -5 on a 3-member set => array of 5
    let resp3 = dispatch(&args(&["ZRANDMEMBER", "zs", "-5"]), &store, &mut conn, &hub).await;
    assert!(
        resp3.0.starts_with(b"*5\r\n"),
        "expected *5 array with repeats, got {:?}",
        std::str::from_utf8(&resp3.0)
    );
}

// ── SREM ─────────────────────────────────────────────────────────────────

#[tokio::test]
async fn srem_removes_members_and_returns_count() {
    let store = make_store();
    cmd_sadd(&args(&["SADD", "s", "a", "b", "c"]), &store).await;
    let resp = cmd_srem(&args(&["SREM", "s", "a", "c"]), &store).await;
    assert_eq!(parse_int_resp(&resp), 2);
    let members = parse_keys_resp(&cmd_smembers(&args(&["SMEMBERS", "s"]), &store).await);
    assert_eq!(members, vec!["b"]);
}

#[tokio::test]
async fn srem_missing_member_not_counted() {
    let store = make_store();
    cmd_sadd(&args(&["SADD", "s", "a"]), &store).await;
    // "x" is not in the set; only "a" is removed.
    let resp = cmd_srem(&args(&["SREM", "s", "a", "x"]), &store).await;
    assert_eq!(parse_int_resp(&resp), 1);
    // Key missing entirely also returns 0.
    let resp2 = cmd_srem(&args(&["SREM", "ghost", "a"]), &store).await;
    assert_eq!(parse_int_resp(&resp2), 0);
}

// ── SCARD ────────────────────────────────────────────────────────────────

#[tokio::test]
async fn scard_returns_cardinality() {
    let store = make_store();
    cmd_sadd(&args(&["SADD", "s", "a", "b", "c"]), &store).await;
    let resp = cmd_scard(&args(&["SCARD", "s"]), &store).await;
    assert_eq!(parse_int_resp(&resp), 3);
}

#[tokio::test]
async fn scard_missing_key_returns_0() {
    let store = make_store();
    let resp = cmd_scard(&args(&["SCARD", "nokey"]), &store).await;
    assert_eq!(parse_int_resp(&resp), 0);
}

// ── SISMEMBER ────────────────────────────────────────────────────────────

#[tokio::test]
async fn sismember_present_returns_1() {
    let store = make_store();
    cmd_sadd(&args(&["SADD", "s", "hello"]), &store).await;
    let resp = cmd_sismember(&args(&["SISMEMBER", "s", "hello"]), &store).await;
    assert_eq!(parse_int_resp(&resp), 1);
}

#[tokio::test]
async fn sismember_absent_and_missing_key_return_0() {
    let store = make_store();
    cmd_sadd(&args(&["SADD", "s", "hello"]), &store).await;
    // Member not in set.
    let resp = cmd_sismember(&args(&["SISMEMBER", "s", "world"]), &store).await;
    assert_eq!(parse_int_resp(&resp), 0);
    // Key does not exist at all.
    let resp2 = cmd_sismember(&args(&["SISMEMBER", "ghost", "hello"]), &store).await;
    assert_eq!(parse_int_resp(&resp2), 0);
}

// ── SMISMEMBER ───────────────────────────────────────────────────────────

#[tokio::test]
async fn smismember_returns_per_member_results() {
    let store = make_store();
    cmd_sadd(&args(&["SADD", "s", "a", "b"]), &store).await;
    let resp = cmd_smismember(&args(&["SMISMEMBER", "s", "a", "x", "b"]), &store).await;
    // Expected: *3\r\n:1\r\n:0\r\n:1\r\n
    assert_eq!(&*resp, b"*3\r\n:1\r\n:0\r\n:1\r\n");
}

#[tokio::test]
async fn smismember_missing_key_returns_all_zeros() {
    let store = make_store();
    let resp = cmd_smismember(&args(&["SMISMEMBER", "ghost", "a", "b"]), &store).await;
    assert_eq!(&*resp, b"*2\r\n:0\r\n:0\r\n");
}

// ── SUNION ───────────────────────────────────────────────────────────────

#[tokio::test]
async fn sunion_combines_multiple_sets() {
    let store = make_store();
    cmd_sadd(&args(&["SADD", "s1", "a", "b"]), &store).await;
    cmd_sadd(&args(&["SADD", "s2", "b", "c"]), &store).await;
    let members = parse_keys_resp(&cmd_sunion(&args(&["SUNION", "s1", "s2"]), &store).await);
    assert_eq!(members, vec!["a", "b", "c"]);
}

#[tokio::test]
async fn sunion_missing_key_treated_as_empty() {
    let store = make_store();
    cmd_sadd(&args(&["SADD", "s1", "x"]), &store).await;
    let members = parse_keys_resp(&cmd_sunion(&args(&["SUNION", "s1", "ghost"]), &store).await);
    assert_eq!(members, vec!["x"]);
}

// ── SINTER ───────────────────────────────────────────────────────────────

#[tokio::test]
async fn sinter_returns_common_members() {
    let store = make_store();
    cmd_sadd(&args(&["SADD", "s1", "a", "b", "c"]), &store).await;
    cmd_sadd(&args(&["SADD", "s2", "b", "c", "d"]), &store).await;
    let members = parse_keys_resp(&cmd_sinter(&args(&["SINTER", "s1", "s2"]), &store).await);
    assert_eq!(members, vec!["b", "c"]);
}

#[tokio::test]
async fn sinter_missing_key_returns_empty() {
    let store = make_store();
    cmd_sadd(&args(&["SADD", "s1", "a"]), &store).await;
    let resp = cmd_sinter(&args(&["SINTER", "s1", "ghost"]), &store).await;
    assert_eq!(&*resp, b"*0\r\n");
}

// ── SDIFF ────────────────────────────────────────────────────────────────

#[tokio::test]
async fn sdiff_returns_members_in_first_not_others() {
    let store = make_store();
    cmd_sadd(&args(&["SADD", "s1", "a", "b", "c"]), &store).await;
    cmd_sadd(&args(&["SADD", "s2", "b"]), &store).await;
    cmd_sadd(&args(&["SADD", "s3", "c"]), &store).await;
    let members = parse_keys_resp(&cmd_sdiff(&args(&["SDIFF", "s1", "s2", "s3"]), &store).await);
    assert_eq!(members, vec!["a"]);
}

#[tokio::test]
async fn sdiff_missing_first_key_returns_empty() {
    let store = make_store();
    cmd_sadd(&args(&["SADD", "s2", "a"]), &store).await;
    let resp = cmd_sdiff(&args(&["SDIFF", "ghost", "s2"]), &store).await;
    assert_eq!(&*resp, b"*0\r\n");
}

// ── SUNIONSTORE ──────────────────────────────────────────────────────────

#[tokio::test]
async fn sunionstore_stores_union_and_returns_count() {
    let store = make_store();
    cmd_sadd(&args(&["SADD", "s1", "a", "b"]), &store).await;
    cmd_sadd(&args(&["SADD", "s2", "b", "c"]), &store).await;
    let resp = cmd_sunionstore(&args(&["SUNIONSTORE", "dst", "s1", "s2"]), &store).await;
    assert_eq!(parse_int_resp(&resp), 3);
    let members = parse_keys_resp(&cmd_smembers(&args(&["SMEMBERS", "dst"]), &store).await);
    assert_eq!(members, vec!["a", "b", "c"]);
}

#[tokio::test]
async fn sunionstore_overwrites_existing_destination() {
    let store = make_store();
    cmd_sadd(&args(&["SADD", "dst", "old"]), &store).await;
    cmd_sadd(&args(&["SADD", "src", "new"]), &store).await;
    cmd_sunionstore(&args(&["SUNIONSTORE", "dst", "src"]), &store).await;
    let members = parse_keys_resp(&cmd_smembers(&args(&["SMEMBERS", "dst"]), &store).await);
    assert_eq!(members, vec!["new"]);
}

// ── SINTERSTORE ──────────────────────────────────────────────────────────

#[tokio::test]
async fn sinterstore_stores_intersection_and_returns_count() {
    let store = make_store();
    cmd_sadd(&args(&["SADD", "s1", "a", "b", "c"]), &store).await;
    cmd_sadd(&args(&["SADD", "s2", "b", "c", "d"]), &store).await;
    let resp = cmd_sinterstore(&args(&["SINTERSTORE", "dst", "s1", "s2"]), &store).await;
    assert_eq!(parse_int_resp(&resp), 2);
    let members = parse_keys_resp(&cmd_smembers(&args(&["SMEMBERS", "dst"]), &store).await);
    assert_eq!(members, vec!["b", "c"]);
}

#[tokio::test]
async fn sinterstore_missing_source_stores_empty_set() {
    let store = make_store();
    cmd_sadd(&args(&["SADD", "s1", "a"]), &store).await;
    let resp = cmd_sinterstore(&args(&["SINTERSTORE", "dst", "s1", "ghost"]), &store).await;
    assert_eq!(parse_int_resp(&resp), 0);
    // dst exists but is an empty set; SCARD should return 0.
    let card = cmd_scard(&args(&["SCARD", "dst"]), &store).await;
    assert_eq!(parse_int_resp(&card), 0);
}

// ── SDIFFSTORE ───────────────────────────────────────────────────────────

#[tokio::test]
async fn sdiffstore_stores_diff_and_returns_count() {
    let store = make_store();
    cmd_sadd(&args(&["SADD", "s1", "a", "b", "c"]), &store).await;
    cmd_sadd(&args(&["SADD", "s2", "b", "c"]), &store).await;
    let resp = cmd_sdiffstore(&args(&["SDIFFSTORE", "dst", "s1", "s2"]), &store).await;
    assert_eq!(parse_int_resp(&resp), 1);
    let members = parse_keys_resp(&cmd_smembers(&args(&["SMEMBERS", "dst"]), &store).await);
    assert_eq!(members, vec!["a"]);
}

#[tokio::test]
async fn sdiffstore_missing_first_source_stores_empty_set() {
    let store = make_store();
    cmd_sadd(&args(&["SADD", "s2", "a"]), &store).await;
    let resp = cmd_sdiffstore(&args(&["SDIFFSTORE", "dst", "ghost", "s2"]), &store).await;
    assert_eq!(parse_int_resp(&resp), 0);
    let card = cmd_scard(&args(&["SCARD", "dst"]), &store).await;
    assert_eq!(parse_int_resp(&card), 0);
}

// ── SMOVE ────────────────────────────────────────────────────────────────

#[tokio::test]
async fn smove_transfers_member_between_sets() {
    let store = make_store();
    cmd_sadd(&args(&["SADD", "src", "a", "b"]), &store).await;
    cmd_sadd(&args(&["SADD", "dst", "c"]), &store).await;
    let resp = cmd_smove(&args(&["SMOVE", "src", "dst", "a"]), &store).await;
    assert_eq!(parse_int_resp(&resp), 1);
    // "a" should now be in dst, not in src.
    assert_eq!(
        parse_int_resp(&cmd_sismember(&args(&["SISMEMBER", "src", "a"]), &store).await),
        0
    );
    assert_eq!(
        parse_int_resp(&cmd_sismember(&args(&["SISMEMBER", "dst", "a"]), &store).await),
        1
    );
}

#[tokio::test]
async fn smove_returns_0_when_member_not_in_src() {
    let store = make_store();
    cmd_sadd(&args(&["SADD", "src", "a"]), &store).await;
    let resp = cmd_smove(&args(&["SMOVE", "src", "dst", "x"]), &store).await;
    assert_eq!(parse_int_resp(&resp), 0);
    // dst should not have been created.
    assert_eq!(
        &*(cmd_scard(&args(&["SCARD", "dst"]), &store).await),
        b":0\r\n"
    );
}

// ── SPOP ─────────────────────────────────────────────────────────────────

#[tokio::test]
async fn spop_removes_and_returns_a_member() {
    let store = make_store();
    cmd_sadd(&args(&["SADD", "s", "only"]), &store).await;
    let resp = cmd_spop(&args(&["SPOP", "s"]), &store).await;
    assert_eq!(&*resp, b"$4\r\nonly\r\n");
    // Set should now be empty.
    assert_eq!(
        parse_int_resp(&cmd_scard(&args(&["SCARD", "s"]), &store).await),
        0
    );
}

#[tokio::test]
async fn spop_with_count_removes_multiple_members() {
    let store = make_store();
    cmd_sadd(&args(&["SADD", "s", "a", "b", "c"]), &store).await;
    let resp = cmd_spop(&args(&["SPOP", "s", "2"]), &store).await;
    // Should return an array of 2 members.
    assert!(resp.starts_with(b"*2\r\n"));
    // 1 member should remain.
    assert_eq!(
        parse_int_resp(&cmd_scard(&args(&["SCARD", "s"]), &store).await),
        1
    );
}

// ── SRANDMEMBER ──────────────────────────────────────────────────────────

#[tokio::test]
async fn srandmember_returns_member_without_removing() {
    let store = make_store();
    cmd_sadd(&args(&["SADD", "s", "only"]), &store).await;
    let resp = cmd_srandmember(&args(&["SRANDMEMBER", "s"]), &store).await;
    assert_eq!(&*resp, b"$4\r\nonly\r\n");
    // Member must still be present.
    assert_eq!(
        parse_int_resp(&cmd_scard(&args(&["SCARD", "s"]), &store).await),
        1
    );
}

#[tokio::test]
async fn srandmember_with_positive_count_returns_distinct_subset() {
    let store = make_store();
    cmd_sadd(&args(&["SADD", "s", "a", "b", "c", "d"]), &store).await;
    let resp = cmd_srandmember(&args(&["SRANDMEMBER", "s", "2"]), &store).await;
    // Returns an array of 2 distinct members; set is unmodified.
    assert!(resp.starts_with(b"*2\r\n"));
    assert_eq!(
        parse_int_resp(&cmd_scard(&args(&["SCARD", "s"]), &store).await),
        4
    );
}

// ── LPUSHX ───────────────────────────────────────────────────────────────

#[tokio::test]
async fn lpushx_pushes_when_key_exists() {
    let store = make_store();
    // Seed the list so LPUSHX is allowed.
    cmd_lpush(&args(&["LPUSH", "lst", "a"]), &store).await;
    let resp = cmd_lpushx(&args(&["LPUSHX", "lst", "b"]), &store).await;
    // List is now ["b", "a"] -- length 2.
    assert_eq!(parse_int_resp(&resp), 2);
}

#[tokio::test]
async fn lpushx_returns_zero_when_key_absent() {
    let store = make_store();
    let resp = cmd_lpushx(&args(&["LPUSHX", "ghost", "v"]), &store).await;
    assert_eq!(&*resp, b":0\r\n");
}

// ── RPUSHX ───────────────────────────────────────────────────────────────

#[tokio::test]
async fn rpushx_appends_when_key_exists() {
    let store = make_store();
    cmd_rpush(&args(&["RPUSH", "lst", "x"]), &store).await;
    let resp = cmd_rpushx(&args(&["RPUSHX", "lst", "y"]), &store).await;
    // List is now ["x", "y"] -- length 2.
    assert_eq!(parse_int_resp(&resp), 2);
}

#[tokio::test]
async fn rpushx_returns_zero_when_key_absent() {
    let store = make_store();
    let resp = cmd_rpushx(&args(&["RPUSHX", "ghost", "v"]), &store).await;
    assert_eq!(&*resp, b":0\r\n");
}

// ── LPOP ─────────────────────────────────────────────────────────────────

#[tokio::test]
async fn lpop_returns_head_element() {
    let store = make_store();
    // RPUSH preserves insertion order: list is ["a", "b", "c"].
    cmd_rpush(&args(&["RPUSH", "l", "a", "b", "c"]), &store).await;
    let resp = cmd_lpop(&args(&["LPOP", "l"]), &store).await;
    assert_eq!(&*resp, b"$1\r\na\r\n");
}

#[tokio::test]
async fn lpop_with_count_returns_array() {
    let store = make_store();
    // List: ["a", "b", "c"]
    cmd_rpush(&args(&["RPUSH", "l", "a", "b", "c"]), &store).await;
    let resp = cmd_lpop(&args(&["LPOP", "l", "2"]), &store).await;
    // Expect *2 array containing "a" then "b".
    assert!(resp.starts_with(b"*2\r\n"), "expected 2-element array");
    assert!(resp.windows(7).any(|w| w == b"$1\r\na\r\n"), "expected 'a'");
    assert!(resp.windows(7).any(|w| w == b"$1\r\nb\r\n"), "expected 'b'");
}

#[tokio::test]
async fn lpop_missing_key_returns_null() {
    let store = make_store();
    let resp = cmd_lpop(&args(&["LPOP", "ghost"]), &store).await;
    assert_eq!(&*resp, b"$-1\r\n");
}

// ── LLEN ─────────────────────────────────────────────────────────────────

#[tokio::test]
async fn llen_returns_list_length() {
    let store = make_store();
    cmd_rpush(&args(&["RPUSH", "l", "a", "b", "c"]), &store).await;
    let resp = cmd_llen(&args(&["LLEN", "l"]), &store).await;
    assert_eq!(parse_int_resp(&resp), 3);
}

#[tokio::test]
async fn llen_missing_key_returns_zero() {
    let store = make_store();
    let resp = cmd_llen(&args(&["LLEN", "ghost"]), &store).await;
    assert_eq!(&*resp, b":0\r\n");
}

// ── LRANGE ───────────────────────────────────────────────────────────────

#[tokio::test]
async fn lrange_returns_subrange() {
    let store = make_store();
    // List: ["a", "b", "c", "d"]
    cmd_rpush(&args(&["RPUSH", "l", "a", "b", "c", "d"]), &store).await;
    let resp = cmd_lrange(&args(&["LRANGE", "l", "1", "2"]), &store).await;
    // Expect ["b", "c"]
    assert!(resp.starts_with(b"*2\r\n"));
    assert!(resp.windows(7).any(|w| w == b"$1\r\nb\r\n"));
    assert!(resp.windows(7).any(|w| w == b"$1\r\nc\r\n"));
}

#[tokio::test]
async fn lrange_negative_indices() {
    let store = make_store();
    // List: ["a", "b", "c"]
    cmd_rpush(&args(&["RPUSH", "l", "a", "b", "c"]), &store).await;
    // -2..-1 selects the last two elements ["b", "c"].
    let resp = cmd_lrange(&args(&["LRANGE", "l", "-2", "-1"]), &store).await;
    assert!(resp.starts_with(b"*2\r\n"));
    assert!(resp.windows(7).any(|w| w == b"$1\r\nb\r\n"));
    assert!(resp.windows(7).any(|w| w == b"$1\r\nc\r\n"));
}

// ── LINDEX ───────────────────────────────────────────────────────────────

#[tokio::test]
async fn lindex_returns_element_at_index() {
    let store = make_store();
    cmd_rpush(&args(&["RPUSH", "l", "a", "b", "c"]), &store).await;
    let resp = cmd_lindex(&args(&["LINDEX", "l", "1"]), &store).await;
    assert_eq!(&*resp, b"$1\r\nb\r\n");
}

#[tokio::test]
async fn lindex_negative_index_and_out_of_range() {
    let store = make_store();
    cmd_rpush(&args(&["RPUSH", "l", "a", "b", "c"]), &store).await;
    // -1 is the last element.
    let resp = cmd_lindex(&args(&["LINDEX", "l", "-1"]), &store).await;
    assert_eq!(&*resp, b"$1\r\nc\r\n");
    // Index 10 is beyond the list -- null.
    let resp_oor = cmd_lindex(&args(&["LINDEX", "l", "10"]), &store).await;
    assert_eq!(&*resp_oor, b"$-1\r\n");
}

// ── LSET ─────────────────────────────────────────────────────────────────

#[tokio::test]
async fn lset_updates_element_at_index() {
    let store = make_store();
    cmd_rpush(&args(&["RPUSH", "l", "a", "b", "c"]), &store).await;
    let resp = cmd_lset(&args(&["LSET", "l", "1", "B"]), &store).await;
    assert_eq!(&*resp, b"+OK\r\n");
    // Verify with LINDEX.
    let check = cmd_lindex(&args(&["LINDEX", "l", "1"]), &store).await;
    assert_eq!(&*check, b"$1\r\nB\r\n");
}

#[tokio::test]
async fn lset_out_of_range_returns_error() {
    let store = make_store();
    cmd_rpush(&args(&["RPUSH", "l", "only"]), &store).await;
    let resp = cmd_lset(&args(&["LSET", "l", "5", "v"]), &store).await;
    assert!(resp.starts_with(b"-ERR"));
}

// ── LREM ─────────────────────────────────────────────────────────────────

#[tokio::test]
async fn lrem_removes_from_head_when_count_positive() {
    let store = make_store();
    // List: ["x", "a", "x", "b", "x"]
    cmd_rpush(&args(&["RPUSH", "l", "x", "a", "x", "b", "x"]), &store).await;
    // Remove 2 occurrences of "x" scanning from head.
    let resp = cmd_lrem(&args(&["LREM", "l", "2", "x"]), &store).await;
    assert_eq!(parse_int_resp(&resp), 2);
    // Remaining list length should be 3.
    let len = cmd_llen(&args(&["LLEN", "l"]), &store).await;
    assert_eq!(parse_int_resp(&len), 3);
}

#[tokio::test]
async fn lrem_count_zero_removes_all_occurrences() {
    let store = make_store();
    cmd_rpush(&args(&["RPUSH", "l", "y", "y", "y"]), &store).await;
    let resp = cmd_lrem(&args(&["LREM", "l", "0", "y"]), &store).await;
    assert_eq!(parse_int_resp(&resp), 3);
    let len = cmd_llen(&args(&["LLEN", "l"]), &store).await;
    assert_eq!(parse_int_resp(&len), 0);
}

// ── LTRIM ────────────────────────────────────────────────────────────────

#[tokio::test]
async fn ltrim_shrinks_list_to_range() {
    let store = make_store();
    // List: ["a", "b", "c", "d", "e"]
    cmd_rpush(&args(&["RPUSH", "l", "a", "b", "c", "d", "e"]), &store).await;
    let resp = cmd_ltrim(&args(&["LTRIM", "l", "1", "3"]), &store).await;
    assert_eq!(&*resp, b"+OK\r\n");
    // List should now be ["b", "c", "d"].
    let len = cmd_llen(&args(&["LLEN", "l"]), &store).await;
    assert_eq!(parse_int_resp(&len), 3);
    let first = cmd_lindex(&args(&["LINDEX", "l", "0"]), &store).await;
    assert_eq!(&*first, b"$1\r\nb\r\n");
}

#[tokio::test]
async fn ltrim_out_of_bounds_clears_list() {
    let store = make_store();
    cmd_rpush(&args(&["RPUSH", "l", "a", "b"]), &store).await;
    // start > stop: list should be emptied.
    cmd_ltrim(&args(&["LTRIM", "l", "5", "1"]), &store).await;
    let len = cmd_llen(&args(&["LLEN", "l"]), &store).await;
    assert_eq!(parse_int_resp(&len), 0);
}

// ── LINSERT ──────────────────────────────────────────────────────────────

#[tokio::test]
async fn linsert_before_pivot() {
    let store = make_store();
    // List: ["a", "c"]
    cmd_rpush(&args(&["RPUSH", "l", "a", "c"]), &store).await;
    // Insert "b" BEFORE "c" -> ["a", "b", "c"]
    let resp = cmd_linsert(&args(&["LINSERT", "l", "BEFORE", "c", "b"]), &store).await;
    assert_eq!(parse_int_resp(&resp), 3);
    let middle = cmd_lindex(&args(&["LINDEX", "l", "1"]), &store).await;
    assert_eq!(&*middle, b"$1\r\nb\r\n");
}

#[tokio::test]
async fn linsert_pivot_not_found_returns_minus_one() {
    let store = make_store();
    cmd_rpush(&args(&["RPUSH", "l", "a", "b"]), &store).await;
    let resp = cmd_linsert(&args(&["LINSERT", "l", "BEFORE", "zzz", "x"]), &store).await;
    assert_eq!(parse_int_resp(&resp), -1);
}

// ── LPOS ─────────────────────────────────────────────────────────────────

#[tokio::test]
async fn lpos_returns_index_of_element() {
    let store = make_store();
    // List: ["a", "b", "c"]
    cmd_rpush(&args(&["RPUSH", "l", "a", "b", "c"]), &store).await;
    // "b" is at index 1 -- returned as a bulk string containing "1".
    let resp = cmd_lpos(&args(&["LPOS", "l", "b"]), &store).await;
    assert_eq!(&*resp, b"$1\r\n1\r\n");
}

#[tokio::test]
async fn lpos_returns_null_when_element_absent() {
    let store = make_store();
    cmd_rpush(&args(&["RPUSH", "l", "a", "b"]), &store).await;
    let resp = cmd_lpos(&args(&["LPOS", "l", "z"]), &store).await;
    assert_eq!(&*resp, b"$-1\r\n");
}

// ── LMOVE ────────────────────────────────────────────────────────────────

#[tokio::test]
async fn lmove_left_right_transfers_element() {
    let store = make_store();
    // src list: ["a", "b", "c"]
    cmd_rpush(&args(&["RPUSH", "src", "a", "b", "c"]), &store).await;
    // Pop from LEFT of src, push to RIGHT of dst.
    let resp = cmd_lmove(&args(&["LMOVE", "src", "dst", "LEFT", "RIGHT"]), &store).await;
    // Returned element should be "a".
    assert_eq!(&*resp, b"$1\r\na\r\n");
    // src should now have length 2.
    let src_len = cmd_llen(&args(&["LLEN", "src"]), &store).await;
    assert_eq!(parse_int_resp(&src_len), 2);
    // dst should contain "a" at index 0.
    let dst_el = cmd_lindex(&args(&["LINDEX", "dst", "0"]), &store).await;
    assert_eq!(&*dst_el, b"$1\r\na\r\n");
}

#[tokio::test]
async fn lmove_returns_null_when_source_absent() {
    let store = make_store();
    let resp = cmd_lmove(&args(&["LMOVE", "ghost", "dst", "LEFT", "RIGHT"]), &store).await;
    assert_eq!(&*resp, b"$-1\r\n");
}

// ── GENERIC/SERVER commands ──────────────────────────────────────────────

#[tokio::test]
async fn persist_removes_ttl() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();
    cmd_set(&args(&["SET", "k", "v", "EX", "100"]), &store).await;
    let (r, _) = dispatch(&args(&["PERSIST", "k"]), &store, &mut conn, &hub).await;
    assert_eq!(parse_int_resp(&r), 1);
    let (r2, _) = dispatch(&args(&["TTL", "k"]), &store, &mut conn, &hub).await;
    assert_eq!(parse_int_resp(&r2), -1);
}

#[tokio::test]
async fn persist_missing_key_returns_0() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();
    let (r, _) = dispatch(&args(&["PERSIST", "missing"]), &store, &mut conn, &hub).await;
    assert_eq!(parse_int_resp(&r), 0);
}

#[tokio::test]
async fn pttl_returns_millis() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();
    cmd_set(&args(&["SET", "k", "v", "PX", "10000"]), &store).await;
    let (r, _) = dispatch(&args(&["PTTL", "k"]), &store, &mut conn, &hub).await;
    let ms = parse_int_resp(&r);
    assert!(ms > 0 && ms <= 10000);
}

#[tokio::test]
async fn pttl_missing_returns_minus2() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();
    let (r, _) = dispatch(&args(&["PTTL", "missing"]), &store, &mut conn, &hub).await;
    assert_eq!(parse_int_resp(&r), -2);
}

#[tokio::test]
async fn pttl_no_expiry_returns_minus1() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();
    cmd_set(&args(&["SET", "k", "v"]), &store).await;
    let (r, _) = dispatch(&args(&["PTTL", "k"]), &store, &mut conn, &hub).await;
    assert_eq!(parse_int_resp(&r), -1);
}

#[tokio::test]
async fn pexpire_sets_ttl_in_ms() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();
    cmd_set(&args(&["SET", "k", "v"]), &store).await;
    let (r, _) = dispatch(&args(&["PEXPIRE", "k", "5000"]), &store, &mut conn, &hub).await;
    assert_eq!(parse_int_resp(&r), 1);
    let (r2, _) = dispatch(&args(&["PTTL", "k"]), &store, &mut conn, &hub).await;
    assert!(parse_int_resp(&r2) > 0);
}

#[tokio::test]
async fn expireat_sets_absolute_ttl() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();
    cmd_set(&args(&["SET", "k", "v"]), &store).await;
    let future_ts = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
        + 3600;
    let (r, _) = dispatch(
        &args(&["EXPIREAT", "k", &future_ts.to_string()]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    assert_eq!(parse_int_resp(&r), 1);
}

#[tokio::test]
async fn pexpireat_sets_absolute_ttl_ms() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();
    cmd_set(&args(&["SET", "k", "v"]), &store).await;
    let future_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
        + 60_000;
    let (r, _) = dispatch(
        &args(&["PEXPIREAT", "k", &future_ms.to_string()]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    assert_eq!(parse_int_resp(&r), 1);
}

#[tokio::test]
async fn expiretime_returns_unix_secs() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();
    cmd_set(&args(&["SET", "k", "v", "EX", "3600"]), &store).await;
    let (r, _) = dispatch(&args(&["EXPIRETIME", "k"]), &store, &mut conn, &hub).await;
    assert!(parse_int_resp(&r) > 0);
}

#[tokio::test]
async fn expiretime_no_expiry_returns_minus1() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();
    cmd_set(&args(&["SET", "k", "v"]), &store).await;
    let (r, _) = dispatch(&args(&["EXPIRETIME", "k"]), &store, &mut conn, &hub).await;
    assert_eq!(parse_int_resp(&r), -1);
}

#[tokio::test]
async fn pexpiretime_returns_unix_ms() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();
    cmd_set(&args(&["SET", "k", "v", "PX", "60000"]), &store).await;
    let (r, _) = dispatch(&args(&["PEXPIRETIME", "k"]), &store, &mut conn, &hub).await;
    assert!(parse_int_resp(&r) > 0);
}

#[tokio::test]
async fn rename_renames_key() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();
    cmd_set(&args(&["SET", "old", "val"]), &store).await;
    let (r, _) = dispatch(&args(&["RENAME", "old", "new"]), &store, &mut conn, &hub).await;
    assert_eq!(&*r, b"+OK\r\n");
    let (r2, _) = dispatch(&args(&["GET", "new"]), &store, &mut conn, &hub).await;
    assert_eq!(&*r2, b"$3\r\nval\r\n");
}

#[tokio::test]
async fn rename_missing_source_returns_error() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();
    let (r, _) = dispatch(
        &args(&["RENAME", "missing", "dst"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    assert!(r.starts_with(b"-ERR"));
}

#[tokio::test]
async fn renamenx_renames_when_dst_absent() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();
    cmd_set(&args(&["SET", "a", "val"]), &store).await;
    let (r, _) = dispatch(&args(&["RENAMENX", "a", "b"]), &store, &mut conn, &hub).await;
    assert_eq!(parse_int_resp(&r), 1);
}

#[tokio::test]
async fn renamenx_returns_0_when_dst_exists() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();
    cmd_set(&args(&["SET", "a", "v1"]), &store).await;
    cmd_set(&args(&["SET", "b", "v2"]), &store).await;
    let (r, _) = dispatch(&args(&["RENAMENX", "a", "b"]), &store, &mut conn, &hub).await;
    assert_eq!(parse_int_resp(&r), 0);
}

#[tokio::test]
async fn scan_returns_all_keys() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();
    cmd_set(&args(&["SET", "a", "1"]), &store).await;
    cmd_set(&args(&["SET", "b", "2"]), &store).await;
    let (r, _) = dispatch(&args(&["SCAN", "0"]), &store, &mut conn, &hub).await;
    let s = std::str::from_utf8(&r).unwrap();
    assert!(s.contains("a"));
    assert!(s.contains("b"));
}

#[tokio::test]
async fn copy_copies_value() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();
    cmd_set(&args(&["SET", "src", "val"]), &store).await;
    let (r, _) = dispatch(&args(&["COPY", "src", "dst"]), &store, &mut conn, &hub).await;
    assert_eq!(parse_int_resp(&r), 1);
    let (r2, _) = dispatch(&args(&["GET", "dst"]), &store, &mut conn, &hub).await;
    assert_eq!(&*r2, b"$3\r\nval\r\n");
}

#[tokio::test]
async fn copy_missing_src_returns_0() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();
    let (r, _) = dispatch(&args(&["COPY", "missing", "dst"]), &store, &mut conn, &hub).await;
    assert_eq!(parse_int_resp(&r), 0);
}

#[tokio::test]
async fn object_encoding_string() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();
    cmd_set(&args(&["SET", "k", "val"]), &store).await;
    let (r, _) = dispatch(&args(&["OBJECT", "ENCODING", "k"]), &store, &mut conn, &hub).await;
    assert_eq!(&*r, b"$6\r\nembstr\r\n");
}

#[tokio::test]
async fn touch_returns_existing_count() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();
    cmd_set(&args(&["SET", "a", "1"]), &store).await;
    cmd_set(&args(&["SET", "b", "2"]), &store).await;
    let (r, _) = dispatch(
        &args(&["TOUCH", "a", "b", "missing"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    assert_eq!(parse_int_resp(&r), 2);
}

#[tokio::test]
async fn unlink_deletes_keys() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();
    cmd_set(&args(&["SET", "a", "1"]), &store).await;
    cmd_set(&args(&["SET", "b", "2"]), &store).await;
    let (r, _) = dispatch(
        &args(&["UNLINK", "a", "b", "missing"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    assert_eq!(parse_int_resp(&r), 2);
}

#[tokio::test]
async fn flushdb_clears_all_keys() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();
    cmd_set(&args(&["SET", "a", "1"]), &store).await;
    let (r, _) = dispatch(&args(&["FLUSHDB"]), &store, &mut conn, &hub).await;
    assert_eq!(&*r, b"+OK\r\n");
    let (r2, _) = dispatch(&args(&["DBSIZE"]), &store, &mut conn, &hub).await;
    assert_eq!(parse_int_resp(&r2), 0);
}

#[tokio::test]
async fn flushall_clears_all_keys() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();
    cmd_set(&args(&["SET", "a", "1"]), &store).await;
    let (r, _) = dispatch(&args(&["FLUSHALL"]), &store, &mut conn, &hub).await;
    assert_eq!(&*r, b"+OK\r\n");
    let (r2, _) = dispatch(&args(&["DBSIZE"]), &store, &mut conn, &hub).await;
    assert_eq!(parse_int_resp(&r2), 0);
}

#[tokio::test]
async fn select_0_ok_select_1_error() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();
    let (r, _) = dispatch(&args(&["SELECT", "0"]), &store, &mut conn, &hub).await;
    assert_eq!(&*r, b"+OK\r\n");
    let (r2, _) = dispatch(&args(&["SELECT", "1"]), &store, &mut conn, &hub).await;
    assert!(r2.starts_with(b"-ERR"));
}

#[tokio::test]
async fn hello_returns_response() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();
    let (r, _) = dispatch(&args(&["HELLO"]), &store, &mut conn, &hub).await;
    assert!(!r.starts_with(b"-ERR unknown"));
}

#[tokio::test]
async fn reset_returns_reset() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();
    let (r, _) = dispatch(&args(&["RESET"]), &store, &mut conn, &hub).await;
    assert_eq!(&*r, b"+RESET\r\n");
}

#[tokio::test]
async fn config_get_returns_array() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();
    let (r, _) = dispatch(
        &args(&["CONFIG", "GET", "maxmemory"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    assert!(r.starts_with(b"*"));
}

#[tokio::test]
async fn config_set_returns_ok() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();
    let (r, _) = dispatch(&args(&["CONFIG", "SET", "x", "y"]), &store, &mut conn, &hub).await;
    assert_eq!(&*r, b"+OK\r\n");
}

#[tokio::test]
async fn command_returns_ok() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();
    let (r, _) = dispatch(&args(&["COMMAND"]), &store, &mut conn, &hub).await;
    // COMMAND returns an array (possibly empty), not an error
    assert!(
        !r.starts_with(b"-"),
        "COMMAND returned error: {:?}",
        std::str::from_utf8(&r)
    );
    assert!(r.starts_with(b"*"), "expected array for COMMAND");
}

#[tokio::test]
async fn info_returns_bulk_string() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();
    let (r, _) = dispatch(&args(&["INFO"]), &store, &mut conn, &hub).await;
    assert!(r.starts_with(b"$"));
}

#[tokio::test]
async fn wait_returns_0() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();
    let (r, _) = dispatch(&args(&["WAIT", "0", "0"]), &store, &mut conn, &hub).await;
    assert_eq!(&*r, b":0\r\n");
}

#[tokio::test]
async fn client_setname_and_getname() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();
    let (r, _) = dispatch(
        &args(&["CLIENT", "SETNAME", "myconn"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    assert_eq!(&*r, b"+OK\r\n");
    let (r2, _) = dispatch(&args(&["CLIENT", "GETNAME"]), &store, &mut conn, &hub).await;
    assert_eq!(&*r2, b"$6\r\nmyconn\r\n");
}

#[tokio::test]
async fn debug_disabled_by_default_and_invalid_sleep_rejected() {
    let store = make_store();
    let hub = make_hub();
    let mut conn = make_conn();
    let (r, _) = dispatch(&args(&["DEBUG", "SLEEP", "-1"]), &store, &mut conn, &hub).await;
    assert_eq!(&*r, b"-ERR DEBUG command is disabled\r\n");

    let mut debug_conn = ConnState::with_debug(1, true);
    for bad in ["-1", "nan", "inf", "1e300", "301"] {
        let (resp, _) = dispatch(
            &args(&["DEBUG", "SLEEP", bad]),
            &store,
            &mut debug_conn,
            &hub,
        )
        .await;
        assert!(
            resp.starts_with(b"-ERR invalid sleep duration"),
            "expected error for {bad}, got {:?}",
            String::from_utf8_lossy(&resp)
        );
    }
}

#[tokio::test]
async fn setrange_checks_overflow_size_cap_and_oom_before_allocating() {
    let store = Arc::new(StoreShards::new(1024, 1));
    let mut conn = make_conn();
    let hub = make_hub();

    let max_usize = usize::MAX.to_string();
    let (r1, _) = dispatch(
        &args(&["SETRANGE", "k", &max_usize, "a"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    assert!(r1.starts_with(b"-ERR string exceeds maximum allowed size"));

    let (r2, _) = dispatch(
        &args(&["SETRANGE", "k", "1000000000", "a"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    assert!(r2.starts_with(b"-ERR string exceeds maximum allowed size"));

    let (r3, _) = dispatch(
        &args(&["SETRANGE", "k", "2000", "a"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    assert!(r3.starts_with(b"-ERR OOM"));
}

#[tokio::test]
async fn overflowing_ttl_commands_return_error_without_panic() {
    let store = make_store();
    let hub = make_hub();
    let mut conn = make_conn();
    let max_u64 = u64::MAX.to_string();
    let max_i64 = i64::MAX.to_string();

    let (r1, _) = dispatch(
        &args(&["SET", "k", "v", "EX", &max_u64]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    assert_eq!(&*r1, b"-ERR invalid expire time\r\n");

    dispatch(&args(&["SET", "k", "v"]), &store, &mut conn, &hub).await;

    for cmd in [
        vec!["EXPIRE", "k", &max_i64],
        vec!["EXPIREAT", "k", &max_u64],
        vec!["PEXPIREAT", "k", &max_u64],
        vec!["GETEX", "k", "EX", &max_u64],
        vec!["GETEX", "k", "EXAT", &max_u64],
    ] {
        let (resp, _) = dispatch(&args(&cmd), &store, &mut conn, &hub).await;
        assert_eq!(
            &*resp, b"-ERR invalid expire time\r\n",
            "command {:?} should reject overflowing TTL",
            cmd
        );
    }
}

#[tokio::test]
async fn srandmember_on_emptied_set_and_huge_negative_count_do_not_panic() {
    let store = make_store();
    let hub = make_hub();
    let mut conn = make_conn();

    dispatch(&args(&["SADD", "s", "a"]), &store, &mut conn, &hub).await;
    dispatch(&args(&["SREM", "s", "a"]), &store, &mut conn, &hub).await;
    let (r1, _) = dispatch(&args(&["SRANDMEMBER", "s", "-5"]), &store, &mut conn, &hub).await;
    assert_eq!(&*r1, b"*0\r\n");

    dispatch(&args(&["SADD", "s", "a"]), &store, &mut conn, &hub).await;
    let (r2, _) = dispatch(
        &args(&["SRANDMEMBER", "s", "-9223372036854775808"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    assert_eq!(&*r2, b"-ERR count out of range\r\n");
}

#[tokio::test]
async fn zremrangebyrank_on_emptied_zset_does_not_panic() {
    let store = make_store();
    let hub = make_hub();
    let mut conn = make_conn();

    dispatch(&args(&["ZADD", "z", "1", "a"]), &store, &mut conn, &hub).await;
    dispatch(&args(&["ZREM", "z", "a"]), &store, &mut conn, &hub).await;
    let (r, _) = dispatch(
        &args(&["ZREMRANGEBYRANK", "z", "0", "0"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    assert_eq!(&*r, b":0\r\n");
}

#[tokio::test]
async fn zincrby_and_zadd_incr_reject_nan() {
    let store = make_store();
    let hub = make_hub();
    let mut conn = make_conn();

    let (r1, _) = dispatch(
        &args(&["ZINCRBY", "z", "nan", "a"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    assert!(r1.starts_with(b"-ERR resulting score is not a number"));

    dispatch(&args(&["ZADD", "z", "+inf", "a"]), &store, &mut conn, &hub).await;
    let (r2, _) = dispatch(
        &args(&["ZINCRBY", "z", "-inf", "a"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    assert!(r2.starts_with(b"-ERR resulting score is not a number"));

    let (r3, _) = dispatch(
        &args(&["ZADD", "z", "INCR", "-inf", "a"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    assert!(r3.starts_with(b"-ERR resulting score is not a number"));
}

#[tokio::test]
async fn client_setname_and_unknown_command_reject_crlf_injection() {
    let store = make_store();
    let hub = make_hub();
    let mut conn = make_conn();

    let (r1, _) = dispatch(
        &args(&["CLIENT", "SETNAME", "bad\r\nname"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    assert!(r1.starts_with(b"-ERR Client names cannot contain"));

    let (r2, _) = dispatch(&args(&["BAD\r\n+OK"]), &store, &mut conn, &hub).await;
    assert_eq!(&*r2, b"-ERR unknown command BAD  +OK\r\n");
}

#[tokio::test]
async fn memory_accounting_enforces_oom_and_reclaims_to_zero() {
    let store = Arc::new(StoreShards::new(100, 8));
    let mut conn = make_conn();
    let hub = make_hub();

    let big = "x".repeat(200);
    assert!(
        dispatch(&args(&["ZADD", "z", "1", &big]), &store, &mut conn, &hub)
            .await
            .0
            .starts_with(b"-ERR OOM")
    );
    assert!(
        dispatch(&args(&["HINCRBY", "h", &big, "1"]), &store, &mut conn, &hub)
            .await
            .0
            .starts_with(b"-ERR OOM")
    );
    dispatch(&args(&["LPUSH", "l", "a", "b"]), &store, &mut conn, &hub).await;
    assert!(
        dispatch(&args(&["LSET", "l", "0", &big]), &store, &mut conn, &hub)
            .await
            .0
            .starts_with(b"-ERR OOM")
    );
    dispatch(&args(&["LPOP", "l"]), &store, &mut conn, &hub).await;
    dispatch(&args(&["LPOP", "l"]), &store, &mut conn, &hub).await;
    assert_eq!(store.used_bytes(), 0);

    dispatch(
        &args(&["HSET", "h", "f", "longvalue"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    let after_long = store.used_bytes();
    dispatch(&args(&["HSET", "h", "f", "v"]), &store, &mut conn, &hub).await;
    assert!(store.used_bytes() < after_long);
    dispatch(&args(&["HDEL", "h", "f"]), &store, &mut conn, &hub).await;
    assert_eq!(store.used_bytes(), 0);

    dispatch(&args(&["SADD", "s", "m1", "m2"]), &store, &mut conn, &hub).await;
    dispatch(&args(&["SPOP", "s", "2"]), &store, &mut conn, &hub).await;
    assert_eq!(store.used_bytes(), 0);

    dispatch(
        &args(&["ZADD", "z", "1", "m1", "2", "m2"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    dispatch(&args(&["ZPOPMIN", "z", "2"]), &store, &mut conn, &hub).await;
    assert_eq!(store.used_bytes(), 0);

    let val_60 = "a".repeat(60);
    dispatch(&args(&["SET", "k1", &val_60]), &store, &mut conn, &hub).await;
    assert!(
        dispatch(&args(&["COPY", "k1", "k2"]), &store, &mut conn, &hub)
            .await
            .0
            .starts_with(b"-ERR OOM")
    );
}

#[tokio::test]
async fn lmove_and_smove_preserve_source_on_wrongtype_destination() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();

    dispatch(&args(&["RPUSH", "lsrc", "a", "b"]), &store, &mut conn, &hub).await;
    dispatch(&args(&["SET", "ldst", "str"]), &store, &mut conn, &hub).await;
    let (r, _) = dispatch(
        &args(&["LMOVE", "lsrc", "ldst", "LEFT", "RIGHT"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    assert!(r.starts_with(b"-WRONGTYPE"));
    let (len, _) = dispatch(&args(&["LLEN", "lsrc"]), &store, &mut conn, &hub).await;
    assert_eq!(parse_int_resp(&len), 2);

    dispatch(&args(&["SADD", "ssrc", "a", "b"]), &store, &mut conn, &hub).await;
    dispatch(&args(&["SET", "sdst", "str"]), &store, &mut conn, &hub).await;
    let (r, _) = dispatch(
        &args(&["SMOVE", "ssrc", "sdst", "a"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    assert!(r.starts_with(b"-WRONGTYPE"));
    let (has_a, _) = dispatch(&args(&["SISMEMBER", "ssrc", "a"]), &store, &mut conn, &hub).await;
    assert_eq!(parse_int_resp(&has_a), 1);
}

fn temp_cold_dir() -> std::path::PathBuf {
    static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let n = COUNTER.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    let dir = std::env::temp_dir().join(format!("kvns_cmd_cold_test_{}_{}", std::process::id(), n));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

#[tokio::test]
async fn tiered_lfu_stores_dataset_larger_than_ram_and_promotes_transparently() {
    let dir = temp_cold_dir();
    let cold = Arc::new(crate::cold::ColdStore::open(&dir, config::WalSyncMode::Buffer).unwrap());
    let store = Arc::new(
        StoreShards::new(1024, 4)
            .with_eviction(1.0, config::EvictionPolicy::TierLfu, HashMap::new())
            .with_cold_store(cold),
    );
    let mut conn = make_conn();
    let hub = make_hub();

    for i in 0..30 {
        let key = format!("k{i:02}");
        let val = format!("{i:02}-{}", "x".repeat(97));
        let (r, _) = dispatch(&args(&["SET", &key, &val]), &store, &mut conn, &hub).await;
        assert_eq!(&*r, b"+OK\r\n");
    }

    assert!(store.used_bytes() <= 1024);
    let cold_before = store.cold_keys();
    assert!(cold_before > 0);

    let (dbsize, _) = dispatch(&args(&["DBSIZE"]), &store, &mut conn, &hub).await;
    assert_eq!(parse_int_resp(&dbsize), 30);

    let (keys_resp, _) = dispatch(&args(&["KEYS", "*"]), &store, &mut conn, &hub).await;
    assert_eq!(parse_keys_resp(&keys_resp).len(), 30);
    assert_eq!(store.cold_keys(), cold_before);

    let (exists_resp, _) = dispatch(&args(&["EXISTS", "k00"]), &store, &mut conn, &hub).await;
    assert_eq!(parse_int_resp(&exists_resp), 1);
    let (type_resp, _) = dispatch(&args(&["TYPE", "k00"]), &store, &mut conn, &hub).await;
    assert_eq!(&*type_resp, b"+string\r\n");
    assert_eq!(store.cold_keys(), cold_before);

    for i in 0..30 {
        let key = format!("k{i:02}");
        let expected_val = format!("{i:02}-{}", "x".repeat(97));
        let expected_resp = format!("${}\r\n{}\r\n", expected_val.len(), expected_val);
        let (r, _) = dispatch(&args(&["GET", &key]), &store, &mut conn, &hub).await;
        assert_eq!(&*r, expected_resp.as_bytes());
    }

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn mixed_namespace_policies_evict_cache_and_tier_durable() {
    let dir = temp_cold_dir();
    let cold = Arc::new(crate::cold::ColdStore::open(&dir, config::WalSyncMode::Buffer).unwrap());
    let mut ns_policies = HashMap::new();
    ns_policies.insert("cache".to_string(), config::EvictionPolicy::Lfu);
    ns_policies.insert("durable".to_string(), config::EvictionPolicy::TierLfu);
    let store = Arc::new(
        StoreShards::new(600, 1)
            .with_eviction(1.0, config::EvictionPolicy::None, ns_policies)
            .with_cold_store(cold),
    );
    let mut conn = make_conn();
    let hub = make_hub();

    let durable_payload = "v".repeat(150);
    for i in 0..5 {
        let key = format!("durable/d{i}");
        let (r, _) = dispatch(
            &args(&["SET", &key, &durable_payload]),
            &store,
            &mut conn,
            &hub,
        )
        .await;
        assert_eq!(&*r, b"+OK\r\n");
    }
    assert!(store.cold_keys() > 0);
    let (durable_keys, _) = dispatch(&args(&["KEYS", "durable/*"]), &store, &mut conn, &hub).await;
    assert_eq!(parse_keys_resp(&durable_keys).len(), 5);

    let cache_payload = "c".repeat(60);
    for i in 0..5 {
        let key = format!("cache/c{i}");
        let (r, _) = dispatch(
            &args(&["SET", &key, &cache_payload]),
            &store,
            &mut conn,
            &hub,
        )
        .await;
        assert_eq!(&*r, b"+OK\r\n");
    }
    let (cache_keys, _) = dispatch(&args(&["KEYS", "cache/*"]), &store, &mut conn, &hub).await;
    assert!(parse_keys_resp(&cache_keys).len() < 5);
    let (durable_after, _) = dispatch(&args(&["KEYS", "durable/*"]), &store, &mut conn, &hub).await;
    assert_eq!(parse_keys_resp(&durable_after).len(), 5);

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn wal_persists_mutations_and_recovers_hot_and_cold_keys_across_restart() {
    let dir = temp_cold_dir();
    {
        let cold =
            Arc::new(crate::cold::ColdStore::open(&dir, config::WalSyncMode::SyncData).unwrap());
        let store = Arc::new(
            StoreShards::new(600, 4)
                .with_eviction(1.0, config::EvictionPolicy::TierLfu, HashMap::new())
                .with_cold_store(cold),
        );
        let mut conn = make_conn();
        let hub = make_hub();

        for i in 0..10 {
            let key = format!("str{i}");
            let val = format!("{i}-{}", "a".repeat(90));
            dispatch(&args(&["SET", &key, &val]), &store, &mut conn, &hub).await;
        }
        dispatch(
            &args(&["HSET", "myhash", "f1", "v1"]),
            &store,
            &mut conn,
            &hub,
        )
        .await;
        dispatch(
            &args(&["ZADD", "myzset", "42", "m1"]),
            &store,
            &mut conn,
            &hub,
        )
        .await;
        dispatch(&args(&["EXPIRE", "str0", "3600"]), &store, &mut conn, &hub).await;
        dispatch(&args(&["DEL", "str9"]), &store, &mut conn, &hub).await;
        store.flush_cold().unwrap();
    }

    {
        let cold =
            Arc::new(crate::cold::ColdStore::open(&dir, config::WalSyncMode::Buffer).unwrap());
        let store = Arc::new(
            StoreShards::new(600, 4)
                .with_eviction(1.0, config::EvictionPolicy::TierLfu, HashMap::new())
                .with_cold_store(cold),
        );
        let recovered = store.load_from_cold().unwrap();
        assert_eq!(recovered, 11);
        assert!(store.cold_keys() > 0);

        let mut conn = make_conn();
        let hub = make_hub();

        let (deleted, _) = dispatch(&args(&["GET", "str9"]), &store, &mut conn, &hub).await;
        assert_eq!(&*deleted, b"$-1\r\n");

        let (ttl, _) = dispatch(&args(&["TTL", "str0"]), &store, &mut conn, &hub).await;
        assert!(parse_int_resp(&ttl) > 3500);

        let (hval, _) = dispatch(&args(&["HGET", "myhash", "f1"]), &store, &mut conn, &hub).await;
        assert_eq!(&*hval, b"$2\r\nv1\r\n");

        let (zscore, _) =
            dispatch(&args(&["ZSCORE", "myzset", "m1"]), &store, &mut conn, &hub).await;
        assert_eq!(&*zscore, b"$2\r\n42\r\n");

        for i in 0..9 {
            let key = format!("str{i}");
            let expected_val = format!("{i}-{}", "a".repeat(90));
            let expected_resp = format!("${}\r\n{}\r\n", expected_val.len(), expected_val);
            let (r, _) = dispatch(&args(&["GET", &key]), &store, &mut conn, &hub).await;
            assert_eq!(&*r, expected_resp.as_bytes());
        }
    }

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn auth_and_namespace_pinned_tokens_enforce_isolation() {
    let store = make_store();
    let hub = make_hub();
    let auth = Arc::new(crate::auth::AuthConfig::new(
        Some("adminpass".to_string()),
        HashMap::from([
            ("app1".to_string(), "tok1".to_string()),
            ("app2".to_string(), "tok2".to_string()),
        ]),
    ));

    let mut admin = ConnState::with_config(1, false, Arc::clone(&auth));
    let mut c1 = ConnState::with_config(2, false, Arc::clone(&auth));
    let mut c2 = ConnState::with_config(3, false, Arc::clone(&auth));

    let (r, _) = dispatch(&args(&["PING"]), &store, &mut c1, &hub).await;
    assert!(r.starts_with(b"-NOAUTH"));

    let (r, _) = dispatch(&args(&["AUTH", "wrong"]), &store, &mut c1, &hub).await;
    assert!(r.starts_with(b"-WRONGPASS"));

    let (r, _) = dispatch(&args(&["AUTH", "tok1"]), &store, &mut c1, &hub).await;
    assert_eq!(&*r, b"+OK\r\n");

    let (r, _) = dispatch(
        &args(&["HELLO", "3", "AUTH", "default", "tok2"]),
        &store,
        &mut c2,
        &hub,
    )
    .await;
    assert!(r.starts_with(b"%"));

    dispatch(&args(&["SET", "x", "from-app1"]), &store, &mut c1, &hub).await;
    dispatch(&args(&["SET", "x", "from-app2"]), &store, &mut c2, &hub).await;
    dispatch(
        &args(&["SET", "app2/x", "attempt-escape"]),
        &store,
        &mut c1,
        &hub,
    )
    .await;

    let (v1, _) = dispatch(&args(&["GET", "x"]), &store, &mut c1, &hub).await;
    assert_eq!(&*v1, b"$9\r\nfrom-app1\r\n");

    let (v2, _) = dispatch(&args(&["GET", "x"]), &store, &mut c2, &hub).await;
    assert_eq!(&*v2, b"$9\r\nfrom-app2\r\n");

    let (k1, _) = dispatch(&args(&["KEYS", "*"]), &store, &mut c1, &hub).await;
    assert_eq!(parse_keys_resp(&k1), vec!["app2/x", "x"]);

    let (db1, _) = dispatch(&args(&["DBSIZE"]), &store, &mut c1, &hub).await;
    assert_eq!(parse_int_resp(&db1), 2);
    let (db2, _) = dispatch(&args(&["DBSIZE"]), &store, &mut c2, &hub).await;
    assert_eq!(parse_int_resp(&db2), 1);

    let (noperm, _) = dispatch(&args(&["FLUSHALL"]), &store, &mut c1, &hub).await;
    assert!(noperm.starts_with(b"-NOPERM"));

    dispatch(&args(&["RESET"]), &store, &mut c1, &hub).await;
    let (after_reset, _) = dispatch(&args(&["GET", "x"]), &store, &mut c1, &hub).await;
    assert!(after_reset.starts_with(b"-NOAUTH"));

    let (r, _) = dispatch(&args(&["AUTH", "adminpass"]), &store, &mut admin, &hub).await;
    assert_eq!(&*r, b"+OK\r\n");
    let (admin_v1, _) = dispatch(&args(&["GET", "app1/x"]), &store, &mut admin, &hub).await;
    assert_eq!(&*admin_v1, b"$9\r\nfrom-app1\r\n");
    let (admin_db, _) = dispatch(&args(&["DBSIZE"]), &store, &mut admin, &hub).await;
    assert_eq!(parse_int_resp(&admin_db), 3);
    let (flushed, _) = dispatch(&args(&["FLUSHALL"]), &store, &mut admin, &hub).await;
    assert_eq!(&*flushed, b"+OK\r\n");
}

#[tokio::test]
async fn bitmap_setbit_getbit_bitcount_and_bitop() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();

    let (r, _) = dispatch(&args(&["SETBIT", "b1", "7", "1"]), &store, &mut conn, &hub).await;
    assert_eq!(parse_int_resp(&r), 0);
    let (r, _) = dispatch(&args(&["SETBIT", "b1", "7", "1"]), &store, &mut conn, &hub).await;
    assert_eq!(parse_int_resp(&r), 1);
    let (r, _) = dispatch(&args(&["SETBIT", "b1", "0", "1"]), &store, &mut conn, &hub).await;
    assert_eq!(parse_int_resp(&r), 0);
    let (r, _) = dispatch(&args(&["GETBIT", "b1", "7"]), &store, &mut conn, &hub).await;
    assert_eq!(parse_int_resp(&r), 1);
    let (r, _) = dispatch(&args(&["GETBIT", "b1", "100"]), &store, &mut conn, &hub).await;
    assert_eq!(parse_int_resp(&r), 0);

    let (r, _) = dispatch(&args(&["BITCOUNT", "b1"]), &store, &mut conn, &hub).await;
    assert_eq!(parse_int_resp(&r), 2);
    let (r, _) = dispatch(
        &args(&["BITCOUNT", "b1", "0", "3", "BIT"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    assert_eq!(parse_int_resp(&r), 1);

    dispatch(&args(&["SETBIT", "b2", "7", "1"]), &store, &mut conn, &hub).await;
    dispatch(&args(&["SETBIT", "b2", "1", "1"]), &store, &mut conn, &hub).await;

    let (len, _) = dispatch(
        &args(&["BITOP", "AND", "b_and", "b1", "b2"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    assert_eq!(parse_int_resp(&len), 1);
    let (cnt, _) = dispatch(&args(&["BITCOUNT", "b_and"]), &store, &mut conn, &hub).await;
    assert_eq!(parse_int_resp(&cnt), 1);

    dispatch(
        &args(&["BITOP", "OR", "b_or", "b1", "b2"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    let (cnt, _) = dispatch(&args(&["BITCOUNT", "b_or"]), &store, &mut conn, &hub).await;
    assert_eq!(parse_int_resp(&cnt), 3);

    dispatch(
        &args(&["BITOP", "XOR", "b_xor", "b1", "b2"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    let (cnt, _) = dispatch(&args(&["BITCOUNT", "b_xor"]), &store, &mut conn, &hub).await;
    assert_eq!(parse_int_resp(&cnt), 2);
}

#[tokio::test]
async fn hyperloglog_pfadd_pfcount_and_pfmerge() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();

    let (r, _) = dispatch(
        &args(&["PFADD", "h1", "a", "b", "c", "d", "a"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    assert_eq!(parse_int_resp(&r), 1);
    let (r, _) = dispatch(&args(&["PFADD", "h1", "a", "b"]), &store, &mut conn, &hub).await;
    assert_eq!(parse_int_resp(&r), 0);

    let (c1, _) = dispatch(&args(&["PFCOUNT", "h1"]), &store, &mut conn, &hub).await;
    assert_eq!(parse_int_resp(&c1), 4);

    dispatch(
        &args(&["PFADD", "h2", "c", "d", "e", "f"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    let (union_c, _) = dispatch(&args(&["PFCOUNT", "h1", "h2"]), &store, &mut conn, &hub).await;
    assert_eq!(parse_int_resp(&union_c), 6);

    let (ok, _) = dispatch(
        &args(&["PFMERGE", "h3", "h1", "h2"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    assert_eq!(&*ok, b"+OK\r\n");
    let (c3, _) = dispatch(&args(&["PFCOUNT", "h3"]), &store, &mut conn, &hub).await;
    assert_eq!(parse_int_resp(&c3), 6);
}

#[tokio::test]
async fn geo_geoadd_geopos_geodist_and_geosearch() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();

    let (added, _) = dispatch(
        &args(&[
            "GEOADD",
            "cities",
            "13.361389",
            "38.115556",
            "Palermo",
            "15.087269",
            "37.502669",
            "Catania",
        ]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    assert_eq!(parse_int_resp(&added), 2);

    let (dist_resp, _) = dispatch(
        &args(&["GEODIST", "cities", "Palermo", "Catania", "km"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    let dist_str = std::str::from_utf8(&dist_resp)
        .unwrap()
        .lines()
        .nth(1)
        .unwrap();
    let dist_km: f64 = dist_str.parse().unwrap();
    assert!((dist_km - 166.2742).abs() < 0.1, "got {dist_km}");

    let (pos_resp, _) = dispatch(
        &args(&["GEOPOS", "cities", "Palermo", "Missing"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    let pos_text = String::from_utf8_lossy(&pos_resp);
    assert!(pos_text.contains("13.3613"));
    assert!(pos_text.contains("$-1"));

    let (search_resp, _) = dispatch(
        &args(&[
            "GEOSEARCH",
            "cities",
            "FROMLONLAT",
            "15",
            "37",
            "BYRADIUS",
            "200",
            "km",
            "ASC",
        ]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    assert_eq!(parse_keys_resp(&search_resp), vec!["Catania", "Palermo"]);
}

#[tokio::test]
async fn stream_xadd_xlen_xrange_xrevrange_xdel_xtrim_xread_and_wal() {
    let dir = temp_cold_dir();
    {
        let cold =
            Arc::new(crate::cold::ColdStore::open(&dir, config::WalSyncMode::SyncData).unwrap());
        let store =
            Arc::new(StoreShards::new(config::DEFAULT_MEMORY_LIMIT, 4).with_cold_store(cold));
        let mut conn = make_conn();
        let hub = make_hub();

        let (id1, _) = dispatch(
            &args(&["XADD", "events", "1000-0", "kind", "login"]),
            &store,
            &mut conn,
            &hub,
        )
        .await;
        assert_eq!(&*id1, b"$6\r\n1000-0\r\n");

        dispatch(
            &args(&["XADD", "events", "1000-1", "kind", "click"]),
            &store,
            &mut conn,
            &hub,
        )
        .await;
        dispatch(
            &args(&["XADD", "events", "2000-0", "kind", "logout"]),
            &store,
            &mut conn,
            &hub,
        )
        .await;

        let (t, _) = dispatch(&args(&["TYPE", "events"]), &store, &mut conn, &hub).await;
        assert_eq!(&*t, b"+stream\r\n");

        let (len, _) = dispatch(&args(&["XLEN", "events"]), &store, &mut conn, &hub).await;
        assert_eq!(parse_int_resp(&len), 3);

        let (range, _) = dispatch(
            &args(&["XRANGE", "events", "-", "+", "COUNT", "2"]),
            &store,
            &mut conn,
            &hub,
        )
        .await;
        let range_s = String::from_utf8_lossy(&range);
        assert!(
            range_s.contains("1000-0") && range_s.contains("1000-1") && !range_s.contains("2000-0")
        );

        let (rev, _) = dispatch(
            &args(&["XREVRANGE", "events", "+", "-", "COUNT", "1"]),
            &store,
            &mut conn,
            &hub,
        )
        .await;
        assert!(String::from_utf8_lossy(&rev).contains("2000-0"));

        let (read, _) = dispatch(
            &args(&["XREAD", "STREAMS", "events", "1000-0"]),
            &store,
            &mut conn,
            &hub,
        )
        .await;
        let read_s = String::from_utf8_lossy(&read);
        assert!(
            read_s.contains("1000-1") && read_s.contains("2000-0") && !read_s.contains("1000-0")
        );

        let (deleted, _) = dispatch(
            &args(&["XDEL", "events", "1000-1"]),
            &store,
            &mut conn,
            &hub,
        )
        .await;
        assert_eq!(parse_int_resp(&deleted), 1);

        let (trimmed, _) = dispatch(
            &args(&["XTRIM", "events", "MAXLEN", "1"]),
            &store,
            &mut conn,
            &hub,
        )
        .await;
        assert_eq!(parse_int_resp(&trimmed), 1);
        store.flush_cold().unwrap();
    }

    {
        let cold =
            Arc::new(crate::cold::ColdStore::open(&dir, config::WalSyncMode::Buffer).unwrap());
        let store =
            Arc::new(StoreShards::new(config::DEFAULT_MEMORY_LIMIT, 4).with_cold_store(cold));
        assert_eq!(store.load_from_cold().unwrap(), 1);

        let mut conn = make_conn();
        let hub = make_hub();
        let (len, _) = dispatch(&args(&["XLEN", "events"]), &store, &mut conn, &hub).await;
        assert_eq!(parse_int_resp(&len), 1);
        let (range, _) = dispatch(
            &args(&["XRANGE", "events", "-", "+"]),
            &store,
            &mut conn,
            &hub,
        )
        .await;
        assert!(String::from_utf8_lossy(&range).contains("2000-0"));
    }

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn zrevrange_and_zrange_rev_index_from_highest_score() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();

    dispatch(
        &args(&["ZADD", "z", "1", "a", "2", "b", "3", "c"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;

    let (r1, _) = dispatch(
        &args(&["ZREVRANGE", "z", "0", "0"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    assert_eq!(&*r1, b"*1\r\n$1\r\nc\r\n");

    let (r2, _) = dispatch(
        &args(&["ZREVRANGE", "z", "0", "1"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    assert_eq!(&*r2, b"*2\r\n$1\r\nc\r\n$1\r\nb\r\n");

    let (r3, _) = dispatch(
        &args(&["ZRANGE", "z", "0", "1", "REV"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    assert_eq!(&*r3, b"*2\r\n$1\r\nc\r\n$1\r\nb\r\n");
}

#[tokio::test]
async fn negative_stop_before_zero_returns_empty_and_clears_on_ltrim() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();

    dispatch(&args(&["SET", "s", "abc"]), &store, &mut conn, &hub).await;
    let (gr, _) = dispatch(
        &args(&["GETRANGE", "s", "0", "-100"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    assert_eq!(&*gr, b"$0\r\n\r\n");

    dispatch(
        &args(&["RPUSH", "l", "a", "b", "c"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    let (lr, _) = dispatch(
        &args(&["LRANGE", "l", "0", "-100"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    assert_eq!(&*lr, b"*0\r\n");

    dispatch(&args(&["LTRIM", "l", "0", "-100"]), &store, &mut conn, &hub).await;
    let (ex, _) = dispatch(&args(&["EXISTS", "l"]), &store, &mut conn, &hub).await;
    assert_eq!(parse_int_resp(&ex), 0);

    dispatch(
        &args(&["ZADD", "z", "1", "a", "2", "b"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    let (zr, _) = dispatch(
        &args(&["ZREMRANGEBYRANK", "z", "0", "-100"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    assert_eq!(parse_int_resp(&zr), 0);
    let (zc, _) = dispatch(&args(&["ZCARD", "z"]), &store, &mut conn, &hub).await;
    assert_eq!(parse_int_resp(&zc), 2);
}

#[tokio::test]
async fn incr_and_setrange_preserve_ttl_and_expire_gt_lt_semantics() {
    let store = make_store();
    let mut conn = make_conn();
    let hub = make_hub();

    dispatch(
        &args(&["SET", "c", "10", "EX", "100"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    dispatch(&args(&["INCR", "c"]), &store, &mut conn, &hub).await;
    assert!(parse_int_resp(&cmd_ttl(&args(&["TTL", "c"]), &store).await) > 0);
    dispatch(&args(&["INCRBYFLOAT", "c", "0.5"]), &store, &mut conn, &hub).await;
    assert!(parse_int_resp(&cmd_ttl(&args(&["TTL", "c"]), &store).await) > 0);
    dispatch(&args(&["SETRANGE", "c", "0", "9"]), &store, &mut conn, &hub).await;
    assert!(parse_int_resp(&cmd_ttl(&args(&["TTL", "c"]), &store).await) > 0);

    dispatch(&args(&["SET", "p", "v"]), &store, &mut conn, &hub).await;
    let (gt, _) = dispatch(&args(&["EXPIRE", "p", "60", "GT"]), &store, &mut conn, &hub).await;
    assert_eq!(parse_int_resp(&gt), 0);
    let (lt, _) = dispatch(&args(&["EXPIRE", "p", "60", "LT"]), &store, &mut conn, &hub).await;
    assert_eq!(parse_int_resp(&lt), 1);
    let (bad, _) = dispatch(
        &args(&["EXPIRE", "p", "60", "NOPE"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    assert_eq!(&*bad, b"-ERR syntax error\r\n");
    let (del_now, _) = dispatch(&args(&["EXPIRE", "p", "0"]), &store, &mut conn, &hub).await;
    assert_eq!(parse_int_resp(&del_now), 1);
    assert_eq!(&*cmd_get(&args(&["GET", "p"]), &store).await, b"$-1\r\n");
}

#[tokio::test]
async fn lpush_on_expired_string_and_rename_expiry_and_global_budget() {
    let store = Arc::new(StoreShards::new(1000, 40));
    let mut conn = make_conn();
    let hub = make_hub();

    let payload_500 = "x".repeat(500);
    let (r, _) = dispatch(
        &args(&["SET", "big", &payload_500]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    assert_eq!(&*r, b"+OK\r\n");

    dispatch(
        &args(&["SET", "exp", "str", "PX", "10"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    tokio::time::sleep(Duration::from_millis(25)).await;
    let (lp, _) = dispatch(&args(&["LPUSH", "exp", "item"]), &store, &mut conn, &hub).await;
    assert_eq!(parse_int_resp(&lp), 1);

    dispatch(
        &args(&["SET", "rsrc", "v", "PX", "25"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    dispatch(&args(&["RENAME", "rsrc", "rdst"]), &store, &mut conn, &hub).await;
    for _ in 0..30 {
        let exists = store
            .read_shard("default", "rdst")
            .entries
            .get("default")
            .and_then(|ns| ns.get("rdst"))
            .is_some();
        if !exists {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        store
            .read_shard("default", "rdst")
            .entries
            .get("default")
            .and_then(|ns| ns.get("rdst"))
            .is_none()
    );
}

#[tokio::test]
async fn msetnx_oom_does_not_partially_commit_and_lpos_scan_edge_cases() {
    let store = Arc::new(StoreShards::new(50, 8));
    let mut conn = make_conn();
    let hub = make_hub();

    let huge = "x".repeat(100);
    let (r, _) = dispatch(
        &args(&["MSETNX", "k1", "v1", "k2", &huge]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    assert!(r.starts_with(b"-ERR OOM"));
    assert_eq!(&*cmd_get(&args(&["GET", "k1"]), &store).await, b"$-1\r\n");

    let store2 = make_store();
    dispatch(&args(&["RPUSH", "l", "a", "b"]), &store2, &mut conn, &hub).await;
    let (r0, _) = dispatch(
        &args(&["LPOS", "l", "a", "RANK", "0"]),
        &store2,
        &mut conn,
        &hub,
    )
    .await;
    assert!(r0.starts_with(b"-ERR RANK can't be zero"));
    let min_i64 = i64::MIN.to_string();
    let (rmin, _) = dispatch(
        &args(&["LPOS", "l", "a", "RANK", &min_i64]),
        &store2,
        &mut conn,
        &hub,
    )
    .await;
    assert_eq!(&*rmin, b"$-1\r\n");
    let (rem, _) = dispatch(
        &args(&["LREM", "l", &min_i64, "a"]),
        &store2,
        &mut conn,
        &hub,
    )
    .await;
    assert_eq!(parse_int_resp(&rem), 1);

    let max_usize = usize::MAX.to_string();
    let (sc, _) = dispatch(
        &args(&["SCAN", "1", "COUNT", &max_usize]),
        &store2,
        &mut conn,
        &hub,
    )
    .await;
    assert!(sc.starts_with(b"*2\r\n"));
}

#[tokio::test]
async fn watch_detects_aba_create_delete_and_flushall() {
    let store = make_store();
    let hub = make_hub();
    let mut conn = make_conn();

    dispatch(&args(&["WATCH", "ghost"]), &store, &mut conn, &hub).await;
    cmd_set(&args(&["SET", "ghost", "1"]), &store).await;
    cmd_del(&args(&["DEL", "ghost"]), &store).await;
    dispatch(&args(&["MULTI"]), &store, &mut conn, &hub).await;
    dispatch(&args(&["SET", "other", "1"]), &store, &mut conn, &hub).await;
    let (r, _) = dispatch(&args(&["EXEC"]), &store, &mut conn, &hub).await;
    assert_eq!(&*r, b"*-1\r\n");

    dispatch(&args(&["WATCH", "ghost"]), &store, &mut conn, &hub).await;
    store.flush_all();
    dispatch(&args(&["MULTI"]), &store, &mut conn, &hub).await;
    dispatch(&args(&["SET", "other", "2"]), &store, &mut conn, &hub).await;
    let (r2, _) = dispatch(&args(&["EXEC"]), &store, &mut conn, &hub).await;
    assert_eq!(&*r2, b"*-1\r\n");
}

#[tokio::test]
async fn multi_queue_error_aborts_exec_and_quit_propagates() {
    let store = make_store();
    let hub = make_hub();
    let mut conn = make_conn();

    dispatch(&args(&["MULTI"]), &store, &mut conn, &hub).await;
    let (bad, _) = dispatch(&args(&["SET", "only_key"]), &store, &mut conn, &hub).await;
    assert!(bad.starts_with(b"-ERR wrong number of arguments"));
    let (aborted, _) = dispatch(&args(&["EXEC"]), &store, &mut conn, &hub).await;
    assert!(aborted.starts_with(b"-EXECABORT"));

    dispatch(&args(&["MULTI"]), &store, &mut conn, &hub).await;
    dispatch(&args(&["PING"]), &store, &mut conn, &hub).await;
    dispatch(&args(&["QUIT"]), &store, &mut conn, &hub).await;
    let (resp, quit) = dispatch(&args(&["EXEC"]), &store, &mut conn, &hub).await;
    assert!(resp.starts_with(b"*2\r\n"));
    assert!(quit);
}

#[tokio::test]
async fn set_supports_nx_xx_get_keepttl_exat_pxat() {
    let store = make_store();
    let hub = make_hub();
    let mut conn = make_conn();

    assert_eq!(
        &*dispatch(
            &args(&["SET", "lock", "owner1", "NX", "PX", "30000"]),
            &store,
            &mut conn,
            &hub
        )
        .await
        .0,
        b"+OK\r\n"
    );
    assert_eq!(
        &*dispatch(
            &args(&["SET", "lock", "owner2", "NX", "GET"]),
            &store,
            &mut conn,
            &hub
        )
        .await
        .0,
        b"$6\r\nowner1\r\n"
    );
    assert_eq!(
        &*dispatch(&args(&["GET", "lock"]), &store, &mut conn, &hub)
            .await
            .0,
        b"$6\r\nowner1\r\n"
    );

    assert_eq!(
        &*dispatch(
            &args(&["SET", "missing", "v", "XX"]),
            &store,
            &mut conn,
            &hub
        )
        .await
        .0,
        b"$-1\r\n"
    );
    assert_eq!(
        &*dispatch(
            &args(&["SET", "lock", "owner2", "XX", "GET", "KEEPTTL"]),
            &store,
            &mut conn,
            &hub
        )
        .await
        .0,
        b"$6\r\nowner1\r\n"
    );
    let ttl_resp = dispatch(&args(&["PTTL", "lock"]), &store, &mut conn, &hub)
        .await
        .0;
    let ttl_str = std::str::from_utf8(&ttl_resp).unwrap();
    let ttl_ms: i64 = ttl_str
        .trim_start_matches(':')
        .trim_end_matches("\r\n")
        .parse()
        .unwrap();
    assert!(ttl_ms > 0 && ttl_ms <= 30_000);

    let future_sec = (std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
        + 60)
        .to_string();
    assert_eq!(
        &*dispatch(
            &args(&["SET", "exat_k", "v", "EXAT", &future_sec]),
            &store,
            &mut conn,
            &hub
        )
        .await
        .0,
        b"+OK\r\n"
    );
    assert_eq!(
        &*dispatch(&args(&["GET", "exat_k"]), &store, &mut conn, &hub)
            .await
            .0,
        b"$1\r\nv\r\n"
    );

    assert_eq!(
        &*dispatch(
            &args(&["SET", "exat_k", "v2", "GET", "PXAT", "1"]),
            &store,
            &mut conn,
            &hub
        )
        .await
        .0,
        b"$1\r\nv\r\n"
    );
    assert_eq!(
        &*dispatch(&args(&["GET", "exat_k"]), &store, &mut conn, &hub)
            .await
            .0,
        b"$-1\r\n"
    );

    assert!(
        dispatch(
            &args(&["SET", "k", "v", "NX", "XX"]),
            &store,
            &mut conn,
            &hub
        )
        .await
        .0
        .starts_with(b"-ERR syntax")
    );
    assert!(
        dispatch(
            &args(&["SET", "k", "v", "EX", "10", "KEEPTTL"]),
            &store,
            &mut conn,
            &hub
        )
        .await
        .0
        .starts_with(b"-ERR syntax")
    );

    dispatch(&args(&["HSET", "hkey", "f", "1"]), &store, &mut conn, &hub).await;
    assert!(
        dispatch(&args(&["SET", "hkey", "v", "GET"]), &store, &mut conn, &hub)
            .await
            .0
            .starts_with(b"-WRONGTYPE")
    );
}

#[tokio::test]
async fn namespace_memory_quota_isolates_tenants_and_triggers_scoped_eviction() {
    let mut limits = HashMap::new();
    limits.insert("tenantA".to_string(), 64);
    limits.insert("tenantB".to_string(), 64);

    let mut policies = HashMap::new();
    policies.insert("tenantB".to_string(), crate::config::EvictionPolicy::Lfu);

    let store = Arc::new(
        StoreShards::new(1024 * 1024, 4)
            .with_namespace_memory_limits(limits)
            .with_eviction(1.0, crate::config::EvictionPolicy::None, policies),
    );
    let hub = make_hub();
    let mut conn = make_conn();

    assert_eq!(
        &*dispatch(
            &args(&["SET", "tenantA/k1", "123456789012345678901234567890"]),
            &store,
            &mut conn,
            &hub
        )
        .await
        .0,
        b"+OK\r\n"
    );
    assert!(
        dispatch(
            &args(&["SET", "tenantA/k2", "123456789012345678901234567890"]),
            &store,
            &mut conn,
            &hub
        )
        .await
        .0
        .starts_with(b"-ERR OOM")
    );

    assert_eq!(
        &*dispatch(
            &args(&["SET", "tenantB/k1", "123456789012345678901234567890"]),
            &store,
            &mut conn,
            &hub
        )
        .await
        .0,
        b"+OK\r\n"
    );
    assert_eq!(
        &*dispatch(
            &args(&["SET", "tenantB/k2", "123456789012345678901234567890"]),
            &store,
            &mut conn,
            &hub
        )
        .await
        .0,
        b"+OK\r\n"
    );
    assert_eq!(
        &*dispatch(&args(&["GET", "tenantA/k1"]), &store, &mut conn, &hub)
            .await
            .0,
        b"$30\r\n123456789012345678901234567890\r\n"
    );
}

#[tokio::test]
async fn blpop_and_brpop_block_until_push_or_timeout() {
    let store = make_store();
    let hub = make_hub();
    let mut conn1 = make_conn();

    let (timeout_resp, _) =
        dispatch(&args(&["BLPOP", "q1", "0.05"]), &store, &mut conn1, &hub).await;
    assert_eq!(&*timeout_resp, b"*-1\r\n");

    let store_bg = Arc::clone(&store);
    let hub_bg = hub.clone();
    let waiter = tokio::spawn(async move {
        let mut conn = make_conn();
        dispatch(
            &args(&["BLPOP", "q1", "q2", "2"]),
            &store_bg,
            &mut conn,
            &hub_bg,
        )
        .await
        .0
    });

    tokio::time::sleep(std::time::Duration::from_millis(30)).await;
    dispatch(
        &args(&["RPUSH", "q2", "job1", "job2"]),
        &store,
        &mut conn1,
        &hub,
    )
    .await;

    let popped = waiter.await.unwrap();
    assert_eq!(&*popped, b"*2\r\n$2\r\nq2\r\n$4\r\njob1\r\n");

    let (right_pop, _) = dispatch(&args(&["BRPOP", "q2", "1"]), &store, &mut conn1, &hub).await;
    assert_eq!(&*right_pop, b"*2\r\n$2\r\nq2\r\n$4\r\njob2\r\n");
}

#[tokio::test]
async fn stream_consumer_groups_and_xread_block() {
    let store = make_store();
    let hub = make_hub();
    let mut conn = make_conn();

    assert_eq!(
        &*dispatch(
            &args(&["XGROUP", "CREATE", "events", "workers", "0", "MKSTREAM"]),
            &store,
            &mut conn,
            &hub
        )
        .await
        .0,
        b"+OK\r\n"
    );
    assert!(
        dispatch(
            &args(&["XGROUP", "CREATE", "events", "workers", "0"]),
            &store,
            &mut conn,
            &hub
        )
        .await
        .0
        .starts_with(b"-BUSYGROUP")
    );

    let (id1_resp, _) = dispatch(
        &args(&["XADD", "events", "100-1", "type", "signup"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    assert_eq!(&*id1_resp, b"$5\r\n100-1\r\n");
    dispatch(
        &args(&["XADD", "events", "100-2", "type", "order"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;

    let (read1, _) = dispatch(
        &args(&[
            "XREADGROUP",
            "GROUP",
            "workers",
            "c1",
            "COUNT",
            "1",
            "STREAMS",
            "events",
            ">",
        ]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    let read1_s = String::from_utf8_lossy(&read1);
    assert!(read1_s.contains("100-1") && read1_s.contains("signup") && !read1_s.contains("100-2"));

    let (read2, _) = dispatch(
        &args(&[
            "XREADGROUP",
            "GROUP",
            "workers",
            "c2",
            "STREAMS",
            "events",
            ">",
        ]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    let read2_s = String::from_utf8_lossy(&read2);
    assert!(read2_s.contains("100-2") && read2_s.contains("order"));

    let (pending, _) = dispatch(
        &args(&["XPENDING", "events", "workers"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    let pending_s = String::from_utf8_lossy(&pending);
    assert!(pending_s.contains(":2\r\n"));
    assert!(pending_s.contains("100-1") && pending_s.contains("100-2"));

    let (acked, _) = dispatch(
        &args(&["XACK", "events", "workers", "100-1"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    assert_eq!(&*acked, b":1\r\n");

    let (pending_ext, _) = dispatch(
        &args(&["XPENDING", "events", "workers", "-", "+", "10"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    let pending_ext_s = String::from_utf8_lossy(&pending_ext);
    assert!(pending_ext_s.contains("100-2") && !pending_ext_s.contains("100-1"));

    let store_bg = Arc::clone(&store);
    let hub_bg = hub.clone();
    let blocker = tokio::spawn(async move {
        let mut c = make_conn();
        dispatch(
            &args(&["XREAD", "BLOCK", "2000", "STREAMS", "events", "$"]),
            &store_bg,
            &mut c,
            &hub_bg,
        )
        .await
        .0
    });
    tokio::time::sleep(std::time::Duration::from_millis(30)).await;
    dispatch(
        &args(&["XADD", "events", "100-3", "type", "live"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    let live_resp = blocker.await.unwrap();
    let live_s = String::from_utf8_lossy(&live_resp);
    assert!(live_s.contains("100-3") && live_s.contains("live"));

    let (destroyed, _) = dispatch(
        &args(&["XGROUP", "DESTROY", "events", "workers"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    assert_eq!(&*destroyed, b":1\r\n");
}

#[tokio::test]
async fn lua_eval_evalsha_script_and_namespace_isolation() {
    let store = make_store();
    let hub = make_hub();
    let mut conn = make_conn();

    let lock_script = r#"
        if redis.call("GET", KEYS[1]) == ARGV[1] then
            return redis.call("DEL", KEYS[1])
        else
            return 0
        end
    "#;

    let (sha_resp, _) = dispatch(
        &args(&["SCRIPT", "LOAD", lock_script]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    let sha_str = std::str::from_utf8(&sha_resp).unwrap();
    let sha = sha_str.lines().nth(1).unwrap().to_string();
    assert_eq!(sha.len(), 40);

    let (exists_resp, _) = dispatch(
        &args(&[
            "SCRIPT",
            "EXISTS",
            &sha,
            "0000000000000000000000000000000000000000",
        ]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    assert_eq!(&*exists_resp, b"*2\r\n:1\r\n:0\r\n");

    dispatch(&args(&["SET", "mylock", "tok1"]), &store, &mut conn, &hub).await;
    let (wrong_tok, _) = dispatch(
        &args(&["EVALSHA", &sha, "1", "mylock", "tok2"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    assert_eq!(&*wrong_tok, b":0\r\n");

    let (right_tok, _) = dispatch(
        &args(&["EVALSHA", &sha, "1", "mylock", "tok1"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    assert_eq!(&*right_tok, b":1\r\n");
    assert_eq!(
        &*dispatch(&args(&["GET", "mylock"]), &store, &mut conn, &hub)
            .await
            .0,
        b"$-1\r\n"
    );

    let (pcall_resp, _) = dispatch(
        &args(&[
            "EVAL",
            "redis.call('HSET', KEYS[1], 'f', '1'); local r = redis.pcall('GET', KEYS[1]); return r.err",
            "1",
            "h1",
        ]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    assert!(String::from_utf8_lossy(&pcall_resp).contains("WRONGTYPE"));

    let mut ns_tokens = HashMap::new();
    ns_tokens.insert("tenant1".to_string(), "sec1".to_string());
    let auth_cfg = Arc::new(crate::auth::AuthConfig::new(None, ns_tokens));
    let mut pinned = ConnState::with_config(2, false, auth_cfg);
    dispatch(&args(&["AUTH", "sec1"]), &store, &mut pinned, &hub).await;

    dispatch(
        &args(&[
            "EVAL",
            "redis.call('SET', KEYS[1], ARGV[1]); return redis.call('GET', KEYS[1])",
            "1",
            "item",
            "val1",
        ]),
        &store,
        &mut pinned,
        &hub,
    )
    .await;
    assert_eq!(
        &*dispatch(&args(&["GET", "tenant1/item"]), &store, &mut conn, &hub)
            .await
            .0,
        b"$4\r\nval1\r\n"
    );
    assert_eq!(
        &*dispatch(&args(&["GET", "item"]), &store, &mut conn, &hub)
            .await
            .0,
        b"$-1\r\n"
    );

    assert_eq!(
        &*dispatch(&args(&["SCRIPT", "FLUSH"]), &store, &mut conn, &hub)
            .await
            .0,
        b"+OK\r\n"
    );
    let (missing, _) = dispatch(
        &args(&["EVALSHA", &sha, "1", "mylock", "tok1"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    assert!(missing.starts_with(b"-NOSCRIPT"));
}

#[tokio::test]
async fn save_bgsave_and_lastsave_write_reloadable_checkpoint() {
    let store = make_store();
    let hub = make_hub();
    let mut conn = make_conn();

    let dir = std::env::temp_dir().join(format!(
        "kvns_backup_test_{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::create_dir_all(&dir);
    let save_path = dir.join("snap.bin");
    let bgsave_path = dir.join("bgsnap.bin");

    dispatch(&args(&["SET", "ns1/k1", "v1"]), &store, &mut conn, &hub).await;
    dispatch(
        &args(&["HSET", "ns1/h1", "f1", "val"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;

    let (save_resp, _) = dispatch(
        &args(&["SAVE", save_path.to_str().unwrap()]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    assert_eq!(&*save_resp, b"+OK\r\n");

    let (lastsave_resp, _) = dispatch(&args(&["LASTSAVE"]), &store, &mut conn, &hub).await;
    let ts: i64 = std::str::from_utf8(&lastsave_resp)
        .unwrap()
        .trim_start_matches(':')
        .trim_end_matches("\r\n")
        .parse()
        .unwrap();
    assert!(ts > 0);

    let loaded = crate::persist::load(&save_path, 1024 * 1024).unwrap();
    assert_eq!(
        loaded.entries["ns1"]["k1"].value.as_string(),
        Some(&b"v1"[..])
    );

    let (bg_resp, _) = dispatch(
        &args(&["BGSAVE", bgsave_path.to_str().unwrap()]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    assert_eq!(&*bg_resp, b"+Background saving started\r\n");

    for _ in 0..40 {
        if bgsave_path.exists() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    assert!(bgsave_path.exists());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn primary_replica_replication_full_sync_delta_and_promotion() {
    use tokio::net::TcpListener;
    use tokio::sync::Semaphore;

    let primary_store = make_store();
    let primary_hub = make_hub();
    let mut primary_conn = make_conn();

    dispatch(
        &args(&["SET", "app/seed", "initial"]),
        &primary_store,
        &mut primary_conn,
        &primary_hub,
    )
    .await;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let primary_addr = listener.local_addr().unwrap();
    let primary_store_srv = Arc::clone(&primary_store);
    let primary_hub_srv = primary_hub.clone();
    let limiter = Arc::new(Semaphore::new(32));
    let server_task = tokio::spawn(async move {
        let limits = crate::server::ServerLimits {
            resp: crate::resp::RespLimits::default(),
            idle_timeout: None,
            write_timeout: None,
            enable_debug: false,
            auth: Arc::new(crate::auth::AuthConfig::default()),
        };
        while let Ok((stream, _)) = listener.accept().await {
            let permit = Arc::clone(&limiter).acquire_owned().await.unwrap();
            tokio::spawn(crate::server::handle_connection(
                stream,
                Arc::clone(&primary_store_srv),
                limits.clone(),
                permit,
                primary_hub_srv.clone(),
            ));
        }
    });

    let replica_store = make_store();
    let replica_hub = make_hub();
    let mut replica_conn = make_conn();

    let port_str = primary_addr.port().to_string();
    let (rep_resp, _) = dispatch(
        &args(&["REPLICAOF", "127.0.0.1", &port_str]),
        &replica_store,
        &mut replica_conn,
        &replica_hub,
    )
    .await;
    assert_eq!(&*rep_resp, b"+OK\r\n");

    let mut synced_seed = false;
    for _ in 0..40 {
        let (v, _) = dispatch(
            &args(&["GET", "app/seed"]),
            &replica_store,
            &mut replica_conn,
            &replica_hub,
        )
        .await;
        if &*v == b"$7\r\ninitial\r\n" {
            synced_seed = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    assert!(synced_seed, "replica did not receive initial snapshot");

    dispatch(
        &args(&["SET", "app/live", "delta1"]),
        &primary_store,
        &mut primary_conn,
        &primary_hub,
    )
    .await;
    dispatch(
        &args(&["DEL", "app/seed"]),
        &primary_store,
        &mut primary_conn,
        &primary_hub,
    )
    .await;

    let mut synced_delta = false;
    for _ in 0..40 {
        let (v1, _) = dispatch(
            &args(&["GET", "app/live"]),
            &replica_store,
            &mut replica_conn,
            &replica_hub,
        )
        .await;
        let (v2, _) = dispatch(
            &args(&["GET", "app/seed"]),
            &replica_store,
            &mut replica_conn,
            &replica_hub,
        )
        .await;
        if &*v1 == b"$6\r\ndelta1\r\n" && &*v2 == b"$-1\r\n" {
            synced_delta = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    assert!(synced_delta, "replica did not receive streaming delta");

    let (role_rep, _) = dispatch(
        &args(&["ROLE"]),
        &replica_store,
        &mut replica_conn,
        &replica_hub,
    )
    .await;
    let role_rep_s = String::from_utf8_lossy(&role_rep);
    assert!(role_rep_s.contains("slave") && role_rep_s.contains("connected"));

    let (promote_resp, _) = dispatch(
        &args(&["REPLICAOF", "NO", "ONE"]),
        &replica_store,
        &mut replica_conn,
        &replica_hub,
    )
    .await;
    assert_eq!(&*promote_resp, b"+OK\r\n");

    let (role_master, _) = dispatch(
        &args(&["ROLE"]),
        &replica_store,
        &mut replica_conn,
        &replica_hub,
    )
    .await;
    assert!(String::from_utf8_lossy(&role_master).contains("master"));

    server_task.abort();
}

#[tokio::test]
async fn wait_command_tracks_connected_replica_acks() {
    use tokio::net::TcpListener;
    use tokio::sync::Semaphore;

    let primary_store = make_store();
    let primary_hub = make_hub();
    let mut primary_conn = make_conn();

    let (wait_zero, _) = dispatch(
        &args(&["WAIT", "1", "20"]),
        &primary_store,
        &mut primary_conn,
        &primary_hub,
    )
    .await;
    assert_eq!(&*wait_zero, b":0\r\n");

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let primary_addr = listener.local_addr().unwrap();
    let primary_store_srv = Arc::clone(&primary_store);
    let primary_hub_srv = primary_hub.clone();
    let limiter = Arc::new(Semaphore::new(16));
    let server_task = tokio::spawn(async move {
        let limits = crate::server::ServerLimits {
            resp: crate::resp::RespLimits::default(),
            idle_timeout: None,
            write_timeout: None,
            enable_debug: false,
            auth: Arc::new(crate::auth::AuthConfig::default()),
        };
        while let Ok((stream, _)) = listener.accept().await {
            let permit = Arc::clone(&limiter).acquire_owned().await.unwrap();
            tokio::spawn(crate::server::handle_connection(
                stream,
                Arc::clone(&primary_store_srv),
                limits.clone(),
                permit,
                primary_hub_srv.clone(),
            ));
        }
    });

    let replica_store = make_store();
    let replica_hub = make_hub();
    let mut replica_conn = make_conn();
    let port_str = primary_addr.port().to_string();
    dispatch(
        &args(&["REPLICAOF", "127.0.0.1", &port_str]),
        &replica_store,
        &mut replica_conn,
        &replica_hub,
    )
    .await;

    dispatch(
        &args(&["SET", "app/waitkey", "v1"]),
        &primary_store,
        &mut primary_conn,
        &primary_hub,
    )
    .await;

    let (wait_one, _) = dispatch(
        &args(&["WAIT", "1", "2000"]),
        &primary_store,
        &mut primary_conn,
        &primary_hub,
    )
    .await;
    assert_eq!(&*wait_one, b":1\r\n");

    replica_store.replication().promote_to_master();
    server_task.abort();
}

#[tokio::test]
async fn cluster_routing_redirects_crossslot_readonly_and_discovery() {
    let store = make_store();
    let hub = make_hub();
    let mut conn = make_conn();

    let topo_file = std::env::temp_dir().join(format!(
        "kvns_cluster_topo_{}.conf",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    store.cluster().configure(
        true,
        Some("node1".to_string()),
        "127.0.0.1".to_string(),
        6480,
        Some(topo_file.clone()),
    );
    assert!(!store.cluster().is_ready());

    let (down, _) = dispatch(&args(&["SET", "bar", "1"]), &store, &mut conn, &hub).await;
    assert!(down.starts_with(b"-CLUSTERDOWN"));

    let nodes = "\
node1 127.0.0.1 6480 master - 0-8191
node2 127.0.0.1 6481 master - 8192-16383
node3 127.0.0.1 6482 slave node1
";
    let (set_ok, _) = dispatch(
        &args(&["CLUSTERX", "SETNODES", nodes, "1"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    assert_eq!(&*set_ok, b"+OK\r\n");
    assert!(store.cluster().is_ready());

    let (stale, _) = dispatch(
        &args(&["CLUSTERX", "SETNODES", nodes, "1"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    assert!(stale.starts_with(b"-ERR"));

    let (ver, _) = dispatch(&args(&["CLUSTERX", "VERSION"]), &store, &mut conn, &hub).await;
    assert_eq!(&*ver, b":1\r\n");

    let (ks, _) = dispatch(
        &args(&["CLUSTER", "KEYSLOT", "foo"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    assert_eq!(&*ks, b":12182\r\n");

    let (ok, _) = dispatch(&args(&["SET", "bar", "hello"]), &store, &mut conn, &hub).await;
    assert_eq!(&*ok, b"+OK\r\n");

    let (moved, _) = dispatch(&args(&["SET", "foo", "1"]), &store, &mut conn, &hub).await;
    assert_eq!(&*moved, b"-MOVED 12182 127.0.0.1:6481\r\n");

    let (cross, _) = dispatch(&args(&["MGET", "bar", "foo"]), &store, &mut conn, &hub).await;
    assert!(cross.starts_with(b"-CROSSSLOT"));

    let (coloc_ok, _) = dispatch(
        &args(&["MSET", "ns/{bar}/a", "1", "ns/{bar}/b", "2"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    assert_eq!(&*coloc_ok, b"+OK\r\n");

    let (eval_cross, _) = dispatch(
        &args(&["EVAL", "return 1", "2", "bar", "foo"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    assert!(eval_cross.starts_with(b"-CROSSSLOT"));

    dispatch(&args(&["MULTI"]), &store, &mut conn, &hub).await;
    dispatch(&args(&["SET", "bar", "x"]), &store, &mut conn, &hub).await;
    dispatch(&args(&["SET", "foo", "y"]), &store, &mut conn, &hub).await;
    let (tx_cross, _) = dispatch(&args(&["EXEC"]), &store, &mut conn, &hub).await;
    assert!(tx_cross.starts_with(b"-CROSSSLOT"));

    let (info, _) = dispatch(&args(&["CLUSTER", "INFO"]), &store, &mut conn, &hub).await;
    let info_s = String::from_utf8_lossy(&info);
    assert!(info_s.contains("cluster_state:ok"));
    assert!(info_s.contains("cluster_slots_assigned:16384"));
    assert!(info_s.contains("cluster_size:2"));

    let (slots, _) = dispatch(&args(&["CLUSTER", "SLOTS"]), &store, &mut conn, &hub).await;
    let slots_s = String::from_utf8_lossy(&slots);
    assert!(slots_s.contains("node1") && slots_s.contains("node2") && slots_s.contains("node3"));

    let (shards, _) = dispatch(&args(&["CLUSTER", "SHARDS"]), &store, &mut conn, &hub).await;
    let shards_s = String::from_utf8_lossy(&shards);
    assert!(
        shards_s.contains("slots") && shards_s.contains("nodes") && shards_s.contains("online")
    );

    let (cnt, _) = dispatch(
        &args(&["CLUSTER", "COUNTKEYSINSLOT", "5061"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    assert_eq!(&*cnt, b":3\r\n");

    let (keys_in_slot, _) = dispatch(
        &args(&["CLUSTER", "GETKEYSINSLOT", "5061", "10"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    assert!(String::from_utf8_lossy(&keys_in_slot).contains("bar"));

    store.cluster().set_slot_migration(
        5061,
        Some(crate::cluster::SlotMigration::Migrating {
            target_id: "node2".to_string(),
            target_host: "127.0.0.1".to_string(),
            target_port: 6481,
        }),
    );
    let (local_hit, _) = dispatch(&args(&["GET", "bar"]), &store, &mut conn, &hub).await;
    assert_eq!(&*local_hit, b"$5\r\nhello\r\n");
    let (ask_miss, _) = dispatch(&args(&["GET", "{bar}:missing"]), &store, &mut conn, &hub).await;
    assert_eq!(&*ask_miss, b"-ASK 5061 127.0.0.1:6481\r\n");

    store.cluster().set_slot_migration(
        12182,
        Some(crate::cluster::SlotMigration::Importing {
            source_id: "node2".to_string(),
            source_host: "127.0.0.1".to_string(),
            source_port: 6481,
        }),
    );
    let (no_ask, _) = dispatch(&args(&["GET", "foo"]), &store, &mut conn, &hub).await;
    assert_eq!(&*no_ask, b"-MOVED 12182 127.0.0.1:6481\r\n");
    let (ask_ok, _) = dispatch(&args(&["ASKING"]), &store, &mut conn, &hub).await;
    assert_eq!(&*ask_ok, b"+OK\r\n");
    let (with_ask, _) = dispatch(&args(&["GET", "foo"]), &store, &mut conn, &hub).await;
    assert_eq!(&*with_ask, b"$-1\r\n");
    let (after_ask, _) = dispatch(&args(&["GET", "foo"]), &store, &mut conn, &hub).await;
    assert_eq!(&*after_ask, b"-MOVED 12182 127.0.0.1:6481\r\n");

    let (ro_set, _) = dispatch(
        &args(&["CLUSTERX", "SETNODEID", "node3"]),
        &store,
        &mut conn,
        &hub,
    )
    .await;
    assert_eq!(&*ro_set, b"+OK\r\n");
    store.cluster().set_slot_migration(5061, None);
    let (rep_no_ro, _) = dispatch(&args(&["GET", "bar"]), &store, &mut conn, &hub).await;
    assert_eq!(&*rep_no_ro, b"-MOVED 5061 127.0.0.1:6480\r\n");
    let (ro_ok, _) = dispatch(&args(&["READONLY"]), &store, &mut conn, &hub).await;
    assert_eq!(&*ro_ok, b"+OK\r\n");
    let (rep_read, _) = dispatch(&args(&["GET", "bar"]), &store, &mut conn, &hub).await;
    assert_eq!(&*rep_read, b"$5\r\nhello\r\n");
    let (rep_write, _) = dispatch(&args(&["SET", "bar", "nope"]), &store, &mut conn, &hub).await;
    assert_eq!(&*rep_write, b"-MOVED 5061 127.0.0.1:6480\r\n");

    let store2 = make_store();
    store2.cluster().configure(
        true,
        Some("node1".to_string()),
        "127.0.0.1".to_string(),
        6480,
        Some(topo_file.clone()),
    );
    assert!(store2.cluster().load_persisted_topology().unwrap());
    assert_eq!(store2.cluster().epoch(), 1);
    assert!(store2.cluster().is_ready());

    let _ = std::fs::remove_file(&topo_file);
}

#[tokio::test]
async fn cluster_online_slot_migration_transfers_keys_ttl_and_flips_ownership() {
    use tokio::net::TcpListener;
    use tokio::sync::Semaphore;

    let src_store = make_store();
    let src_hub = make_hub();
    let mut src_conn = make_conn();

    let dst_store = make_store();
    let dst_hub = make_hub();
    let mut dst_conn = make_conn();

    let dst_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dst_addr = dst_listener.local_addr().unwrap();
    let dst_store_srv = Arc::clone(&dst_store);
    let dst_hub_srv = dst_hub.clone();
    let limiter = Arc::new(Semaphore::new(32));
    let dst_task = tokio::spawn(async move {
        let limits = crate::server::ServerLimits {
            resp: crate::resp::RespLimits::default(),
            idle_timeout: None,
            write_timeout: None,
            enable_debug: false,
            auth: Arc::new(crate::auth::AuthConfig::default()),
        };
        while let Ok((stream, _)) = dst_listener.accept().await {
            let permit = Arc::clone(&limiter).acquire_owned().await.unwrap();
            tokio::spawn(crate::server::handle_connection(
                stream,
                Arc::clone(&dst_store_srv),
                limits.clone(),
                permit,
                dst_hub_srv.clone(),
            ));
        }
    });

    src_store.cluster().configure(
        true,
        Some("node1".to_string()),
        "127.0.0.1".to_string(),
        6480,
        None,
    );
    dst_store.cluster().configure(
        true,
        Some("node2".to_string()),
        "127.0.0.1".to_string(),
        dst_addr.port(),
        None,
    );

    let nodes = format!(
        "node1 127.0.0.1 6480 master - 0-8191\nnode2 127.0.0.1 {} master - 8192-16383\n",
        dst_addr.port()
    );
    dispatch(
        &args(&["CLUSTERX", "SETNODES", &nodes, "1"]),
        &src_store,
        &mut src_conn,
        &src_hub,
    )
    .await;
    dispatch(
        &args(&["CLUSTERX", "SETNODES", &nodes, "1"]),
        &dst_store,
        &mut dst_conn,
        &dst_hub,
    )
    .await;

    dispatch(
        &args(&["SET", "ns/{bar}:1", "v1", "EX", "60"]),
        &src_store,
        &mut src_conn,
        &src_hub,
    )
    .await;
    dispatch(
        &args(&["HSET", "ns/{bar}:h", "f", "val"]),
        &src_store,
        &mut src_conn,
        &src_hub,
    )
    .await;
    assert_eq!(src_store.count_keys_in_slot(5061), 2);

    let (mig_ok, _) = dispatch(
        &args(&["CLUSTERX", "MIGRATE", "5061", "node2"]),
        &src_store,
        &mut src_conn,
        &src_hub,
    )
    .await;
    assert_eq!(&*mig_ok, b"+OK\r\n");

    assert_eq!(src_store.count_keys_in_slot(5061), 0);
    assert_eq!(dst_store.count_keys_in_slot(5061), 2);

    let (src_moved, _) = dispatch(
        &args(&["GET", "ns/{bar}:1"]),
        &src_store,
        &mut src_conn,
        &src_hub,
    )
    .await;
    assert_eq!(
        String::from_utf8_lossy(&src_moved),
        format!("-MOVED 5061 127.0.0.1:{}\r\n", dst_addr.port())
    );

    let (dst_v1, _) = dispatch(
        &args(&["GET", "ns/{bar}:1"]),
        &dst_store,
        &mut dst_conn,
        &dst_hub,
    )
    .await;
    assert_eq!(&*dst_v1, b"$2\r\nv1\r\n");

    let (dst_ttl, _) = dispatch(
        &args(&["TTL", "ns/{bar}:1"]),
        &dst_store,
        &mut dst_conn,
        &dst_hub,
    )
    .await;
    let ttl_val: i64 = std::str::from_utf8(&dst_ttl)
        .unwrap()
        .trim_start_matches(':')
        .trim_end_matches("\r\n")
        .parse()
        .unwrap();
    assert!(ttl_val > 0 && ttl_val <= 60);

    let (dst_h, _) = dispatch(
        &args(&["HGET", "ns/{bar}:h", "f"]),
        &dst_store,
        &mut dst_conn,
        &dst_hub,
    )
    .await;
    assert_eq!(&*dst_h, b"$3\r\nval\r\n");

    dst_task.abort();
}
