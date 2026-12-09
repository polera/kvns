use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use super::{ConnState, MAX_CLIENT_NAME_LEN, MAX_DEBUG_SLEEP_SECS};
use crate::auth::AuthOutcome;
use crate::persist::{encode_snapshot, save_entries};
use crate::replication::{ReplicationOp, RoleInfo};
use crate::resp::{
    append_array_header, append_bulk, resp_array, resp_bulk, resp_err, resp_err_noauth,
    resp_err_noperm, resp_err_not_integer, resp_err_unknown_subcommand, resp_err_wrongpass,
    resp_int, resp_map, resp_null, resp_ok, resp_usize, resp_verbatim, wrong_args,
};
use crate::store::Store;

pub(super) fn cmd_hello(
    args: &[Vec<u8>],
    conn: &mut ConnState,
    mode: &[u8],
    role: &[u8],
) -> std::borrow::Cow<'static, [u8]> {
    let version: u8 = if args.len() >= 2 {
        match std::str::from_utf8(&args[1])
            .ok()
            .and_then(|s| s.parse().ok())
        {
            Some(v @ 2..=3) => v,
            _ => return resp_err("NOPROTO unsupported protocol version"),
        }
    } else {
        conn.resp_version
    };

    let mut i = 2;
    while i < args.len() {
        if args[i].eq_ignore_ascii_case(b"AUTH") {
            if i + 2 >= args.len() {
                return resp_err("syntax error");
            }
            let password = &args[i + 2];
            if let Some(auth) = conn.auth.as_ref()
                && auth.is_enabled()
            {
                match auth.authenticate(password) {
                    AuthOutcome::Admin => {
                        conn.authenticated = true;
                        conn.pinned_namespace = None;
                        metrics::counter!("kvns_auth_attempts_total", "result" => "admin")
                            .increment(1);
                    }
                    AuthOutcome::Namespace(ns) => {
                        conn.authenticated = true;
                        conn.pinned_namespace = Some(ns);
                        metrics::counter!("kvns_auth_attempts_total", "result" => "namespace")
                            .increment(1);
                    }
                    AuthOutcome::Invalid => {
                        metrics::counter!("kvns_auth_attempts_total", "result" => "invalid")
                            .increment(1);
                        tracing::warn!(client_id = conn.client_id, "HELLO authentication failed");
                        return resp_err_wrongpass();
                    }
                }
            }
            i += 3;
        } else if args[i].eq_ignore_ascii_case(b"SETNAME") {
            if i + 1 >= args.len() {
                return resp_err("syntax error");
            }
            conn.client_name = Some(args[i + 1].clone());
            i += 2;
        } else {
            return resp_err("syntax error");
        }
    }

    if !conn.authenticated {
        metrics::counter!("kvns_auth_rejections_total", "reason" => "noauth").increment(1);
        return resp_err_noauth();
    }

    conn.resp_version = version;

    let id_str = conn.client_id.to_string();
    let proto_str = version.to_string();

    if version >= 3 {
        let pairs: Vec<(Vec<u8>, Vec<u8>)> = vec![
            (b"server".to_vec(), b"kvns".to_vec()),
            (b"version".to_vec(), b"7.0.0".to_vec()),
            (b"proto".to_vec(), proto_str.into_bytes()),
            (b"id".to_vec(), id_str.into_bytes()),
            (b"mode".to_vec(), mode.to_vec()),
            (b"role".to_vec(), role.to_vec()),
            (b"modules".to_vec(), b"".to_vec()),
        ];
        resp_map(&pairs)
    } else {
        // RESP2: flat array
        let items = vec![
            b"server".to_vec(),
            b"kvns".to_vec(),
            b"version".to_vec(),
            b"7.0.0".to_vec(),
            b"proto".to_vec(),
            proto_str.into_bytes(),
            b"id".to_vec(),
            id_str.into_bytes(),
            b"mode".to_vec(),
            mode.to_vec(),
            b"role".to_vec(),
            role.to_vec(),
            b"modules".to_vec(),
            b"".to_vec(),
        ];
        resp_array(&items)
    }
}

pub(super) fn cmd_reset(conn: &mut ConnState) -> std::borrow::Cow<'static, [u8]> {
    conn.resp_version = 2;
    conn.client_name = None;
    conn.pinned_namespace = None;
    conn.asking = false;
    conn.readonly = false;
    conn.authenticated = !conn.auth.as_ref().is_some_and(|a| a.is_enabled());
    std::borrow::Cow::Borrowed(b"+RESET\r\n")
}

pub(super) async fn cmd_select(
    args: &[Vec<u8>],
    _store: &Store,
) -> std::borrow::Cow<'static, [u8]> {
    if args.len() != 2 {
        return wrong_args(&args[0]);
    }
    let db_idx: i64 = match std::str::from_utf8(&args[1])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(n) => n,
        None => return resp_err_not_integer(),
    };
    if db_idx == 0 {
        resp_ok()
    } else {
        resp_err("DB index is out of range")
    }
}

pub(super) async fn cmd_dbsize(
    args: &[Vec<u8>],
    store: &Store,
    pinned_ns: Option<&str>,
) -> std::borrow::Cow<'static, [u8]> {
    if args.len() != 1 {
        return wrong_args(&args[0]);
    }
    match pinned_ns {
        None => resp_usize(store.total_keys()),
        Some(target) => {
            let guards = store.read_all();
            let mut count = 0usize;
            for db in &guards {
                if let Some(m) = db.entries.get(target) {
                    count += m.values().filter(|e| !e.is_expired()).count();
                }
                if let Some(m) = db.cold_entries.get(target) {
                    count += m.values().filter(|e| !e.is_expired()).count();
                }
            }
            resp_usize(count)
        }
    }
}

pub(super) async fn cmd_flushdb(
    args: &[Vec<u8>],
    store: &Store,
) -> std::borrow::Cow<'static, [u8]> {
    let _ = args;
    store.flush_all();
    resp_ok()
}

pub(super) async fn cmd_flushall(
    args: &[Vec<u8>],
    store: &Store,
) -> std::borrow::Cow<'static, [u8]> {
    let _ = args;
    store.flush_all();
    resp_ok()
}

pub(super) async fn cmd_info(
    _args: &[Vec<u8>],
    store: &Store,
    conn: &ConnState,
) -> std::borrow::Cow<'static, [u8]> {
    let used = store.used_bytes();
    let total_keys = store.total_keys();
    let namespaces = {
        let guards = store.read_all();
        let mut ns: HashSet<&str> = HashSet::new();
        for db in &guards {
            for k in db.entries.keys() {
                ns.insert(k.as_str());
            }
        }
        ns.len()
    };

    let repl = store.replication();
    let repl_section = match repl.role() {
        RoleInfo::Master { offset } => format!(
            "# Replication\r\nrole:master\r\nconnected_slaves:{}\r\nmaster_replid:{}\r\nmaster_repl_offset:{}\r\nrepl_backlog_bytes:{}\r\nrepl_backlog_ops:{}\r\n",
            repl.connected_replicas_count(),
            repl.repl_id(),
            offset,
            repl.backlog_bytes(),
            repl.backlog_ops(),
        ),
        RoleInfo::Replica {
            host,
            port,
            connected,
            offset,
        } => format!(
            "# Replication\r\nrole:slave\r\nmaster_host:{}\r\nmaster_port:{}\r\nmaster_link_status:{}\r\nslave_repl_offset:{}\r\n",
            host,
            port,
            if connected { "up" } else { "down" },
            offset,
        ),
    };

    let info = format!(
        "# Server\r\nkvns_version:{}\r\nredis_version:7.0.0\r\nproto:{}\r\n\
         # Memory\r\nused_memory:{}\r\n\
         # Keyspace\r\ntotal_keys:{}\r\nnamespaces:{}\r\n\
         {}",
        env!("CARGO_PKG_VERSION"),
        conn.resp_version,
        used,
        total_keys,
        namespaces,
        repl_section,
    );

    if conn.resp_version >= 3 {
        resp_verbatim(b"txt", info.as_bytes())
    } else {
        resp_bulk(info.as_bytes())
    }
}

pub(super) async fn cmd_config(
    args: &[Vec<u8>],
    _store: &Store,
) -> std::borrow::Cow<'static, [u8]> {
    if args.len() < 2 {
        return wrong_args(&args[0]);
    }
    let sub = String::from_utf8_lossy(&args[1]).to_ascii_uppercase();
    match sub.as_str() {
        "GET" => resp_array(&[]),
        "SET" => resp_ok(),
        "RESETSTAT" => resp_ok(),
        "REWRITE" => resp_ok(),
        _ => resp_err_unknown_subcommand(),
    }
}

pub(super) async fn cmd_command(
    args: &[Vec<u8>],
    _store: &Store,
) -> std::borrow::Cow<'static, [u8]> {
    if args.len() == 1 {
        return resp_array(&[]);
    }
    let sub = String::from_utf8_lossy(&args[1]).to_ascii_uppercase();
    match sub.as_str() {
        "COUNT" => resp_int(80),
        "INFO" => resp_array(&[]),
        "DOCS" => resp_array(&[]),
        "GETKEYS" => resp_array(&[]),
        _ => resp_array(&[]),
    }
}

pub(super) async fn cmd_client(
    args: &[Vec<u8>],
    _store: &Store,
    conn: &mut ConnState,
) -> std::borrow::Cow<'static, [u8]> {
    if args.len() < 2 {
        return wrong_args(&args[0]);
    }
    let sub = String::from_utf8_lossy(&args[1]).to_ascii_uppercase();
    match sub.as_str() {
        "SETNAME" => {
            if args.len() != 3 {
                return wrong_args(&args[0]);
            }
            let name = &args[2];
            if name.len() > MAX_CLIENT_NAME_LEN
                || name
                    .iter()
                    .any(|b| b.is_ascii_whitespace() || b.is_ascii_control())
            {
                return resp_err(
                    "Client names cannot contain spaces, newlines or special characters.",
                );
            }
            conn.client_name = if name.is_empty() {
                None
            } else {
                Some(name.clone())
            };
            resp_ok()
        }
        "GETNAME" => match &conn.client_name {
            None => resp_null(),
            Some(name) => resp_bulk(name),
        },
        "ID" => resp_int(i64::try_from(conn.client_id).unwrap_or(i64::MAX)),
        "INFO" => {
            let name = conn
                .client_name
                .as_deref()
                .map(|b| String::from_utf8_lossy(b).to_string())
                .unwrap_or_default();
            let info = format!("id={} name={}\r\n", conn.client_id, name);
            resp_bulk(info.as_bytes())
        }
        "LIST" => {
            let name = conn
                .client_name
                .as_deref()
                .map(|b| String::from_utf8_lossy(b).to_string())
                .unwrap_or_default();
            let info = format!("id={} name={}\r\n", conn.client_id, name);
            resp_bulk(info.as_bytes())
        }
        "NO-EVICT" => resp_ok(),
        "NO-TOUCH" => resp_ok(),
        "CACHING" => resp_ok(),
        "REPLY" => resp_ok(),
        "UNPAUSE" => resp_ok(),
        "PAUSE" => resp_ok(),
        _ => resp_err_unknown_subcommand(),
    }
}

pub(super) async fn cmd_latency(
    args: &[Vec<u8>],
    _store: &Store,
) -> std::borrow::Cow<'static, [u8]> {
    if args.len() < 2 {
        return wrong_args(&args[0]);
    }
    let sub = String::from_utf8_lossy(&args[1]).to_ascii_uppercase();
    match sub.as_str() {
        "RESET" => resp_int(0),
        "LATEST" => resp_array(&[]),
        "HISTORY" => resp_array(&[]),
        _ => resp_array(&[]),
    }
}

pub(super) async fn cmd_slowlog(
    args: &[Vec<u8>],
    _store: &Store,
) -> std::borrow::Cow<'static, [u8]> {
    if args.len() < 2 {
        return wrong_args(&args[0]);
    }
    let sub = String::from_utf8_lossy(&args[1]).to_ascii_uppercase();
    match sub.as_str() {
        "GET" => resp_array(&[]),
        "LEN" => resp_int(0),
        "RESET" => resp_ok(),
        _ => resp_array(&[]),
    }
}

pub(super) async fn cmd_debug(
    args: &[Vec<u8>],
    _store: &Store,
    conn: &ConnState,
) -> std::borrow::Cow<'static, [u8]> {
    if !conn.enable_debug {
        return resp_err("DEBUG command is disabled");
    }
    if args.len() < 2 {
        return wrong_args(&args[0]);
    }
    let sub = String::from_utf8_lossy(&args[1]).to_ascii_uppercase();
    match sub.as_str() {
        "SLEEP" => {
            if args.len() >= 3 {
                let secs: f64 = match std::str::from_utf8(&args[2])
                    .ok()
                    .and_then(|s| s.parse::<f64>().ok())
                {
                    Some(v) if v.is_finite() && (0.0..=MAX_DEBUG_SLEEP_SECS).contains(&v) => v,
                    _ => return resp_err("invalid sleep duration"),
                };
                let Ok(dur) = Duration::try_from_secs_f64(secs) else {
                    return resp_err("invalid sleep duration");
                };
                tokio::time::sleep(dur).await;
            }
            resp_ok()
        }
        "JMAP" | "RELOAD" | "LOADAOF" | "FLUSHALL" => resp_ok(),
        _ => resp_ok(),
    }
}

pub(super) async fn cmd_wait(args: &[Vec<u8>], store: &Store) -> std::borrow::Cow<'static, [u8]> {
    if args.len() != 3 {
        return wrong_args(&args[0]);
    }
    let Ok(numreplicas) = std::str::from_utf8(&args[1]).unwrap_or("").parse::<usize>() else {
        return resp_err_not_integer();
    };
    let Ok(timeout_ms) = std::str::from_utf8(&args[2]).unwrap_or("").parse::<u64>() else {
        return resp_err_not_integer();
    };
    let acked = store
        .replication()
        .wait_for_replicas(numreplicas, Duration::from_millis(timeout_ms))
        .await;
    resp_int(acked as i64)
}

pub(super) async fn cmd_role(args: &[Vec<u8>], store: &Store) -> std::borrow::Cow<'static, [u8]> {
    if args.len() != 1 {
        return wrong_args(&args[0]);
    }
    let mut out = Vec::new();
    match store.replication().role() {
        RoleInfo::Master { offset } => {
            append_array_header(&mut out, 3);
            append_bulk(&mut out, b"master");
            out.extend_from_slice(format!(":{offset}\r\n").as_bytes());
            append_array_header(&mut out, 0);
        }
        RoleInfo::Replica {
            host,
            port,
            connected,
            offset,
        } => {
            append_array_header(&mut out, 5);
            append_bulk(&mut out, b"slave");
            append_bulk(&mut out, host.as_bytes());
            out.extend_from_slice(format!(":{port}\r\n").as_bytes());
            append_bulk(&mut out, if connected { b"connected" } else { b"connect" });
            out.extend_from_slice(format!(":{offset}\r\n").as_bytes());
        }
    }
    std::borrow::Cow::Owned(out)
}

pub(super) async fn cmd_replicaof(
    args: &[Vec<u8>],
    store: &Store,
    conn: &ConnState,
) -> std::borrow::Cow<'static, [u8]> {
    if conn.pinned_namespace.is_some() {
        return resp_err_noperm();
    }
    if args.len() != 3 {
        return wrong_args(&args[0]);
    }
    if store.cluster().is_enabled() {
        return resp_err(
            "REPLICAOF is not supported in legacy cluster mode; configure KVNS_RAFT_CONFIG for replicated clusters",
        );
    }
    if args[1].eq_ignore_ascii_case(b"NO") && args[2].eq_ignore_ascii_case(b"ONE") {
        store.replication().promote_to_master();
        return resp_ok();
    }
    let host = String::from_utf8_lossy(&args[1]).into_owned();
    let port: u16 = match std::str::from_utf8(&args[2])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(p) if p > 0 => p,
        _ => return resp_err("Invalid port number"),
    };
    let auth = std::env::var("KVNS_REPLICA_AUTH")
        .ok()
        .filter(|s| !s.is_empty())
        .or_else(|| {
            std::env::var("KVNS_REQUIREPASS")
                .ok()
                .filter(|s| !s.is_empty())
        });
    store
        .replication()
        .set_replica_of(Arc::clone(store), host, port, auth);
    resp_ok()
}

fn encode_full_reply(
    offset: u64,
    snap_bytes: &[u8],
    repl_id: &str,
) -> std::borrow::Cow<'static, [u8]> {
    let mut out = Vec::new();
    append_array_header(&mut out, 4);
    append_bulk(&mut out, b"FULL");
    append_bulk(&mut out, offset.to_string().as_bytes());
    append_bulk(&mut out, snap_bytes);
    append_bulk(&mut out, repl_id.as_bytes());
    std::borrow::Cow::Owned(out)
}

fn encode_delta_reply(
    offset: u64,
    ops: &[ReplicationOp],
    repl_id: &str,
) -> std::borrow::Cow<'static, [u8]> {
    if !ops.is_empty() {
        metrics::counter!("kvns_replication_partial_syncs_total").increment(1);
    }
    let mut out = Vec::new();
    append_array_header(&mut out, 4);
    append_bulk(&mut out, b"DELTA");
    append_bulk(&mut out, offset.to_string().as_bytes());
    append_array_header(&mut out, ops.len());
    for op in ops {
        match op {
            ReplicationOp::Put { ns, key, encoded } => {
                append_array_header(&mut out, 4);
                append_bulk(&mut out, b"PUT");
                append_bulk(&mut out, ns.as_bytes());
                append_bulk(&mut out, key.as_bytes());
                append_bulk(&mut out, encoded);
            }
            ReplicationOp::Delete { ns, key } => {
                append_array_header(&mut out, 3);
                append_bulk(&mut out, b"DEL");
                append_bulk(&mut out, ns.as_bytes());
                append_bulk(&mut out, key.as_bytes());
            }
            ReplicationOp::FlushAll => {
                append_array_header(&mut out, 1);
                append_bulk(&mut out, b"FLUSHALL");
            }
            ReplicationOp::FlushNs { ns } => {
                append_array_header(&mut out, 2);
                append_bulk(&mut out, b"FLUSHNS");
                append_bulk(&mut out, ns.as_bytes());
            }
        }
    }
    append_bulk(&mut out, repl_id.as_bytes());
    std::borrow::Cow::Owned(out)
}

pub(super) async fn cmd_kvns_sync(
    args: &[Vec<u8>],
    store: &Store,
    conn: &ConnState,
) -> std::borrow::Cow<'static, [u8]> {
    if conn.pinned_namespace.is_some() {
        return resp_err_noperm();
    }
    if args.len() < 2 || args.len() > 4 {
        return wrong_args(&args[0]);
    }
    let since_offset: u64 = match std::str::from_utf8(&args[1])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(n) => n,
        None => return resp_err_not_integer(),
    };

    let repl = store.replication();
    repl.enable_backlog();
    if let Some(raw_id) = args.get(2) {
        let replica_id = String::from_utf8_lossy(raw_id);
        if !replica_id.is_empty() {
            repl.record_replica_ack(&replica_id, since_offset);
        }
    }
    let client_repl_id = args
        .get(3)
        .and_then(|b| std::str::from_utf8(b).ok())
        .filter(|s| !s.is_empty());

    let full_sync = || async {
        metrics::counter!("kvns_replication_full_syncs_total").increment(1);
        let (offset, repl_id, snap_bytes) = {
            let _guard = store.enter_command().await;
            let offset = repl.current_offset();
            let repl_id = repl.repl_id();
            let snap = store.snapshot_entries();
            match encode_snapshot(&snap) {
                Ok(b) => (offset, repl_id, b),
                Err(e) => return resp_err(&format!("snapshot encode failed: {e}")),
            }
        };
        encode_full_reply(offset, &snap_bytes, &repl_id)
    };

    if since_offset == 0 {
        return full_sync().await;
    }

    let notify = repl.notify();
    let notified = notify.notified();
    tokio::pin!(notified);
    notified.as_mut().enable();

    match repl.delta_since(since_offset, client_repl_id) {
        None => full_sync().await,
        Some((offset, repl_id, ops)) if !ops.is_empty() => {
            encode_delta_reply(offset, &ops, &repl_id)
        }
        Some(_) => {
            let _ = tokio::time::timeout(Duration::from_millis(250), notified).await;
            match repl.delta_since(since_offset, client_repl_id) {
                Some((offset, repl_id, ops)) => encode_delta_reply(offset, &ops, &repl_id),
                None => full_sync().await,
            }
        }
    }
}

fn resolve_backup_path(
    args: &[Vec<u8>],
    store: &Store,
) -> Result<PathBuf, std::borrow::Cow<'static, [u8]>> {
    if args.len() == 2 {
        let p = String::from_utf8_lossy(&args[1]).into_owned();
        if p.is_empty() {
            return Err(resp_err("invalid backup path"));
        }
        return Ok(PathBuf::from(p));
    }
    store.replication().backup_path().ok_or_else(|| {
        resp_err(
            "no backup path configured (pass explicit path or set KVNS_DATA_DIR/KVNS_PERSIST_PATH)",
        )
    })
}

pub(super) async fn cmd_save(
    args: &[Vec<u8>],
    store: &Store,
    conn: &ConnState,
) -> std::borrow::Cow<'static, [u8]> {
    if conn.pinned_namespace.is_some() {
        return resp_err_noperm();
    }
    if args.len() > 2 {
        return wrong_args(&args[0]);
    }
    let path = match resolve_backup_path(args, store) {
        Ok(p) => p,
        Err(e) => return e,
    };
    if let Err(e) = store.flush_cold() {
        return resp_err(&format!("WAL flush failed: {e}"));
    }
    let snapshot = store.snapshot_entries();
    let res = tokio::task::spawn_blocking(move || save_entries(&snapshot, &path)).await;
    match res {
        Ok(Ok(())) => {
            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs();
            store.replication().record_save(now);
            resp_ok()
        }
        Ok(Err(e)) => resp_err(&format!("SAVE failed: {e}")),
        Err(e) => resp_err(&format!("SAVE task failed: {e}")),
    }
}

pub(super) async fn cmd_bgsave(
    args: &[Vec<u8>],
    store: &Store,
    conn: &ConnState,
) -> std::borrow::Cow<'static, [u8]> {
    if conn.pinned_namespace.is_some() {
        return resp_err_noperm();
    }
    if args.len() > 2 {
        return wrong_args(&args[0]);
    }
    let path = match resolve_backup_path(args, store) {
        Ok(p) => p,
        Err(e) => return e,
    };
    let store_bg = Arc::clone(store);
    tokio::task::spawn_blocking(move || {
        if let Err(e) = store_bg.flush_cold() {
            tracing::error!(error = %e, "BGSAVE WAL flush failed");
            return;
        }
        let snapshot = store_bg.snapshot_entries();
        match save_entries(&snapshot, &path) {
            Ok(()) => {
                let now = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs();
                store_bg.replication().record_save(now);
                tracing::info!(path = %path.display(), "BGSAVE completed");
            }
            Err(e) => {
                tracing::error!(error = %e, path = %path.display(), "BGSAVE failed");
            }
        }
    });
    std::borrow::Cow::Borrowed(b"+Background saving started\r\n")
}

pub(super) async fn cmd_lastsave(
    args: &[Vec<u8>],
    store: &Store,
) -> std::borrow::Cow<'static, [u8]> {
    if args.len() != 1 {
        return wrong_args(&args[0]);
    }
    resp_int(store.replication().last_save_unix() as i64)
}
