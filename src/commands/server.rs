use std::collections::HashSet;
use std::time::Duration;

use super::{ConnState, MAX_CLIENT_NAME_LEN, MAX_DEBUG_SLEEP_SECS};
use crate::resp::{
    resp_array, resp_bulk, resp_err, resp_err_not_integer, resp_err_unknown_subcommand, resp_int,
    resp_map, resp_null, resp_ok, resp_usize, resp_verbatim, wrong_args,
};
use crate::store::Store;

pub(super) async fn cmd_hello(
    args: &[Vec<u8>],
    _store: &Store,
    conn: &mut ConnState,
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
    conn.resp_version = version;

    let id_str = conn.client_id.to_string();
    let proto_str = version.to_string();

    if version >= 3 {
        let pairs: Vec<(Vec<u8>, Vec<u8>)> = vec![
            (b"server".to_vec(), b"kvns".to_vec()),
            (b"version".to_vec(), b"7.0.0".to_vec()),
            (b"proto".to_vec(), proto_str.into_bytes()),
            (b"id".to_vec(), id_str.into_bytes()),
            (b"mode".to_vec(), b"standalone".to_vec()),
            (b"role".to_vec(), b"master".to_vec()),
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
            b"standalone".to_vec(),
            b"role".to_vec(),
            b"master".to_vec(),
            b"modules".to_vec(),
            b"".to_vec(),
        ];
        resp_array(&items)
    }
}

pub(super) fn cmd_reset(conn: &mut ConnState) -> std::borrow::Cow<'static, [u8]> {
    conn.resp_version = 2;
    conn.client_name = None;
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

pub(super) async fn cmd_dbsize(args: &[Vec<u8>], store: &Store) -> std::borrow::Cow<'static, [u8]> {
    if args.len() != 1 {
        return wrong_args(&args[0]);
    }
    resp_usize(store.total_keys())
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

    let info = format!(
        "# Server\r\nkvns_version:{}\r\nredis_version:7.0.0\r\nproto:{}\r\n\
         # Memory\r\nused_memory:{}\r\n\
         # Keyspace\r\ntotal_keys:{}\r\nnamespaces:{}\r\n",
        env!("CARGO_PKG_VERSION"),
        conn.resp_version,
        used,
        total_keys,
        namespaces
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

pub(super) async fn cmd_wait(_args: &[Vec<u8>], _store: &Store) -> std::borrow::Cow<'static, [u8]> {
    resp_int(0)
}

pub(super) async fn cmd_xadd(_args: &[Vec<u8>], _store: &Store) -> std::borrow::Cow<'static, [u8]> {
    resp_err("stream type not supported")
}

// ═══════════════════════════════════════════════════════════════════════════════
// TRANSACTION COMMANDS (MULTI / EXEC / DISCARD / WATCH / UNWATCH)
// ═══════════════════════════════════════════════════════════════════════════════
