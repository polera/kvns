use std::borrow::Cow;
use std::sync::Arc;

use mlua::{Lua, LuaOptions, MultiValue, StdLib, Value as LuaValue};
use sha1::{Digest, Sha1};

use super::{ConnState, dispatch_inner};
use crate::pubsub::PubSubHub;
use crate::resp::{
    append_array_header, resp_bulk, resp_err, resp_err_not_integer, resp_int, resp_null, resp_ok,
    wrong_args,
};
use crate::store::Store;

const LUA_MEMORY_LIMIT_BYTES: usize = 16 * 1024 * 1024;

pub(crate) fn sha1_hex(script: &[u8]) -> String {
    let digest = Sha1::digest(script);
    let mut out = String::with_capacity(40);
    for byte in digest {
        use std::fmt::Write;
        let _ = write!(&mut out, "{byte:02x}");
    }
    out
}

fn lua_arg_to_bytes(val: LuaValue) -> Result<Vec<u8>, mlua::Error> {
    match val {
        LuaValue::String(s) => Ok(s.as_bytes().to_vec()),
        LuaValue::Integer(n) => Ok(n.to_string().into_bytes()),
        LuaValue::Number(f) => {
            if f.fract() == 0.0 && f >= (i64::MIN as f64) && f <= (i64::MAX as f64) {
                Ok((f as i64).to_string().into_bytes())
            } else {
                Ok(f.to_string().into_bytes())
            }
        }
        LuaValue::Boolean(b) => Ok(if b { b"1".to_vec() } else { b"0".to_vec() }),
        _ => Err(mlua::Error::RuntimeError(
            "Lua redis() command arguments must be strings or integers".to_string(),
        )),
    }
}

fn parse_resp_to_lua(
    lua: &Lua,
    data: &[u8],
    raise_on_error: bool,
) -> Result<(LuaValue, usize), mlua::Error> {
    if data.is_empty() {
        return Err(mlua::Error::RuntimeError("empty RESP reply".to_string()));
    }
    let find_crlf = |slice: &[u8]| -> Option<usize> { slice.windows(2).position(|w| w == b"\r\n") };
    match data[0] {
        b'+' => {
            let end = find_crlf(&data[1..])
                .ok_or_else(|| mlua::Error::RuntimeError("malformed RESP simple string".into()))?;
            let tbl = lua.create_table()?;
            tbl.set("ok", lua.create_string(&data[1..1 + end])?)?;
            Ok((LuaValue::Table(tbl), 1 + end + 2))
        }
        b'-' => {
            let end = find_crlf(&data[1..])
                .ok_or_else(|| mlua::Error::RuntimeError("malformed RESP error".into()))?;
            let msg = String::from_utf8_lossy(&data[1..1 + end]).into_owned();
            if raise_on_error {
                return Err(mlua::Error::RuntimeError(msg));
            }
            let tbl = lua.create_table()?;
            tbl.set("err", msg)?;
            Ok((LuaValue::Table(tbl), 1 + end + 2))
        }
        b':' => {
            let end = find_crlf(&data[1..])
                .ok_or_else(|| mlua::Error::RuntimeError("malformed RESP integer".into()))?;
            let n: i64 = std::str::from_utf8(&data[1..1 + end])
                .ok()
                .and_then(|s| s.parse().ok())
                .ok_or_else(|| mlua::Error::RuntimeError("invalid RESP integer".into()))?;
            Ok((LuaValue::Integer(n), 1 + end + 2))
        }
        b'$' => {
            let end = find_crlf(&data[1..])
                .ok_or_else(|| mlua::Error::RuntimeError("malformed RESP bulk header".into()))?;
            let len: i64 = std::str::from_utf8(&data[1..1 + end])
                .ok()
                .and_then(|s| s.parse().ok())
                .ok_or_else(|| mlua::Error::RuntimeError("invalid RESP bulk length".into()))?;
            let header_len = 1 + end + 2;
            if len < 0 {
                return Ok((LuaValue::Boolean(false), header_len));
            }
            let body_len = len as usize;
            let body_end = header_len + body_len;
            if data.len() < body_end + 2 {
                return Err(mlua::Error::RuntimeError(
                    "truncated RESP bulk string".into(),
                ));
            }
            let s = lua.create_string(&data[header_len..body_end])?;
            Ok((LuaValue::String(s), body_end + 2))
        }
        b'*' => {
            let end = find_crlf(&data[1..])
                .ok_or_else(|| mlua::Error::RuntimeError("malformed RESP array header".into()))?;
            let count: i64 = std::str::from_utf8(&data[1..1 + end])
                .ok()
                .and_then(|s| s.parse().ok())
                .ok_or_else(|| mlua::Error::RuntimeError("invalid RESP array length".into()))?;
            let mut offset = 1 + end + 2;
            if count < 0 {
                return Ok((LuaValue::Boolean(false), offset));
            }
            let tbl = lua.create_table_with_capacity(count as usize, 0)?;
            for idx in 1..=(count as usize) {
                let (item, consumed) = parse_resp_to_lua(lua, &data[offset..], false)?;
                tbl.set(idx, item)?;
                offset += consumed;
            }
            Ok((LuaValue::Table(tbl), offset))
        }
        _ => Err(mlua::Error::RuntimeError("unsupported RESP type".into())),
    }
}

fn lua_value_to_resp(val: LuaValue) -> Cow<'static, [u8]> {
    match val {
        LuaValue::Nil | LuaValue::Boolean(false) => resp_null(),
        LuaValue::Boolean(true) => resp_int(1),
        LuaValue::Integer(n) => resp_int(n),
        LuaValue::Number(f) => resp_int(f.trunc() as i64),
        LuaValue::String(s) => resp_bulk(s.as_bytes().as_ref()),
        LuaValue::Table(tbl) => {
            if let Ok(err) = tbl.get::<mlua::String>("err") {
                let msg = String::from_utf8_lossy(err.as_bytes().as_ref()).into_owned();
                return Cow::Owned(format!("-{msg}\r\n").into_bytes());
            }
            if let Ok(ok) = tbl.get::<mlua::String>("ok") {
                let msg = String::from_utf8_lossy(ok.as_bytes().as_ref()).into_owned();
                return Cow::Owned(format!("+{msg}\r\n").into_bytes());
            }
            let mut items: Vec<Cow<'static, [u8]>> = Vec::new();
            let mut idx = 1i64;
            loop {
                match tbl.raw_get::<LuaValue>(idx) {
                    Ok(LuaValue::Nil) | Err(_) => break,
                    Ok(v) => {
                        items.push(lua_value_to_resp(v));
                        idx += 1;
                    }
                }
            }
            let mut out = Vec::new();
            append_array_header(&mut out, items.len());
            for item in items {
                out.extend_from_slice(&item);
            }
            Cow::Owned(out)
        }
        _ => resp_null(),
    }
}

async fn execute_lua_script(
    script: &[u8],
    keys: &[Vec<u8>],
    argv: &[Vec<u8>],
    store: &Store,
    conn: &ConnState,
    hub: &PubSubHub,
    in_tx: bool,
) -> Cow<'static, [u8]> {
    let _exec_guard = if in_tx {
        None
    } else {
        Some(store.enter_exec().await)
    };

    let stdlib = StdLib::TABLE | StdLib::STRING | StdLib::MATH;
    let lua = match Lua::new_with(stdlib, LuaOptions::default()) {
        Ok(l) => l,
        Err(e) => return resp_err(&format!("failed to initialize Lua VM: {e}")),
    };
    let _ = lua.set_memory_limit(LUA_MEMORY_LIMIT_BYTES);

    let func = {
        let keys_tbl = match lua.create_table_with_capacity(keys.len(), 0) {
            Ok(t) => t,
            Err(e) => return resp_err(&e.to_string()),
        };
        for (idx, k) in keys.iter().enumerate() {
            let Ok(s) = lua.create_string(k) else {
                return resp_err("failed to bind KEYS");
            };
            if keys_tbl.set(idx + 1, s).is_err() {
                return resp_err("failed to bind KEYS");
            }
        }

        let argv_tbl = match lua.create_table_with_capacity(argv.len(), 0) {
            Ok(t) => t,
            Err(e) => return resp_err(&e.to_string()),
        };
        for (idx, a) in argv.iter().enumerate() {
            let Ok(s) = lua.create_string(a) else {
                return resp_err("failed to bind ARGV");
            };
            if argv_tbl.set(idx + 1, s).is_err() {
                return resp_err("failed to bind ARGV");
            }
        }

        if lua.globals().set("KEYS", keys_tbl).is_err()
            || lua.globals().set("ARGV", argv_tbl).is_err()
        {
            return resp_err("failed to bind script globals");
        }

        let make_redis_fn = |raise_on_error: bool| {
            let store_ref = Arc::clone(store);
            let hub_ref = hub.clone();
            let pinned_ns = conn.pinned_namespace.clone();
            let enable_debug = conn.enable_debug;
            let auth_config = conn.auth.clone();
            let client_id = conn.client_id;
            lua.create_async_function(move |lua, args: MultiValue| {
                let store_inner = Arc::clone(&store_ref);
                let hub_inner = hub_ref.clone();
                let pinned_inner = pinned_ns.clone();
                let auth_inner = auth_config.clone();
                async move {
                    if args.is_empty() {
                        return Err(mlua::Error::RuntimeError(
                            "Please specify at least one argument for redis.call()".to_string(),
                        ));
                    }
                    let mut cmd_args = Vec::with_capacity(args.len());
                    for v in args {
                        cmd_args.push(lua_arg_to_bytes(v)?);
                    }
                    let cmd_upper = cmd_args[0].to_ascii_uppercase();
                    if matches!(
                        cmd_upper.as_slice(),
                        b"EVAL"
                            | b"EVALSHA"
                            | b"SCRIPT"
                            | b"MULTI"
                            | b"EXEC"
                            | b"DISCARD"
                            | b"WATCH"
                            | b"UNWATCH"
                            | b"SUBSCRIBE"
                            | b"PSUBSCRIBE"
                            | b"UNSUBSCRIBE"
                            | b"PUNSUBSCRIBE"
                            | b"BLPOP"
                            | b"BRPOP"
                    ) {
                        return Err(mlua::Error::RuntimeError(format!(
                            "This Redis command is not allowed from script: {}",
                            String::from_utf8_lossy(&cmd_args[0])
                        )));
                    }
                    let mut script_conn =
                        ConnState::for_script(client_id, enable_debug, auth_inner, pinned_inner);

                    let (resp, _) = Box::pin(dispatch_inner(
                        &cmd_args,
                        &store_inner,
                        &mut script_conn,
                        &hub_inner,
                        true,
                    ))
                    .await;
                    let (lua_val, _) = parse_resp_to_lua(&lua, &resp, raise_on_error)?;
                    Ok(lua_val)
                }
            })
        };

        let Ok(call_fn) = make_redis_fn(true) else {
            return resp_err("failed to register redis.call");
        };
        let Ok(pcall_fn) = make_redis_fn(false) else {
            return resp_err("failed to register redis.pcall");
        };
        let Ok(status_fn) = lua.create_function(|lua, msg: mlua::String| {
            let tbl = lua.create_table()?;
            tbl.set("ok", msg)?;
            Ok(tbl)
        }) else {
            return resp_err("failed to register redis.status_reply");
        };
        let Ok(error_fn) = lua.create_function(|lua, msg: mlua::String| {
            let tbl = lua.create_table()?;
            tbl.set("err", msg)?;
            Ok(tbl)
        }) else {
            return resp_err("failed to register redis.error_reply");
        };

        let Ok(redis_tbl) = lua.create_table() else {
            return resp_err("failed to create redis table");
        };
        if redis_tbl.set("call", call_fn).is_err()
            || redis_tbl.set("pcall", pcall_fn).is_err()
            || redis_tbl.set("status_reply", status_fn).is_err()
            || redis_tbl.set("error_reply", error_fn).is_err()
            || lua.globals().set("redis", redis_tbl).is_err()
        {
            return resp_err("failed to register redis library");
        }

        match lua.load(script).into_function() {
            Ok(f) => f,
            Err(e) => return resp_err(&format!("Error compiling script: {e}")),
        }
    };

    match func.call_async::<LuaValue>(()).await {
        Ok(val) => lua_value_to_resp(val),
        Err(e) => resp_err(&format!("Error running script: {e}")),
    }
}

pub(super) fn cmd_eval<'a>(
    args: &'a [Vec<u8>],
    store: &'a Store,
    conn: &'a ConnState,
    hub: &'a PubSubHub,
    in_tx: bool,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Cow<'static, [u8]>> + Send + 'a>> {
    Box::pin(async move {
        if args.len() < 3 {
            return wrong_args(&args[0]);
        }
        let numkeys: usize = match std::str::from_utf8(&args[2])
            .ok()
            .and_then(|s| s.parse::<i64>().ok())
        {
            Some(n) if n >= 0 => n as usize,
            Some(_) => return resp_err("Number of keys can't be negative"),
            None => return resp_err_not_integer(),
        };
        if args.len() < 3 + numkeys {
            return resp_err("Number of keys can't be greater than number of args");
        }
        let script = &args[1];
        let sha1 = sha1_hex(script);
        store.load_script(sha1, script.clone());
        let keys = &args[3..3 + numkeys];
        let argv = &args[3 + numkeys..];
        execute_lua_script(script, keys, argv, store, conn, hub, in_tx).await
    })
}

pub(super) fn cmd_evalsha<'a>(
    args: &'a [Vec<u8>],
    store: &'a Store,
    conn: &'a ConnState,
    hub: &'a PubSubHub,
    in_tx: bool,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Cow<'static, [u8]>> + Send + 'a>> {
    Box::pin(async move {
        if args.len() < 3 {
            return wrong_args(&args[0]);
        }
        let numkeys: usize = match std::str::from_utf8(&args[2])
            .ok()
            .and_then(|s| s.parse::<i64>().ok())
        {
            Some(n) if n >= 0 => n as usize,
            Some(_) => return resp_err("Number of keys can't be negative"),
            None => return resp_err_not_integer(),
        };
        if args.len() < 3 + numkeys {
            return resp_err("Number of keys can't be greater than number of args");
        }
        let sha1 = String::from_utf8_lossy(&args[1]).to_ascii_lowercase();
        let Some(script) = store.get_script(&sha1) else {
            return Cow::Borrowed(b"-NOSCRIPT No matching script. Please use EVAL.\r\n");
        };
        let keys = &args[3..3 + numkeys];
        let argv = &args[3 + numkeys..];
        execute_lua_script(&script, keys, argv, store, conn, hub, in_tx).await
    })
}

pub(super) async fn cmd_script(args: &[Vec<u8>], store: &Store) -> Cow<'static, [u8]> {
    if args.len() < 2 {
        return wrong_args(&args[0]);
    }
    if args[1].eq_ignore_ascii_case(b"LOAD") {
        if args.len() != 3 {
            return wrong_args(&args[0]);
        }
        let sha1 = sha1_hex(&args[2]);
        store.load_script(sha1.clone(), args[2].clone());
        resp_bulk(sha1.as_bytes())
    } else if args[1].eq_ignore_ascii_case(b"EXISTS") {
        let mut out = Vec::new();
        append_array_header(&mut out, args.len().saturating_sub(2));
        for raw_sha in &args[2..] {
            let sha = String::from_utf8_lossy(raw_sha).to_ascii_lowercase();
            let exists = if store.script_exists(&sha) { 1 } else { 0 };
            out.extend_from_slice(format!(":{exists}\r\n").as_bytes());
        }
        Cow::Owned(out)
    } else if args[1].eq_ignore_ascii_case(b"FLUSH") {
        if args.len() > 3 {
            return wrong_args(&args[0]);
        }
        if args.len() == 3
            && !args[2].eq_ignore_ascii_case(b"ASYNC")
            && !args[2].eq_ignore_ascii_case(b"SYNC")
        {
            return resp_err("SCRIPT FLUSH only support SYNC|ASYNC option");
        }
        store.flush_scripts();
        resp_ok()
    } else {
        resp_err("Unknown subcommand or wrong number of arguments for 'SCRIPT'")
    }
}
