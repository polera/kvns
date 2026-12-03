use std::rc::Rc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use socket2::{Domain, Protocol, Socket, Type};
use tokio::sync::{OwnedSemaphorePermit, mpsc};
use tokio_uring::net::TcpStream;
use tracing::debug;

use crate::commands::{ConnState, dispatch as dispatch_classic, encode_pubsub_message};
use crate::pubsub::PubSubHub;
use crate::resp::{ArgBuf, parse_resp_sync};
use crate::server::{Backend, ServerLimits};
use crate::sharded::dispatch as dispatch_sharded_sync;

static NEXT_CLIENT_ID: AtomicU64 = AtomicU64::new(1);

const READ_BUF_CAP: usize = 64 * 1024;
const WRITE_BUF_CAP: usize = 64 * 1024;
const REPLY_CHANNEL_CAP: usize = 64;

pub(crate) fn make_listener(addr: &str) -> std::io::Result<tokio_uring::net::TcpListener> {
    let addr: std::net::SocketAddr = addr
        .parse()
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e))?;
    let domain = if addr.is_ipv6() {
        Domain::IPV6
    } else {
        Domain::IPV4
    };
    let socket = Socket::new(domain, Type::STREAM, Some(Protocol::TCP))?;
    socket.set_reuse_address(true)?;
    socket.set_reuse_port(true)?;
    socket.set_nonblocking(true)?;
    socket.bind(&addr.into())?;
    socket.listen(1024)?;
    let std_listener: std::net::TcpListener = socket.into();
    Ok(tokio_uring::net::TcpListener::from_std(std_listener))
}

async fn write_buf_with_timeout(
    stream: &TcpStream,
    buf: Vec<u8>,
    timeout: Option<Duration>,
) -> Option<Vec<u8>> {
    match timeout {
        Some(dur) => match tokio::time::timeout(dur, stream.write_all(buf)).await {
            Ok((Ok(()), buf)) => Some(buf),
            _ => None,
        },
        None => {
            let (res, buf) = stream.write_all(buf).await;
            res.ok().map(|()| buf)
        }
    }
}

pub(crate) async fn handle_connection(
    stream: TcpStream,
    backend: Backend,
    limits: ServerLimits,
    _permit: OwnedSemaphorePermit,
    hub: PubSubHub,
) {
    let client_id = NEXT_CLIENT_ID.fetch_add(1, Ordering::Relaxed);
    let mut conn = ConnState::with_debug(client_id, limits.enable_debug);
    let stream = Rc::new(stream);
    let mut reply_tx: Option<mpsc::Sender<Vec<u8>>> = None;

    let max_accum_bytes = limits
        .resp
        .max_cmd_bytes
        .saturating_add(limits.resp.max_inline_len)
        .saturating_add(READ_BUF_CAP);

    let mut accum: Vec<u8> = Vec::with_capacity(READ_BUF_CAP);
    let mut head = 0usize;
    let mut args = ArgBuf::with_capacity(8);
    let mut write_buf: Vec<u8> = Vec::with_capacity(WRITE_BUF_CAP);

    'conn: loop {
        write_buf.clear();

        loop {
            match parse_resp_sync(&accum[head..], limits.resp, &mut args) {
                Ok(Some(consumed)) => {
                    head += consumed;
                    if args.is_empty() {
                        continue;
                    }
                    let (response, quit) = match &backend {
                        Backend::Classic(store) => {
                            dispatch_classic(args.as_slice(), store, &mut conn, &hub).await
                        }
                        Backend::Sharded(store) => {
                            dispatch_sharded_sync(args.as_mut_slice(), store)
                        }
                    };

                    if reply_tx.is_none()
                        && let Some(mut rx) = conn.pubsub_rx_slot.take()
                    {
                        if !write_buf.is_empty() {
                            let buf = std::mem::take(&mut write_buf);
                            match write_buf_with_timeout(&stream, buf, limits.write_timeout).await {
                                Some(buf) => {
                                    write_buf = buf;
                                    write_buf.clear();
                                }
                                None => break 'conn,
                            }
                        }
                        let (tx, mut reply_rx) = mpsc::channel::<Vec<u8>>(REPLY_CHANNEL_CAP);
                        let writer_stream = Rc::clone(&stream);
                        let write_timeout = limits.write_timeout;
                        let resp_version = conn.resp_version;
                        tokio_uring::spawn(async move {
                            let mut reply_open = true;
                            let mut pubsub_open = true;
                            while reply_open || pubsub_open {
                                tokio::select! {
                                    reply = reply_rx.recv(), if reply_open => {
                                        match reply {
                                            Some(data) => {
                                                if write_buf_with_timeout(&writer_stream, data, write_timeout).await.is_none() {
                                                    break;
                                                }
                                            }
                                            None => reply_open = false,
                                        }
                                    }
                                    msg = rx.recv(), if pubsub_open => {
                                        match msg {
                                            Some(msg) => {
                                                let encoded = encode_pubsub_message(&msg, resp_version);
                                                if write_buf_with_timeout(&writer_stream, encoded, write_timeout).await.is_none() {
                                                    break;
                                                }
                                            }
                                            None => pubsub_open = false,
                                        }
                                    }
                                }
                            }
                        });
                        reply_tx = Some(tx);
                    }

                    if let Some(tx) = &reply_tx {
                        if tx.send(response.into_owned()).await.is_err() || quit {
                            break 'conn;
                        }
                        continue;
                    }

                    write_buf.extend_from_slice(&response);
                    if quit {
                        let _ = write_buf_with_timeout(
                            &stream,
                            std::mem::take(&mut write_buf),
                            limits.write_timeout,
                        )
                        .await;
                        break 'conn;
                    }
                }
                Ok(None) => break,
                Err(e) => {
                    debug!(error = %e, "parse error, closing connection");
                    break 'conn;
                }
            }
        }

        if head == accum.len() {
            accum.clear();
            head = 0;
        } else if head > accum.len() / 2 {
            accum.drain(..head);
            head = 0;
        }

        if accum.len().saturating_sub(head) > max_accum_bytes {
            debug!("connection accumulation buffer limit exceeded, closing connection");
            break;
        }

        if !write_buf.is_empty() {
            let buf = std::mem::take(&mut write_buf);
            match write_buf_with_timeout(&stream, buf, limits.write_timeout).await {
                Some(buf) => {
                    write_buf = buf;
                    write_buf.clear();
                }
                None => break,
            }
        }

        accum.reserve(READ_BUF_CAP);
        if !conn.in_pubsub()
            && let Some(dur) = limits.idle_timeout
        {
            match tokio::time::timeout(dur, stream.read(accum)).await {
                Ok((Ok(0), _)) => break,
                Ok((Ok(_), buf)) => accum = buf,
                Ok((Err(e), _)) => {
                    debug!(error = %e, "read error, closing connection");
                    break;
                }
                Err(_) => {
                    debug!("connection idle timeout reached, closing connection");
                    break;
                }
            }
        } else {
            let (res, buf) = stream.read(accum).await;
            accum = buf;
            match res {
                Ok(0) => break,
                Ok(_) => {}
                Err(e) => {
                    debug!(error = %e, "read error, closing connection");
                    break;
                }
            }
        }
    }

    drop(reply_tx);
    drop(conn);
    hub.write().await.remove_client(client_id);
}
