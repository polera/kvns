use std::sync::Arc;
use std::time::Duration;

use crate::auth::AuthConfig;
use crate::resp::RespLimits;
use crate::store::Store;

use crate::commands::{ConnState, dispatch, dispatch_consensus, encode_pubsub_message};
use crate::consensus::Consensus;
use crate::pubsub::{PubSubHub, PubSubMessage};
use crate::resp::{ArgBuf, parse_resp_sync};
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufWriter, WriteHalf};
use tokio::sync::{OwnedSemaphorePermit, mpsc};
use tracing::debug;

#[derive(Clone)]
pub struct ServerLimits {
    pub resp: RespLimits,
    pub idle_timeout: Option<Duration>,
    pub write_timeout: Option<Duration>,
    pub enable_debug: bool,
    pub auth: Arc<AuthConfig>,
}

static NEXT_CLIENT_ID: AtomicU64 = AtomicU64::new(1);

const READ_BUF_CAP: usize = 64 * 1024;
const WRITE_BUF_CAP: usize = 64 * 1024;

struct ActiveConnectionGuard;

impl ActiveConnectionGuard {
    fn new() -> Self {
        metrics::counter!("kvns_connections_accepted_total").increment(1);
        metrics::gauge!("kvns_connections_active").increment(1.0);
        Self
    }
}

impl Drop for ActiveConnectionGuard {
    fn drop(&mut self) {
        metrics::gauge!("kvns_connections_active").decrement(1.0);
    }
}

async fn write_all_with_timeout<S: AsyncWrite + Unpin>(
    writer: &mut BufWriter<WriteHalf<S>>,
    data: &[u8],
    timeout: Option<Duration>,
) -> bool {
    match timeout {
        Some(dur) => match tokio::time::timeout(dur, writer.write_all(data)).await {
            Ok(Ok(())) => true,
            Ok(Err(_)) => {
                metrics::counter!("kvns_connection_errors_total", "reason" => "write_error")
                    .increment(1);
                false
            }
            Err(_) => {
                metrics::counter!("kvns_connection_errors_total", "reason" => "write_timeout")
                    .increment(1);
                false
            }
        },
        None => match writer.write_all(data).await {
            Ok(()) => true,
            Err(_) => {
                metrics::counter!("kvns_connection_errors_total", "reason" => "write_error")
                    .increment(1);
                false
            }
        },
    }
}

async fn flush_with_timeout<S: AsyncWrite + Unpin>(
    writer: &mut BufWriter<WriteHalf<S>>,
    timeout: Option<Duration>,
) -> bool {
    match timeout {
        Some(dur) => match tokio::time::timeout(dur, writer.flush()).await {
            Ok(Ok(())) => true,
            Ok(Err(_)) => {
                metrics::counter!("kvns_connection_errors_total", "reason" => "write_error")
                    .increment(1);
                false
            }
            Err(_) => {
                metrics::counter!("kvns_connection_errors_total", "reason" => "write_timeout")
                    .increment(1);
                false
            }
        },
        None => match writer.flush().await {
            Ok(()) => true,
            Err(_) => {
                metrics::counter!("kvns_connection_errors_total", "reason" => "write_error")
                    .increment(1);
                false
            }
        },
    }
}

pub async fn handle_connection<S>(
    stream: S,
    store: Store,
    limits: ServerLimits,
    permit: OwnedSemaphorePermit,
    hub: PubSubHub,
) where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    handle_connection_with_backend(stream, store, limits, permit, hub, None).await;
}

pub async fn handle_connection_with_backend<S>(
    stream: S,
    store: Store,
    limits: ServerLimits,
    _permit: OwnedSemaphorePermit,
    hub: PubSubHub,
    consensus: Option<Arc<Consensus>>,
) where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let _conn_guard = ActiveConnectionGuard::new();
    let client_id = NEXT_CLIENT_ID.fetch_add(1, Ordering::Relaxed);
    let mut conn = ConnState::with_config(client_id, limits.enable_debug, Arc::clone(&limits.auth));
    let mut pubsub_rx: Option<mpsc::Receiver<PubSubMessage>> = None;

    let (mut read_half, write_half) = tokio::io::split(stream);
    let mut writer = BufWriter::with_capacity(WRITE_BUF_CAP, write_half);

    let max_accum_bytes = limits
        .resp
        .max_cmd_bytes
        .saturating_add(limits.resp.max_inline_len)
        .saturating_add(READ_BUF_CAP);

    let mut accum: Vec<u8> = Vec::with_capacity(READ_BUF_CAP);
    let mut head = 0usize;
    let mut read_chunk = vec![0u8; READ_BUF_CAP];
    let mut args = ArgBuf::with_capacity(8);

    'conn: loop {
        let mut wrote_any = false;

        loop {
            match parse_resp_sync(&accum[head..], limits.resp, &mut args) {
                Ok(Some(consumed)) => {
                    head += consumed;
                    if args.is_empty() {
                        continue;
                    }
                    let (response, quit) = match consensus.as_deref() {
                        Some(backend) => {
                            dispatch_consensus(args.as_slice(), backend, &store, &mut conn, &hub)
                                .await
                        }
                        None => dispatch(args.as_slice(), &store, &mut conn, &hub).await,
                    };
                    if pubsub_rx.is_none() {
                        pubsub_rx = conn.pubsub_rx_slot.take();
                    }
                    if !write_all_with_timeout(&mut writer, &response, limits.write_timeout).await {
                        break 'conn;
                    }
                    wrote_any = true;
                    if quit {
                        let _ = flush_with_timeout(&mut writer, limits.write_timeout).await;
                        break 'conn;
                    }
                    if conn.in_pubsub() {
                        if !flush_with_timeout(&mut writer, limits.write_timeout).await {
                            break 'conn;
                        }
                        wrote_any = false;
                    }
                }
                Ok(None) => break,
                Err(e) => {
                    metrics::counter!("kvns_connection_errors_total", "reason" => "parse_error")
                        .increment(1);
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
            metrics::counter!("kvns_connection_errors_total", "reason" => "buffer_limit")
                .increment(1);
            debug!("connection accumulation buffer limit exceeded, closing connection");
            break;
        }

        if wrote_any && !flush_with_timeout(&mut writer, limits.write_timeout).await {
            break;
        }

        if conn.in_pubsub() {
            tokio::select! {
                read_res = read_half.read(&mut read_chunk) => {
                    match read_res {
                        Ok(0) => break,
                        Ok(n) => {
                            if accum.len().saturating_sub(head).saturating_add(n) > max_accum_bytes {
                                metrics::counter!("kvns_connection_errors_total", "reason" => "buffer_limit")
                                    .increment(1);
                                debug!("connection accumulation buffer limit exceeded, closing connection");
                                break;
                            }
                            accum.extend_from_slice(&read_chunk[..n]);
                        }
                        Err(e) => {
                            metrics::counter!("kvns_connection_errors_total", "reason" => "read_error")
                                .increment(1);
                            debug!(error = %e, "read error, closing connection");
                            break;
                        }
                    }
                }
                msg = async {
                    match pubsub_rx.as_mut() {
                        Some(rx) => rx.recv().await,
                        None => std::future::pending().await,
                    }
                } => {
                    let Some(msg) = msg else { break };
                    let encoded = encode_pubsub_message(&msg, conn.resp_version);
                    if !write_all_with_timeout(&mut writer, &encoded, limits.write_timeout).await {
                        break;
                    }
                    if !flush_with_timeout(&mut writer, limits.write_timeout).await {
                        break;
                    }
                }
            }
        } else {
            let read_res = match limits.idle_timeout {
                Some(dur) => match tokio::time::timeout(dur, read_half.read(&mut read_chunk)).await
                {
                    Ok(res) => res,
                    Err(_) => {
                        metrics::counter!("kvns_connection_errors_total", "reason" => "idle_timeout")
                            .increment(1);
                        debug!("connection idle timeout reached, closing connection");
                        break;
                    }
                },
                None => read_half.read(&mut read_chunk).await,
            };
            match read_res {
                Ok(0) => break,
                Ok(n) => {
                    if accum.len().saturating_sub(head).saturating_add(n) > max_accum_bytes {
                        metrics::counter!("kvns_connection_errors_total", "reason" => "buffer_limit")
                            .increment(1);
                        debug!("connection accumulation buffer limit exceeded, closing connection");
                        break;
                    }
                    accum.extend_from_slice(&read_chunk[..n]);
                }
                Err(e) => {
                    metrics::counter!("kvns_connection_errors_total", "reason" => "read_error")
                        .increment(1);
                    debug!(error = %e, "read error, closing connection");
                    break;
                }
            }
        }
    }

    hub.write().await.remove_client(client_id);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::DEFAULT_MEMORY_LIMIT;
    use crate::pubsub::new_hub;
    use crate::store::StoreShards;
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::Semaphore;

    async fn spawn_test_server(limits: ServerLimits) -> (std::net::SocketAddr, PubSubHub) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let store = Arc::new(StoreShards::new(DEFAULT_MEMORY_LIMIT, 4));
        let hub = new_hub();
        let sem = Arc::new(Semaphore::new(16));
        let hub_clone = hub.clone();

        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let permit = Arc::clone(&sem).try_acquire_owned().unwrap();
                tokio::spawn(handle_connection(
                    stream,
                    Arc::clone(&store),
                    limits.clone(),
                    permit,
                    hub_clone.clone(),
                ));
            }
        });

        (addr, hub)
    }

    #[tokio::test]
    async fn pubsub_partial_command_survives_interleaved_publish() {
        let limits = ServerLimits {
            resp: RespLimits::default(),
            idle_timeout: Some(Duration::from_secs(5)),
            write_timeout: Some(Duration::from_secs(5)),
            enable_debug: false,
            auth: Arc::new(AuthConfig::default()),
        };
        let (addr, hub) = spawn_test_server(limits).await;
        let mut client = TcpStream::connect(addr).await.unwrap();

        client
            .write_all(b"*2\r\n$9\r\nSUBSCRIBE\r\n$4\r\nnews\r\n")
            .await
            .unwrap();
        let mut buf = vec![0u8; 256];
        let n = client.read(&mut buf).await.unwrap();
        assert!(String::from_utf8_lossy(&buf[..n]).contains("subscribe"));

        client.write_all(b"*1\r\n$4\r\n").await.unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;

        let delivered = hub.read().await.publish("news", b"breaking");
        assert_eq!(delivered, 1);

        let n = client.read(&mut buf).await.unwrap();
        assert!(String::from_utf8_lossy(&buf[..n]).contains("breaking"));

        client.write_all(b"PING\r\n").await.unwrap();
        let n = client.read(&mut buf).await.unwrap();
        assert_eq!(&buf[..n], b"+PONG\r\n");
    }

    #[tokio::test]
    async fn idle_timeout_closes_inactive_connection() {
        let limits = ServerLimits {
            resp: RespLimits::default(),
            idle_timeout: Some(Duration::from_millis(50)),
            write_timeout: Some(Duration::from_secs(5)),
            enable_debug: false,
            auth: Arc::new(AuthConfig::default()),
        };
        let (addr, _) = spawn_test_server(limits).await;
        let mut client = TcpStream::connect(addr).await.unwrap();

        let mut buf = [0u8; 16];
        let n = tokio::time::timeout(Duration::from_secs(1), client.read(&mut buf))
            .await
            .expect("should close before 1s")
            .unwrap();
        assert_eq!(n, 0);
    }

    #[tokio::test]
    async fn oversized_inline_without_newline_closes_connection() {
        let limits = ServerLimits {
            resp: RespLimits {
                max_inline_len: 32,
                ..RespLimits::default()
            },
            idle_timeout: Some(Duration::from_secs(5)),
            write_timeout: Some(Duration::from_secs(5)),
            enable_debug: false,
            auth: Arc::new(AuthConfig::default()),
        };
        let (addr, _) = spawn_test_server(limits).await;
        let mut client = TcpStream::connect(addr).await.unwrap();

        client.write_all(&[b'A'; 128]).await.unwrap();
        let mut buf = [0u8; 16];
        let n = tokio::time::timeout(Duration::from_secs(1), client.read(&mut buf))
            .await
            .expect("should close promptly")
            .unwrap();
        assert_eq!(n, 0);
    }
}
