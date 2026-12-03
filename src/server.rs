use std::time::Duration;

use crate::resp::RespLimits;
use crate::sharded::ShardedStore;
use crate::store::Store;

#[cfg(not(target_os = "linux"))]
use crate::commands::{ConnState, dispatch as dispatch_classic, encode_pubsub_message};
#[cfg(not(target_os = "linux"))]
use crate::pubsub::{PubSubHub, PubSubMessage};
#[cfg(not(target_os = "linux"))]
use crate::resp::{ArgBuf, parse_resp_sync};
#[cfg(not(target_os = "linux"))]
use crate::sharded::dispatch as dispatch_sharded_sync;
#[cfg(not(target_os = "linux"))]
use std::sync::atomic::{AtomicU64, Ordering};
#[cfg(not(target_os = "linux"))]
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufWriter};
#[cfg(not(target_os = "linux"))]
use tokio::net::TcpStream;
#[cfg(not(target_os = "linux"))]
use tokio::sync::{OwnedSemaphorePermit, mpsc};
#[cfg(not(target_os = "linux"))]
use tracing::debug;

#[derive(Clone)]
pub(crate) enum Backend {
    Classic(Store),
    Sharded(ShardedStore),
}

#[derive(Clone, Copy)]
pub(crate) struct ServerLimits {
    pub resp: RespLimits,
    pub idle_timeout: Option<Duration>,
    pub write_timeout: Option<Duration>,
    pub enable_debug: bool,
}

#[cfg(not(target_os = "linux"))]
static NEXT_CLIENT_ID: AtomicU64 = AtomicU64::new(1);

#[cfg(not(target_os = "linux"))]
const READ_BUF_CAP: usize = 64 * 1024;
#[cfg(not(target_os = "linux"))]
const WRITE_BUF_CAP: usize = 64 * 1024;

#[cfg(not(target_os = "linux"))]
async fn write_all_with_timeout(
    writer: &mut BufWriter<tokio::net::tcp::OwnedWriteHalf>,
    data: &[u8],
    timeout: Option<Duration>,
) -> bool {
    match timeout {
        Some(dur) => matches!(
            tokio::time::timeout(dur, writer.write_all(data)).await,
            Ok(Ok(()))
        ),
        None => writer.write_all(data).await.is_ok(),
    }
}

#[cfg(not(target_os = "linux"))]
async fn flush_with_timeout(
    writer: &mut BufWriter<tokio::net::tcp::OwnedWriteHalf>,
    timeout: Option<Duration>,
) -> bool {
    match timeout {
        Some(dur) => matches!(tokio::time::timeout(dur, writer.flush()).await, Ok(Ok(()))),
        None => writer.flush().await.is_ok(),
    }
}

#[cfg(not(target_os = "linux"))]
pub(crate) async fn handle_connection(
    stream: TcpStream,
    backend: Backend,
    limits: ServerLimits,
    _permit: OwnedSemaphorePermit,
    hub: PubSubHub,
) {
    let client_id = NEXT_CLIENT_ID.fetch_add(1, Ordering::Relaxed);
    let mut conn = ConnState::with_debug(client_id, limits.enable_debug);
    let mut pubsub_rx: Option<mpsc::Receiver<PubSubMessage>> = None;

    let _ = stream.set_nodelay(true);
    let (mut read_half, write_half) = stream.into_split();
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
                    let (response, quit) = match &backend {
                        Backend::Classic(store) => {
                            dispatch_classic(args.as_slice(), store, &mut conn, &hub).await
                        }
                        Backend::Sharded(store) => {
                            dispatch_sharded_sync(args.as_mut_slice(), store)
                        }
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
                                debug!("connection accumulation buffer limit exceeded, closing connection");
                                break;
                            }
                            accum.extend_from_slice(&read_chunk[..n]);
                        }
                        Err(e) => {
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
                        debug!("connection accumulation buffer limit exceeded, closing connection");
                        break;
                    }
                    accum.extend_from_slice(&read_chunk[..n]);
                }
                Err(e) => {
                    debug!(error = %e, "read error, closing connection");
                    break;
                }
            }
        }
    }

    hub.write().await.remove_client(client_id);
}

#[cfg(all(test, not(target_os = "linux")))]
mod tests {
    use super::*;
    use crate::config::DEFAULT_MEMORY_LIMIT;
    use crate::pubsub::new_hub;
    use crate::store::StoreShards;
    use std::sync::Arc;
    use tokio::net::TcpListener;
    use tokio::sync::Semaphore;

    async fn spawn_test_server(limits: ServerLimits) -> (std::net::SocketAddr, PubSubHub) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let store = Arc::new(StoreShards::new(DEFAULT_MEMORY_LIMIT, 4));
        let backend = Backend::Classic(store);
        let hub = new_hub();
        let sem = Arc::new(Semaphore::new(16));
        let hub_clone = hub.clone();

        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let permit = Arc::clone(&sem).try_acquire_owned().unwrap();
                tokio::spawn(handle_connection(
                    stream,
                    backend.clone(),
                    limits,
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
