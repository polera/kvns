use crate::resp::RespLimits;
use crate::sharded::ShardedStore;
use crate::store::Store;

#[cfg(not(target_os = "linux"))]
use crate::commands::{ConnState, dispatch as dispatch_classic, encode_pubsub_message};
#[cfg(not(target_os = "linux"))]
use crate::pubsub::{PubSubHub, PubSubMessage};
#[cfg(not(target_os = "linux"))]
use crate::resp::parse_resp_with_limits;
#[cfg(not(target_os = "linux"))]
use crate::sharded::dispatch as dispatch_sharded_sync;
#[cfg(not(target_os = "linux"))]
use std::sync::atomic::{AtomicU64, Ordering};
#[cfg(not(target_os = "linux"))]
use tokio::io::{AsyncWriteExt, BufReader, BufWriter};
#[cfg(not(target_os = "linux"))]
use tokio::net::TcpStream;
#[cfg(not(target_os = "linux"))]
use tokio::sync::OwnedSemaphorePermit;
#[cfg(not(target_os = "linux"))]
use tokio::sync::mpsc;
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
}

#[cfg(not(target_os = "linux"))]
static NEXT_CLIENT_ID: AtomicU64 = AtomicU64::new(1);

/// Dispatch one parsed command, write the response, and conditionally flush.
/// Returns `true` when the connection should be closed.
#[cfg(not(target_os = "linux"))]
async fn dispatch_and_write(
    args: &mut [Vec<u8>],
    backend: &Backend,
    conn: &mut ConnState,
    hub: &PubSubHub,
    pubsub_rx: &mut Option<mpsc::UnboundedReceiver<PubSubMessage>>,
    reader: &BufReader<tokio::net::tcp::OwnedReadHalf>,
    writer: &mut BufWriter<tokio::net::tcp::OwnedWriteHalf>,
) -> bool {
    let (response, quit) = match backend {
        Backend::Classic(store) => dispatch_classic(args, store, conn, hub).await,
        Backend::Sharded(store) => dispatch_sharded_sync(args, store),
    };
    if pubsub_rx.is_none() {
        *pubsub_rx = conn.pubsub_rx_slot.take();
    }
    if writer.write_all(&response).await.is_err() {
        return true;
    }
    if quit {
        let _ = writer.flush().await;
        return true;
    }
    if reader.buffer().is_empty() && writer.flush().await.is_err() {
        return true;
    }
    false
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
    let mut conn = ConnState::new(client_id);
    // The pub-sub channel is created lazily on the first SUBSCRIBE/PSUBSCRIBE.
    // ConnState::pubsub_sender() sets conn.pubsub_rx_slot; we pick it up below.
    let mut pubsub_rx: Option<mpsc::UnboundedReceiver<PubSubMessage>> = None;

    // Disable Nagle: send responses immediately rather than waiting to coalesce small writes.
    let _ = stream.set_nodelay(true);
    let (read_half, write_half) = stream.into_split();
    let mut reader = BufReader::with_capacity(64 * 1024, read_half);
    // BufWriter accumulates responses; we flush only when no more pipelined commands are
    // buffered, collapsing N pipelined writes into a single syscall.
    let mut writer = BufWriter::with_capacity(64 * 1024, write_half);

    // Reused across every command on this connection: eliminates the outer Vec<Vec<u8>>
    // allocation per request, and inner Vec<u8> slots are reused when capacity allows.
    let mut args: Vec<Vec<u8>> = Vec::with_capacity(8);

    loop {
        // When the connection is in pub-sub mode we must interleave incoming
        // commands with push messages arriving on the pub-sub channel.
        if conn.in_pubsub() {
            tokio::select! {
                parse_result = parse_resp_with_limits(&mut reader, limits.resp, &mut args) => {
                    match parse_result {
                        Ok(false) => break,
                        Ok(true) if args.is_empty() => continue,
                        Ok(true) => {
                            if dispatch_and_write(&mut args, &backend, &mut conn, &hub,
                                                  &mut pubsub_rx, &reader, &mut writer).await {
                                break;
                            }
                        }
                        Err(e) => {
                            debug!(error = %e, "parse error, closing connection");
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
                    if writer.write_all(&encoded).await.is_err() {
                        break;
                    }
                    // Flush immediately so subscribers see messages without delay.
                    if writer.flush().await.is_err() {
                        break;
                    }
                }
            }
        } else {
            match parse_resp_with_limits(&mut reader, limits.resp, &mut args).await {
                Ok(false) => break,
                Ok(true) if args.is_empty() => continue,
                Ok(true) => {
                    if dispatch_and_write(
                        &mut args,
                        &backend,
                        &mut conn,
                        &hub,
                        &mut pubsub_rx,
                        &reader,
                        &mut writer,
                    )
                    .await
                    {
                        break;
                    }
                }
                Err(e) => {
                    debug!(error = %e, "parse error, closing connection");
                    break;
                }
            }
        }
    }

    // Clean up hub subscriptions on disconnect.
    hub.write().await.remove_client(client_id);
}
