use std::collections::{HashMap, VecDeque};
use std::io;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use parking_lot::{Mutex, RwLock};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader, ReadHalf};
use tokio::sync::{Notify, watch};

use crate::persist::{decode_entry, decode_snapshot, encode_entry};
use crate::store::{Entry, Store};
use crate::tls::{InterNodeStream, connect_internode};

const MAX_BACKLOG_OPS: usize = 50_000;
const REPLICA_ACK_TTL: Duration = Duration::from_secs(30);

#[derive(Clone, Debug)]
pub enum ReplicationOp {
    Put {
        ns: String,
        key: String,
        encoded: Vec<u8>,
    },
    Delete {
        ns: String,
        key: String,
    },
    FlushAll,
    FlushNs {
        ns: String,
    },
}

impl ReplicationOp {
    fn approx_bytes(&self) -> usize {
        match self {
            ReplicationOp::Put { ns, key, encoded } => ns.len() + key.len() + encoded.len(),
            ReplicationOp::Delete { ns, key } => ns.len() + key.len(),
            ReplicationOp::FlushAll => 8,
            ReplicationOp::FlushNs { ns } => ns.len(),
        }
    }
}

#[derive(Clone, Debug)]
pub enum RoleInfo {
    Master {
        offset: u64,
    },
    Replica {
        host: String,
        port: u16,
        connected: bool,
        offset: u64,
    },
}

pub struct ReplicationState {
    offset: AtomicU64,
    has_subscribers: AtomicBool,
    backlog: Mutex<VecDeque<(u64, ReplicationOp)>>,
    backlog_bytes: AtomicUsize,
    notify: Arc<Notify>,
    ack_notify: Arc<Notify>,
    replica_acks: Mutex<HashMap<String, (u64, Instant)>>,
    role: RwLock<RoleInfo>,
    cancel_tx: Mutex<Option<watch::Sender<bool>>>,
    last_save_unix: AtomicU64,
    backup_path: RwLock<Option<PathBuf>>,
}

impl Default for ReplicationState {
    fn default() -> Self {
        Self::new()
    }
}

impl ReplicationState {
    pub fn new() -> Self {
        Self {
            offset: AtomicU64::new(0),
            has_subscribers: AtomicBool::new(false),
            backlog: Mutex::new(VecDeque::new()),
            backlog_bytes: AtomicUsize::new(0),
            notify: Arc::new(Notify::new()),
            ack_notify: Arc::new(Notify::new()),
            replica_acks: Mutex::new(HashMap::new()),
            role: RwLock::new(RoleInfo::Master { offset: 0 }),
            cancel_tx: Mutex::new(None),
            last_save_unix: AtomicU64::new(0),
            backup_path: RwLock::new(None),
        }
    }

    pub fn set_backup_path(&self, path: Option<PathBuf>) {
        *self.backup_path.write() = path;
    }

    pub fn backup_path(&self) -> Option<PathBuf> {
        self.backup_path.read().clone()
    }

    pub fn record_save(&self, unix_secs: u64) {
        self.last_save_unix.store(unix_secs, Ordering::Release);
    }

    pub fn last_save_unix(&self) -> u64 {
        self.last_save_unix.load(Ordering::Acquire)
    }

    pub fn current_offset(&self) -> u64 {
        self.offset.load(Ordering::Acquire)
    }

    pub fn enable_backlog(&self) {
        self.has_subscribers.store(true, Ordering::Release);
    }

    pub fn notify(&self) -> Arc<Notify> {
        Arc::clone(&self.notify)
    }

    pub fn role(&self) -> RoleInfo {
        let mut r = self.role.read().clone();
        match &mut r {
            RoleInfo::Master { offset } => *offset = self.current_offset(),
            RoleInfo::Replica { offset, .. } => *offset = self.current_offset(),
        }
        r
    }

    pub fn record_put(&self, ns: &str, key: &str, entry: &Entry) {
        let next = self.offset.fetch_add(1, Ordering::AcqRel) + 1;
        metrics::gauge!("kvns_replication_offset").set(next as f64);
        if !self.has_subscribers.load(Ordering::Acquire) {
            return;
        }
        if let Ok(encoded) = encode_entry(entry) {
            self.push_op(
                next,
                ReplicationOp::Put {
                    ns: ns.to_owned(),
                    key: key.to_owned(),
                    encoded,
                },
            );
        }
    }

    pub fn record_delete(&self, ns: &str, key: &str) {
        let next = self.offset.fetch_add(1, Ordering::AcqRel) + 1;
        metrics::gauge!("kvns_replication_offset").set(next as f64);
        if !self.has_subscribers.load(Ordering::Acquire) {
            return;
        }
        self.push_op(
            next,
            ReplicationOp::Delete {
                ns: ns.to_owned(),
                key: key.to_owned(),
            },
        );
    }

    pub fn record_flush_all(&self) {
        let next = self.offset.fetch_add(1, Ordering::AcqRel) + 1;
        metrics::gauge!("kvns_replication_offset").set(next as f64);
        if !self.has_subscribers.load(Ordering::Acquire) {
            return;
        }
        self.push_op(next, ReplicationOp::FlushAll);
    }

    pub fn record_flush_ns(&self, ns: &str) {
        let next = self.offset.fetch_add(1, Ordering::AcqRel) + 1;
        metrics::gauge!("kvns_replication_offset").set(next as f64);
        if !self.has_subscribers.load(Ordering::Acquire) {
            return;
        }
        self.push_op(next, ReplicationOp::FlushNs { ns: ns.to_owned() });
    }

    fn push_op(&self, offset: u64, op: ReplicationOp) {
        let added = op.approx_bytes();
        let mut q = self.backlog.lock();
        let mut removed = 0usize;
        if q.len() >= MAX_BACKLOG_OPS
            && let Some((_, old)) = q.pop_front()
        {
            removed = old.approx_bytes();
        }
        q.push_back((offset, op));
        drop(q);
        let cur = self
            .backlog_bytes
            .load(Ordering::Relaxed)
            .saturating_sub(removed)
            .saturating_add(added);
        self.backlog_bytes.store(cur, Ordering::Relaxed);
        metrics::gauge!("kvns_replication_backlog_bytes").set(cur as f64);
        self.notify.notify_waiters();
    }

    pub fn record_replica_ack(&self, replica_id: &str, ack_offset: u64) {
        let now = Instant::now();
        let current = self.current_offset();
        let mut acks = self.replica_acks.lock();
        acks.insert(replica_id.to_owned(), (ack_offset, now));
        acks.retain(|_, (_, seen)| now.duration_since(*seen) <= REPLICA_ACK_TTL);
        let active_count = acks.len();
        drop(acks);
        metrics::gauge!("kvns_replication_replicas_connected").set(active_count as f64);
        metrics::gauge!("kvns_replication_lag_ops", "replica_id" => replica_id.to_owned())
            .set(current.saturating_sub(ack_offset) as f64);
        self.ack_notify.notify_waiters();
    }

    fn count_acked_replicas(&self, target_offset: u64) -> usize {
        let now = Instant::now();
        let mut acks = self.replica_acks.lock();
        acks.retain(|_, (_, seen)| now.duration_since(*seen) <= REPLICA_ACK_TTL);
        acks.values()
            .filter(|(off, _)| *off >= target_offset)
            .count()
    }

    pub async fn wait_for_replicas(&self, numreplicas: usize, timeout: Duration) -> usize {
        let target_offset = self.current_offset();
        let current = self.count_acked_replicas(target_offset);
        if numreplicas == 0 || current >= numreplicas {
            return current;
        }
        let deadline = if timeout.is_zero() {
            Instant::now() + Duration::from_secs(30)
        } else {
            Instant::now() + timeout
        };
        loop {
            let notified = self.ack_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            let count = self.count_acked_replicas(target_offset);
            if count >= numreplicas {
                return count;
            }
            let Some(rem) = deadline.checked_duration_since(Instant::now()) else {
                return count;
            };
            if tokio::time::timeout(rem, notified).await.is_err() {
                return self.count_acked_replicas(target_offset);
            }
        }
    }

    pub fn delta_since(&self, since_offset: u64) -> Option<(u64, Vec<ReplicationOp>)> {
        let current = self.current_offset();
        if since_offset == current {
            return Some((current, Vec::new()));
        }
        if since_offset > current {
            return None;
        }
        let q = self.backlog.lock();
        let first_offset = q.front().map(|(o, _)| *o)?;
        if since_offset + 1 < first_offset {
            return None;
        }
        let ops: Vec<ReplicationOp> = q
            .iter()
            .filter(|(o, _)| *o > since_offset)
            .map(|(_, op)| op.clone())
            .collect();
        let last_offset = q.back().map(|(o, _)| *o).unwrap_or(current);
        Some((last_offset, ops))
    }

    pub fn promote_to_master(&self) {
        if let Some(tx) = self.cancel_tx.lock().take() {
            let _ = tx.send(true);
        }
        let off = self.current_offset();
        *self.role.write() = RoleInfo::Master { offset: off };
        metrics::gauge!("kvns_replication_connected").set(0.0);
    }

    pub fn set_replica_of(&self, store: Store, host: String, port: u16, auth: Option<String>) {
        if let Some(tx) = self.cancel_tx.lock().take() {
            let _ = tx.send(true);
        }
        let (tx, rx) = watch::channel(false);
        *self.cancel_tx.lock() = Some(tx);
        *self.role.write() = RoleInfo::Replica {
            host: host.clone(),
            port,
            connected: false,
            offset: 0,
        };
        metrics::gauge!("kvns_replication_connected").set(0.0);
        tokio::spawn(run_replica_loop(store, host, port, auth, rx));
    }

    fn set_replica_connected(&self, connected: bool, offset: u64) {
        self.offset.store(offset, Ordering::Release);
        metrics::gauge!("kvns_replication_offset").set(offset as f64);
        metrics::gauge!("kvns_replication_connected").set(if connected { 1.0 } else { 0.0 });
        if let RoleInfo::Replica {
            connected: ref mut c,
            offset: ref mut o,
            ..
        } = *self.role.write()
        {
            *c = connected;
            *o = offset;
        }
    }
}

fn encode_resp_cmd(parts: &[&[u8]]) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(format!("*{}\r\n", parts.len()).as_bytes());
    for p in parts {
        out.extend_from_slice(format!("${}\r\n", p.len()).as_bytes());
        out.extend_from_slice(p);
        out.extend_from_slice(b"\r\n");
    }
    out
}

enum RespVal {
    Simple,
    Error(String),
    Bulk(Option<Vec<u8>>),
    Array(Vec<RespVal>),
}

async fn read_line(reader: &mut BufReader<ReadHalf<InterNodeStream>>) -> io::Result<String> {
    let mut line = String::new();
    let n = reader.read_line(&mut line).await?;
    if n == 0 {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "connection closed",
        ));
    }
    if line.ends_with("\r\n") {
        line.truncate(line.len() - 2);
    } else if line.ends_with('\n') {
        line.truncate(line.len() - 1);
    }
    Ok(line)
}

fn read_resp_val<'a>(
    reader: &'a mut BufReader<ReadHalf<InterNodeStream>>,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = io::Result<RespVal>> + Send + 'a>> {
    Box::pin(async move {
        let line = read_line(reader).await?;
        let Some(prefix) = line.as_bytes().first().copied() else {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "empty line"));
        };
        let rest = &line[1..];
        match prefix {
            b'+' => Ok(RespVal::Simple),
            b'-' => Ok(RespVal::Error(rest.to_string())),
            b'$' => {
                let len: i64 = rest
                    .parse()
                    .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "bad bulk len"))?;
                if len < 0 {
                    return Ok(RespVal::Bulk(None));
                }
                let mut buf = vec![0u8; len as usize];
                reader.read_exact(&mut buf).await?;
                let mut crlf = [0u8; 2];
                reader.read_exact(&mut crlf).await?;
                Ok(RespVal::Bulk(Some(buf)))
            }
            b'*' => {
                let count: i64 = rest
                    .parse()
                    .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "bad array len"))?;
                if count < 0 {
                    return Ok(RespVal::Array(Vec::new()));
                }
                let mut items = Vec::with_capacity(count as usize);
                for _ in 0..count {
                    items.push(read_resp_val(reader).await?);
                }
                Ok(RespVal::Array(items))
            }
            _ => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("unexpected RESP prefix: {line}"),
            )),
        }
    })
}

async fn run_replica_loop(
    store: Store,
    host: String,
    port: u16,
    auth: Option<String>,
    mut cancel_rx: watch::Receiver<bool>,
) {
    let mut offset: u64 = 0;
    let addr = format!("{host}:{port}");

    loop {
        if *cancel_rx.borrow() {
            break;
        }
        let connect = tokio::select! {
            res = connect_internode(&host, port) => res,
            _ = cancel_rx.changed() => break,
        };
        let stream = match connect {
            Ok(s) => s,
            Err(e) => {
                tracing::warn!(addr = %addr, error = %e, "replica connect failed");
                store.replication().set_replica_connected(false, offset);
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_secs(1)) => continue,
                    _ = cancel_rx.changed() => break,
                }
            }
        };
        let (read_half, mut write_half) = tokio::io::split(stream);
        let mut reader = BufReader::new(read_half);

        if let Some(pass) = &auth {
            let auth_cmd = encode_resp_cmd(&[b"AUTH", pass.as_bytes()]);
            if write_half.write_all(&auth_cmd).await.is_err() {
                continue;
            }
            match read_resp_val(&mut reader).await {
                Ok(RespVal::Simple) => {}
                Ok(RespVal::Error(e)) => {
                    tracing::error!(addr = %addr, error = %e, "replica AUTH rejected");
                    store.replication().set_replica_connected(false, offset);
                    tokio::select! {
                        _ = tokio::time::sleep(Duration::from_secs(2)) => continue,
                        _ = cancel_rx.changed() => break,
                    }
                }
                _ => continue,
            }
        }

        store.replication().set_replica_connected(true, offset);

        loop {
            if *cancel_rx.borrow() {
                return;
            }
            let off_str = offset.to_string();
            let replica_id = store.cluster().node_id();
            let sync_cmd =
                encode_resp_cmd(&[b"KVNS.SYNC", off_str.as_bytes(), replica_id.as_bytes()]);
            if write_half.write_all(&sync_cmd).await.is_err() {
                break;
            }
            let reply = tokio::select! {
                res = read_resp_val(&mut reader) => res,
                _ = cancel_rx.changed() => return,
            };
            let Ok(RespVal::Array(items)) = reply else {
                break;
            };
            if items.len() < 3 {
                break;
            }
            let RespVal::Bulk(Some(kind)) = &items[0] else {
                break;
            };
            let RespVal::Bulk(Some(new_off_bytes)) = &items[1] else {
                break;
            };
            let Ok(new_off) = std::str::from_utf8(new_off_bytes)
                .ok()
                .and_then(|s| s.parse::<u64>().ok())
                .ok_or(())
            else {
                break;
            };

            if kind == b"FULL" {
                let RespVal::Bulk(Some(snap_bytes)) = &items[2] else {
                    break;
                };
                if let Ok(entries) = decode_snapshot(snap_bytes) {
                    store.replace_all_from_replication(entries);
                    offset = new_off;
                    store.replication().set_replica_connected(true, offset);
                }
            } else if kind == b"DELTA" {
                let RespVal::Array(ops) = &items[2] else {
                    break;
                };
                for op in ops {
                    let RespVal::Array(fields) = op else {
                        continue;
                    };
                    let Some(RespVal::Bulk(Some(op_kind))) = fields.first() else {
                        continue;
                    };
                    match op_kind.as_slice() {
                        b"PUT" if fields.len() == 4 => {
                            if let (
                                RespVal::Bulk(Some(ns)),
                                RespVal::Bulk(Some(key)),
                                RespVal::Bulk(Some(enc)),
                            ) = (&fields[1], &fields[2], &fields[3])
                                && let Ok(Some(entry)) = decode_entry(enc)
                            {
                                let ns_s = String::from_utf8_lossy(ns);
                                let key_s = String::from_utf8_lossy(key);
                                store.apply_replicated_put(&ns_s, &key_s, entry);
                            }
                        }
                        b"DEL" if fields.len() == 3 => {
                            if let (RespVal::Bulk(Some(ns)), RespVal::Bulk(Some(key))) =
                                (&fields[1], &fields[2])
                            {
                                let ns_s = String::from_utf8_lossy(ns);
                                let key_s = String::from_utf8_lossy(key);
                                store.apply_replicated_delete(&ns_s, &key_s);
                            }
                        }
                        b"FLUSHALL" => {
                            store.apply_replicated_flush_all();
                        }
                        b"FLUSHNS" if fields.len() == 2 => {
                            if let RespVal::Bulk(Some(ns)) = &fields[1] {
                                let ns_s = String::from_utf8_lossy(ns);
                                store.apply_replicated_flush_ns(&ns_s);
                            }
                        }
                        _ => {}
                    }
                }
                offset = new_off;
                store.replication().set_replica_connected(true, offset);
            }
        }

        store.replication().set_replica_connected(false, offset);
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_millis(500)) => {}
            _ = cancel_rx.changed() => break,
        }
    }
}
