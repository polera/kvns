use std::collections::{HashMap, VecDeque};
use std::io;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use parking_lot::{Mutex, RwLock};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader, ReadHalf};
use tokio::sync::{Notify, watch};

use crate::config::{DEFAULT_REPL_BACKLOG_MAX_BYTES, DEFAULT_REPL_BACKLOG_MAX_OPS};
use crate::persist::{decode_entry, decode_snapshot, encode_entry};
use crate::store::{Entry, Store};
use crate::tls::{InterNodeStream, connect_internode};

const REPLICA_ACK_TTL: Duration = Duration::from_secs(30);
static REPL_ID_SEQ: AtomicU64 = AtomicU64::new(1);

fn generate_repl_id() -> String {
    use sha1::{Digest, Sha1};
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let pid = std::process::id();
    let seq = REPL_ID_SEQ.fetch_add(1, Ordering::Relaxed);
    let mut hasher = Sha1::new();
    hasher.update(format!("kvns-repl-{pid}-{nanos}-{seq}"));
    let digest = hasher.finalize();
    let mut out = String::with_capacity(32);
    for b in &digest[..16] {
        out.push_str(&format!("{b:02x}"));
    }
    out
}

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
    repl_id: RwLock<String>,
    has_subscribers: AtomicBool,
    backlog: Mutex<VecDeque<(u64, ReplicationOp)>>,
    backlog_bytes: AtomicUsize,
    backlog_max_bytes: AtomicUsize,
    backlog_max_ops: AtomicUsize,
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
            repl_id: RwLock::new(generate_repl_id()),
            has_subscribers: AtomicBool::new(false),
            backlog: Mutex::new(VecDeque::new()),
            backlog_bytes: AtomicUsize::new(0),
            backlog_max_bytes: AtomicUsize::new(DEFAULT_REPL_BACKLOG_MAX_BYTES),
            backlog_max_ops: AtomicUsize::new(DEFAULT_REPL_BACKLOG_MAX_OPS),
            notify: Arc::new(Notify::new()),
            ack_notify: Arc::new(Notify::new()),
            replica_acks: Mutex::new(HashMap::new()),
            role: RwLock::new(RoleInfo::Master { offset: 0 }),
            cancel_tx: Mutex::new(None),
            last_save_unix: AtomicU64::new(0),
            backup_path: RwLock::new(None),
        }
    }

    pub fn configure_backlog(&self, max_bytes: usize, max_ops: usize) {
        self.backlog_max_bytes.store(max_bytes, Ordering::Relaxed);
        self.backlog_max_ops
            .store(max_ops.max(1), Ordering::Relaxed);
    }

    pub fn repl_id(&self) -> String {
        self.repl_id.read().clone()
    }

    pub fn backlog_bytes(&self) -> usize {
        self.backlog_bytes.load(Ordering::Relaxed)
    }

    pub fn backlog_ops(&self) -> usize {
        self.backlog.lock().len()
    }

    pub fn connected_replicas_count(&self) -> usize {
        let now = Instant::now();
        let mut acks = self.replica_acks.lock();
        acks.retain(|_, (_, ts)| now.duration_since(*ts) <= REPLICA_ACK_TTL);
        acks.len()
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
        let max_bytes = self.backlog_max_bytes.load(Ordering::Relaxed);
        let max_ops = self.backlog_max_ops.load(Ordering::Relaxed).max(1);
        let mut q = self.backlog.lock();
        q.push_back((offset, op));
        let mut cur = self
            .backlog_bytes
            .load(Ordering::Relaxed)
            .saturating_add(added);
        while q.len() > 1 && (q.len() > max_ops || (max_bytes > 0 && cur > max_bytes)) {
            if let Some((_, old)) = q.pop_front() {
                cur = cur.saturating_sub(old.approx_bytes());
            }
        }
        let ops_len = q.len();
        self.backlog_bytes.store(cur, Ordering::Relaxed);
        drop(q);
        metrics::gauge!("kvns_replication_backlog_bytes").set(cur as f64);
        metrics::gauge!("kvns_replication_backlog_ops").set(ops_len as f64);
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

    pub fn delta_since(
        &self,
        since_offset: u64,
        client_repl_id: Option<&str>,
    ) -> Option<(u64, String, Vec<ReplicationOp>)> {
        let current_repl_id = self.repl_id.read().clone();
        if let Some(cid) = client_repl_id
            && !cid.is_empty()
            && cid != current_repl_id
        {
            return None;
        }
        let current = self.current_offset();
        if since_offset == current {
            return Some((current, current_repl_id, Vec::new()));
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
        Some((last_offset, current_repl_id, ops))
    }

    pub fn promote_to_master(&self) {
        if let Some(tx) = self.cancel_tx.lock().take() {
            let _ = tx.send(true);
        }
        *self.repl_id.write() = generate_repl_id();
        {
            let mut q = self.backlog.lock();
            q.clear();
            self.backlog_bytes.store(0, Ordering::Relaxed);
        }
        let off = self.current_offset();
        *self.role.write() = RoleInfo::Master { offset: off };
        metrics::gauge!("kvns_replication_connected").set(0.0);
        metrics::gauge!("kvns_replication_backlog_bytes").set(0.0);
        metrics::gauge!("kvns_replication_backlog_ops").set(0.0);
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
    let mut repl_id = String::new();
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
            let sync_cmd = if repl_id.is_empty() {
                encode_resp_cmd(&[b"KVNS.SYNC", off_str.as_bytes(), replica_id.as_bytes()])
            } else {
                encode_resp_cmd(&[
                    b"KVNS.SYNC",
                    off_str.as_bytes(),
                    replica_id.as_bytes(),
                    repl_id.as_bytes(),
                ])
            };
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
            let reply_repl_id = items.get(3).and_then(|v| match v {
                RespVal::Bulk(Some(b)) => std::str::from_utf8(b).ok().map(str::to_owned),
                _ => None,
            });

            if kind == b"FULL" {
                let RespVal::Bulk(Some(snap_bytes)) = &items[2] else {
                    break;
                };
                if let Ok(entries) = decode_snapshot(snap_bytes) {
                    store.replace_all_from_replication(entries);
                    offset = new_off;
                    if let Some(id) = reply_repl_id {
                        repl_id = id;
                    }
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
                if let Some(id) = reply_repl_id {
                    repl_id = id;
                }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backlog_evicts_by_op_limit() {
        let repl = ReplicationState::new();
        repl.enable_backlog();
        repl.configure_backlog(0, 3);
        let id = repl.repl_id();

        for i in 0..5 {
            let entry = Entry::new(format!("val-{i}").into_bytes(), None);
            repl.record_put("default", &format!("k{i}"), &entry);
        }

        assert_eq!(repl.backlog_ops(), 3);
        assert!(repl.delta_since(1, Some(&id)).is_none());
        let (last_off, returned_id, ops) = repl.delta_since(2, Some(&id)).expect("delta available");
        assert_eq!(last_off, 5);
        assert_eq!(returned_id, id);
        assert_eq!(ops.len(), 3);
    }

    #[test]
    fn backlog_evicts_by_byte_limit_preserving_latest() {
        let repl = ReplicationState::new();
        repl.enable_backlog();
        repl.configure_backlog(256, 100);
        let id = repl.repl_id();

        for i in 0..5 {
            let entry = Entry::new(vec![b'x'; 200], None);
            repl.record_put("default", &format!("k{i}"), &entry);
        }

        assert_eq!(repl.backlog_ops(), 1);
        assert!(repl.delta_since(3, Some(&id)).is_none());
        let (last_off, _, ops) = repl.delta_since(4, Some(&id)).expect("latest op retained");
        assert_eq!(last_off, 5);
        assert_eq!(ops.len(), 1);
    }

    #[test]
    fn repl_id_mismatch_forces_full_sync_and_promote_rotates_id() {
        let repl = ReplicationState::new();
        repl.enable_backlog();
        let initial_id = repl.repl_id();
        let entry = Entry::new(b"hello".to_vec(), None);
        repl.record_put("default", "k1", &entry);

        assert!(repl.delta_since(0, Some(&initial_id)).is_some());
        assert!(repl.delta_since(0, Some("wrong-timeline-id")).is_none());

        repl.promote_to_master();
        let rotated_id = repl.repl_id();
        assert_ne!(initial_id, rotated_id);
        assert_eq!(repl.backlog_ops(), 0);
        assert_eq!(repl.backlog_bytes(), 0);
        assert!(repl.delta_since(1, Some(&initial_id)).is_none());
    }
}
