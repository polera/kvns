use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::fmt::Debug;
use std::fs;
use std::io::{self, Cursor};
use std::ops::{Bound, RangeBounds};
use std::path::Path;
use std::sync::Arc;

use bincode::Options;
use fjall::{
    Database, Keyspace, KeyspaceCreateOptions, OwnedWriteBatch, PersistMode, Readable, Slice,
};
use openraft::storage::{LogFlushed, RaftLogStorage, RaftStateMachine};
use openraft::{
    BasicNode, Entry, EntryPayload, ErrorSubject, ErrorVerb, LogId, LogState, RaftLogReader,
    RaftSnapshotBuilder, Snapshot, SnapshotMeta, StorageError, StoredMembership, Vote,
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use sha2::{Digest, Sha256};
use tokio::sync::Mutex;

use super::{ExpireCondition, Request, Response, TypeConfig, now_ms};

const META: &str = "meta-v1";
const LOGS: &str = "logs-v1";
const VALUES: &str = "values-v1";
const SNAPSHOTS: &str = "snapshots-v1";
const IDENTITY: &[u8] = b"identity";
const VOTE: &[u8] = b"vote";
const COMMITTED: &[u8] = b"committed";
const PURGED: &[u8] = b"purged";
const APPLIED: &[u8] = b"applied";
const SNAPSHOT: &[u8] = b"snapshot";
const KEY_PREFIX: u8 = 0;
const EXPIRY_PREFIX: u8 = 1;
const SNAPSHOT_VERSION: u8 = 1;
const SNAPSHOT_CHUNK_SIZE: usize = 1024 * 1024;

type LogEntry = Entry<TypeConfig>;
type Membership = StoredMembership<u64, BasicNode>;
type Meta = SnapshotMeta<u64, BasicNode>;
type RaftError = StorageError<u64>;

struct Store {
    meta: Keyspace,
    logs: Keyspace,
    values: Keyspace,
    snapshots: Keyspace,
    db: Database,
    log_writer: Arc<Mutex<()>>,
    state_writer: Arc<Mutex<()>>,
    snapshot_writer: Arc<Mutex<()>>,
}

#[derive(Clone)]
pub(super) struct LogStore(Arc<Store>);

#[derive(Clone)]
pub(super) struct StateMachine(Arc<Store>);

pub(super) struct SnapshotBuilder {
    store: Arc<Store>,
    view: fjall::Snapshot,
}

#[derive(Default, Serialize, Deserialize)]
struct AppliedState {
    log_id: Option<LogId<u64>>,
    membership: Membership,
}

#[derive(Serialize, Deserialize)]
struct SnapshotHeader {
    version: u8,
    applied: AppliedState,
}

#[derive(Serialize, Deserialize)]
struct SnapshotRecord {
    meta: Meta,
    length: u64,
}

fn invalid_data(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

fn codec() -> impl Options {
    bincode::DefaultOptions::new().with_fixint_encoding()
}

fn encode(value: &impl Serialize) -> io::Result<Vec<u8>> {
    let bytes = codec().serialize(value).map_err(io::Error::other)?;
    validate_value_size(&bytes)?;
    Ok(bytes)
}

fn decode<T: DeserializeOwned>(bytes: &[u8]) -> io::Result<T> {
    codec()
        .deserialize(bytes)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
}

fn encode_into(output: &mut Vec<u8>, value: &impl Serialize) -> io::Result<()> {
    codec()
        .serialize_into(output, value)
        .map_err(io::Error::other)
}

fn decode_next<T: DeserializeOwned>(input: &mut Cursor<&[u8]>) -> io::Result<T> {
    let remaining = input.get_ref().len() as u64 - input.position();
    codec()
        .with_limit(remaining)
        .deserialize_from(input)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
}

fn validate_value_size(value: &[u8]) -> io::Result<()> {
    if u32::try_from(value.len()).is_err() {
        return Err(invalid_data(
            "Raft storage value exceeds the Fjall size limit",
        ));
    }
    Ok(())
}

fn read_meta<T: DeserializeOwned>(
    view: &fjall::Snapshot,
    meta: &Keyspace,
    key: &[u8],
) -> io::Result<Option<T>> {
    view.get(meta, key)
        .map_err(io::Error::other)?
        .map(|bytes| decode(&bytes))
        .transpose()
}

fn durable_batch(db: &Database) -> OwnedWriteBatch {
    db.batch().durability(Some(PersistMode::SyncAll))
}

fn sync_directory(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    fs::File::open(path)?.sync_all()?;
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

fn parent_directory(path: &Path) -> Option<&Path> {
    path.parent().map(|parent| {
        if parent.as_os_str().is_empty() {
            Path::new(".")
        } else {
            parent
        }
    })
}

pub(super) fn create_directory(path: &Path) -> io::Result<()> {
    match fs::create_dir(path) {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
            if path.is_dir() {
                return Ok(());
            }
            return Err(error);
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            let Some(parent) = parent_directory(path) else {
                return Err(error);
            };
            create_directory(parent)?;
            fs::create_dir(path)?;
        }
        Err(error) => return Err(error),
    }
    if let Some(parent) = parent_directory(path) {
        sync_directory(parent)?;
    }
    Ok(())
}

pub(super) fn open(path: &Path, identity: &[u8]) -> io::Result<(LogStore, StateMachine)> {
    if path.as_os_str().is_empty() || identity.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "Raft requires a storage directory and identity",
        ));
    }
    validate_value_size(identity)?;
    create_directory(path)?;
    for entry in fs::read_dir(path)? {
        let entry = entry?;
        if entry.file_name() != "db" || !entry.file_type()?.is_dir() {
            return Err(invalid_data(
                "Raft requires a dedicated directory without legacy data",
            ));
        }
    }

    let db_path = path.join("db");
    create_directory(&db_path)?;
    let db = Database::builder(&db_path)
        .open()
        .map_err(io::Error::other)?;
    let names = db.list_keyspace_names();
    if names
        .iter()
        .any(|name| ![META, LOGS, VALUES, SNAPSHOTS].contains(&name.as_ref()))
    {
        return Err(invalid_data(
            "unexpected keyspaces in Raft storage directory",
        ));
    }

    let meta = db
        .keyspace(META, KeyspaceCreateOptions::default)
        .map_err(io::Error::other)?;
    let binding = meta.get(IDENTITY).map_err(io::Error::other)?;
    if let Some(stored) = &binding {
        if &stored[..] != identity {
            return Err(invalid_data(
                "Raft storage identity does not match this configuration",
            ));
        }
        if names.len() != 4 {
            return Err(invalid_data("Raft storage is missing required keyspaces"));
        }
    }

    let large_values =
        || KeyspaceCreateOptions::default().with_kv_separation(Some(Default::default()));
    let logs = db.keyspace(LOGS, large_values).map_err(io::Error::other)?;
    let values = db
        .keyspace(VALUES, large_values)
        .map_err(io::Error::other)?;
    let snapshots = db
        .keyspace(SNAPSHOTS, large_values)
        .map_err(io::Error::other)?;
    if binding.is_none() {
        for keyspace in [&meta, &logs, &values, &snapshots] {
            if let Some(first) = keyspace.iter().next() {
                first.key().map_err(io::Error::other)?;
                return Err(invalid_data(
                    "Raft storage contains data without an identity",
                ));
            }
        }
        sync_directory(&db_path.join("keyspaces"))?;
        let mut batch = durable_batch(&db);
        batch.insert(&meta, IDENTITY, identity);
        batch.commit().map_err(io::Error::other)?;
    }
    sync_directory(path)?;
    if let Some(parent) = parent_directory(path) {
        sync_directory(parent)?;
    }

    let store = Arc::new(Store {
        meta,
        logs,
        values,
        snapshots,
        db,
        log_writer: Arc::new(Mutex::new(())),
        state_writer: Arc::new(Mutex::new(())),
        snapshot_writer: Arc::new(Mutex::new(())),
    });
    Ok((LogStore(store.clone()), StateMachine(store)))
}

async fn blocking<T: Send + 'static>(
    task: impl FnOnce() -> io::Result<T> + Send + 'static,
) -> io::Result<T> {
    tokio::task::spawn_blocking(task)
        .await
        .map_err(io::Error::other)?
}

#[allow(clippy::result_large_err)]
async fn storage_io<T: Send + 'static>(
    subject: ErrorSubject<u64>,
    verb: ErrorVerb,
    task: impl FnOnce() -> io::Result<T> + Send + 'static,
) -> Result<T, RaftError> {
    blocking(task)
        .await
        .map_err(|error| RaftError::from_io_error(subject, verb, error))
}

fn decode_log(guard: fjall::Guard) -> io::Result<LogEntry> {
    let (key, value) = guard.into_inner().map_err(io::Error::other)?;
    let log: LogEntry = decode(&value)?;
    if key[..] != log.log_id.index.to_be_bytes() {
        return Err(invalid_data("Raft log key does not match its log index"));
    }
    Ok(log)
}

impl Store {
    fn log_state(&self, view: &fjall::Snapshot) -> io::Result<LogState<TypeConfig>> {
        let last_purged_log_id: Option<LogId<u64>> = read_meta(view, &self.meta, PURGED)?;
        let last_log = view
            .last_key_value(&self.logs)
            .map(decode_log)
            .transpose()?;
        if let (Some(last_log), Some(purged)) = (&last_log, last_purged_log_id)
            && last_log.log_id.index <= purged.index
        {
            return Err(invalid_data("Raft log contains purged entries"));
        }
        Ok(LogState {
            last_purged_log_id,
            last_log_id: last_log.map(|entry| entry.log_id).or(last_purged_log_id),
        })
    }

    fn append(&self, entries: Vec<LogEntry>) -> io::Result<()> {
        if entries.is_empty() {
            return Ok(());
        }
        let state = self.log_state(&self.db.snapshot())?;
        let mut last = state.last_log_id;
        let mut batch = durable_batch(&self.db);
        for entry in entries {
            let log_id = entry.log_id;
            if state
                .last_purged_log_id
                .is_some_and(|purged| log_id.index < purged.index)
            {
                continue;
            }
            if let Some(previous) = last
                && previous.index.checked_add(1) != Some(log_id.index)
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("Raft log append is not consecutive: {previous} before {log_id}"),
                ));
            }
            batch.insert(&self.logs, log_id.index.to_be_bytes(), encode(&entry)?);
            last = Some(log_id);
        }
        batch.commit().map_err(io::Error::other)
    }

    fn write_meta(&self, key: &[u8], value: &impl Serialize) -> io::Result<()> {
        let mut batch = durable_batch(&self.db);
        batch.insert(&self.meta, key, encode(value)?);
        batch.commit().map_err(io::Error::other)
    }

    fn applied_state(&self, view: &fjall::Snapshot) -> io::Result<AppliedState> {
        Ok(read_meta(view, &self.meta, APPLIED)?.unwrap_or_default())
    }
}

fn index_range<R: RangeBounds<u64>>(range: R) -> Option<(u64, u64)> {
    let first = match range.start_bound() {
        Bound::Included(index) => *index,
        Bound::Excluded(index) => index.checked_add(1)?,
        Bound::Unbounded => 0,
    };
    let last = match range.end_bound() {
        Bound::Included(index) => *index,
        Bound::Excluded(index) => index.checked_sub(1)?,
        Bound::Unbounded => u64::MAX,
    };
    (first <= last).then_some((first, last))
}

impl RaftLogReader<TypeConfig> for LogStore {
    async fn try_get_log_entries<R: RangeBounds<u64> + Clone + Debug + Send>(
        &mut self,
        range: R,
    ) -> Result<Vec<LogEntry>, RaftError> {
        let Some((first, last)) = index_range(range) else {
            return Ok(Vec::new());
        };
        let store = self.0.clone();
        storage_io(ErrorSubject::Logs, ErrorVerb::Read, move || {
            store
                .db
                .snapshot()
                .range(&store.logs, first.to_be_bytes()..=last.to_be_bytes())
                .map(decode_log)
                .collect()
        })
        .await
    }
}

impl RaftLogStorage<TypeConfig> for LogStore {
    type LogReader = Self;

    async fn get_log_state(&mut self) -> Result<LogState<TypeConfig>, RaftError> {
        let store = self.0.clone();
        storage_io(ErrorSubject::Logs, ErrorVerb::Read, move || {
            store.log_state(&store.db.snapshot())
        })
        .await
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &Vote<u64>) -> Result<(), RaftError> {
        let vote = *vote;
        let store = self.0.clone();
        let guard = store.log_writer.clone().lock_owned().await;
        storage_io(ErrorSubject::Vote, ErrorVerb::Write, move || {
            let _guard = guard;
            store.write_meta(VOTE, &vote)
        })
        .await
    }

    async fn read_vote(&mut self) -> Result<Option<Vote<u64>>, RaftError> {
        let store = self.0.clone();
        storage_io(ErrorSubject::Vote, ErrorVerb::Read, move || {
            read_meta(&store.db.snapshot(), &store.meta, VOTE)
        })
        .await
    }

    async fn save_committed(&mut self, committed: Option<LogId<u64>>) -> Result<(), RaftError> {
        let store = self.0.clone();
        let guard = store.log_writer.clone().lock_owned().await;
        storage_io(ErrorSubject::Logs, ErrorVerb::Write, move || {
            let _guard = guard;
            store.write_meta(COMMITTED, &committed)
        })
        .await
    }

    async fn read_committed(&mut self) -> Result<Option<LogId<u64>>, RaftError> {
        let store = self.0.clone();
        storage_io(ErrorSubject::Logs, ErrorVerb::Read, move || {
            Ok(read_meta(&store.db.snapshot(), &store.meta, COMMITTED)?.flatten())
        })
        .await
    }

    async fn append<I>(
        &mut self,
        entries: I,
        callback: LogFlushed<TypeConfig>,
    ) -> Result<(), RaftError>
    where
        I: IntoIterator<Item = LogEntry> + Send,
        I::IntoIter: Send,
    {
        let entries = entries.into_iter().collect();
        let store = self.0.clone();
        let guard = store.log_writer.clone().lock_owned().await;
        let result = blocking(move || {
            let _guard = guard;
            store.append(entries)
        })
        .await;
        match result {
            Ok(()) => {
                callback.log_io_completed(Ok(()));
                Ok(())
            }
            Err(error) => {
                let raft_error = RaftError::from_io_error(
                    ErrorSubject::Logs,
                    ErrorVerb::Write,
                    io::Error::new(error.kind(), error.to_string()),
                );
                callback.log_io_completed(Err(error));
                Err(raft_error)
            }
        }
    }

    async fn truncate(&mut self, log_id: LogId<u64>) -> Result<(), RaftError> {
        let store = self.0.clone();
        let guard = store.log_writer.clone().lock_owned().await;
        storage_io(ErrorSubject::Log(log_id), ErrorVerb::Delete, move || {
            let _guard = guard;
            let view = store.db.snapshot();
            let mut batch = durable_batch(&store.db);
            for item in view.range(&store.logs, log_id.index.to_be_bytes()..) {
                batch.remove(&store.logs, item.key().map_err(io::Error::other)?);
            }
            batch.commit().map_err(io::Error::other)
        })
        .await
    }

    async fn purge(&mut self, log_id: LogId<u64>) -> Result<(), RaftError> {
        let store = self.0.clone();
        let guard = store.log_writer.clone().lock_owned().await;
        storage_io(ErrorSubject::Log(log_id), ErrorVerb::Delete, move || {
            let _guard = guard;
            let view = store.db.snapshot();
            if let Some(previous) = read_meta::<LogId<u64>>(&view, &store.meta, PURGED)? {
                if previous.index == log_id.index && previous != log_id {
                    return Err(invalid_data("Raft purge conflicts with the purged log ID"));
                }
                if previous.index >= log_id.index {
                    return Ok(());
                }
            }
            let mut batch = durable_batch(&store.db);
            for item in view.range(&store.logs, ..=log_id.index.to_be_bytes()) {
                batch.remove(&store.logs, item.key().map_err(io::Error::other)?);
            }
            batch.insert(&store.meta, PURGED, encode(&log_id)?);
            batch.commit().map_err(io::Error::other)
        })
        .await
    }
}

fn value_key(mut key: Vec<u8>) -> io::Result<Vec<u8>> {
    if key.len() >= usize::from(u16::MAX) {
        return Err(invalid_data(
            "Raft storage key exceeds the Fjall size limit",
        ));
    }
    key.insert(0, KEY_PREFIX);
    Ok(key)
}

struct ApplyBatch<'a> {
    view: fjall::Snapshot,
    values: &'a Keyspace,
    changes: BTreeMap<Vec<u8>, Option<Slice>>,
}

impl ApplyBatch<'_> {
    fn get(&self, key: &[u8]) -> io::Result<Option<Slice>> {
        match self.changes.get(key) {
            Some(value) => Ok(value.clone()),
            None => self.view.get(self.values, key).map_err(io::Error::other),
        }
    }

    fn set(&mut self, key: Vec<u8>, value: Vec<u8>) -> io::Result<()> {
        validate_value_size(&value)?;
        self.changes.insert(key, Some(value.into()));
        Ok(())
    }

    fn deadline(&self, key: &[u8]) -> io::Result<Option<u64>> {
        self.get(&expiry_key(key))?
            .map(|bytes| decode(&bytes))
            .transpose()
    }

    fn live(&self, key: &[u8], now: u64) -> io::Result<Option<Slice>> {
        if self.deadline(key)?.is_some_and(|deadline| deadline <= now) {
            return Ok(None);
        }
        self.get(key)
    }

    fn set_deadline(&mut self, key: &[u8], deadline: Option<u64>) {
        self.changes.insert(
            expiry_key(key),
            deadline.map(|ms| ms.to_le_bytes().to_vec().into()),
        );
    }

    fn remove(&mut self, key: Vec<u8>) {
        self.set_deadline(&key, None);
        self.changes.insert(key, None);
    }

    fn delete(&mut self, key: Vec<u8>, now: u64) -> io::Result<i64> {
        let present = self.live(&key, now)?.is_some();
        self.remove(key);
        Ok(i64::from(present))
    }

    fn apply(&mut self, request: Request) -> io::Result<Response> {
        match request {
            Request::Timed(now, request) => self.apply_at(*request, now),
            request => self.apply_at(request, 0),
        }
    }

    fn apply_at(&mut self, request: Request, now: u64) -> io::Result<Response> {
        match request {
            Request::Get(key) => Ok(Response::Value(
                self.live(&value_key(key)?, now)?
                    .map(|value| value.to_vec()),
            )),
            Request::Set(key, value) => {
                let key = value_key(key)?;
                self.set_deadline(&key, None);
                self.set(key, value)?;
                Ok(Response::Ok)
            }
            Request::SetOptions(key, value, options) => {
                let key = value_key(key)?;
                let previous = self.live(&key, now)?;
                let reply = || Response::Value(previous.as_ref().map(|value| value.to_vec()));
                if (options.nx && previous.is_some()) || (options.xx && previous.is_none()) {
                    return Ok(if options.get {
                        reply()
                    } else {
                        Response::Value(None)
                    });
                }
                let deadline = if options.keep_ttl && previous.is_some() {
                    self.deadline(&key)?
                } else {
                    options.deadline
                };
                if deadline.is_some_and(|deadline| deadline <= now) {
                    self.remove(key);
                } else {
                    self.set_deadline(&key, deadline);
                    self.set(key, value)?;
                }
                Ok(if options.get { reply() } else { Response::Ok })
            }
            Request::Expire(key, deadline, condition) => {
                let key = value_key(key)?;
                if self.live(&key, now)?.is_none() {
                    return Ok(Response::Integer(0));
                }
                let current = self.deadline(&key)?;
                let matched = match condition {
                    ExpireCondition::Always => true,
                    ExpireCondition::Nx => current.is_none(),
                    ExpireCondition::Xx => current.is_some(),
                    ExpireCondition::Gt => current.is_some_and(|current| deadline > current),
                    ExpireCondition::Lt => current.is_none_or(|current| deadline < current),
                };
                if matched {
                    if deadline <= now {
                        self.remove(key);
                    } else {
                        self.set_deadline(&key, Some(deadline));
                    }
                }
                Ok(Response::Integer(i64::from(matched)))
            }
            Request::Del(key) => Ok(Response::Integer(self.delete(value_key(key)?, now)?)),
            Request::DelMany(keys) => {
                let mut count = 0;
                for key in keys {
                    count += self.delete(value_key(key)?, now)?;
                }
                Ok(Response::Integer(count))
            }
            Request::Timed(..) => Err(invalid_data("nested timed Raft request")),
            Request::IncrBy(key, delta) => {
                let key = value_key(key)?;
                let current = match self.live(&key, now)? {
                    Some(value) => std::str::from_utf8(&value)
                        .ok()
                        .and_then(|s| s.parse::<i64>().ok()),
                    None => Some(0),
                };
                match current.and_then(|current| current.checked_add(delta)) {
                    Some(value) => {
                        if self.deadline(&key)?.is_some_and(|deadline| deadline <= now) {
                            self.set_deadline(&key, None);
                        }
                        self.set(key, value.to_string().into_bytes())?;
                        Ok(Response::Integer(value))
                    }
                    None => Ok(Response::InvalidInteger),
                }
            }
            Request::Cas(key, expected, value) => {
                let key = value_key(key)?;
                let matched = self.live(&key, now)?.as_deref() == expected.as_deref();
                if matched {
                    self.set_deadline(&key, None);
                    self.set(key, value)?;
                }
                Ok(Response::Integer(i64::from(matched)))
            }
        }
    }
}

fn expiry_key(key: &[u8]) -> Vec<u8> {
    let mut expiry = key.to_vec();
    expiry[0] = EXPIRY_PREFIX;
    expiry
}

fn snapshot_deadline(
    view: &fjall::Snapshot,
    values: &Keyspace,
    key: &[u8],
) -> io::Result<Option<u64>> {
    view.get(values, expiry_key(key))
        .map_err(io::Error::other)?
        .map(|bytes| decode(&bytes))
        .transpose()
}

impl StateMachine {
    pub(super) async fn scan(
        &self,
        prefix: Vec<u8>,
        cursor: usize,
        count: usize,
        pattern: Option<Vec<u8>>,
        strings: bool,
    ) -> io::Result<(usize, Vec<Vec<u8>>)> {
        let store = self.0.clone();
        blocking(move || {
            if !strings {
                return Ok((0, Vec::new()));
            }
            let prefix = value_key(prefix)?;
            let view = store.db.snapshot();
            let now = now_ms();
            let mut page = view.prefix(&store.values, &prefix).skip(cursor);
            let mut keys = Vec::new();
            for _ in 0..count {
                let Some(item) = page.next() else {
                    return Ok((0, keys));
                };
                let key = item.key().map_err(io::Error::other)?;
                let display = &key[prefix.len()..];
                if pattern
                    .as_ref()
                    .is_none_or(|p| crate::commands::glob_match(p, display))
                    && snapshot_deadline(&view, &store.values, &key)?
                        .is_none_or(|deadline| deadline > now)
                {
                    keys.push(display.to_vec());
                }
            }
            let next = if page.next().is_some() {
                cursor.saturating_add(count)
            } else {
                0
            };
            Ok((next, keys))
        })
        .await
    }

    pub(super) async fn get(&self, key: Vec<u8>) -> io::Result<Option<Slice>> {
        let store = self.0.clone();
        blocking(move || {
            let key = value_key(key)?;
            let view = store.db.snapshot();
            if snapshot_deadline(&view, &store.values, &key)?
                .is_some_and(|deadline| deadline <= now_ms())
            {
                return Ok(None);
            }
            view.get(&store.values, key).map_err(io::Error::other)
        })
        .await
    }
}

impl RaftStateMachine<TypeConfig> for StateMachine {
    type SnapshotBuilder = SnapshotBuilder;

    async fn applied_state(&mut self) -> Result<(Option<LogId<u64>>, Membership), RaftError> {
        let store = self.0.clone();
        storage_io(ErrorSubject::StateMachine, ErrorVerb::Read, move || {
            let state = store.applied_state(&store.db.snapshot())?;
            Ok((state.log_id, state.membership))
        })
        .await
    }

    async fn apply<I>(&mut self, entries: I) -> Result<Vec<Response>, RaftError>
    where
        I: IntoIterator<Item = LogEntry> + Send,
        I::IntoIter: Send,
    {
        let entries: Vec<_> = entries.into_iter().collect();
        let Some(last) = entries.last() else {
            return Ok(Vec::new());
        };
        let subject = ErrorSubject::Apply(last.log_id);
        let store = self.0.clone();
        let guard = store.state_writer.clone().lock_owned().await;
        storage_io(subject, ErrorVerb::Write, move || {
            let _guard = guard;
            let view = store.db.snapshot();
            let mut applied = store.applied_state(&view)?;
            let mut pending = ApplyBatch {
                view,
                values: &store.values,
                changes: BTreeMap::new(),
            };
            let mut replies = Vec::with_capacity(entries.len());
            for entry in entries {
                if applied
                    .log_id
                    .is_some_and(|id| id.index >= entry.log_id.index)
                {
                    return Err(invalid_data(
                        "Raft state machine cannot apply an old log index",
                    ));
                }
                applied.log_id = Some(entry.log_id);
                let response = match entry.payload {
                    EntryPayload::Blank => Response::Ok,
                    EntryPayload::Normal(request) => pending.apply(request)?,
                    EntryPayload::Membership(membership) => {
                        applied.membership = Membership::new(applied.log_id, membership);
                        Response::Ok
                    }
                };
                replies.push(response);
            }
            let mut batch = durable_batch(&store.db);
            for (key, value) in pending.changes {
                match value {
                    Some(value) => batch.insert(&store.values, key, value),
                    None => batch.remove(&store.values, key),
                }
            }
            batch.insert(&store.meta, APPLIED, encode(&applied)?);
            batch.commit().map_err(io::Error::other)?;
            Ok(replies)
        })
        .await
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        SnapshotBuilder {
            store: self.0.clone(),
            view: self.0.db.snapshot(),
        }
    }

    async fn begin_receiving_snapshot(&mut self) -> Result<Box<Cursor<Vec<u8>>>, RaftError> {
        Ok(Box::new(Cursor::new(Vec::new())))
    }

    async fn install_snapshot(
        &mut self,
        meta: &Meta,
        snapshot: Box<Cursor<Vec<u8>>>,
    ) -> Result<(), RaftError> {
        let subject = ErrorSubject::Snapshot(Some(meta.signature()));
        let meta = meta.clone();
        let store = self.0.clone();
        let state_guard = store.state_writer.clone().lock_owned().await;
        let snapshot_guard = store.snapshot_writer.clone().lock_owned().await;
        storage_io(subject, ErrorVerb::Write, move || {
            let (_state_guard, _snapshot_guard) = (state_guard, snapshot_guard);
            store.install_snapshot(&meta, snapshot.into_inner())
        })
        .await
    }

    async fn get_current_snapshot(&mut self) -> Result<Option<Snapshot<TypeConfig>>, RaftError> {
        let store = self.0.clone();
        storage_io(ErrorSubject::Snapshot(None), ErrorVerb::Read, move || {
            let view = store.db.snapshot();
            read_meta(&view, &store.meta, SNAPSHOT)?
                .map(|record| store.read_snapshot(&view, record))
                .transpose()
        })
        .await
    }
}

fn snapshot_id(bytes: &[u8]) -> String {
    format!("kvns-v1:{:x}", Sha256::digest(bytes))
}

fn snapshot(meta: Meta, bytes: Vec<u8>) -> Snapshot<TypeConfig> {
    Snapshot {
        meta,
        snapshot: Box::new(Cursor::new(bytes)),
    }
}

fn log_index(log_id: Option<LogId<u64>>) -> Option<u64> {
    log_id.map(|id| id.index)
}

impl RaftSnapshotBuilder<TypeConfig> for SnapshotBuilder {
    async fn build_snapshot(&mut self) -> Result<Snapshot<TypeConfig>, RaftError> {
        let store = self.store.clone();
        let view = self.view.clone();
        let guard = store.snapshot_writer.clone().lock_owned().await;
        storage_io(ErrorSubject::Snapshot(None), ErrorVerb::Write, move || {
            let _guard = guard;
            store.build_snapshot(&view)
        })
        .await
    }
}

impl Store {
    fn build_snapshot(&self, view: &fjall::Snapshot) -> io::Result<Snapshot<TypeConfig>> {
        let applied = self.applied_state(view)?;
        let current = self.db.snapshot();
        if let Some(record) = read_meta::<SnapshotRecord>(&current, &self.meta, SNAPSHOT)?
            && log_index(record.meta.last_log_id) >= log_index(applied.log_id)
        {
            return self.read_snapshot(&current, record);
        }
        let mut bytes = Vec::new();
        let header = SnapshotHeader {
            version: SNAPSHOT_VERSION,
            applied,
        };
        encode_into(&mut bytes, &header)?;
        for item in view.iter(&self.values) {
            let (key, value) = item.into_inner().map_err(io::Error::other)?;
            encode_into(&mut bytes, &(&key[..], &value[..]))?;
        }
        let meta = Meta {
            last_log_id: header.applied.log_id,
            last_membership: header.applied.membership,
            snapshot_id: snapshot_id(&bytes),
        };
        let mut batch = durable_batch(&self.db);
        self.write_snapshot(&mut batch, &meta, &bytes)?;
        batch.commit().map_err(io::Error::other)?;
        Ok(snapshot(meta, bytes))
    }

    fn write_snapshot(
        &self,
        batch: &mut OwnedWriteBatch,
        meta: &Meta,
        bytes: &[u8],
    ) -> io::Result<()> {
        let length = bytes.len() as u64;
        let chunks = bytes.chunks(SNAPSHOT_CHUNK_SIZE);
        for item in self.snapshots.range((chunks.len() as u64).to_be_bytes()..) {
            batch.remove(&self.snapshots, item.key().map_err(io::Error::other)?);
        }
        for (index, chunk) in chunks.enumerate() {
            batch.insert(&self.snapshots, (index as u64).to_be_bytes(), chunk);
        }
        let record = SnapshotRecord {
            meta: meta.clone(),
            length,
        };
        batch.insert(&self.meta, SNAPSHOT, encode(&record)?);
        Ok(())
    }

    fn read_snapshot(
        &self,
        view: &fjall::Snapshot,
        record: SnapshotRecord,
    ) -> io::Result<Snapshot<TypeConfig>> {
        let mut bytes = Vec::new();
        let mut remaining = record.length;
        for (index, item) in view.iter(&self.snapshots).enumerate() {
            let (key, chunk) = item.into_inner().map_err(io::Error::other)?;
            let expected_len = remaining.min(SNAPSHOT_CHUNK_SIZE as u64);
            if key[..] != (index as u64).to_be_bytes()
                || expected_len == 0
                || chunk.len() as u64 != expected_len
            {
                return Err(invalid_data("Raft snapshot has invalid chunks"));
            }
            bytes.extend_from_slice(&chunk);
            remaining -= expected_len;
        }
        if remaining != 0 || snapshot_id(&bytes) != record.meta.snapshot_id {
            return Err(invalid_data(
                "Raft snapshot is incomplete or has an invalid checksum",
            ));
        }
        Ok(snapshot(record.meta, bytes))
    }

    fn install_snapshot(&self, meta: &Meta, bytes: Vec<u8>) -> io::Result<()> {
        if snapshot_id(&bytes) != meta.snapshot_id {
            return Err(invalid_data("Raft snapshot checksum does not match its ID"));
        }
        let mut input = Cursor::new(bytes.as_slice());
        let header: SnapshotHeader = decode_next(&mut input)?;
        if header.version != SNAPSHOT_VERSION
            || header.applied.log_id != meta.last_log_id
            || header.applied.membership != meta.last_membership
            || log_index(*meta.last_membership.log_id()) > log_index(meta.last_log_id)
        {
            return Err(invalid_data(
                "Raft snapshot header does not match its metadata",
            ));
        }
        if meta.last_log_id.is_none() && input.position() != bytes.len() as u64 {
            return Err(invalid_data(
                "Raft snapshot has values without an applied log",
            ));
        }

        let view = self.db.snapshot();
        let applied = self.applied_state(&view)?;
        let current = log_index(applied.log_id);
        let incoming = log_index(meta.last_log_id);
        if current > incoming || (current == incoming && applied.log_id != meta.last_log_id) {
            return Err(invalid_data(
                "Raft snapshot would roll back or conflict with the applied log",
            ));
        }

        let mut batch = durable_batch(&self.db);
        let mut old_keys = view
            .iter(&self.values)
            .map(|item| item.key().map_err(io::Error::other));
        let mut next_old = old_keys.next().transpose()?;
        let mut previous = None::<Vec<u8>>;
        while input.position() < bytes.len() as u64 {
            let (key, value): (Vec<u8>, Vec<u8>) = decode_next(&mut input)?;
            if !matches!(key.first(), Some(&KEY_PREFIX | &EXPIRY_PREFIX))
                || (key[0] == EXPIRY_PREFIX && value.len() != size_of::<u64>())
                || u16::try_from(key.len()).is_err()
                || previous.as_ref().is_some_and(|last| last >= &key)
            {
                return Err(invalid_data(
                    "Raft snapshot contains invalid or unordered keys",
                ));
            }
            validate_value_size(&value)?;
            while let Some(old) = next_old.take() {
                match old.as_ref().cmp(&key) {
                    Ordering::Less => {
                        batch.remove(&self.values, old);
                        next_old = old_keys.next().transpose()?;
                    }
                    Ordering::Equal => {
                        next_old = old_keys.next().transpose()?;
                        break;
                    }
                    Ordering::Greater => {
                        next_old = Some(old);
                        break;
                    }
                }
            }
            previous = Some(key.clone());
            batch.insert(&self.values, key, value);
        }
        for key in next_old.into_iter().map(Ok).chain(old_keys) {
            batch.remove(&self.values, key?);
        }
        batch.insert(&self.meta, APPLIED, encode(&header.applied)?);
        self.write_snapshot(&mut batch, meta, &bytes)?;
        batch.commit().map_err(io::Error::other)
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};

    use openraft::CommittedLeaderId;
    use openraft::storage::RaftLogStorageExt;
    use openraft::testing::{StoreBuilder, Suite};

    use super::*;

    static DIRECTORIES: AtomicU64 = AtomicU64::new(0);

    struct TestDirectory(PathBuf);

    impl TestDirectory {
        fn new() -> Self {
            let sequence = DIRECTORIES.fetch_add(1, AtomicOrdering::Relaxed);
            let path = std::env::temp_dir().join(format!(
                "kvns-raft-storage-{}-{sequence}",
                std::process::id()
            ));
            let _ = fs::remove_dir_all(&path);
            Self(path)
        }
    }

    impl Drop for TestDirectory {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn entry(index: u64, request: Request) -> LogEntry {
        LogEntry {
            log_id: LogId::new(CommittedLeaderId::new(1, 1), index),
            payload: EntryPayload::Normal(request),
        }
    }

    struct Builder;

    impl StoreBuilder<TypeConfig, LogStore, StateMachine, TestDirectory> for Builder {
        async fn build(&self) -> Result<(TestDirectory, LogStore, StateMachine), RaftError> {
            let directory = TestDirectory::new();
            let (log, state) = open(&directory.0, b"storage-suite").map_err(|error| {
                RaftError::from_io_error(ErrorSubject::Store, ErrorVerb::Write, error)
            })?;
            Ok((directory, log, state))
        }
    }

    #[test]
    fn openraft_storage_suite() {
        Suite::<TypeConfig, LogStore, StateMachine, Builder, TestDirectory>::test_all(Builder)
            .unwrap();
    }

    #[tokio::test]
    async fn identity_recovery_and_request_semantics() {
        let directory = TestDirectory::new();
        fs::create_dir_all(&directory.0).unwrap();
        fs::write(directory.0.join("checkpoint.bin"), b"legacy").unwrap();
        assert_eq!(
            open(&directory.0, b"config").err().unwrap().kind(),
            io::ErrorKind::InvalidData
        );
        fs::remove_file(directory.0.join("checkpoint.bin")).unwrap();

        let large = (0..2 * 1024 * 1024)
            .map(|index| (index % 251) as u8)
            .collect::<Vec<_>>();
        let (mut log, mut state) = open(&directory.0, b"config").unwrap();
        log.blocking_append([
            entry(1, Request::Set(b"large".to_vec(), large.clone())),
            entry(2, Request::Set(b"counter".to_vec(), b"40".to_vec())),
        ])
        .await
        .unwrap();
        let replies = state
            .apply([
                entry(1, Request::Set(b"large".to_vec(), large.clone())),
                entry(2, Request::Set(b"counter".to_vec(), b"40".to_vec())),
                entry(3, Request::IncrBy(b"counter".to_vec(), 2)),
                entry(4, Request::Get(b"large".to_vec())),
                entry(
                    5,
                    Request::Cas(b"large".to_vec(), Some(b"wrong".to_vec()), b"bad".to_vec()),
                ),
                entry(6, Request::Cas(b"new".to_vec(), None, Vec::new())),
                entry(7, Request::Del(b"counter".to_vec())),
                entry(8, Request::Del(b"counter".to_vec())),
                entry(
                    9,
                    Request::Set(b"invalid".to_vec(), b"not-an-integer".to_vec()),
                ),
                entry(10, Request::IncrBy(b"invalid".to_vec(), 1)),
                entry(11, Request::Get(b"invalid".to_vec())),
            ])
            .await
            .unwrap();
        assert_eq!(replies[2], Response::Integer(42));
        assert_eq!(replies[3], Response::Value(Some(large.clone())));
        assert_eq!(replies[4], Response::Integer(0));
        assert_eq!(replies[5], Response::Integer(1));
        assert_eq!(replies[6], Response::Integer(1));
        assert_eq!(replies[7], Response::Integer(0));
        assert_eq!(replies[9], Response::InvalidInteger);
        assert_eq!(
            replies[10],
            Response::Value(Some(b"not-an-integer".to_vec()))
        );
        assert_eq!(
            log.get_log_state().await.unwrap().last_log_id,
            Some(entry(2, Request::Get(Vec::new())).log_id)
        );
        drop(state);
        drop(log);
        assert_eq!(
            open(&directory.0, b"different").err().unwrap().kind(),
            io::ErrorKind::InvalidData
        );

        let (mut log, mut state) = open(&directory.0, b"config").unwrap();
        assert_eq!(log.try_get_log_entries(1..3).await.unwrap().len(), 2);
        assert_eq!(state.applied_state().await.unwrap().0.unwrap().index, 11);
        let recovered = state
            .apply([entry(12, Request::Get(b"large".to_vec()))])
            .await
            .unwrap();
        assert_eq!(recovered, vec![Response::Value(Some(large))]);
    }

    #[tokio::test]
    async fn expiry_is_deterministic_and_survives_snapshot() {
        let source_dir = TestDirectory::new();
        let target_dir = TestDirectory::new();
        let (_, mut source) = open(&source_dir.0, b"config").unwrap();
        let timed = |now, request| Request::Timed(now, Box::new(request));
        let options = super::super::SetOptions {
            deadline: Some(2000),
            ..Default::default()
        };
        let replies = source
            .apply([
                entry(
                    1,
                    timed(
                        1000,
                        Request::SetOptions(b"key".to_vec(), b"old".to_vec(), options),
                    ),
                ),
                entry(
                    2,
                    timed(
                        1500,
                        Request::Expire(b"key".to_vec(), 3000, ExpireCondition::Nx),
                    ),
                ),
                entry(
                    3,
                    timed(
                        1500,
                        Request::Expire(b"key".to_vec(), 2500, ExpireCondition::Gt),
                    ),
                ),
            ])
            .await
            .unwrap();
        assert_eq!(
            replies,
            vec![Response::Ok, Response::Integer(0), Response::Integer(1)]
        );
        let snapshot = source
            .get_snapshot_builder()
            .await
            .build_snapshot()
            .await
            .unwrap();
        let (_, mut target) = open(&target_dir.0, b"config").unwrap();
        target
            .install_snapshot(&snapshot.meta, snapshot.snapshot)
            .await
            .unwrap();
        let requests = [
            entry(4, timed(2499, Request::Get(b"key".to_vec()))),
            entry(5, timed(2500, Request::Get(b"key".to_vec()))),
            entry(
                6,
                timed(
                    2500,
                    Request::SetOptions(
                        b"key".to_vec(),
                        b"new".to_vec(),
                        super::super::SetOptions {
                            nx: true,
                            ..Default::default()
                        },
                    ),
                ),
            ),
            entry(7, timed(3000, Request::Get(b"key".to_vec()))),
            entry(
                8,
                timed(
                    3000,
                    Request::DelMany(vec![b"key".to_vec(), b"key".to_vec()]),
                ),
            ),
        ];
        let expected = vec![
            Response::Value(Some(b"old".to_vec())),
            Response::Value(None),
            Response::Ok,
            Response::Value(Some(b"new".to_vec())),
            Response::Integer(1),
        ];
        assert_eq!(source.apply(requests.clone()).await.unwrap(), expected);
        assert_eq!(target.apply(requests).await.unwrap(), expected);
    }

    #[tokio::test]
    async fn snapshot_roundtrip_replacement_and_validation() {
        let source_dir = TestDirectory::new();
        let target_dir = TestDirectory::new();
        let (_, mut source) = open(&source_dir.0, b"config").unwrap();
        let large = vec![42; 2 * SNAPSHOT_CHUNK_SIZE + 37];
        source
            .apply([
                entry(1, Request::Set(b"large".to_vec(), large.clone())),
                entry(2, Request::Set(b"small".to_vec(), b"value".to_vec())),
            ])
            .await
            .unwrap();
        let built = source
            .get_snapshot_builder()
            .await
            .build_snapshot()
            .await
            .unwrap();
        assert!(built.snapshot.get_ref().len() > 2 * SNAPSHOT_CHUNK_SIZE);

        let (_, mut target) = open(&target_dir.0, b"config").unwrap();
        target
            .install_snapshot(
                &built.meta,
                Box::new(Cursor::new(built.snapshot.get_ref().clone())),
            )
            .await
            .unwrap();
        assert_eq!(
            target.applied_state().await.unwrap().0,
            built.meta.last_log_id
        );
        assert_eq!(
            target
                .apply([entry(3, Request::Get(b"large".to_vec()))])
                .await
                .unwrap(),
            vec![Response::Value(Some(large))]
        );
        let installed = target.get_current_snapshot().await.unwrap().unwrap();
        assert_eq!(installed.meta, built.meta);
        assert_eq!(installed.snapshot.get_ref(), built.snapshot.get_ref());

        let mut invalid_meta = built.meta.clone();
        invalid_meta.snapshot_id = "invalid".to_string();
        assert!(
            target
                .install_snapshot(
                    &invalid_meta,
                    Box::new(Cursor::new(built.snapshot.get_ref().clone()))
                )
                .await
                .is_err()
        );
        assert!(
            target
                .apply([entry(2, Request::Get(b"small".to_vec()))])
                .await
                .is_err()
        );

        source
            .apply([entry(3, Request::Del(b"large".to_vec()))])
            .await
            .unwrap();
        let replacement = source
            .get_snapshot_builder()
            .await
            .build_snapshot()
            .await
            .unwrap();
        assert_ne!(replacement.meta.snapshot_id, built.meta.snapshot_id);
        let current = source.get_current_snapshot().await.unwrap().unwrap();
        assert_eq!(current.meta.snapshot_id, replacement.meta.snapshot_id);
        assert!(current.snapshot.get_ref().len() < SNAPSHOT_CHUNK_SIZE);
        assert!(
            source
                .0
                .snapshots
                .iter()
                .next()
                .unwrap()
                .into_inner()
                .unwrap()
                .0[..]
                == 0u64.to_be_bytes()
        );
        drop(source);
        drop(target);

        let (_, mut target) = open(&target_dir.0, b"config").unwrap();
        assert_eq!(
            target.get_current_snapshot().await.unwrap().unwrap().meta,
            built.meta
        );
        assert_eq!(
            target
                .apply([entry(4, Request::Get(b"small".to_vec()))])
                .await
                .unwrap(),
            vec![Response::Value(Some(b"value".to_vec()))]
        );
    }
}
