use std::cmp::Reverse;
use std::collections::{HashMap, HashSet, VecDeque};
use std::io;
use std::ops::Deref;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant, SystemTime};

use crate::cold::ColdStore;

const MAX_EXPIRY_UNIX_MS: u128 = i64::MAX as u128;

pub(crate) fn checked_deadline_after(now: Instant, ttl: Duration) -> Option<Instant> {
    if ttl.as_millis() > MAX_EXPIRY_UNIX_MS {
        return None;
    }
    let target_sys = SystemTime::now().checked_add(ttl)?;
    let target_unix_ms = target_sys
        .duration_since(SystemTime::UNIX_EPOCH)
        .ok()?
        .as_millis();
    if target_unix_ms > MAX_EXPIRY_UNIX_MS {
        return None;
    }
    now.checked_add(ttl)
}

pub(crate) fn checked_deadline_from_unix(duration_since_epoch: Duration) -> Option<Instant> {
    if duration_since_epoch.as_millis() > MAX_EXPIRY_UNIX_MS {
        return None;
    }
    let target = SystemTime::UNIX_EPOCH.checked_add(duration_since_epoch)?;
    match target.duration_since(SystemTime::now()) {
        Ok(remaining) => Instant::now().checked_add(remaining),
        Err(_) => Some(Instant::now()),
    }
}

/// A sorted set with O(1) member lookup and O(log n) rank queries.
#[derive(Clone, Default)]
pub struct ZSetData {
    pub(crate) sorted: Vec<ZEntry>,
    pub(crate) index: HashMap<Vec<u8>, f64>,
}

impl ZSetData {
    pub fn len(&self) -> usize {
        self.sorted.len()
    }

    pub fn is_empty(&self) -> bool {
        self.sorted.is_empty()
    }
}

use std::hash::{BuildHasher, Hash, Hasher};

use ahash::RandomState;
use parking_lot::{RwLock, RwLockReadGuard, RwLockWriteGuard};

use crate::config::EvictionPolicy;

/// A single entry in a sorted set.
#[derive(Clone)]
pub(crate) struct ZEntry {
    pub score: f64,
    pub member: Vec<u8>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct StreamId {
    pub ms: u64,
    pub seq: u64,
}

impl StreamId {
    pub(crate) fn format_bytes(self) -> Vec<u8> {
        format!("{}-{}", self.ms, self.seq).into_bytes()
    }
}

#[derive(Clone)]
pub struct StreamEntry {
    pub id: StreamId,
    pub fields: Vec<(Vec<u8>, Vec<u8>)>,
}

#[derive(Clone)]
pub struct StreamPendingEntry {
    pub consumer: Vec<u8>,
    pub delivered_at_ms: u64,
    pub delivery_count: u64,
}

#[derive(Clone, Default)]
pub struct StreamConsumerGroup {
    pub last_delivered_id: StreamId,
    pub pending: std::collections::BTreeMap<StreamId, StreamPendingEntry>,
}

#[derive(Clone, Default)]
pub struct StreamData {
    pub entries: Vec<StreamEntry>,
    pub last_id: StreamId,
    pub groups: HashMap<Vec<u8>, StreamConsumerGroup>,
}

#[derive(Clone)]
pub enum Value {
    String(Vec<u8>),
    List(VecDeque<Vec<u8>>),
    Hash(HashMap<Vec<u8>, Vec<u8>>),
    Set(HashSet<Vec<u8>>),
    /// Dual-structure: sorted vec + member→score index.
    ZSet(ZSetData),
    Stream(StreamData),
    Parquet(Vec<u8>),
}

impl Value {
    pub(crate) fn byte_len(&self) -> usize {
        match self {
            Value::String(b) => b.len(),
            Value::List(items) => items.iter().map(|b| b.len()).sum(),
            Value::Hash(m) => m.iter().map(|(k, v)| k.len() + v.len()).sum(),
            Value::Set(s) => s.iter().map(|v| v.len()).sum(),
            // Count only the sorted vec (8 bytes for f64 score + member bytes).
            // The index HashMap is a derived structure; including it would
            // double-count every member and inflate OOM/eviction thresholds.
            Value::ZSet(data) => data
                .sorted
                .iter()
                .map(|e| 8 + e.member.len())
                .sum::<usize>(),
            Value::Stream(data) => data
                .entries
                .iter()
                .map(|e| {
                    16 + e
                        .fields
                        .iter()
                        .map(|(k, v)| k.len() + v.len())
                        .sum::<usize>()
                })
                .sum(),
            Value::Parquet(b) => b.len(),
        }
    }

    pub(crate) fn as_string(&self) -> Option<&[u8]> {
        match self {
            Value::String(b) => Some(b),
            _ => None,
        }
    }

    pub(crate) fn as_string_mut(&mut self) -> Option<&mut Vec<u8>> {
        match self {
            Value::String(b) => Some(b),
            _ => None,
        }
    }

    pub(crate) fn as_hash(&self) -> Option<&HashMap<Vec<u8>, Vec<u8>>> {
        match self {
            Value::Hash(m) => Some(m),
            _ => None,
        }
    }

    pub(crate) fn as_hash_mut(&mut self) -> Option<&mut HashMap<Vec<u8>, Vec<u8>>> {
        match self {
            Value::Hash(m) => Some(m),
            _ => None,
        }
    }

    pub(crate) fn as_set(&self) -> Option<&HashSet<Vec<u8>>> {
        match self {
            Value::Set(s) => Some(s),
            _ => None,
        }
    }

    pub(crate) fn as_set_mut(&mut self) -> Option<&mut HashSet<Vec<u8>>> {
        match self {
            Value::Set(s) => Some(s),
            _ => None,
        }
    }

    pub(crate) fn as_zset(&self) -> Option<&ZSetData> {
        match self {
            Value::ZSet(v) => Some(v),
            _ => None,
        }
    }

    pub(crate) fn as_zset_mut(&mut self) -> Option<&mut ZSetData> {
        match self {
            Value::ZSet(v) => Some(v),
            _ => None,
        }
    }

    pub(crate) fn as_stream(&self) -> Option<&StreamData> {
        match self {
            Value::Stream(s) => Some(s),
            _ => None,
        }
    }

    pub(crate) fn as_stream_mut(&mut self) -> Option<&mut StreamData> {
        match self {
            Value::Stream(s) => Some(s),
            _ => None,
        }
    }

    pub(crate) fn as_parquet(&self) -> Option<&[u8]> {
        match self {
            Value::Parquet(b) => Some(b),
            _ => None,
        }
    }

    pub(crate) fn type_name(&self) -> &'static str {
        match self {
            Value::String(_) => "string",
            Value::List(_) => "list",
            Value::Hash(_) => "hash",
            Value::Set(_) => "set",
            Value::ZSet(_) => "zset",
            Value::Stream(_) => "stream",
            Value::Parquet(_) => "parquet",
        }
    }
}

/// Container for [`Value`] inside an [`Entry`].  Chosen at startup via
/// [`set_shared_values`] based on the user's workload:
///
/// - `Inline`: the value is stored directly in the entry.  Cheapest possible
///   writes — no Arc allocation — but snapshotting (e.g. the periodic
///   persistence flush) must deep-copy every byte under the read lock.
/// - `Shared`: the value is wrapped in an `Arc`.  Each write allocates one
///   16-byte Arc header, but snapshots only bump refcounts, keeping the
///   persist-time tail latency bounded regardless of store size.
///
/// Both variants deref to `&Value`, so read-side code is variant-agnostic.
/// Mutation goes through [`ValueCell::as_mut`], which performs `Arc::make_mut`
/// in the `Shared` case to preserve copy-on-write semantics.
pub enum ValueCell {
    Inline(Value),
    Shared(Arc<Value>),
}

/// When true, new entries wrap their value in `Arc`; when false, values are
/// stored inline.  Set once at startup from config — read uncontended on
/// every write.
static SHARED_VALUES: AtomicBool = AtomicBool::new(true);

/// Toggle the variant picked by [`ValueCell::new`].  Call once at startup
/// after parsing config; later changes affect only subsequent constructions.
pub fn set_shared_values(enabled: bool) {
    SHARED_VALUES.store(enabled, Ordering::Relaxed);
}

pub(crate) fn shared_values_enabled() -> bool {
    SHARED_VALUES.load(Ordering::Relaxed)
}

impl ValueCell {
    /// Construct based on the process-wide sharing flag.
    pub fn new(value: Value) -> Self {
        if shared_values_enabled() {
            Self::Shared(Arc::new(value))
        } else {
            Self::Inline(value)
        }
    }

    /// Mutable access to the underlying value.  In the `Shared` variant this
    /// is `Arc::make_mut`, cloning the payload only when the Arc is held
    /// elsewhere (e.g. a persistence snapshot is in flight).
    pub(crate) fn as_mut(&mut self) -> &mut Value {
        match self {
            Self::Inline(v) => v,
            Self::Shared(a) => Arc::make_mut(a),
        }
    }
}

impl Deref for ValueCell {
    type Target = Value;
    fn deref(&self) -> &Value {
        match self {
            Self::Inline(v) => v,
            Self::Shared(a) => a,
        }
    }
}

impl Clone for ValueCell {
    fn clone(&self) -> Self {
        match self {
            // Deep clone of inline values matches the pre-Arc behaviour.
            Self::Inline(v) => Self::Inline(v.clone()),
            // Shared clone is a pointer bump — the persist-snapshot fast path.
            Self::Shared(a) => Self::Shared(Arc::clone(a)),
        }
    }
}

pub struct Entry {
    pub value: ValueCell,
    pub hits: AtomicU64,
    pub expiry: Option<Instant>,
}

impl Clone for Entry {
    fn clone(&self) -> Self {
        Self {
            value: self.value.clone(),
            hits: AtomicU64::new(self.hits.load(Ordering::Relaxed)),
            expiry: self.expiry,
        }
    }
}

impl Entry {
    pub fn new(value: Vec<u8>, ttl: Option<Duration>) -> Self {
        Self::with_expiry(value, ttl.and_then(|d| Instant::now().checked_add(d)))
    }

    pub(crate) fn with_expiry(value: Vec<u8>, expiry: Option<Instant>) -> Self {
        Self {
            value: ValueCell::new(Value::String(value)),
            hits: AtomicU64::new(0),
            expiry,
        }
    }

    /// Mutable access to the underlying value; performs copy-on-write if the
    /// value is currently shared with a persistence snapshot.
    pub(crate) fn value_mut(&mut self) -> &mut Value {
        self.value.as_mut()
    }

    pub(crate) fn is_expired(&self) -> bool {
        self.expiry.is_some_and(|e| Instant::now() >= e)
    }

    /// Returns:
    /// - `-1` if the key has no expiry
    /// - `0`  if the key has already expired (should be lazily removed)
    /// - `N`  seconds remaining until expiry
    pub(crate) fn time_to_expiry_secs(&self) -> i64 {
        match self.expiry {
            None => -1,
            Some(e) => {
                let now = Instant::now();
                if e <= now {
                    0
                } else {
                    (e - now).as_secs() as i64
                }
            }
        }
    }

    /// Same as `time_to_expiry_secs` but returns milliseconds.
    pub(crate) fn time_to_expiry_ms(&self) -> i64 {
        match self.expiry {
            None => -1,
            Some(e) => {
                let now = Instant::now();
                if e <= now {
                    0
                } else {
                    (e - now).as_millis() as i64
                }
            }
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct ColdMeta {
    pub(crate) expiry: Option<Instant>,
    pub(crate) type_name: &'static str,
}

impl ColdMeta {
    pub(crate) fn from_entry(entry: &Entry) -> Self {
        Self {
            expiry: entry.expiry,
            type_name: entry.value.type_name(),
        }
    }

    pub(crate) fn is_expired(&self) -> bool {
        self.expiry.is_some_and(|e| Instant::now() >= e)
    }

    pub(crate) fn time_to_expiry_secs(&self) -> i64 {
        match self.expiry {
            None => -1,
            Some(e) => {
                let now = Instant::now();
                if e <= now {
                    0
                } else {
                    (e - now).as_secs() as i64
                }
            }
        }
    }

    pub(crate) fn time_to_expiry_ms(&self) -> i64 {
        match self.expiry {
            None => -1,
            Some(e) => {
                let now = Instant::now();
                if e <= now {
                    0
                } else {
                    (e - now).as_millis() as i64
                }
            }
        }
    }
}

const MAX_METRIC_NAMESPACES: usize = 1024;
const OVERFLOW_METRIC_NAMESPACE: &str = "_other";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct WatchStamp {
    pub(crate) flush_version: u64,
    pub(crate) key_version: u64,
    pub(crate) absent_delete_version: u64,
}

struct NsCounters {
    keys: AtomicUsize,
    bytes: AtomicUsize,
    cold_keys: AtomicUsize,
}

impl NsCounters {
    fn new() -> Self {
        Self {
            keys: AtomicUsize::new(0),
            bytes: AtomicUsize::new(0),
            cold_keys: AtomicUsize::new(0),
        }
    }
}

fn record_wal_op(op: &'static str, start: Instant, ok: bool) {
    metrics::histogram!("kvns_wal_operation_duration_seconds", "op" => op)
        .record(start.elapsed().as_secs_f64());
    if !ok {
        metrics::counter!("kvns_wal_errors_total", "op" => op).increment(1);
    }
}

fn atomic_saturating_sub(counter: &AtomicUsize, diff: usize) -> usize {
    let mut cur = counter.load(Ordering::Relaxed);
    loop {
        let next = cur.saturating_sub(diff);
        match counter.compare_exchange_weak(cur, next, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => return next,
            Err(observed) => cur = observed,
        }
    }
}

fn atomic_adjust(counter: &AtomicUsize, old_val: usize, new_val: usize) -> usize {
    if new_val >= old_val {
        let diff = new_val - old_val;
        counter
            .fetch_add(diff, Ordering::Relaxed)
            .saturating_add(diff)
    } else {
        atomic_saturating_sub(counter, old_val - new_val)
    }
}

fn atomic_adjust_signed(counter: &AtomicUsize, delta: isize) -> usize {
    if delta > 0 {
        let d = delta as usize;
        counter.fetch_add(d, Ordering::Relaxed).saturating_add(d)
    } else if delta < 0 {
        atomic_saturating_sub(counter, delta.unsigned_abs())
    } else {
        counter.load(Ordering::Relaxed)
    }
}

pub(crate) struct GlobalAccounting {
    pub(crate) memory_limit: usize,
    used_bytes: AtomicUsize,
    cold_keys: AtomicUsize,
    namespaces: RwLock<HashMap<String, NsCounters>>,
    namespace_limits: RwLock<HashMap<String, usize>>,
}

impl GlobalAccounting {
    pub(crate) fn new(memory_limit: usize) -> Self {
        metrics::gauge!("kvns_memory_limit_bytes").set(memory_limit as f64);
        metrics::gauge!("kvns_memory_used_bytes_total").set(0.0);
        Self {
            memory_limit,
            used_bytes: AtomicUsize::new(0),
            cold_keys: AtomicUsize::new(0),
            namespaces: RwLock::new(HashMap::new()),
            namespace_limits: RwLock::new(HashMap::new()),
        }
    }

    pub(crate) fn set_namespace_limits(&self, limits: HashMap<String, usize>) {
        let mut ns_map = self.namespaces.write();
        let mut limit_map = self.namespace_limits.write();
        limit_map.clear();
        for (ns, limit) in limits {
            ns_map.entry(ns.clone()).or_insert_with(NsCounters::new);
            metrics::gauge!("kvns_namespace_memory_limit_bytes", "namespace" => ns.clone())
                .set(limit as f64);
            limit_map.insert(ns, limit);
        }
    }

    pub(crate) fn namespace_used_bytes(&self, namespace: &str) -> usize {
        self.namespaces
            .read()
            .get(namespace)
            .map(|c| c.bytes.load(Ordering::Relaxed))
            .unwrap_or(0)
    }

    pub(crate) fn overflow_bytes(
        &self,
        namespace: &str,
        net_delta: usize,
        threshold: Option<f64>,
    ) -> usize {
        let global_target = match threshold {
            Some(t) => (self.memory_limit as f64 * t) as usize,
            None => self.memory_limit,
        };
        let global_overflow = self
            .used_bytes()
            .saturating_add(net_delta)
            .saturating_sub(global_target);
        let ns_overflow = self
            .namespace_limits
            .read()
            .get(namespace)
            .copied()
            .map(|ns_limit| {
                let ns_target = match threshold {
                    Some(t) => (ns_limit as f64 * t) as usize,
                    None => ns_limit,
                };
                self.namespace_used_bytes(namespace)
                    .saturating_add(net_delta)
                    .saturating_sub(ns_target)
            })
            .unwrap_or(0);
        global_overflow.max(ns_overflow)
    }

    pub(crate) fn used_bytes(&self) -> usize {
        self.used_bytes.load(Ordering::Relaxed)
    }

    pub(crate) fn cold_keys(&self) -> usize {
        self.cold_keys.load(Ordering::Relaxed)
    }

    fn adjust_cold_keys(&self, namespace: &str, delta: isize) -> usize {
        let global_next = atomic_adjust_signed(&self.cold_keys, delta);
        let (metric_ns, ns_cold) = {
            let map = self.namespaces.read();
            if let Some(counters) = map.get(namespace) {
                (
                    namespace.to_owned(),
                    atomic_adjust_signed(&counters.cold_keys, delta),
                )
            } else {
                drop(map);
                let mut map = self.namespaces.write();
                let target_ns = if map.contains_key(namespace) || map.len() < MAX_METRIC_NAMESPACES
                {
                    namespace.to_owned()
                } else {
                    OVERFLOW_METRIC_NAMESPACE.to_owned()
                };
                let counters = map.entry(target_ns.clone()).or_insert_with(NsCounters::new);
                (target_ns, atomic_adjust_signed(&counters.cold_keys, delta))
            }
        };
        metrics::gauge!("kvns_cold_keys_total", "namespace" => metric_ns).set(ns_cold as f64);
        global_next
    }

    pub(crate) fn inc_cold_keys(&self, namespace: &str) -> usize {
        self.adjust_cold_keys(namespace, 1)
    }

    pub(crate) fn dec_cold_keys(&self, namespace: &str) -> usize {
        self.adjust_cold_keys(namespace, -1)
    }

    pub(crate) fn metric_namespace(&self, namespace: &str) -> String {
        let map = self.namespaces.read();
        if map.contains_key(namespace) || map.len() < MAX_METRIC_NAMESPACES {
            namespace.to_owned()
        } else {
            OVERFLOW_METRIC_NAMESPACE.to_owned()
        }
    }

    pub(crate) fn adjust(
        &self,
        namespace: &str,
        old_size: usize,
        new_size: usize,
        key_delta: isize,
    ) -> StoreMetrics {
        let total_bytes = atomic_adjust(&self.used_bytes, old_size, new_size);
        let (metric_ns, ns_keys, ns_bytes) = {
            let map = self.namespaces.read();
            if let Some(counters) = map.get(namespace) {
                (
                    namespace.to_owned(),
                    atomic_adjust_signed(&counters.keys, key_delta),
                    atomic_adjust(&counters.bytes, old_size, new_size),
                )
            } else {
                drop(map);
                let mut map = self.namespaces.write();
                let target_ns = if map.contains_key(namespace) || map.len() < MAX_METRIC_NAMESPACES
                {
                    namespace.to_owned()
                } else {
                    OVERFLOW_METRIC_NAMESPACE.to_owned()
                };
                let counters = map.entry(target_ns.clone()).or_insert_with(NsCounters::new);
                (
                    target_ns,
                    atomic_adjust_signed(&counters.keys, key_delta),
                    atomic_adjust(&counters.bytes, old_size, new_size),
                )
            }
        };
        StoreMetrics {
            namespace: metric_ns,
            ns_keys,
            ns_bytes,
            total_bytes,
        }
    }

    pub(crate) fn snapshot_ns(&self, namespace: &str) -> StoreMetrics {
        let total_bytes = self.used_bytes();
        let (metric_ns, ns_keys, ns_bytes) = {
            let map = self.namespaces.read();
            if let Some(c) = map.get(namespace) {
                (
                    namespace.to_owned(),
                    c.keys.load(Ordering::Relaxed),
                    c.bytes.load(Ordering::Relaxed),
                )
            } else if map.len() >= MAX_METRIC_NAMESPACES {
                let (k, b) = map
                    .get(OVERFLOW_METRIC_NAMESPACE)
                    .map(|c| {
                        (
                            c.keys.load(Ordering::Relaxed),
                            c.bytes.load(Ordering::Relaxed),
                        )
                    })
                    .unwrap_or((0, 0));
                (OVERFLOW_METRIC_NAMESPACE.to_owned(), k, b)
            } else {
                (namespace.to_owned(), 0, 0)
            }
        };
        StoreMetrics {
            namespace: metric_ns,
            ns_keys,
            ns_bytes,
            total_bytes,
        }
    }

    pub(crate) fn reset_all(&self) {
        self.used_bytes.store(0, Ordering::Relaxed);
        self.cold_keys.store(0, Ordering::Relaxed);
        let ns_names: Vec<String> = {
            let map = self.namespaces.read();
            for counters in map.values() {
                counters.keys.store(0, Ordering::Relaxed);
                counters.bytes.store(0, Ordering::Relaxed);
                counters.cold_keys.store(0, Ordering::Relaxed);
            }
            map.keys().cloned().collect()
        };
        for ns in ns_names {
            metrics::gauge!("kvns_keys_total", "namespace" => ns.clone()).set(0.0);
            metrics::gauge!("kvns_memory_used_bytes", "namespace" => ns.clone()).set(0.0);
            metrics::gauge!("kvns_cold_keys_total", "namespace" => ns).set(0.0);
        }
        metrics::gauge!("kvns_memory_used_bytes_total").set(0.0);
    }
}

pub(crate) struct StoreMetrics {
    namespace: String,
    ns_keys: usize,
    ns_bytes: usize,
    total_bytes: usize,
}

impl StoreMetrics {
    pub(crate) fn emit(self) {
        metrics::gauge!("kvns_keys_total", "namespace" => self.namespace.clone())
            .set(self.ns_keys as f64);
        metrics::gauge!("kvns_memory_used_bytes", "namespace" => self.namespace)
            .set(self.ns_bytes as f64);
        metrics::gauge!("kvns_memory_used_bytes_total").set(self.total_bytes as f64);
    }
}

pub struct Db {
    pub entries: HashMap<String, HashMap<String, Entry>>,
    pub(crate) cold_entries: HashMap<String, HashMap<String, ColdMeta>>,
    pub(crate) used_bytes: usize,
    pub(crate) namespace_bytes: HashMap<String, usize>,
    pub(crate) eviction_threshold: f64,
    pub(crate) eviction_policy: EvictionPolicy,
    pub(crate) namespace_eviction_policies: HashMap<String, EvictionPolicy>,
    pub(crate) ear_pending: HashSet<(String, String)>,
    pub(crate) write_version: u64,
    pub(crate) delete_version: u64,
    pub(crate) flush_version: u64,
    pub(crate) key_versions: HashMap<String, HashMap<String, u64>>,
    global: Arc<GlobalAccounting>,
    cold_store: Option<Arc<ColdStore>>,
    replication: Option<Arc<crate::replication::ReplicationState>>,
    cluster: Option<Arc<crate::cluster::ClusterState>>,
    pub(crate) slot_keys: HashMap<u16, HashSet<(String, String)>>,
}

impl Db {
    pub(crate) fn new(memory_limit: usize) -> Self {
        Self::with_global(Arc::new(GlobalAccounting::new(memory_limit)))
    }

    pub(crate) fn with_global(global: Arc<GlobalAccounting>) -> Self {
        Self {
            entries: HashMap::new(),
            cold_entries: HashMap::new(),
            used_bytes: 0,
            namespace_bytes: HashMap::new(),
            eviction_threshold: 1.0,
            eviction_policy: EvictionPolicy::None,
            namespace_eviction_policies: HashMap::new(),
            ear_pending: HashSet::new(),
            write_version: 0,
            delete_version: 0,
            flush_version: 0,
            key_versions: HashMap::new(),
            global,
            cold_store: None,
            replication: None,
            cluster: None,
            slot_keys: HashMap::new(),
        }
    }

    fn wire_key_slot(namespace: &str, key: &str) -> u16 {
        if namespace == "default" {
            crate::cluster::key_slot(key.as_bytes())
        } else {
            let mut buf = Vec::with_capacity(namespace.len() + 1 + key.len());
            buf.extend_from_slice(namespace.as_bytes());
            buf.push(b'/');
            buf.extend_from_slice(key.as_bytes());
            crate::cluster::key_slot(&buf)
        }
    }

    fn index_slot_key(&mut self, namespace: &str, key: &str) {
        if self.cluster.as_ref().is_some_and(|c| c.is_enabled()) {
            let slot = Self::wire_key_slot(namespace, key);
            self.slot_keys
                .entry(slot)
                .or_default()
                .insert((namespace.to_owned(), key.to_owned()));
        }
    }

    fn unindex_slot_key(&mut self, namespace: &str, key: &str) {
        if !self.slot_keys.is_empty() {
            let slot = Self::wire_key_slot(namespace, key);
            if let Some(set) = self.slot_keys.get_mut(&slot) {
                set.remove(&(namespace.to_owned(), key.to_owned()));
                if set.is_empty() {
                    self.slot_keys.remove(&slot);
                }
            }
        }
    }

    /// Remove the entry if it exists and is expired. No-op otherwise.
    pub(crate) fn purge_if_expired(&mut self, ns: &str, key: &str) {
        let expired = self
            .entries
            .get(ns)
            .and_then(|m| m.get(key))
            .is_some_and(|e| e.is_expired());
        if expired {
            self.delete(ns, key);
        }
    }

    /// Builder-style setter for eviction configuration. Test-only; production
    /// configures eviction per-shard via `StoreShards::with_eviction`.
    #[cfg(test)]
    pub(crate) fn with_eviction(
        mut self,
        threshold: f64,
        policy: EvictionPolicy,
        namespace_policies: HashMap<String, EvictionPolicy>,
    ) -> Self {
        self.eviction_threshold = threshold;
        self.eviction_policy = policy;
        self.namespace_eviction_policies = namespace_policies;
        self
    }

    /// Returns the effective eviction policy for `namespace`, preferring a
    /// per-namespace override over the global default.
    fn policy_for_namespace(&self, namespace: &str) -> EvictionPolicy {
        self.namespace_eviction_policies
            .get(namespace)
            .copied()
            .unwrap_or(self.eviction_policy)
    }

    /// Whether reads in `namespace` should update hit counters for eviction.
    pub(crate) fn tracks_hits(&self, namespace: &str) -> bool {
        matches!(
            self.policy_for_namespace(namespace),
            EvictionPolicy::Lfu
                | EvictionPolicy::Mfu
                | EvictionPolicy::TierLfu
                | EvictionPolicy::TierMfu
        )
    }

    /// Returns `true` if `namespace` uses the `ExpireAfterRead` eviction policy.
    pub(crate) fn is_ear_namespace(&self, namespace: &str) -> bool {
        matches!(
            self.policy_for_namespace(namespace),
            EvictionPolicy::ExpireAfterRead
        )
    }

    /// Mark `(namespace, key)` for deletion at the next EAR sweep.
    /// Only marks if the key currently exists and is not expired.
    pub(crate) fn mark_ear(&mut self, namespace: &str, key: &str) {
        if self
            .entries
            .get(namespace)
            .and_then(|m| m.get(key))
            .is_some_and(|e| !e.is_expired())
        {
            self.ear_pending
                .insert((namespace.to_owned(), key.to_owned()));
        }
    }

    pub(crate) fn evict_for_write(&mut self, namespace: &str, net_delta: usize) -> bool {
        if net_delta == 0 {
            return true;
        }
        let policy = self.policy_for_namespace(namespace);
        if matches!(
            policy,
            EvictionPolicy::None | EvictionPolicy::ExpireAfterRead
        ) {
            return false;
        }
        let hard_overflow = self.global.overflow_bytes(namespace, net_delta, None);
        let threshold_opt = if self.eviction_threshold > 0.0 && self.eviction_threshold < 1.0 {
            Some(self.eviction_threshold)
        } else {
            None
        };
        let threshold_overflow = threshold_opt
            .map(|t| self.global.overflow_bytes(namespace, net_delta, Some(t)))
            .unwrap_or(0);
        if hard_overflow == 0 && threshold_overflow == 0 {
            return true;
        }
        let active_threshold = if hard_overflow > 0 {
            None
        } else {
            threshold_opt
        };

        const EVICTION_SAMPLE_SIZE: usize = 32;
        const MAX_ROUNDS: usize = 20;
        let mut evicted_count = 0u64;
        let mut demoted_count = 0u64;
        let mut rounds = 0;
        let mut candidates: Vec<(String, u64, usize)> = Vec::with_capacity(EVICTION_SAMPLE_SIZE);
        while rounds < MAX_ROUNDS {
            let overflow = self
                .global
                .overflow_bytes(namespace, net_delta, active_threshold);
            if overflow == 0 {
                break;
            }

            let Some(ns_map) = self.entries.get(namespace) else {
                break;
            };
            if ns_map.is_empty() {
                break;
            }
            candidates.clear();
            let offset = (self.write_version as usize).wrapping_add(rounds) % ns_map.len();
            for (k, e) in ns_map
                .iter()
                .cycle()
                .skip(offset)
                .take(EVICTION_SAMPLE_SIZE.min(ns_map.len()))
            {
                candidates.push((
                    k.clone(),
                    e.hits.load(Ordering::Relaxed),
                    Self::entry_size(namespace, k, e.value.byte_len()),
                ));
            }
            if candidates.is_empty() {
                break;
            }

            match policy {
                EvictionPolicy::Lfu | EvictionPolicy::TierLfu => {
                    candidates.sort_unstable_by_key(|(_, hits, _)| *hits);
                }
                EvictionPolicy::Mfu | EvictionPolicy::TierMfu => {
                    candidates.sort_unstable_by_key(|(_, hits, _)| Reverse(*hits));
                }
                EvictionPolicy::None | EvictionPolicy::ExpireAfterRead => unreachable!(),
            }

            let mut freed = 0usize;
            for (key, _, size) in candidates.drain(..) {
                if freed >= overflow {
                    break;
                }
                if policy.is_tiered() {
                    if self.demote_to_cold_deferred(namespace, &key) {
                        freed = freed.saturating_add(size);
                        demoted_count += 1;
                    }
                } else {
                    self.delete_deferred(namespace, &key);
                    freed = freed.saturating_add(size);
                    evicted_count += 1;
                }
            }
            if freed == 0 {
                break;
            }
            rounds += 1;
        }

        if evicted_count > 0 || demoted_count > 0 {
            let m = self.global.snapshot_ns(namespace);
            let metric_ns = m.namespace.clone();
            m.emit();
            if evicted_count > 0 {
                tracing::debug!(namespace, rounds, evicted_count, "evicted keys");
                metrics::counter!("kvns_evictions_total", "namespace" => metric_ns.clone())
                    .increment(evicted_count);
            }
            if demoted_count > 0 {
                tracing::debug!(
                    namespace,
                    rounds,
                    demoted_count,
                    "demoted keys to cold tier"
                );
                metrics::counter!("kvns_tier_demotions_total", "namespace" => metric_ns)
                    .increment(demoted_count);
            }
        }

        self.global.overflow_bytes(namespace, net_delta, None) == 0
    }

    fn demote_to_cold_deferred(&mut self, namespace: &str, key: &str) -> bool {
        let Some(cold) = self.cold_store.as_ref() else {
            return false;
        };
        let Some(entry) = self.entries.get(namespace).and_then(|ns| ns.get(key)) else {
            return false;
        };
        let wal_start = Instant::now();
        if let Err(e) = cold.put_entry(namespace, key, entry) {
            record_wal_op("spill", wal_start, false);
            tracing::warn!(error = %e, namespace, key, "failed to spill entry to cold store");
            return false;
        }
        record_wal_op("spill", wal_start, true);
        let Some(removed) = self
            .entries
            .get_mut(namespace)
            .and_then(|ns| ns.remove(key))
        else {
            return false;
        };
        let size = Self::entry_size(namespace, key, removed.value.byte_len());
        self.used_bytes = self.used_bytes.saturating_sub(size);
        if let Some(nb) = self.namespace_bytes.get_mut(namespace) {
            *nb = nb.saturating_sub(size);
        }
        if self.entries.get(namespace).is_some_and(|ns| ns.is_empty()) {
            self.entries.remove(namespace);
            self.namespace_bytes.remove(namespace);
        }
        let meta = ColdMeta::from_entry(&removed);
        self.cold_entries
            .entry(namespace.to_owned())
            .or_default()
            .insert(key.to_owned(), meta);
        self.global.inc_cold_keys(namespace);
        self.global.adjust(namespace, size, 0, 0);
        true
    }

    pub(crate) fn should_trigger_eviction(&self, namespace: &str, net_delta: usize) -> bool {
        if net_delta == 0 {
            return false;
        }
        if self.global.overflow_bytes(namespace, net_delta, None) > 0 {
            return true;
        }
        if matches!(
            self.policy_for_namespace(namespace),
            EvictionPolicy::Lfu
                | EvictionPolicy::Mfu
                | EvictionPolicy::TierLfu
                | EvictionPolicy::TierMfu
        ) && self.eviction_threshold > 0.0
            && self.eviction_threshold < 1.0
        {
            return self
                .global
                .overflow_bytes(namespace, net_delta, Some(self.eviction_threshold))
                > 0;
        }
        false
    }

    /// Net additional bytes required to store `new_value_byte_len` bytes under
    /// `(namespace, key)`, accounting for any existing entry that will be
    /// replaced.  Returns 0 when the new value is smaller than the old one.
    pub(crate) fn net_delta(&self, namespace: &str, key: &str, new_value_byte_len: usize) -> usize {
        let new_size = Self::entry_size(namespace, key, new_value_byte_len);
        let old_size = self
            .entries
            .get(namespace)
            .and_then(|ns| ns.get(key))
            .map(|e| Self::entry_size(namespace, key, e.value.byte_len()))
            .unwrap_or(0);
        new_size.saturating_sub(old_size)
    }

    /// Bytes attributed to one entry: namespace + key lengths + value payload.
    pub(crate) fn entry_size(namespace: &str, key: &str, value_byte_len: usize) -> usize {
        namespace.len() + key.len() + value_byte_len
    }

    fn put_deferred_inner(
        &mut self,
        namespace: &str,
        key: &str,
        entry: Entry,
        write_wal: bool,
    ) -> StoreMetrics {
        if !self.ear_pending.is_empty() {
            self.ear_pending
                .remove(&(namespace.to_owned(), key.to_owned()));
        }

        let was_cold = self.remove_cold_meta(namespace, key).is_some();
        let new_size = Self::entry_size(namespace, key, entry.value.byte_len());

        if write_wal && let Some(cold) = self.cold_store.as_ref() {
            let wal_start = Instant::now();
            match cold.put_entry(namespace, key, &entry) {
                Ok(()) => record_wal_op("put", wal_start, true),
                Err(e) => {
                    record_wal_op("put", wal_start, false);
                    tracing::warn!(error = %e, namespace, key, "failed to persist entry to wal");
                }
            }
        }
        if write_wal && let Some(repl) = self.replication.as_ref() {
            repl.record_put(namespace, key, &entry);
        }

        let ns_map = match self.entries.get_mut(namespace) {
            Some(m) => m,
            None => self.entries.entry(namespace.to_owned()).or_default(),
        };
        let existed = was_cold || ns_map.contains_key(key);
        let old_size = ns_map
            .get(key)
            .map(|e| Self::entry_size(namespace, key, e.value.byte_len()))
            .unwrap_or(0);
        match ns_map.get_mut(key) {
            Some(slot) => *slot = entry,
            None => {
                ns_map.insert(key.to_owned(), entry);
            }
        }

        self.used_bytes = self
            .used_bytes
            .saturating_sub(old_size)
            .saturating_add(new_size);

        let nb = match self.namespace_bytes.get_mut(namespace) {
            Some(nb) => nb,
            None => self
                .namespace_bytes
                .entry(namespace.to_owned())
                .or_insert(0),
        };
        *nb = nb.saturating_sub(old_size).saturating_add(new_size);

        self.write_version += 1;
        let key_versions = match self.key_versions.get_mut(namespace) {
            Some(kv) => kv,
            None => self.key_versions.entry(namespace.to_owned()).or_default(),
        };
        match key_versions.get_mut(key) {
            Some(v) => *v = self.write_version,
            None => {
                key_versions.insert(key.to_owned(), self.write_version);
            }
        }

        let key_delta = if existed {
            0
        } else {
            self.index_slot_key(namespace, key);
            1
        };
        self.global.adjust(namespace, old_size, new_size, key_delta)
    }

    pub(crate) fn put_deferred(
        &mut self,
        namespace: &str,
        key: &str,
        entry: Entry,
    ) -> StoreMetrics {
        self.put_deferred_inner(namespace, key, entry, true)
    }

    pub(crate) fn put_hot_no_wal(&mut self, namespace: &str, key: &str, entry: Entry) {
        self.put_deferred_inner(namespace, key, entry, false).emit();
    }

    pub(crate) fn insert_cold_meta(&mut self, namespace: &str, key: &str, meta: ColdMeta) {
        let existed = self
            .cold_entries
            .entry(namespace.to_owned())
            .or_default()
            .insert(key.to_owned(), meta)
            .is_some();
        if !existed {
            self.index_slot_key(namespace, key);
            self.global.inc_cold_keys(namespace);
            self.global.adjust(namespace, 0, 0, 1).emit();
        }
    }

    fn remove_cold_meta(&mut self, namespace: &str, key: &str) -> Option<ColdMeta> {
        let removed = self
            .cold_entries
            .get_mut(namespace)
            .and_then(|ns| ns.remove(key));
        if removed.is_some() {
            if self
                .cold_entries
                .get(namespace)
                .is_some_and(|ns| ns.is_empty())
            {
                self.cold_entries.remove(namespace);
            }
            self.global.dec_cold_keys(namespace);
        }
        removed
    }

    pub(crate) fn persist_entry_if_configured(&self, namespace: &str, key: &str) {
        if let Some(entry) = self.entries.get(namespace).and_then(|m| m.get(key)) {
            if let Some(cold) = self.cold_store.as_ref() {
                let wal_start = Instant::now();
                match cold.put_entry(namespace, key, entry) {
                    Ok(()) => record_wal_op("update", wal_start, true),
                    Err(e) => {
                        record_wal_op("update", wal_start, false);
                        tracing::warn!(error = %e, namespace, key, "failed to persist entry update to wal");
                    }
                }
            }
            if let Some(repl) = self.replication.as_ref() {
                repl.record_put(namespace, key, entry);
            }
        }
    }

    pub(crate) fn record_entry_mutation(
        &mut self,
        namespace: &str,
        key: &str,
        old_value_len: Option<usize>,
        new_value_len: Option<usize>,
    ) -> StoreMetrics {
        if !self.ear_pending.is_empty() {
            self.ear_pending
                .remove(&(namespace.to_owned(), key.to_owned()));
        }
        let old_size = old_value_len
            .map(|v| Self::entry_size(namespace, key, v))
            .unwrap_or(0);
        let new_size = new_value_len
            .map(|v| Self::entry_size(namespace, key, v))
            .unwrap_or(0);
        let key_delta = match (old_value_len, new_value_len) {
            (None, Some(_)) => 1,
            (Some(_), None) => -1,
            _ => 0,
        };
        self.used_bytes = self
            .used_bytes
            .saturating_sub(old_size)
            .saturating_add(new_size);
        if let Some(nb) = self.namespace_bytes.get_mut(namespace) {
            *nb = nb.saturating_sub(old_size).saturating_add(new_size);
        } else if new_size > 0 {
            self.namespace_bytes.insert(namespace.to_owned(), new_size);
        }
        if new_value_len.is_none() {
            if let Some(ns_map) = self.entries.get_mut(namespace) {
                ns_map.remove(key);
                if ns_map.is_empty() {
                    self.entries.remove(namespace);
                    self.namespace_bytes.remove(namespace);
                }
            }
            self.write_version += 1;
            self.delete_version += 1;
            if let Some(m) = self.key_versions.get_mut(namespace) {
                m.remove(key);
            }
            if let Some(cold) = self.cold_store.as_ref() {
                let wal_start = Instant::now();
                match cold.remove_entry(namespace, key) {
                    Ok(()) => record_wal_op("remove", wal_start, true),
                    Err(e) => {
                        record_wal_op("remove", wal_start, false);
                        tracing::warn!(error = %e, namespace, key, "failed to remove entry from wal");
                    }
                }
            }
            if let Some(repl) = self.replication.as_ref() {
                repl.record_delete(namespace, key);
            }
            self.unindex_slot_key(namespace, key);
        } else {
            if key_delta > 0 {
                self.index_slot_key(namespace, key);
            }
            self.touch_key_version(namespace, key);
            self.persist_entry_if_configured(namespace, key);
        }
        self.global.adjust(namespace, old_size, new_size, key_delta)
    }

    /// Insert an entry and immediately emit Prometheus gauge updates.
    /// Most callers should prefer this; use `put_deferred` only when the write
    /// lock will already be dropped before metrics are needed.
    pub(crate) fn put(&mut self, namespace: &str, key: &str, entry: Entry) {
        self.put_deferred(namespace, key, entry).emit();
    }

    /// Stamp `(namespace, key)` with the next write version without going
    /// through `put_deferred`.  Call this in every command that mutates an
    /// existing entry in-place (HSET, SADD, LPUSH, etc.) so that WATCH
    /// correctly detects the modification.
    pub(crate) fn touch_key_version(&mut self, namespace: &str, key: &str) {
        self.write_version += 1;
        self.key_versions
            .entry(namespace.to_owned())
            .or_default()
            .insert(key.to_owned(), self.write_version);
    }

    pub(crate) fn watch_stamp(&self, namespace: &str, key: &str) -> WatchStamp {
        let key_version = self
            .key_versions
            .get(namespace)
            .and_then(|m| m.get(key))
            .copied()
            .unwrap_or(0);
        let absent_delete_version = if key_version == 0 {
            self.delete_version
        } else {
            0
        };
        WatchStamp {
            flush_version: self.flush_version,
            key_version,
            absent_delete_version,
        }
    }

    pub(crate) fn delete_deferred(
        &mut self,
        namespace: &str,
        key: &str,
    ) -> (Option<Entry>, StoreMetrics) {
        if !self.ear_pending.is_empty() {
            self.ear_pending
                .remove(&(namespace.to_owned(), key.to_owned()));
        }
        let removed = self
            .entries
            .get_mut(namespace)
            .and_then(|ns| ns.remove(key));
        let m = if let Some(ref e) = removed {
            self.write_version += 1;
            self.delete_version += 1;
            if let Some(m) = self.key_versions.get_mut(namespace) {
                m.remove(key);
            }
            let size = Self::entry_size(namespace, key, e.value.byte_len());
            self.used_bytes = self.used_bytes.saturating_sub(size);
            if let Some(nb) = self.namespace_bytes.get_mut(namespace) {
                *nb = nb.saturating_sub(size);
            }
            if self.entries.get(namespace).is_some_and(|ns| ns.is_empty()) {
                self.entries.remove(namespace);
                self.namespace_bytes.remove(namespace);
            }
            if let Some(cold) = self.cold_store.as_ref() {
                let wal_start = Instant::now();
                match cold.remove_entry(namespace, key) {
                    Ok(()) => record_wal_op("remove", wal_start, true),
                    Err(err) => {
                        record_wal_op("remove", wal_start, false);
                        tracing::warn!(error = %err, namespace, key, "failed to remove entry from wal");
                    }
                }
            }
            if let Some(repl) = self.replication.as_ref() {
                repl.record_delete(namespace, key);
            }
            self.unindex_slot_key(namespace, key);
            self.global.adjust(namespace, size, 0, -1)
        } else {
            self.global.snapshot_ns(namespace)
        };
        (removed, m)
    }

    pub(crate) fn delete_any_deferred(
        &mut self,
        namespace: &str,
        key: &str,
    ) -> (bool, StoreMetrics) {
        let (removed, m) = self.delete_deferred(namespace, key);
        if removed.is_some() {
            return (true, m);
        }
        if self.remove_cold_meta(namespace, key).is_some() {
            self.write_version += 1;
            self.delete_version += 1;
            if let Some(kv) = self.key_versions.get_mut(namespace) {
                kv.remove(key);
            }
            if let Some(cold) = self.cold_store.as_ref() {
                let wal_start = Instant::now();
                match cold.remove_entry(namespace, key) {
                    Ok(()) => record_wal_op("remove", wal_start, true),
                    Err(err) => {
                        record_wal_op("remove", wal_start, false);
                        tracing::warn!(error = %err, namespace, key, "failed to remove cold entry from wal");
                    }
                }
            }
            if let Some(repl) = self.replication.as_ref() {
                repl.record_delete(namespace, key);
            }
            self.unindex_slot_key(namespace, key);
            let m = self.global.adjust(namespace, 0, 0, -1);
            return (true, m);
        }
        (false, m)
    }

    pub(crate) fn delete(&mut self, namespace: &str, key: &str) -> Option<Entry> {
        let (entry, m) = self.delete_deferred(namespace, key);
        m.emit();
        entry
    }

    pub(crate) fn total_keys(&self) -> usize {
        let hot: usize = self
            .entries
            .values()
            .map(|ns| ns.values().filter(|e| !e.is_expired()).count())
            .sum();
        let cold: usize = self
            .cold_entries
            .values()
            .map(|ns| ns.values().filter(|e| !e.is_expired()).count())
            .sum();
        hot + cold
    }

    #[cfg(test)]
    pub(crate) fn flush_all(&mut self) {
        self.clear_local();
        self.global.reset_all();
    }

    fn clear_local(&mut self) {
        self.entries.clear();
        self.cold_entries.clear();
        self.used_bytes = 0;
        self.namespace_bytes.clear();
        self.ear_pending.clear();
        self.write_version += 1;
        self.flush_version += 1;
        self.key_versions.clear();
        self.slot_keys.clear();
    }
}

pub struct StoreShards {
    shards: Box<[RwLock<Db>]>,
    hasher: RandomState,
    global: Arc<GlobalAccounting>,
    exec_gate: tokio::sync::RwLock<()>,
    cold_store: Option<Arc<ColdStore>>,
    key_waiters: parking_lot::Mutex<HashMap<(String, String), Arc<tokio::sync::Notify>>>,
    scripts: RwLock<HashMap<String, Vec<u8>>>,
    replication: Arc<crate::replication::ReplicationState>,
    cluster: Arc<crate::cluster::ClusterState>,
}

impl StoreShards {
    pub fn new(memory_limit: usize, shard_count: usize) -> Self {
        let n = shard_count.max(1);
        let global = Arc::new(GlobalAccounting::new(memory_limit));
        let replication = Arc::new(crate::replication::ReplicationState::new());
        let cluster = Arc::new(crate::cluster::ClusterState::new());
        let shards = (0..n)
            .map(|_| {
                let mut db = Db::with_global(Arc::clone(&global));
                db.replication = Some(Arc::clone(&replication));
                db.cluster = Some(Arc::clone(&cluster));
                RwLock::new(db)
            })
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Self {
            shards,
            hasher: RandomState::new(),
            global,
            exec_gate: tokio::sync::RwLock::new(()),
            cold_store: None,
            key_waiters: parking_lot::Mutex::new(HashMap::new()),
            scripts: RwLock::new(HashMap::new()),
            replication,
            cluster,
        }
    }

    pub fn replication(&self) -> &Arc<crate::replication::ReplicationState> {
        &self.replication
    }

    pub fn cluster(&self) -> &Arc<crate::cluster::ClusterState> {
        &self.cluster
    }

    pub(crate) fn key_exists_locally(&self, ns: &str, key: &str) -> bool {
        let db = self.read_shard(ns, key);
        if let Some(entry) = db.entries.get(ns).and_then(|m| m.get(key)) {
            return !entry.is_expired();
        }
        if let Some(meta) = db.cold_entries.get(ns).and_then(|m| m.get(key)) {
            return !meta.is_expired();
        }
        false
    }

    pub fn rebuild_slot_index(&self) {
        if !self.cluster.is_enabled() {
            return;
        }
        let mut guards = self.write_all();
        for db in &mut guards {
            db.slot_keys.clear();
            let mut pairs: Vec<(String, String)> = Vec::new();
            for (ns, map) in &db.entries {
                for (k, entry) in map {
                    if !entry.is_expired() {
                        pairs.push((ns.clone(), k.clone()));
                    }
                }
            }
            for (ns, map) in &db.cold_entries {
                for (k, meta) in map {
                    if !meta.is_expired() {
                        pairs.push((ns.clone(), k.clone()));
                    }
                }
            }
            for (ns, k) in pairs {
                let slot = Db::wire_key_slot(&ns, &k);
                db.slot_keys.entry(slot).or_default().insert((ns, k));
            }
        }
    }

    pub fn count_keys_in_slot(&self, slot: u16) -> usize {
        let shards = self.read_all();
        let mut count = 0usize;
        if self.cluster.is_enabled() {
            for db in &shards {
                if let Some(set) = db.slot_keys.get(&slot) {
                    for (ns, k) in set {
                        let live = db
                            .entries
                            .get(ns)
                            .and_then(|m| m.get(k))
                            .is_some_and(|e| !e.is_expired())
                            || db
                                .cold_entries
                                .get(ns)
                                .and_then(|m| m.get(k))
                                .is_some_and(|m| !m.is_expired());
                        if live {
                            count += 1;
                        }
                    }
                }
            }
            return count;
        }
        for db in &shards {
            for (ns, map) in &db.entries {
                for (k, entry) in map {
                    if !entry.is_expired() && Db::wire_key_slot(ns, k) == slot {
                        count += 1;
                    }
                }
            }
            for (ns, map) in &db.cold_entries {
                for (k, meta) in map {
                    if !meta.is_expired() && Db::wire_key_slot(ns, k) == slot {
                        count += 1;
                    }
                }
            }
        }
        count
    }

    pub fn keys_in_slot(&self, slot: u16, limit: usize) -> Vec<(String, String)> {
        if limit == 0 {
            return Vec::new();
        }
        let shards = self.read_all();
        let mut out = Vec::new();
        if self.cluster.is_enabled() {
            for db in &shards {
                if let Some(set) = db.slot_keys.get(&slot) {
                    for (ns, k) in set {
                        let live = db
                            .entries
                            .get(ns)
                            .and_then(|m| m.get(k))
                            .is_some_and(|e| !e.is_expired())
                            || db
                                .cold_entries
                                .get(ns)
                                .and_then(|m| m.get(k))
                                .is_some_and(|m| !m.is_expired());
                        if live {
                            out.push((ns.clone(), k.clone()));
                            if out.len() >= limit {
                                return out;
                            }
                        }
                    }
                }
            }
            return out;
        }
        for db in &shards {
            for (ns, map) in &db.entries {
                for (k, entry) in map {
                    if !entry.is_expired() && Db::wire_key_slot(ns, k) == slot {
                        out.push((ns.clone(), k.clone()));
                        if out.len() >= limit {
                            return out;
                        }
                    }
                }
            }
            for (ns, map) in &db.cold_entries {
                for (k, meta) in map {
                    if !meta.is_expired() && Db::wire_key_slot(ns, k) == slot {
                        out.push((ns.clone(), k.clone()));
                        if out.len() >= limit {
                            return out;
                        }
                    }
                }
            }
        }
        out
    }

    pub(crate) async fn export_slot_batch(
        &self,
        slot: u16,
        max_keys: usize,
    ) -> Result<Vec<(String, String, u64, Vec<u8>)>, String> {
        let candidates = self.keys_in_slot(slot, max_keys);
        let mut batch = Vec::with_capacity(candidates.len());
        for (ns, key) in candidates {
            self.promote_if_cold(&ns, &key).await;
            let db = self.read_shard(&ns, &key);
            if let Some(entry) = db.entries.get(&ns).and_then(|m| m.get(&key))
                && !entry.is_expired()
            {
                let version = db
                    .key_versions
                    .get(&ns)
                    .and_then(|m| m.get(&key))
                    .copied()
                    .unwrap_or(0);
                let encoded = crate::persist::encode_entry(entry)
                    .map_err(|e| format!("failed to encode entry {ns}/{key}: {e}"))?;
                batch.push((ns, key, version, encoded));
            }
        }
        Ok(batch)
    }

    pub(crate) fn delete_migrated_key_if_unchanged(
        &self,
        ns: &str,
        key: &str,
        expected_version: u64,
    ) -> bool {
        let mut db = self.write_shard(ns, key);
        let current = db
            .key_versions
            .get(ns)
            .and_then(|m| m.get(key))
            .copied()
            .unwrap_or(0);
        if current != expected_version {
            return false;
        }
        let (removed, m) = db.delete_any_deferred(ns, key);
        drop(db);
        m.emit();
        removed
    }

    pub(crate) fn replace_all_from_replication(
        &self,
        entries: HashMap<String, HashMap<String, Entry>>,
    ) {
        self.apply_replicated_flush_all();
        for (ns, ns_map) in entries {
            for (key, entry) in ns_map {
                self.apply_replicated_put(&ns, &key, entry);
            }
        }
    }

    pub(crate) fn apply_replicated_put(&self, ns: &str, key: &str, entry: Entry) {
        let mut db = self.write_shard(ns, key);
        if let Some(cold) = db.cold_store.as_ref() {
            let _ = cold.put_entry(ns, key, &entry);
        }
        db.put_hot_no_wal(ns, key, entry);
        drop(db);
        self.notify_key(ns, key);
    }

    pub(crate) fn apply_replicated_delete(&self, ns: &str, key: &str) {
        let mut db = self.write_shard(ns, key);
        let saved_repl = db.replication.take();
        let (_, m) = db.delete_any_deferred(ns, key);
        db.replication = saved_repl;
        drop(db);
        m.emit();
    }

    pub(crate) fn apply_replicated_flush_all(&self) {
        let mut guards = self.write_all();
        for db in &mut guards {
            db.clear_local();
        }
        drop(guards);
        self.global.reset_all();
        if let Some(cold) = self.cold_store.as_ref() {
            let _ = cold.clear_all();
        }
    }

    pub(crate) fn apply_replicated_flush_ns(&self, ns: &str) {
        let mut guards = self.write_all();
        for db in &mut guards {
            let saved_repl = db.replication.take();
            let keys: Vec<String> = db
                .entries
                .get(ns)
                .map(|m| m.keys().cloned().collect())
                .unwrap_or_default();
            for k in keys {
                let (_, m) = db.delete_any_deferred(ns, &k);
                m.emit();
            }
            db.replication = saved_repl;
        }
    }

    pub(crate) fn load_script(&self, sha1: String, script: Vec<u8>) {
        self.scripts.write().insert(sha1, script);
    }

    pub(crate) fn get_script(&self, sha1: &str) -> Option<Vec<u8>> {
        self.scripts.read().get(sha1).cloned()
    }

    pub(crate) fn script_exists(&self, sha1: &str) -> bool {
        self.scripts.read().contains_key(sha1)
    }

    pub(crate) fn flush_scripts(&self) {
        self.scripts.write().clear();
    }

    pub(crate) fn subscribe_key(&self, ns: &str, key: &str) -> Arc<tokio::sync::Notify> {
        let mut waiters = self.key_waiters.lock();
        if let Some(n) = waiters.get(&(ns.to_owned(), key.to_owned())) {
            return Arc::clone(n);
        }
        let n = Arc::new(tokio::sync::Notify::new());
        waiters.insert((ns.to_owned(), key.to_owned()), Arc::clone(&n));
        n
    }

    pub(crate) fn unsubscribe_key(&self, ns: &str, key: &str, notify: Arc<tokio::sync::Notify>) {
        drop(notify);
        let mut waiters = self.key_waiters.lock();
        let k = (ns.to_owned(), key.to_owned());
        if let Some(existing) = waiters.get(&k)
            && Arc::strong_count(existing) == 1
        {
            waiters.remove(&k);
        }
    }

    pub(crate) fn notify_key(&self, ns: &str, key: &str) {
        let mut waiters = self.key_waiters.lock();
        let k = (ns.to_owned(), key.to_owned());
        if let Some(notify) = waiters.get(&k) {
            notify.notify_waiters();
            if Arc::strong_count(notify) == 1 {
                waiters.remove(&k);
            }
        }
    }

    pub fn with_cold_store(mut self, cold: Arc<ColdStore>) -> Self {
        for shard in self.shards.iter() {
            shard.write().cold_store = Some(Arc::clone(&cold));
        }
        self.cold_store = Some(cold);
        self
    }

    pub(crate) fn has_cold_keys(&self) -> bool {
        self.global.cold_keys() > 0
    }

    pub fn cold_keys(&self) -> usize {
        self.global.cold_keys()
    }

    pub(crate) async fn enter_command(&self) -> tokio::sync::RwLockReadGuard<'_, ()> {
        self.exec_gate.read().await
    }

    pub(crate) async fn enter_exec(&self) -> tokio::sync::RwLockWriteGuard<'_, ()> {
        self.exec_gate.write().await
    }

    pub(crate) fn metric_namespace(&self, namespace: &str) -> String {
        self.global.metric_namespace(namespace)
    }

    pub fn with_namespace_memory_limits(self, limits: HashMap<String, usize>) -> Self {
        self.global.set_namespace_limits(limits);
        self
    }

    pub fn with_eviction(
        self,
        threshold: f64,
        policy: EvictionPolicy,
        namespace_policies: HashMap<String, EvictionPolicy>,
    ) -> Self {
        for shard in self.shards.iter() {
            let mut db = shard.write();
            db.eviction_threshold = threshold;
            db.eviction_policy = policy;
            db.namespace_eviction_policies = namespace_policies.clone();
        }
        self
    }

    pub(crate) fn shard_index(&self, ns: &str, key: &str) -> usize {
        let mut h = self.hasher.build_hasher();
        ns.as_bytes().hash(&mut h);
        key.as_bytes().hash(&mut h);
        (h.finish() as usize) % self.shards.len()
    }

    /// Write-lock the single shard owning `(ns, key)`.
    pub(crate) fn write_shard(
        &self,
        ns: impl AsRef<str>,
        key: impl AsRef<str>,
    ) -> RwLockWriteGuard<'_, Db> {
        self.shards[self.shard_index(ns.as_ref(), key.as_ref())].write()
    }

    /// Read-lock the single shard owning `(ns, key)`.
    pub(crate) fn read_shard(
        &self,
        ns: impl AsRef<str>,
        key: impl AsRef<str>,
    ) -> RwLockReadGuard<'_, Db> {
        self.shards[self.shard_index(ns.as_ref(), key.as_ref())].read()
    }

    /// Write-lock every shard, in index order (deadlock-free). Use for multi-key
    /// writes and global mutations (FLUSHDB, RENAME across shards, …).
    pub(crate) fn write_all(&self) -> Vec<RwLockWriteGuard<'_, Db>> {
        self.shards.iter().map(|s| s.write()).collect()
    }

    /// Read-lock every shard, in index order. Use for global reads (KEYS, SCAN,
    /// DBSIZE, INFO, persistence snapshot, …).
    pub(crate) fn read_all(&self) -> Vec<RwLockReadGuard<'_, Db>> {
        self.shards.iter().map(|s| s.read()).collect()
    }

    pub(crate) fn watch_stamp(&self, ns: impl AsRef<str>, key: impl AsRef<str>) -> WatchStamp {
        let (ns, key) = (ns.as_ref(), key.as_ref());
        self.read_shard(ns, key).watch_stamp(ns, key)
    }

    pub(crate) fn used_bytes(&self) -> usize {
        self.global.used_bytes()
    }

    pub(crate) fn total_keys(&self) -> usize {
        self.shards.iter().map(|s| s.read().total_keys()).sum()
    }

    pub fn snapshot_entries(&self) -> HashMap<String, HashMap<String, Entry>> {
        let guards = self.read_all();
        let mut out: HashMap<String, HashMap<String, Entry>> = HashMap::new();
        for db in &guards {
            for (ns, ns_map) in &db.entries {
                let dst = out.entry(ns.clone()).or_default();
                for (key, entry) in ns_map {
                    dst.insert(key.clone(), entry.clone());
                }
            }
        }
        out
    }

    pub fn load_entries(&self, entries: HashMap<String, HashMap<String, Entry>>) {
        for (ns, ns_map) in entries {
            for (key, entry) in ns_map {
                let mut db = self.write_shard(&ns, &key);
                db.put(&ns, &key, entry);
            }
        }
    }

    pub fn load_from_cold(&self) -> io::Result<usize> {
        let Some(cold) = self.cold_store.as_ref() else {
            return Ok(0);
        };
        let loaded = cold.load_all()?;
        let count = loaded.len();
        for (ns, key, entry) in loaded {
            let mut db = self.write_shard(&ns, &key);
            let policy = db.policy_for_namespace(&ns);
            let size = Db::entry_size(&ns, &key, entry.value.byte_len());
            if policy.is_tiered() && db.global.overflow_bytes(&ns, size, None) > 0 {
                let meta = ColdMeta::from_entry(&entry);
                db.insert_cold_meta(&ns, &key, meta);
            } else {
                db.put_hot_no_wal(&ns, &key, entry);
            }
        }
        Ok(count)
    }

    pub(crate) fn evict_across_shards(&self, namespace: &str, net_delta: usize) -> bool {
        if self.global.overflow_bytes(namespace, net_delta, None) == 0 {
            return true;
        }
        for shard in self.shards.iter() {
            let mut db = shard.write();
            if db.evict_for_write(namespace, net_delta) {
                return true;
            }
        }
        self.global.overflow_bytes(namespace, net_delta, None) == 0
    }

    pub(crate) async fn promote_if_cold(&self, ns: &str, key: &str) {
        if !self.has_cold_keys() {
            return;
        }
        let cold_state = {
            let db = self.read_shard(ns, key);
            db.cold_entries
                .get(ns)
                .and_then(|m| m.get(key))
                .map(|meta| meta.is_expired())
        };
        match cold_state {
            None => return,
            Some(true) => {
                let mut db = self.write_shard(ns, key);
                let (removed, m) = db.delete_any_deferred(ns, key);
                drop(db);
                if removed {
                    m.emit();
                    let metric_ns = self.metric_namespace(ns);
                    metrics::counter!(
                        "kvns_expirations_total",
                        "namespace" => metric_ns,
                        "mode" => "lazy"
                    )
                    .increment(1);
                }
                return;
            }
            Some(false) => {}
        }

        let Some(cold) = self.cold_store.as_ref().map(Arc::clone) else {
            return;
        };
        let ns_owned = ns.to_owned();
        let key_owned = key.to_owned();
        let wal_start = Instant::now();
        let fetched = match tokio::task::spawn_blocking(move || {
            cold.get_entry(&ns_owned, &key_owned)
        })
        .await
        {
            Ok(Ok(maybe_entry)) => {
                record_wal_op("get", wal_start, true);
                maybe_entry
            }
            Ok(Err(e)) => {
                record_wal_op("get", wal_start, false);
                tracing::warn!(error = %e, namespace = ns, key, "failed to promote entry from cold store");
                return;
            }
            Err(e) => {
                record_wal_op("get", wal_start, false);
                tracing::warn!(error = %e, namespace = ns, key, "cold store promotion task failed");
                return;
            }
        };

        let mut db = self.write_shard(ns, key);
        let Some(meta) = db.cold_entries.get(ns).and_then(|m| m.get(key)).cloned() else {
            return;
        };
        if meta.is_expired() {
            let (removed, m) = db.delete_any_deferred(ns, key);
            drop(db);
            if removed {
                m.emit();
                let metric_ns = self.metric_namespace(ns);
                metrics::counter!(
                    "kvns_expirations_total",
                    "namespace" => metric_ns,
                    "mode" => "lazy"
                )
                .increment(1);
            }
            return;
        }

        match fetched {
            Some(mut entry) => {
                entry.expiry = meta.expiry;
                let size = Db::entry_size(ns, key, entry.value.byte_len());
                if !db.evict_for_write(ns, size) {
                    drop(db);
                    self.evict_across_shards(ns, size);
                    db = self.write_shard(ns, key);
                    if db.cold_entries.get(ns).and_then(|m| m.get(key)).is_none() {
                        return;
                    }
                }
                let m = db.put_deferred_inner(ns, key, entry, false);
                let metric_ns = self.metric_namespace(ns);
                drop(db);
                m.emit();
                metrics::counter!("kvns_tier_promotions_total", "namespace" => metric_ns)
                    .increment(1);
            }
            None => {
                let (removed, m) = db.delete_any_deferred(ns, key);
                drop(db);
                if removed {
                    m.emit();
                }
            }
        }
    }

    pub fn flush_cold(&self) -> io::Result<()> {
        if let Some(cold) = self.cold_store.as_ref() {
            let wal_start = Instant::now();
            let res = cold.flush();
            record_wal_op("flush", wal_start, res.is_ok());
            return res;
        }
        Ok(())
    }

    pub(crate) fn flush_all(&self) {
        let mut guards = self.write_all();
        for db in &mut guards {
            db.clear_local();
        }
        drop(guards);
        self.global.reset_all();
        if let Some(cold) = self.cold_store.as_ref() {
            let wal_start = Instant::now();
            match cold.clear_all() {
                Ok(()) => record_wal_op("clear", wal_start, true),
                Err(e) => {
                    record_wal_op("clear", wal_start, false);
                    tracing::warn!(error = %e, "failed to clear cold store on flush");
                }
            }
        }
        self.replication.record_flush_all();
    }
}

pub type Store = Arc<StoreShards>;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::EvictionPolicy;

    // ── Entry tests ───────────────────────────────────────────────────────────

    #[test]
    fn entry_no_ttl_never_expires() {
        let e = Entry::new(b"v".to_vec(), None);
        assert!(!e.is_expired());
        assert_eq!(e.time_to_expiry_secs(), -1);
    }

    #[test]
    fn entry_future_ttl_not_expired() {
        let e = Entry::new(b"v".to_vec(), Some(Duration::from_secs(3600)));
        assert!(!e.is_expired());
        assert!(e.time_to_expiry_secs() > 0);
    }

    #[test]
    fn entry_elapsed_ttl_is_expired() {
        let e = Entry {
            value: ValueCell::new(Value::String(b"v".to_vec())),
            hits: AtomicU64::new(0),
            expiry: Some(Instant::now() - Duration::from_secs(1)),
        };
        assert!(e.is_expired());
        assert_eq!(e.time_to_expiry_secs(), 0);
    }

    // ── ValueCell variant tests ──────────────────────────────────────────────
    //
    // Reads and mutations should behave identically regardless of the variant.
    // Construct each variant explicitly (bypassing the global flag) so these
    // tests don't race with other tests that flip `set_shared_values`.

    #[test]
    fn valuecell_inline_read_and_mutate() {
        let mut cell = ValueCell::Inline(Value::String(b"hello".to_vec()));
        assert_eq!(cell.as_string(), Some(b"hello".as_slice()));
        cell.as_mut()
            .as_string_mut()
            .unwrap()
            .extend_from_slice(b" world");
        assert_eq!(cell.as_string(), Some(b"hello world".as_slice()));
    }

    #[test]
    fn valuecell_shared_read_and_mutate() {
        let mut cell = ValueCell::Shared(Arc::new(Value::String(b"hello".to_vec())));
        assert_eq!(cell.as_string(), Some(b"hello".as_slice()));
        cell.as_mut()
            .as_string_mut()
            .unwrap()
            .extend_from_slice(b" world");
        assert_eq!(cell.as_string(), Some(b"hello world".as_slice()));
    }

    #[test]
    fn valuecell_shared_make_mut_is_cow() {
        // Two Entries sharing the same Arc — mutating one must not observably
        // affect the other.  This is the property that lets the persistence
        // snapshot safely hold a pointer while writers keep mutating.
        let arc = Arc::new(Value::String(b"orig".to_vec()));
        let snapshot_side = ValueCell::Shared(Arc::clone(&arc));
        let mut writer_side = ValueCell::Shared(arc);
        writer_side
            .as_mut()
            .as_string_mut()
            .unwrap()
            .extend_from_slice(b"-modified");
        assert_eq!(writer_side.as_string(), Some(b"orig-modified".as_slice()));
        assert_eq!(snapshot_side.as_string(), Some(b"orig".as_slice()));
    }

    // ── Eviction tests ────────────────────────────────────────────────────────

    fn make_db_with_eviction(memory_limit: usize, threshold: f64, policy: EvictionPolicy) -> Db {
        Db::new(memory_limit).with_eviction(threshold, policy, HashMap::new())
    }

    // Populate a namespace with three entries whose sizes are all equal.
    // Returns the per-entry size: ns.len() + key.len() + value.len().
    fn populate_ns(db: &mut Db, ns: &str, entries: &[(&str, u64)], value: &[u8]) -> usize {
        for (key, hits) in entries {
            db.put(ns, key, Entry::new(value.to_vec(), None));
            db.entries
                .get_mut(ns)
                .unwrap()
                .get_mut(*key)
                .unwrap()
                .hits
                .store(*hits, Ordering::Relaxed);
        }
        Db::entry_size(ns, entries[0].0, value.len())
    }

    #[test]
    fn evict_for_write_returns_true_when_net_delta_zero() {
        let mut db = make_db_with_eviction(100, 1.0, EvictionPolicy::Lfu);
        assert!(db.evict_for_write("ns", 0));
    }

    #[test]
    fn evict_for_write_returns_false_when_policy_none() {
        let mut db = make_db_with_eviction(100, 0.0, EvictionPolicy::None);
        assert!(!db.evict_for_write("ns", 5));
    }

    #[test]
    fn evict_for_write_at_default_threshold_evicts_when_write_crosses_limit() {
        let mut db = make_db_with_eviction(100, 1.0, EvictionPolicy::Lfu);
        db.put("ns", "a", Entry::new(b"vvv".to_vec(), None));
        assert_eq!(db.used_bytes, 6);
        assert!(db.evict_for_write("ns", 100));
        assert!(!db.entries.contains_key("ns"));
    }

    #[test]
    fn evict_for_write_proactive_threshold_triggers_before_hard_limit() {
        let mut db = make_db_with_eviction(100, 0.8, EvictionPolicy::Lfu);
        db.put("ns", "a", Entry::new(vec![b'x'; 70], None));
        assert!(db.should_trigger_eviction("ns", 20));
        assert!(!db.should_trigger_eviction("ns", 5));
        assert!(db.evict_for_write("ns", 20));
        assert!(!db.entries.contains_key("ns"));
    }

    #[test]
    fn evict_lfu_evicts_lowest_hit_key_first() {
        // memory_limit=30, threshold=0.0 → always triggers
        let mut db = make_db_with_eviction(30, 0.0, EvictionPolicy::Lfu);
        // Each entry: "ns"(2)+"x"(1)+"vvv"(3) = 6 bytes; 3 entries = 18 used
        let entry_size = populate_ns(&mut db, "ns", &[("a", 3), ("b", 1), ("c", 5)], b"vvv");
        assert_eq!(db.used_bytes, entry_size * 3);
        // net_delta=15: would use 33 > 30; overflow=3; b (hits=1) evicted first
        assert!(db.evict_for_write("ns", 15));
        assert!(
            db.entries.get("ns").unwrap().get("b").is_none(),
            "b should be evicted"
        );
        assert!(db.entries.get("ns").unwrap().get("a").is_some());
        assert!(db.entries.get("ns").unwrap().get("c").is_some());
    }

    #[test]
    fn evict_mfu_evicts_highest_hit_key_first() {
        let mut db = make_db_with_eviction(30, 0.0, EvictionPolicy::Mfu);
        populate_ns(&mut db, "ns", &[("a", 3), ("b", 1), ("c", 5)], b"vvv");
        // net_delta=15: overflow=3; c (hits=5) evicted first
        assert!(db.evict_for_write("ns", 15));
        assert!(
            db.entries.get("ns").unwrap().get("c").is_none(),
            "c should be evicted"
        );
        assert!(db.entries.get("ns").unwrap().get("a").is_some());
        assert!(db.entries.get("ns").unwrap().get("b").is_some());
    }

    #[test]
    fn evict_for_write_returns_false_when_not_enough_keys_to_evict() {
        let mut db = make_db_with_eviction(10, 0.0, EvictionPolicy::Lfu);
        // "ns"(2)+"a"(1)+"vvv"(3) = 6 bytes; net_delta=10 → need 6+10=16, overflow=6
        // Only 6 bytes available to free (evict "a"), but 6 < overflow=6 → freed=6 >= overflow=6 → fits
        // Actually 6-6+10 = 10 <= 10 → true. Let's use a bigger delta.
        // net_delta=15: 6+15=21 > 10, overflow=11; only "a"(6) can be evicted → freed=6 < 11
        db.put("ns", "a", Entry::new(b"vvv".to_vec(), None));
        assert!(!db.evict_for_write("ns", 15));
    }

    #[test]
    fn evict_for_write_returns_true_when_exact_fit_after_eviction() {
        // memory_limit=12, threshold=0.0, LRU
        // "ns"(2)+"a"(1)+"vvv"(3)=6, "ns"(2)+"b"(1)+"vvv"(3)=6 → used=12
        // net_delta=6: 12+6=18, overflow=6; evict "a"(6) → used=6, 6+6=12 <= 12 → true
        let mut db = make_db_with_eviction(12, 0.0, EvictionPolicy::Lfu);
        populate_ns(&mut db, "ns", &[("a", 0), ("b", 1)], b"vvv");
        assert_eq!(db.used_bytes, 12);
        assert!(db.evict_for_write("ns", 6));
        assert!(db.entries.get("ns").unwrap().get("a").is_none());
    }

    #[test]
    fn per_namespace_policy_overrides_global() {
        let mut ns_policies = HashMap::new();
        ns_policies.insert("special".to_owned(), EvictionPolicy::Mfu);
        let db = Db::new(100).with_eviction(1.0, EvictionPolicy::Lfu, ns_policies);
        assert_eq!(db.policy_for_namespace("special"), EvictionPolicy::Mfu);
        assert_eq!(db.policy_for_namespace("other"), EvictionPolicy::Lfu);
    }

    #[test]
    fn net_delta_new_key() {
        let db = Db::new(1000);
        // "ns"(2)+"k"(1)+"val"(3) = 6, old=0
        assert_eq!(db.net_delta("ns", "k", 3), 6);
    }

    #[test]
    fn net_delta_existing_key_grows() {
        let mut db = Db::new(1000);
        db.put("ns", "k", Entry::new(b"hi".to_vec(), None));
        // old: "ns"(2)+"k"(1)+"hi"(2)=5; new: "ns"(2)+"k"(1)+"hello"(5)=8; delta=3
        assert_eq!(db.net_delta("ns", "k", 5), 3);
    }

    #[test]
    fn net_delta_existing_key_shrinks_returns_zero() {
        let mut db = Db::new(1000);
        db.put("ns", "k", Entry::new(b"hello".to_vec(), None));
        // old=8, new=5: saturating_sub → 0
        assert_eq!(db.net_delta("ns", "k", 2), 0);
    }

    // ── EAR tests ─────────────────────────────────────────────────────────────

    #[test]
    fn tracks_hits_returns_false_for_ear() {
        let mut ns_policies = HashMap::new();
        ns_policies.insert("ns".to_owned(), EvictionPolicy::ExpireAfterRead);
        let db = Db::new(1000).with_eviction(1.0, EvictionPolicy::None, ns_policies);
        assert!(!db.tracks_hits("ns"));
    }

    #[test]
    fn tracks_hits_returns_true_for_lfu_and_mfu() {
        let db_lfu = Db::new(1000).with_eviction(1.0, EvictionPolicy::Lfu, HashMap::new());
        assert!(db_lfu.tracks_hits("any"));
        let db_mfu = Db::new(1000).with_eviction(1.0, EvictionPolicy::Mfu, HashMap::new());
        assert!(db_mfu.tracks_hits("any"));
    }

    #[test]
    fn evict_for_write_returns_false_for_ear() {
        let mut ns_policies = HashMap::new();
        ns_policies.insert("ns".to_owned(), EvictionPolicy::ExpireAfterRead);
        let mut db = Db::new(100).with_eviction(0.0, EvictionPolicy::None, ns_policies);
        assert!(!db.evict_for_write("ns", 5));
    }

    #[test]
    fn is_ear_namespace_returns_true_for_ear() {
        let mut ns_policies = HashMap::new();
        ns_policies.insert("session".to_owned(), EvictionPolicy::ExpireAfterRead);
        let db = Db::new(1000).with_eviction(1.0, EvictionPolicy::None, ns_policies);
        assert!(db.is_ear_namespace("session"));
        assert!(!db.is_ear_namespace("other"));
    }

    #[test]
    fn mark_ear_marks_existing_non_expired_key() {
        let mut db = Db::new(1000);
        db.put("ns", "k", Entry::new(b"v".to_vec(), None));
        db.mark_ear("ns", "k");
        assert!(db.ear_pending.contains(&("ns".to_owned(), "k".to_owned())));
    }

    #[test]
    fn mark_ear_does_not_mark_missing_key() {
        let mut db = Db::new(1000);
        db.mark_ear("ns", "k");
        assert!(!db.ear_pending.contains(&("ns".to_owned(), "k".to_owned())));
    }

    #[test]
    fn mark_ear_does_not_mark_expired_key() {
        let mut db = Db::new(1000);
        let expired = Entry {
            value: ValueCell::new(Value::String(b"v".to_vec())),
            hits: AtomicU64::new(0),
            expiry: Some(Instant::now() - Duration::from_secs(1)),
        };
        db.put("ns", "k", expired);
        db.mark_ear("ns", "k");
        assert!(!db.ear_pending.contains(&("ns".to_owned(), "k".to_owned())));
    }

    #[test]
    fn put_clears_ear_mark() {
        let mut db = Db::new(1000);
        db.put("ns", "k", Entry::new(b"v".to_vec(), None));
        db.mark_ear("ns", "k");
        assert!(db.ear_pending.contains(&("ns".to_owned(), "k".to_owned())));
        db.put("ns", "k", Entry::new(b"v2".to_vec(), None));
        assert!(!db.ear_pending.contains(&("ns".to_owned(), "k".to_owned())));
    }

    #[test]
    fn delete_clears_ear_mark() {
        let mut db = Db::new(1000);
        db.put("ns", "k", Entry::new(b"v".to_vec(), None));
        db.mark_ear("ns", "k");
        db.delete("ns", "k");
        assert!(!db.ear_pending.contains(&("ns".to_owned(), "k".to_owned())));
    }

    #[test]
    fn flush_all_clears_ear_marks() {
        let mut db = Db::new(1000);
        db.put("ns", "k", Entry::new(b"v".to_vec(), None));
        db.mark_ear("ns", "k");
        db.flush_all();
        assert!(db.ear_pending.is_empty());
    }

    #[test]
    fn metric_namespace_cardinality_caps_overflow_to_other() {
        let global = GlobalAccounting::new(1024 * 1024);
        for i in 0..MAX_METRIC_NAMESPACES {
            let ns = format!("ns{i}");
            let m = global.adjust(&ns, 0, 10, 1);
            assert_eq!(m.namespace, ns);
        }
        let overflow = global.adjust("overflow_ns", 0, 10, 1);
        assert_eq!(overflow.namespace, OVERFLOW_METRIC_NAMESPACE);
        assert_eq!(
            global.metric_namespace("another_overflow"),
            OVERFLOW_METRIC_NAMESPACE
        );
        assert_eq!(global.metric_namespace("ns0"), "ns0");
    }
}
