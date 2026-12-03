use std::cmp::Reverse;
use std::collections::{HashMap, HashSet, VecDeque};
use std::ops::Deref;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant, SystemTime};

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
pub(crate) struct ZSetData {
    /// Entries sorted by (score ASC, member ASC).
    pub sorted: Vec<ZEntry>,
    /// Member → score index for O(1) lookups.
    pub index: HashMap<Vec<u8>, f64>,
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

#[derive(Clone)]
pub(crate) enum Value {
    String(Vec<u8>),
    List(VecDeque<Vec<u8>>),
    Hash(HashMap<Vec<u8>, Vec<u8>>),
    Set(HashSet<Vec<u8>>),
    /// Dual-structure: sorted vec + member→score index.
    ZSet(ZSetData),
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

    pub(crate) fn type_name(&self) -> &'static str {
        match self {
            Value::String(_) => "string",
            Value::List(_) => "list",
            Value::Hash(_) => "hash",
            Value::Set(_) => "set",
            Value::ZSet(_) => "zset",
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
pub(crate) enum ValueCell {
    Inline(Value),
    Shared(Arc<Value>),
}

/// When true, new entries wrap their value in `Arc`; when false, values are
/// stored inline.  Set once at startup from config — read uncontended on
/// every write.
static SHARED_VALUES: AtomicBool = AtomicBool::new(true);

/// Toggle the variant picked by [`ValueCell::new`].  Call once at startup
/// after parsing config; later changes affect only subsequent constructions.
pub(crate) fn set_shared_values(enabled: bool) {
    SHARED_VALUES.store(enabled, Ordering::Relaxed);
}

pub(crate) fn shared_values_enabled() -> bool {
    SHARED_VALUES.load(Ordering::Relaxed)
}

impl ValueCell {
    /// Construct based on the process-wide sharing flag.
    pub(crate) fn new(value: Value) -> Self {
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

pub(crate) struct Entry {
    pub(crate) value: ValueCell,
    /// Hit counter for LFU/MFU eviction.  Stored as an atomic so read commands
    /// can increment it while holding only a read lock on the store.
    pub(crate) hits: AtomicU64,
    pub(crate) expiry: Option<Instant>,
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
    pub(crate) fn new(value: Vec<u8>, ttl: Option<Duration>) -> Self {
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
}

impl NsCounters {
    fn new() -> Self {
        Self {
            keys: AtomicUsize::new(0),
            bytes: AtomicUsize::new(0),
        }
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
    namespaces: RwLock<HashMap<String, NsCounters>>,
}

impl GlobalAccounting {
    pub(crate) fn new(memory_limit: usize) -> Self {
        metrics::gauge!("kvns_memory_limit_bytes").set(memory_limit as f64);
        metrics::gauge!("kvns_memory_used_bytes_total").set(0.0);
        Self {
            memory_limit,
            used_bytes: AtomicUsize::new(0),
            namespaces: RwLock::new(HashMap::new()),
        }
    }

    pub(crate) fn used_bytes(&self) -> usize {
        self.used_bytes.load(Ordering::Relaxed)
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
        let ns_names: Vec<String> = {
            let map = self.namespaces.read();
            for counters in map.values() {
                counters.keys.store(0, Ordering::Relaxed);
                counters.bytes.store(0, Ordering::Relaxed);
            }
            map.keys().cloned().collect()
        };
        for ns in ns_names {
            metrics::gauge!("kvns_keys_total", "namespace" => ns.clone()).set(0.0);
            metrics::gauge!("kvns_memory_used_bytes", "namespace" => ns).set(0.0);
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

pub(crate) struct Db {
    pub(crate) entries: HashMap<String, HashMap<String, Entry>>,
    pub(crate) used_bytes: usize,
    pub(crate) memory_limit: usize,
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
}

impl Db {
    pub(crate) fn new(memory_limit: usize) -> Self {
        Self::with_global(Arc::new(GlobalAccounting::new(memory_limit)))
    }

    pub(crate) fn with_global(global: Arc<GlobalAccounting>) -> Self {
        let memory_limit = global.memory_limit;
        Self {
            entries: HashMap::new(),
            used_bytes: 0,
            memory_limit,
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
        }
    }

    pub(crate) fn global_used_bytes(&self) -> usize {
        self.global.used_bytes()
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
            EvictionPolicy::Lfu | EvictionPolicy::Mfu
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
        let threshold_bytes = (self.memory_limit as f64 * self.eviction_threshold) as usize;
        let would_use = self.global_used_bytes().saturating_add(net_delta);
        if would_use <= self.memory_limit
            && (self.eviction_threshold <= 0.0 || would_use <= threshold_bytes)
        {
            return true;
        }
        let target_limit = if would_use > self.memory_limit {
            self.memory_limit
        } else {
            threshold_bytes
        };

        const EVICTION_SAMPLE_SIZE: usize = 32;
        const MAX_ROUNDS: usize = 20;
        let mut total_count = 0u64;
        let mut rounds = 0;
        let mut candidates: Vec<(String, u64, usize)> = Vec::with_capacity(EVICTION_SAMPLE_SIZE);
        while self.global_used_bytes().saturating_add(net_delta) > target_limit
            && rounds < MAX_ROUNDS
        {
            let cur_would_use = self.global_used_bytes().saturating_add(net_delta);
            if cur_would_use <= target_limit {
                break;
            }
            let overflow = cur_would_use - target_limit;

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
                EvictionPolicy::Lfu => candidates.sort_unstable_by_key(|(_, hits, _)| *hits),
                EvictionPolicy::Mfu => {
                    candidates.sort_unstable_by_key(|(_, hits, _)| Reverse(*hits))
                }
                EvictionPolicy::None | EvictionPolicy::ExpireAfterRead => unreachable!(),
            }

            let mut freed = 0usize;
            for (key, _, size) in candidates.drain(..) {
                if freed >= overflow {
                    break;
                }
                self.delete_deferred(namespace, &key);
                freed = freed.saturating_add(size);
                total_count += 1;
            }
            rounds += 1;
        }

        if total_count > 0 {
            tracing::debug!(namespace, rounds, total_count, "evicted keys");
            let m = self.global.snapshot_ns(namespace);
            let metric_ns = m.namespace.clone();
            m.emit();
            metrics::counter!("kvns_evictions_total", "namespace" => metric_ns)
                .increment(total_count);
        }

        self.global_used_bytes().saturating_add(net_delta) <= self.memory_limit
    }

    pub(crate) fn should_trigger_eviction(&self, namespace: &str, net_delta: usize) -> bool {
        if net_delta == 0 {
            return false;
        }
        let would_use = self.global_used_bytes().saturating_add(net_delta);
        if would_use > self.memory_limit {
            return true;
        }
        if matches!(
            self.policy_for_namespace(namespace),
            EvictionPolicy::Lfu | EvictionPolicy::Mfu
        ) && self.eviction_threshold > 0.0
            && self.eviction_threshold < 1.0
        {
            let threshold_bytes = (self.memory_limit as f64 * self.eviction_threshold) as usize;
            return would_use > threshold_bytes;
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

    pub(crate) fn put_deferred(
        &mut self,
        namespace: &str,
        key: &str,
        entry: Entry,
    ) -> StoreMetrics {
        if !self.ear_pending.is_empty() {
            self.ear_pending
                .remove(&(namespace.to_owned(), key.to_owned()));
        }

        let new_size = Self::entry_size(namespace, key, entry.value.byte_len());

        let ns_map = match self.entries.get_mut(namespace) {
            Some(m) => m,
            None => self.entries.entry(namespace.to_owned()).or_default(),
        };
        let existed = ns_map.contains_key(key);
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

        let key_delta = if existed { 0 } else { 1 };
        self.global.adjust(namespace, old_size, new_size, key_delta)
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
        } else {
            self.touch_key_version(namespace, key);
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
            self.global.adjust(namespace, size, 0, -1)
        } else {
            self.global.snapshot_ns(namespace)
        };
        (removed, m)
    }

    pub(crate) fn delete(&mut self, namespace: &str, key: &str) -> Option<Entry> {
        let (entry, m) = self.delete_deferred(namespace, key);
        m.emit();
        entry
    }

    pub(crate) fn total_keys(&self) -> usize {
        self.entries
            .values()
            .map(|ns| ns.values().filter(|e| !e.is_expired()).count())
            .sum()
    }

    pub(crate) fn flush_all(&mut self) {
        self.clear_local();
        self.global.reset_all();
    }

    fn clear_local(&mut self) {
        self.entries.clear();
        self.used_bytes = 0;
        self.namespace_bytes.clear();
        self.ear_pending.clear();
        self.write_version += 1;
        self.flush_version += 1;
        self.key_versions.clear();
    }
}

pub(crate) struct StoreShards {
    shards: Box<[RwLock<Db>]>,
    hasher: RandomState,
    global: Arc<GlobalAccounting>,
    exec_gate: tokio::sync::RwLock<()>,
}

impl StoreShards {
    pub(crate) fn new(memory_limit: usize, shard_count: usize) -> Self {
        let n = shard_count.max(1);
        let global = Arc::new(GlobalAccounting::new(memory_limit));
        let shards = (0..n)
            .map(|_| RwLock::new(Db::with_global(Arc::clone(&global))))
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Self {
            shards,
            hasher: RandomState::new(),
            global,
            exec_gate: tokio::sync::RwLock::new(()),
        }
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

    /// Apply eviction configuration to every shard.
    pub(crate) fn with_eviction(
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

    /// Which shard owns `(namespace, key)`. Mirrors the sharded backend's
    /// hashing so distribution is uniform.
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

    pub(crate) fn snapshot_entries(&self) -> HashMap<String, HashMap<String, Entry>> {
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

    pub(crate) fn load_entries(&self, entries: HashMap<String, HashMap<String, Entry>>) {
        for (ns, ns_map) in entries {
            for (key, entry) in ns_map {
                let mut db = self.write_shard(&ns, &key);
                db.put(&ns, &key, entry);
            }
        }
    }

    pub(crate) fn flush_all(&self) {
        let mut guards = self.write_all();
        for db in &mut guards {
            db.clear_local();
        }
        drop(guards);
        self.global.reset_all();
    }
}

pub(crate) type Store = Arc<StoreShards>;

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
