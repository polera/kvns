use std::collections::{HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime};

use tokio::sync::watch;
use tracing::{debug, error, info};

use crate::store::{
    Db, Entry, Store, StreamConsumerGroup, StreamData, StreamEntry, StreamId, StreamPendingEntry,
    Value, ValueCell, ZEntry, ZSetData,
};

// ── Serializable mirror types ─────────────────────────────────────────────────

/// rkyv mirror of a hash field/value pair.
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
struct PersistedHashEntry {
    field: Vec<u8>,
    value: Vec<u8>,
}

/// rkyv mirror of a sorted-set entry.
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
struct PersistedZEntry {
    score: f64,
    member: Vec<u8>,
}

#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
struct PersistedStreamEntry {
    ms: u64,
    seq: u64,
    fields: Vec<(Vec<u8>, Vec<u8>)>,
}

#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
struct PersistedStreamPending {
    ms: u64,
    seq: u64,
    consumer: Vec<u8>,
    delivered_at_ms: u64,
    delivery_count: u64,
}

#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
struct PersistedStreamGroup {
    name: Vec<u8>,
    last_ms: u64,
    last_seq: u64,
    pending: Vec<PersistedStreamPending>,
}

#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
struct PersistedStreamData {
    entries: Vec<PersistedStreamEntry>,
    last_ms: u64,
    last_seq: u64,
    groups: Vec<PersistedStreamGroup>,
}

/// rkyv mirror of `Value`. Uses `Vec` instead of `VecDeque` (not yet supported
/// by rkyv) and is converted to/from the store type at persist boundaries.
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
enum PersistedValue {
    String(Vec<u8>),
    List(Vec<Vec<u8>>),
    Hash(Vec<PersistedHashEntry>),
    Set(Vec<Vec<u8>>),
    ZSet(Vec<PersistedZEntry>),
    Stream(PersistedStreamData),
    Parquet(Vec<u8>),
}

#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
struct PersistedEntry {
    value: PersistedValue,
    hits: u64,
    /// Milliseconds since the Unix epoch at which this entry expires.
    /// `None` means no expiry.
    expiry_unix_ms: Option<u64>,
}

#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
struct PersistedDb {
    entries: HashMap<String, HashMap<String, PersistedEntry>>,
}

// ── Value conversion helpers ──────────────────────────────────────────────────

impl From<&Value> for PersistedValue {
    fn from(v: &Value) -> Self {
        match v {
            Value::String(b) => PersistedValue::String(b.clone()),
            Value::List(items) => PersistedValue::List(items.iter().cloned().collect()),
            Value::Hash(m) => PersistedValue::Hash(
                m.iter()
                    .map(|(k, v)| PersistedHashEntry {
                        field: k.clone(),
                        value: v.clone(),
                    })
                    .collect(),
            ),
            Value::Set(s) => PersistedValue::Set(s.iter().cloned().collect()),
            Value::ZSet(data) => PersistedValue::ZSet(
                data.sorted
                    .iter()
                    .map(|e| PersistedZEntry {
                        score: e.score,
                        member: e.member.clone(),
                    })
                    .collect(),
            ),
            Value::Stream(data) => PersistedValue::Stream(PersistedStreamData {
                entries: data
                    .entries
                    .iter()
                    .map(|e| PersistedStreamEntry {
                        ms: e.id.ms,
                        seq: e.id.seq,
                        fields: e.fields.clone(),
                    })
                    .collect(),
                last_ms: data.last_id.ms,
                last_seq: data.last_id.seq,
                groups: data
                    .groups
                    .iter()
                    .map(|(name, g)| PersistedStreamGroup {
                        name: name.clone(),
                        last_ms: g.last_delivered_id.ms,
                        last_seq: g.last_delivered_id.seq,
                        pending: g
                            .pending
                            .iter()
                            .map(|(id, p)| PersistedStreamPending {
                                ms: id.ms,
                                seq: id.seq,
                                consumer: p.consumer.clone(),
                                delivered_at_ms: p.delivered_at_ms,
                                delivery_count: p.delivery_count,
                            })
                            .collect(),
                    })
                    .collect(),
            }),
            Value::Parquet(b) => PersistedValue::Parquet(b.clone()),
        }
    }
}

impl From<PersistedValue> for Value {
    fn from(p: PersistedValue) -> Self {
        match p {
            PersistedValue::String(b) => Value::String(b),
            PersistedValue::List(items) => Value::List(items.into_iter().collect()),
            PersistedValue::Hash(entries) => {
                let mut map = HashMap::new();
                for e in entries {
                    map.insert(e.field, e.value);
                }
                Value::Hash(map)
            }
            PersistedValue::Set(items) => {
                let mut set = HashSet::new();
                for item in items {
                    set.insert(item);
                }
                Value::Set(set)
            }
            PersistedValue::ZSet(entries) => {
                let mut index: HashMap<Vec<u8>, f64> = HashMap::new();
                for e in entries {
                    if !e.score.is_nan() {
                        index.insert(e.member, e.score);
                    }
                }
                let mut sorted: Vec<ZEntry> = index
                    .iter()
                    .map(|(member, &score)| ZEntry {
                        score,
                        member: member.clone(),
                    })
                    .collect();
                sorted.sort_by(|a, b| {
                    a.score
                        .total_cmp(&b.score)
                        .then_with(|| a.member.cmp(&b.member))
                });
                Value::ZSet(ZSetData { sorted, index })
            }
            PersistedValue::Stream(data) => Value::Stream(StreamData {
                entries: data
                    .entries
                    .into_iter()
                    .map(|e| StreamEntry {
                        id: StreamId {
                            ms: e.ms,
                            seq: e.seq,
                        },
                        fields: e.fields,
                    })
                    .collect(),
                last_id: StreamId {
                    ms: data.last_ms,
                    seq: data.last_seq,
                },
                groups: data
                    .groups
                    .into_iter()
                    .map(|g| {
                        let pending = g
                            .pending
                            .into_iter()
                            .map(|p| {
                                (
                                    StreamId {
                                        ms: p.ms,
                                        seq: p.seq,
                                    },
                                    StreamPendingEntry {
                                        consumer: p.consumer,
                                        delivered_at_ms: p.delivered_at_ms,
                                        delivery_count: p.delivery_count,
                                    },
                                )
                            })
                            .collect();
                        (
                            g.name,
                            StreamConsumerGroup {
                                last_delivered_id: StreamId {
                                    ms: g.last_ms,
                                    seq: g.last_seq,
                                },
                                pending,
                            },
                        )
                    })
                    .collect(),
            }),
            PersistedValue::Parquet(b) => Value::Parquet(b),
        }
    }
}

// ── Entry conversion helpers ──────────────────────────────────────────────────

fn entry_to_persisted(entry: &Entry) -> PersistedEntry {
    let expiry_unix_ms = entry.expiry.and_then(|instant| {
        let remaining = instant.saturating_duration_since(Instant::now());
        SystemTime::now()
            .checked_add(remaining)
            .and_then(|t| t.duration_since(SystemTime::UNIX_EPOCH).ok())
            .map(|d| d.as_millis() as u64)
    });
    PersistedEntry {
        value: PersistedValue::from(&*entry.value),
        hits: entry.hits.load(Ordering::Relaxed),
        expiry_unix_ms,
    }
}

fn persisted_to_entry(p: PersistedEntry) -> Option<Entry> {
    let expiry = match p.expiry_unix_ms {
        None => None,
        Some(ms) => {
            let target = SystemTime::UNIX_EPOCH.checked_add(Duration::from_millis(ms))?;
            let remaining = target.duration_since(SystemTime::now()).ok()?;
            Some(Instant::now().checked_add(remaining)?)
        }
    };
    Some(Entry {
        value: ValueCell::new(Value::from(p.value)),
        hits: AtomicU64::new(p.hits),
        expiry,
    })
}

pub fn encode_entry(entry: &Entry) -> io::Result<Vec<u8>> {
    let persisted = entry_to_persisted(entry);
    rkyv::to_bytes::<rkyv::rancor::Error>(&persisted)
        .map(|aligned| aligned.into_vec())
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))
}

pub fn decode_entry(bytes: &[u8]) -> io::Result<Option<Entry>> {
    let persisted = rkyv::from_bytes::<PersistedEntry, rkyv::rancor::Error>(bytes)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
    Ok(persisted_to_entry(persisted))
}

// ── Public I/O functions ──────────────────────────────────────────────────────

fn persisted_db_from_entries(entries: &HashMap<String, HashMap<String, Entry>>) -> PersistedDb {
    PersistedDb {
        entries: entries
            .iter()
            .map(|(ns, ns_map)| {
                let persisted_ns = ns_map
                    .iter()
                    .map(|(key, entry)| (key.clone(), entry_to_persisted(entry)))
                    .collect();
                (ns.clone(), persisted_ns)
            })
            .collect(),
    }
}

static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

fn unique_temp_path(path: &Path) -> PathBuf {
    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let mut name = path
        .file_name()
        .map(|n| n.to_os_string())
        .unwrap_or_else(|| std::ffi::OsString::from("kvns"));
    name.push(format!(".{}.{}.tmp", std::process::id(), seq));
    match path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent.join(name),
        _ => PathBuf::from(name),
    }
}

fn sync_parent_dir(path: &Path) {
    let dir_path = match path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        _ => Path::new("."),
    };
    if let Ok(dir) = File::open(dir_path) {
        let _ = dir.sync_all();
    }
}

pub fn encode_snapshot(entries: &HashMap<String, HashMap<String, Entry>>) -> io::Result<Vec<u8>> {
    let persisted = persisted_db_from_entries(entries);
    rkyv::to_bytes::<rkyv::rancor::Error>(&persisted)
        .map(|b| b.to_vec())
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))
}

pub fn decode_snapshot(bytes: &[u8]) -> io::Result<HashMap<String, HashMap<String, Entry>>> {
    let persisted = rkyv::from_bytes::<PersistedDb, rkyv::rancor::Error>(bytes)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
    let mut out: HashMap<String, HashMap<String, Entry>> = HashMap::new();
    for (ns, ns_map) in persisted.entries {
        let dst = out.entry(ns).or_default();
        for (key, p_entry) in ns_map {
            if let Some(entry) = persisted_to_entry(p_entry) {
                dst.insert(key, entry);
            }
        }
    }
    Ok(out)
}

pub fn save_entries(
    entries: &HashMap<String, HashMap<String, Entry>>,
    path: &Path,
) -> io::Result<()> {
    let persisted = persisted_db_from_entries(entries);

    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)?;
    }

    let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&persisted)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;

    let tmp = unique_temp_path(path);
    let write_res = (|| -> io::Result<()> {
        let mut file = OpenOptions::new().write(true).create_new(true).open(&tmp)?;
        file.write_all(&bytes)?;
        file.sync_all()?;
        Ok(())
    })();
    if let Err(e) = write_res {
        let _ = fs::remove_file(&tmp);
        return Err(e);
    }
    if let Err(e) = fs::rename(&tmp, path) {
        let _ = fs::remove_file(&tmp);
        return Err(e);
    }
    sync_parent_dir(path);
    Ok(())
}

pub fn load(path: &Path, memory_limit: usize) -> io::Result<Db> {
    let bytes = fs::read(path)?;
    let persisted = rkyv::from_bytes::<PersistedDb, rkyv::rancor::Error>(&bytes)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;

    let mut db = Db::new(memory_limit);
    for (ns, ns_map) in persisted.entries {
        for (key, p_entry) in ns_map {
            if let Some(entry) = persisted_to_entry(p_entry) {
                db.put(&ns, &key, entry);
            }
        }
    }
    Ok(db)
}

pub async fn run_periodic_flush(
    store: Store,
    path: PathBuf,
    interval_secs: u64,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    info!(
        path = %path.display(),
        interval_secs,
        "persistence flush task started"
    );
    let mut ticker = tokio::time::interval(Duration::from_secs(interval_secs.max(1)));
    ticker.tick().await;
    loop {
        tokio::select! {
            _ = ticker.tick() => {}
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    break;
                }
                continue;
            }
        }
        let entries_clone = store.snapshot_entries();
        let flush_path = path.clone();
        match tokio::task::spawn_blocking(move || save_entries(&entries_clone, &flush_path)).await {
            Ok(Ok(())) => debug!(path = %path.display(), "flushed store to disk"),
            Ok(Err(e)) => {
                error!(error = %e, path = %path.display(), "failed to flush store to disk")
            }
            Err(e) => {
                error!(error = %e, path = %path.display(), "flush task join error")
            }
        }
    }
}

// ── Tests ─────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::DEFAULT_MEMORY_LIMIT;
    use std::sync::atomic::{AtomicU64, Ordering};

    fn temp_path() -> PathBuf {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let n = COUNTER.fetch_add(1, Ordering::SeqCst);
        std::env::temp_dir().join(format!("kvns_test_{}_{}.bin", std::process::id(), n))
    }

    fn string_entry(val: &str) -> Entry {
        Entry::new(val.as_bytes().to_vec(), None)
    }

    // ── Conversion helpers ────────────────────────────────────────────────────

    #[test]
    fn entry_without_expiry_roundtrips() {
        let entry = string_entry("hello");
        let p = entry_to_persisted(&entry);
        assert!(p.expiry_unix_ms.is_none());
        let restored = persisted_to_entry(p).unwrap();
        assert_eq!(restored.value.as_string().unwrap(), b"hello");
        assert_eq!(restored.hits.load(Ordering::Relaxed), 0);
        assert!(restored.expiry.is_none());
    }

    #[test]
    fn entry_with_future_ttl_roundtrips() {
        let mut entry = string_entry("v");
        entry.expiry = Some(Instant::now() + Duration::from_secs(3600));
        let p = entry_to_persisted(&entry);
        assert!(p.expiry_unix_ms.is_some());
        let restored = persisted_to_entry(p).unwrap();
        // Remaining TTL should be close to 3600 s
        let remaining = restored
            .expiry
            .unwrap()
            .saturating_duration_since(Instant::now());
        assert!(
            remaining.as_secs() > 3590,
            "TTL should be ~3600s, got {:?}",
            remaining
        );
    }

    #[test]
    fn expired_entry_is_dropped_on_load() {
        let mut entry = string_entry("v");
        // Already expired
        entry.expiry = Some(Instant::now() - Duration::from_secs(1));
        let p = entry_to_persisted(&entry);
        // expiry_unix_ms will be None because saturating_duration_since returns 0
        // for already-past instants, so SystemTime::now() + 0 is in the past.
        assert!(persisted_to_entry(p).is_none());
    }

    // ── Save / load roundtrip ─────────────────────────────────────────────────

    #[test]
    fn save_and_load_roundtrip() {
        let path = temp_path();
        let mut db = Db::new(DEFAULT_MEMORY_LIMIT);
        db.put("default", "foo", string_entry("bar"));
        db.put("ns1", "x", string_entry("42"));

        save_entries(&db.entries, &path).expect("save failed");
        let loaded = load(&path, DEFAULT_MEMORY_LIMIT).expect("load failed");

        assert_eq!(
            loaded
                .entries
                .get("default")
                .and_then(|ns| ns.get("foo"))
                .and_then(|e| e.value.as_string()),
            Some(b"bar".as_slice())
        );
        assert_eq!(
            loaded
                .entries
                .get("ns1")
                .and_then(|ns| ns.get("x"))
                .and_then(|e| e.value.as_string()),
            Some(b"42".as_slice())
        );
        assert_eq!(loaded.used_bytes, db.used_bytes);

        let _ = fs::remove_file(&path);
    }

    #[test]
    fn load_skips_expired_entries() {
        let path = temp_path();
        let mut db = Db::new(DEFAULT_MEMORY_LIMIT);
        db.put("default", "live", string_entry("v"));
        // Inject an already-expired entry directly (bypassing put's normal path)
        db.entries.entry("default".to_owned()).or_default().insert(
            "dead".to_owned(),
            Entry {
                value: ValueCell::new(Value::String(b"v".to_vec())),
                hits: AtomicU64::new(0),
                expiry: Some(Instant::now() - Duration::from_secs(1)),
            },
        );

        save_entries(&db.entries, &path).expect("save failed");
        let loaded = load(&path, DEFAULT_MEMORY_LIMIT).expect("load failed");

        assert!(
            loaded
                .entries
                .get("default")
                .and_then(|ns| ns.get("live"))
                .is_some()
        );
        assert!(
            loaded
                .entries
                .get("default")
                .and_then(|ns| ns.get("dead"))
                .is_none()
        );

        let _ = fs::remove_file(&path);
    }

    #[test]
    fn load_nonexistent_file_returns_not_found() {
        let path = temp_path(); // never created
        let result = load(&path, DEFAULT_MEMORY_LIMIT);
        assert!(result.is_err());
        assert_eq!(result.err().unwrap().kind(), io::ErrorKind::NotFound);
    }

    #[test]
    fn hash_value_roundtrips() {
        use std::collections::HashMap;
        let path = temp_path();
        let mut db = Db::new(DEFAULT_MEMORY_LIMIT);
        let mut hm = HashMap::new();
        hm.insert(b"field1".to_vec(), b"val1".to_vec());
        hm.insert(b"field2".to_vec(), b"val2".to_vec());
        db.put(
            "default",
            "myhash",
            Entry {
                value: ValueCell::new(Value::Hash(hm)),
                hits: AtomicU64::new(0),
                expiry: None,
            },
        );
        save_entries(&db.entries, &path).expect("save failed");
        let loaded = load(&path, DEFAULT_MEMORY_LIMIT).expect("load failed");
        let entry = loaded
            .entries
            .get("default")
            .and_then(|ns| ns.get("myhash"))
            .unwrap();
        let hash = entry.value.as_hash().unwrap();
        assert_eq!(hash.get(b"field1".as_slice()), Some(&b"val1".to_vec()));
        assert_eq!(hash.get(b"field2".as_slice()), Some(&b"val2".to_vec()));
        let _ = fs::remove_file(&path);
    }

    #[test]
    fn set_value_roundtrips() {
        use std::collections::HashSet;
        let path = temp_path();
        let mut db = Db::new(DEFAULT_MEMORY_LIMIT);
        let mut s = HashSet::new();
        s.insert(b"a".to_vec());
        s.insert(b"b".to_vec());
        db.put(
            "default",
            "myset",
            Entry {
                value: ValueCell::new(Value::Set(s)),
                hits: AtomicU64::new(0),
                expiry: None,
            },
        );
        save_entries(&db.entries, &path).expect("save failed");
        let loaded = load(&path, DEFAULT_MEMORY_LIMIT).expect("load failed");
        let entry = loaded
            .entries
            .get("default")
            .and_then(|ns| ns.get("myset"))
            .unwrap();
        let set = entry.value.as_set().unwrap();
        assert!(set.contains(b"a".as_slice()));
        assert!(set.contains(b"b".as_slice()));
        let _ = fs::remove_file(&path);
    }

    #[test]
    fn zset_value_roundtrips() {
        let path = temp_path();
        let mut db = Db::new(DEFAULT_MEMORY_LIMIT);
        let sorted = vec![
            ZEntry {
                score: 1.5,
                member: b"a".to_vec(),
            },
            ZEntry {
                score: 2.5,
                member: b"b".to_vec(),
            },
        ];
        let index = sorted.iter().map(|e| (e.member.clone(), e.score)).collect();
        db.put(
            "default",
            "myzset",
            Entry {
                value: ValueCell::new(Value::ZSet(ZSetData { sorted, index })),
                hits: AtomicU64::new(0),
                expiry: None,
            },
        );
        save_entries(&db.entries, &path).expect("save failed");
        let loaded = load(&path, DEFAULT_MEMORY_LIMIT).expect("load failed");
        let entry = loaded
            .entries
            .get("default")
            .and_then(|ns| ns.get("myzset"))
            .unwrap();
        let zset = entry.value.as_zset().unwrap();
        assert_eq!(zset.len(), 2);
        assert!((zset.sorted[0].score - 1.5).abs() < f64::EPSILON);
        assert_eq!(zset.sorted[0].member, b"a");
        let _ = fs::remove_file(&path);
    }

    #[test]
    fn save_to_tmp_extension_path_uses_distinct_temp_file() {
        let base = temp_path().with_extension("tmp");
        let mut db = Db::new(DEFAULT_MEMORY_LIMIT);
        db.put("default", "k", string_entry("v"));
        save_entries(&db.entries, &base).expect("save to .tmp path should succeed");
        let loaded = load(&base, DEFAULT_MEMORY_LIMIT).expect("load failed");
        assert_eq!(
            loaded
                .entries
                .get("default")
                .and_then(|ns| ns.get("k"))
                .and_then(|e| e.value.as_string()),
            Some(b"v".as_slice())
        );
        let _ = fs::remove_file(&base);
    }

    #[test]
    fn persisted_zset_sanitizes_nan_and_unsorted_entries() {
        let p = PersistedValue::ZSet(vec![
            PersistedZEntry {
                score: 5.0,
                member: b"b".to_vec(),
            },
            PersistedZEntry {
                score: f64::NAN,
                member: b"bad".to_vec(),
            },
            PersistedZEntry {
                score: 1.0,
                member: b"a".to_vec(),
            },
        ]);
        let val = Value::from(p);
        let zset = val.as_zset().unwrap();
        assert_eq!(zset.len(), 2);
        assert_eq!(zset.sorted[0].member, b"a");
        assert_eq!(zset.sorted[1].member, b"b");
        assert!(!zset.index.contains_key(b"bad".as_slice()));
    }
}
