use std::io;
use std::path::Path;

use fjall::{Database, Keyspace, KeyspaceCreateOptions, PersistMode};

use crate::config::WalSyncMode;
use crate::persist::{decode_entry, encode_entry};
use crate::store::Entry;

const ENTRIES_KEYSPACE: &str = "entries";

pub struct ColdStore {
    db: Database,
    entries: Keyspace,
    wal_sync: WalSyncMode,
}

fn encode_key(ns: &str, key: &str) -> Vec<u8> {
    let ns_bytes = ns.as_bytes();
    let key_bytes = key.as_bytes();
    let mut out = Vec::with_capacity(4 + ns_bytes.len() + key_bytes.len());
    out.extend_from_slice(&(ns_bytes.len() as u32).to_be_bytes());
    out.extend_from_slice(ns_bytes);
    out.extend_from_slice(key_bytes);
    out
}

fn decode_key(raw: &[u8]) -> Option<(String, String)> {
    if raw.len() < 4 {
        return None;
    }
    let ns_len = u32::from_be_bytes([raw[0], raw[1], raw[2], raw[3]]) as usize;
    let body = &raw[4..];
    if body.len() < ns_len {
        return None;
    }
    let ns = std::str::from_utf8(&body[..ns_len]).ok()?.to_owned();
    let key = std::str::from_utf8(&body[ns_len..]).ok()?.to_owned();
    Some((ns, key))
}

fn fjall_err(err: fjall::Error) -> io::Error {
    io::Error::other(err.to_string())
}

impl ColdStore {
    pub fn open(path: &Path, wal_sync: WalSyncMode) -> io::Result<Self> {
        let db = Database::builder(path).open().map_err(fjall_err)?;
        let entries = db
            .keyspace(ENTRIES_KEYSPACE, KeyspaceCreateOptions::default)
            .map_err(fjall_err)?;
        Ok(Self {
            db,
            entries,
            wal_sync,
        })
    }

    fn sync_if_needed(&self) -> io::Result<()> {
        match self.wal_sync {
            WalSyncMode::Buffer => Ok(()),
            WalSyncMode::SyncData => self.db.persist(PersistMode::SyncData).map_err(fjall_err),
            WalSyncMode::SyncAll => self.db.persist(PersistMode::SyncAll).map_err(fjall_err),
        }
    }

    pub fn put_entry(&self, ns: &str, key: &str, entry: &Entry) -> io::Result<()> {
        let composite = encode_key(ns, key);
        let bytes = encode_entry(entry)?;
        self.entries.insert(composite, bytes).map_err(fjall_err)?;
        self.sync_if_needed()
    }

    pub fn get_entry(&self, ns: &str, key: &str) -> io::Result<Option<Entry>> {
        let composite = encode_key(ns, key);
        let Some(slice) = self.entries.get(composite).map_err(fjall_err)? else {
            return Ok(None);
        };
        decode_entry(&slice)
    }

    pub(crate) fn remove_entry(&self, ns: &str, key: &str) -> io::Result<()> {
        let composite = encode_key(ns, key);
        self.entries.remove(composite).map_err(fjall_err)?;
        self.sync_if_needed()
    }

    pub(crate) fn clear_all(&self) -> io::Result<()> {
        let mut keys = Vec::new();
        for guard in self.entries.iter() {
            let key = guard.key().map_err(fjall_err)?;
            keys.push(key);
        }
        for key in keys {
            self.entries.remove(key).map_err(fjall_err)?;
        }
        self.sync_if_needed()
    }

    pub(crate) fn flush(&self) -> io::Result<()> {
        self.db.persist(PersistMode::SyncAll).map_err(fjall_err)
    }

    pub(crate) fn load_all(&self) -> io::Result<Vec<(String, String, Entry)>> {
        let mut loaded = Vec::new();
        let mut expired_keys = Vec::new();
        for guard in self.entries.iter() {
            let (raw_key, raw_val) = guard.into_inner().map_err(fjall_err)?;
            let Some((ns, key)) = decode_key(&raw_key) else {
                continue;
            };
            match decode_entry(&raw_val)? {
                Some(entry) => loaded.push((ns, key, entry)),
                None => expired_keys.push(raw_key),
            }
        }
        for key in expired_keys {
            let _ = self.entries.remove(key);
        }
        Ok(loaded)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::{Value, ValueCell, ZEntry, ZSetData};
    use std::collections::{HashMap, HashSet, VecDeque};
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::{Duration, Instant};

    fn temp_dir() -> PathBuf {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let n = COUNTER.fetch_add(1, Ordering::SeqCst);
        let dir = std::env::temp_dir().join(format!("kvns_cold_test_{}_{}", std::process::id(), n));
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }

    #[test]
    fn key_encoding_roundtrips_with_slashes() {
        let encoded = encode_key("ns/with/slash", "a/b/c");
        assert_eq!(
            decode_key(&encoded),
            Some(("ns/with/slash".to_string(), "a/b/c".to_string()))
        );
    }

    #[test]
    fn put_get_remove_and_reopen_roundtrip() {
        let dir = temp_dir();
        {
            let store = ColdStore::open(&dir, WalSyncMode::SyncData).unwrap();
            let s = Entry::new(b"hello".to_vec(), None);
            s.hits.store(7, Ordering::Relaxed);
            store.put_entry("default", "k1", &s).unwrap();

            let mut hash = HashMap::new();
            hash.insert(b"f1".to_vec(), b"v1".to_vec());
            let h = Entry {
                value: ValueCell::new(Value::Hash(hash)),
                hits: AtomicU64::new(3),
                expiry: Some(Instant::now() + Duration::from_secs(3600)),
            };
            store.put_entry("ns1", "h1", &h).unwrap();

            let mut list = VecDeque::new();
            list.push_back(b"item".to_vec());
            let l = Entry {
                value: ValueCell::new(Value::List(list)),
                hits: AtomicU64::new(0),
                expiry: None,
            };
            store.put_entry("ns1", "l1", &l).unwrap();

            let mut set = HashSet::new();
            set.insert(b"m1".to_vec());
            let se = Entry {
                value: ValueCell::new(Value::Set(set)),
                hits: AtomicU64::new(0),
                expiry: None,
            };
            store.put_entry("ns1", "s1", &se).unwrap();

            let mut zindex = HashMap::new();
            zindex.insert(b"z1".to_vec(), 2.5);
            let z = Entry {
                value: ValueCell::new(Value::ZSet(ZSetData {
                    sorted: vec![ZEntry {
                        score: 2.5,
                        member: b"z1".to_vec(),
                    }],
                    index: zindex,
                })),
                hits: AtomicU64::new(0),
                expiry: None,
            };
            store.put_entry("ns1", "z1", &z).unwrap();

            store.remove_entry("ns1", "l1").unwrap();
            store.flush().unwrap();
        }

        {
            let store = ColdStore::open(&dir, WalSyncMode::Buffer).unwrap();
            let k1 = store.get_entry("default", "k1").unwrap().unwrap();
            assert_eq!(k1.value.as_string(), Some(b"hello".as_slice()));
            assert_eq!(k1.hits.load(Ordering::Relaxed), 7);

            let h1 = store.get_entry("ns1", "h1").unwrap().unwrap();
            assert_eq!(
                h1.value.as_hash().unwrap().get(b"f1".as_slice()),
                Some(&b"v1".to_vec())
            );
            assert!(h1.expiry.is_some());

            assert!(store.get_entry("ns1", "l1").unwrap().is_none());

            let all = store.load_all().unwrap();
            assert_eq!(all.len(), 4);

            store.clear_all().unwrap();
            assert!(store.load_all().unwrap().is_empty());
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn expired_entries_are_dropped_on_load_all() {
        let dir = temp_dir();
        let store = ColdStore::open(&dir, WalSyncMode::Buffer).unwrap();
        let expired = Entry {
            value: ValueCell::new(Value::String(b"stale".to_vec())),
            hits: AtomicU64::new(0),
            expiry: Some(Instant::now() - Duration::from_secs(5)),
        };
        let live = Entry::new(b"fresh".to_vec(), Some(Duration::from_secs(600)));
        store.put_entry("default", "old", &expired).unwrap();
        store.put_entry("default", "new", &live).unwrap();

        let loaded = store.load_all().unwrap();
        assert_eq!(loaded.len(), 1);
        assert_eq!(loaded[0].1, "new");

        let _ = std::fs::remove_dir_all(&dir);
    }
}
