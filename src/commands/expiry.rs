use std::cmp::Ordering;
use std::collections::{BinaryHeap, HashMap};
use std::sync::{Arc, LazyLock, RwLock, Weak};
use std::time::{Duration, Instant};

use tokio::sync::mpsc;
use tracing::debug;

use crate::store::{Store, StoreShards};

// ── Expiry task helper ────────────────────────────────────────────────────────

#[derive(Clone)]
struct ExpiryEvent {
    ns: String,
    key: String,
    deadline: Instant,
}

struct ScheduledExpiry {
    seq: u64,
    event: ExpiryEvent,
}

impl PartialEq for ScheduledExpiry {
    fn eq(&self, other: &Self) -> bool {
        self.seq == other.seq && self.event.deadline == other.event.deadline
    }
}

impl Eq for ScheduledExpiry {}

impl PartialOrd for ScheduledExpiry {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for ScheduledExpiry {
    fn cmp(&self, other: &Self) -> Ordering {
        // Reverse order for min-heap behaviour on BinaryHeap.
        other
            .event
            .deadline
            .cmp(&self.event.deadline)
            .then_with(|| other.seq.cmp(&self.seq))
    }
}

static EXPIRY_QUEUE_TX_BY_STORE: LazyLock<
    RwLock<HashMap<usize, mpsc::UnboundedSender<ExpiryEvent>>>,
> = LazyLock::new(|| RwLock::new(HashMap::new()));

fn store_scheduler_key(store: &Store) -> usize {
    Arc::as_ptr(store) as usize
}

fn ensure_expiry_scheduler(store: &Store) -> mpsc::UnboundedSender<ExpiryEvent> {
    let key = store_scheduler_key(store);
    {
        let guard = EXPIRY_QUEUE_TX_BY_STORE
            .read()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(tx) = guard.get(&key)
            && !tx.is_closed()
        {
            return tx.clone();
        }
    }
    let mut guard = EXPIRY_QUEUE_TX_BY_STORE
        .write()
        .unwrap_or_else(|e| e.into_inner());
    if let Some(tx) = guard.get(&key)
        && !tx.is_closed()
    {
        return tx.clone();
    }
    let (tx, rx) = mpsc::unbounded_channel();
    tokio::spawn(run_expiry_scheduler(Arc::downgrade(store), rx, key));
    guard.insert(key, tx.clone());
    tx
}

pub(super) fn schedule_expiry(store: &Store, ns: &str, key: &str, deadline: Instant) {
    let key_id = store_scheduler_key(store);
    for _ in 0..2 {
        let tx = ensure_expiry_scheduler(store);
        if tx
            .send(ExpiryEvent {
                ns: ns.to_owned(),
                key: key.to_owned(),
                deadline,
            })
            .is_ok()
        {
            return;
        }
        let mut guard = EXPIRY_QUEUE_TX_BY_STORE
            .write()
            .unwrap_or_else(|e| e.into_inner());
        guard.remove(&key_id);
    }
}

fn push_expiry_event(
    queue: &mut BinaryHeap<ScheduledExpiry>,
    latest: &mut HashMap<(String, String), Instant>,
    seq: &mut u64,
    event: ExpiryEvent,
) {
    latest.insert((event.ns.clone(), event.key.clone()), event.deadline);
    queue.push(ScheduledExpiry { seq: *seq, event });
    *seq = seq.wrapping_add(1);
    let compact_threshold = latest.len().saturating_mul(2).max(1024);
    if queue.len() > compact_threshold {
        queue.clear();
        for ((ns, key), &deadline) in latest.iter() {
            queue.push(ScheduledExpiry {
                seq: *seq,
                event: ExpiryEvent {
                    ns: ns.clone(),
                    key: key.clone(),
                    deadline,
                },
            });
            *seq = seq.wrapping_add(1);
        }
    }
}

async fn run_expiry_scheduler(
    weak_store: Weak<StoreShards>,
    mut rx: mpsc::UnboundedReceiver<ExpiryEvent>,
    key_id: usize,
) {
    let mut queue: BinaryHeap<ScheduledExpiry> = BinaryHeap::new();
    let mut latest: HashMap<(String, String), Instant> = HashMap::new();
    let mut seq = 0u64;

    loop {
        let now = Instant::now();
        while let Some(item) = queue.peek() {
            if item.event.deadline > now {
                break;
            }
            let item = queue.pop().expect("queue peeked but empty");
            let map_key = (item.event.ns.clone(), item.event.key.clone());
            if latest.get(&map_key) != Some(&item.event.deadline) {
                continue;
            }
            latest.remove(&map_key);
            let Some(store) = weak_store.upgrade() else {
                break;
            };
            expire_if_deadline_matches(&store, item.event).await;
        }

        if weak_store.strong_count() == 0 {
            break;
        }

        let Some(next_deadline) = queue.peek().map(|item| item.event.deadline) else {
            tokio::select! {
                maybe_event = rx.recv() => {
                    match maybe_event {
                        Some(event) => push_expiry_event(&mut queue, &mut latest, &mut seq, event),
                        None => break,
                    }
                }
                _ = tokio::time::sleep(Duration::from_secs(5)) => {
                    if weak_store.strong_count() == 0 {
                        break;
                    }
                }
            }
            continue;
        };

        tokio::select! {
            biased;
            _ = tokio::time::sleep_until(tokio::time::Instant::from_std(next_deadline)) => {}
            maybe_event = rx.recv() => {
                match maybe_event {
                    Some(event) => push_expiry_event(&mut queue, &mut latest, &mut seq, event),
                    None => break,
                }
            }
        }
    }

    let mut guard = EXPIRY_QUEUE_TX_BY_STORE
        .write()
        .unwrap_or_else(|e| e.into_inner());
    guard.remove(&key_id);
}

async fn expire_if_deadline_matches(store: &Store, event: ExpiryEvent) {
    let mut db = store.write_shard(&event.ns, &event.key);
    if db
        .entries
        .get(&event.ns)
        .and_then(|nsm| nsm.get(&event.key))
        .is_some_and(|e| e.expiry == Some(event.deadline))
    {
        debug!(namespace = %event.ns, key = %event.key, "expiring key");
        db.delete(&event.ns, &event.key);
        drop(db);
        let metric_ns = store.metric_namespace(&event.ns);
        metrics::counter!(
            "kvns_expirations_total",
            "namespace" => metric_ns,
            "mode" => "active"
        )
        .increment(1);
    }
}

// ── EAR sweep ─────────────────────────────────────────────────────────────────

const EAR_SWEEP_INTERVAL_SECS: u64 = 1;

pub async fn run_ear_sweep(store: Store) {
    let mut interval =
        tokio::time::interval(tokio::time::Duration::from_secs(EAR_SWEEP_INTERVAL_SECS));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        interval.tick().await;
        // Collect pending keys across all shards, then delete per-shard.
        let pending: Vec<(String, String)> = {
            let guards = store.read_all();
            guards
                .iter()
                .flat_map(|db| db.ear_pending.iter().cloned())
                .collect()
        };
        if pending.is_empty() {
            continue;
        }
        let mut deleted = 0u64;
        for (ns, key) in &pending {
            let mut db = store.write_shard(ns, key);
            if !db.ear_pending.remove(&(ns.clone(), key.clone())) {
                continue;
            }
            if db
                .entries
                .get::<str>(ns.as_ref())
                .and_then(|m| m.get::<str>(key.as_ref()))
                .is_some_and(|e| !e.is_expired())
            {
                db.delete(ns, key);
                let metric_ns = store.metric_namespace(ns);
                metrics::counter!("kvns_ear_evictions_total", "namespace" => metric_ns)
                    .increment(1);
                deleted += 1;
            }
        }
        if deleted > 0 {
            tracing::debug!(deleted, "EAR sweep deleted keys");
        }
    }
}
