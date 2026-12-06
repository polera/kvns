use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU16, Ordering};

use parking_lot::RwLock;

pub const CLUSTER_SLOTS: usize = 16384;

const CRC16_TABLE: [u16; 256] = [
    0x0000, 0x1021, 0x2042, 0x3063, 0x4084, 0x50a5, 0x60c6, 0x70e7, 0x8108, 0x9129, 0xa14a, 0xb16b,
    0xc18c, 0xd1ad, 0xe1ce, 0xf1ef, 0x1231, 0x0210, 0x3273, 0x2252, 0x52b5, 0x4294, 0x72f7, 0x62d6,
    0x9339, 0x8318, 0xb37b, 0xa35a, 0xd3bd, 0xc39c, 0xf3ff, 0xe3de, 0x2462, 0x3443, 0x0420, 0x1401,
    0x64e6, 0x74c7, 0x44a4, 0x5485, 0xa56a, 0xb54b, 0x8528, 0x9509, 0xe5ee, 0xf5cf, 0xc5ac, 0xd58d,
    0x3653, 0x2672, 0x1611, 0x0630, 0x76d7, 0x66f6, 0x5695, 0x46b4, 0xb75b, 0xa77a, 0x9719, 0x8738,
    0xf7df, 0xe7fe, 0xd79d, 0xc7bc, 0x48c4, 0x58e5, 0x6886, 0x78a7, 0x0840, 0x1861, 0x2802, 0x3823,
    0xc9cc, 0xd9ed, 0xe98e, 0xf9af, 0x8948, 0x9969, 0xa90a, 0xb92b, 0x5af5, 0x4ad4, 0x7ab7, 0x6a96,
    0x1a71, 0x0a50, 0x3a33, 0x2a12, 0xdbfd, 0xcbdc, 0xfbbf, 0xeb9e, 0x9b79, 0x8b58, 0xbb3b, 0xab1a,
    0x6ca6, 0x7c87, 0x4ce4, 0x5cc5, 0x2c22, 0x3c03, 0x0c60, 0x1c41, 0xedae, 0xfd8f, 0xcdec, 0xddcd,
    0xad2a, 0xbd0b, 0x8d68, 0x9d49, 0x7e97, 0x6eb6, 0x5ed5, 0x4ef4, 0x3e13, 0x2e32, 0x1e51, 0x0e70,
    0xff9f, 0xefbe, 0xdfdd, 0xcffc, 0xbf1b, 0xaf3a, 0x9f59, 0x8f78, 0x9188, 0x81a9, 0xb1ca, 0xa1eb,
    0xd10c, 0xc12d, 0xf14e, 0xe16f, 0x1080, 0x00a1, 0x30c2, 0x20e3, 0x5004, 0x4025, 0x7046, 0x6067,
    0x83b9, 0x9398, 0xa3fb, 0xb3da, 0xc33d, 0xd31c, 0xe37f, 0xf35e, 0x02b1, 0x1290, 0x22f3, 0x32d2,
    0x4235, 0x5214, 0x6277, 0x7256, 0xb5ea, 0xa5cb, 0x95a8, 0x8589, 0xf56e, 0xe54f, 0xd52c, 0xc50d,
    0x34e2, 0x24c3, 0x14a0, 0x0481, 0x7466, 0x6447, 0x5424, 0x4405, 0xa7db, 0xb7fa, 0x8799, 0x97b8,
    0xe75f, 0xf77e, 0xc71d, 0xd73c, 0x26d3, 0x36f2, 0x0691, 0x16b0, 0x6657, 0x7676, 0x4615, 0x5634,
    0xd94c, 0xc96d, 0xf90e, 0xe92f, 0x99c8, 0x89e9, 0xb98a, 0xa9ab, 0x5844, 0x4865, 0x7806, 0x6827,
    0x18c0, 0x08e1, 0x3882, 0x28a3, 0xcb7d, 0xdb5c, 0xeb3f, 0xfb1e, 0x8bf9, 0x9bd8, 0xabbb, 0xbb9a,
    0x4a75, 0x5a54, 0x6a37, 0x7a16, 0x0af1, 0x1ad0, 0x2ab3, 0x3a92, 0xfd2e, 0xed0f, 0xdd6c, 0xcd4d,
    0xbdaa, 0xad8b, 0x9de8, 0x8dc9, 0x7c26, 0x6c07, 0x5c64, 0x4c45, 0x3ca2, 0x2c83, 0x1ce0, 0x0cc1,
    0xef1f, 0xff3e, 0xcf5d, 0xdf7c, 0xaf9b, 0xbfba, 0x8fd9, 0x9ff8, 0x6e17, 0x7e36, 0x4e55, 0x5e74,
    0x2e93, 0x3eb2, 0x0ed1, 0x1ef0,
];

pub fn crc16(data: &[u8]) -> u16 {
    let mut crc: u16 = 0;
    for &b in data {
        crc = (crc << 8) ^ CRC16_TABLE[((crc >> 8) as u8 ^ b) as usize];
    }
    crc
}

pub fn key_slot(key: &[u8]) -> u16 {
    let slice = if let Some(open) = key.iter().position(|&b| b == b'{') {
        if let Some(rel_close) = key[open + 1..].iter().position(|&b| b == b'}') {
            if rel_close > 0 {
                &key[open + 1..open + 1 + rel_close]
            } else {
                key
            }
        } else {
            key
        }
    } else {
        key
    };
    crc16(slice) & (CLUSTER_SLOTS as u16 - 1)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NodeRole {
    Primary,
    Replica,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusterNode {
    pub id: String,
    pub host: String,
    pub port: u16,
    pub role: NodeRole,
    pub primary_id: Option<String>,
    pub slots: Vec<(u16, u16)>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SlotMigration {
    Migrating {
        target_id: String,
        target_host: String,
        target_port: u16,
    },
    Importing {
        source_id: String,
        source_host: String,
        source_port: u16,
    },
}

#[derive(Debug, Clone)]
pub struct ClusterTopology {
    pub epoch: u64,
    pub nodes: BTreeMap<String, ClusterNode>,
    pub slots: Vec<Option<String>>,
}

impl Default for ClusterTopology {
    fn default() -> Self {
        Self {
            epoch: 0,
            nodes: BTreeMap::new(),
            slots: vec![None; CLUSTER_SLOTS],
        }
    }
}

impl ClusterTopology {
    pub fn assigned_slots(&self) -> usize {
        self.slots.iter().filter(|s| s.is_some()).count()
    }

    pub fn is_healthy(&self) -> bool {
        self.epoch > 0 && self.assigned_slots() == CLUSTER_SLOTS
    }

    pub fn slot_ranges_for_node(&self, node_id: &str) -> Vec<(u16, u16)> {
        let mut ranges = Vec::new();
        let mut start: Option<u16> = None;
        for (idx, owner) in self.slots.iter().enumerate() {
            let owned = owner.as_deref() == Some(node_id);
            match (start, owned) {
                (None, true) => start = Some(idx as u16),
                (Some(s), false) => {
                    ranges.push((s, idx as u16 - 1));
                    start = None;
                }
                _ => {}
            }
        }
        if let Some(s) = start {
            ranges.push((s, (CLUSTER_SLOTS - 1) as u16));
        }
        ranges
    }

    pub fn serialize_nodes(&self) -> String {
        let mut lines = Vec::with_capacity(self.nodes.len());
        for node in self.nodes.values() {
            let role_str = match node.role {
                NodeRole::Primary => "master",
                NodeRole::Replica => "slave",
            };
            let primary = node.primary_id.as_deref().unwrap_or("-");
            let mut parts = vec![
                node.id.clone(),
                node.host.clone(),
                node.port.to_string(),
                role_str.to_string(),
                primary.to_string(),
            ];
            if node.role == NodeRole::Primary {
                for (start, end) in self.slot_ranges_for_node(&node.id) {
                    if start == end {
                        parts.push(start.to_string());
                    } else {
                        parts.push(format!("{start}-{end}"));
                    }
                }
            }
            lines.push(parts.join(" "));
        }
        lines.join("\n")
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RouteDecision {
    Local,
    Moved { slot: u16, host: String, port: u16 },
    Ask { slot: u16, host: String, port: u16 },
    CrossSlot,
    ClusterDown,
}

pub struct ClusterState {
    enabled: AtomicBool,
    node_id: RwLock<String>,
    announce_host: RwLock<String>,
    announce_port: AtomicU16,
    topology: RwLock<ClusterTopology>,
    migrations: RwLock<HashMap<u16, SlotMigration>>,
    persist_path: RwLock<Option<PathBuf>>,
    ready_flag: RwLock<Option<Arc<AtomicBool>>>,
}

impl Default for ClusterState {
    fn default() -> Self {
        Self::new()
    }
}

impl ClusterState {
    pub fn new() -> Self {
        Self {
            enabled: AtomicBool::new(false),
            node_id: RwLock::new(default_node_id()),
            announce_host: RwLock::new("127.0.0.1".to_string()),
            announce_port: AtomicU16::new(6480),
            topology: RwLock::new(ClusterTopology::default()),
            migrations: RwLock::new(HashMap::new()),
            persist_path: RwLock::new(None),
            ready_flag: RwLock::new(None),
        }
    }

    pub fn attach_ready_flag(&self, flag: Arc<AtomicBool>) {
        flag.store(self.is_ready(), Ordering::Release);
        *self.ready_flag.write() = Some(flag);
    }

    pub fn configure(
        &self,
        enabled: bool,
        node_id: Option<String>,
        announce_host: String,
        announce_port: u16,
        persist_path: Option<PathBuf>,
    ) {
        self.enabled.store(enabled, Ordering::Release);
        if let Some(id) = node_id
            && !id.is_empty()
        {
            *self.node_id.write() = id;
        }
        *self.announce_host.write() = announce_host;
        self.announce_port.store(announce_port, Ordering::Release);
        *self.persist_path.write() = persist_path;
        if enabled {
            self.emit_metrics();
        }
    }

    pub fn is_enabled(&self) -> bool {
        self.enabled.load(Ordering::Acquire)
    }

    pub fn is_ready(&self) -> bool {
        if !self.is_enabled() {
            return true;
        }
        self.topology.read().is_healthy()
    }

    pub fn node_id(&self) -> String {
        self.node_id.read().clone()
    }

    pub fn set_node_id(&self, id: String) -> Result<(), String> {
        if id.is_empty() || id.len() > 64 || id.chars().any(char::is_whitespace) {
            return Err("invalid node id".to_string());
        }
        *self.node_id.write() = id;
        self.emit_metrics();
        Ok(())
    }

    pub fn announce_addr(&self) -> (String, u16) {
        (
            self.announce_host.read().clone(),
            self.announce_port.load(Ordering::Acquire),
        )
    }

    pub fn topology_snapshot(&self) -> ClusterTopology {
        self.topology.read().clone()
    }

    pub fn epoch(&self) -> u64 {
        self.topology.read().epoch
    }

    pub fn set_slot_migration(&self, slot: u16, state: Option<SlotMigration>) {
        let mut mig = self.migrations.write();
        match state {
            Some(s) => {
                mig.insert(slot, s);
            }
            None => {
                mig.remove(&slot);
            }
        }
    }

    pub fn set_nodes(&self, nodes_str: &str, epoch: u64, force: bool) -> Result<(), String> {
        let parsed = parse_nodes_str(nodes_str, epoch)?;
        {
            let mut topo = self.topology.write();
            if !force && epoch <= topo.epoch {
                return Err(format!(
                    "topology epoch {epoch} is not newer than current epoch {}",
                    topo.epoch
                ));
            }
            *topo = parsed;
        }
        self.emit_metrics();
        if let Err(e) = self.persist_topology() {
            tracing::warn!(error = %e, "failed to persist cluster topology");
        }
        Ok(())
    }

    pub fn set_slot_owner(&self, slot: u16, node_id: &str, epoch: u64) -> Result<(), String> {
        if (slot as usize) >= CLUSTER_SLOTS {
            return Err(format!("slot {slot} out of range"));
        }
        {
            let mut topo = self.topology.write();
            if epoch <= topo.epoch {
                return Err(format!(
                    "topology epoch {epoch} is not newer than current epoch {}",
                    topo.epoch
                ));
            }
            let Some(node) = topo.nodes.get(node_id) else {
                return Err(format!("unknown node id: {node_id}"));
            };
            if node.role != NodeRole::Primary {
                return Err(format!("node {node_id} is not a primary"));
            }
            topo.slots[slot as usize] = Some(node_id.to_string());
            topo.epoch = epoch;
            let node_ids: Vec<String> = topo.nodes.keys().cloned().collect();
            for id in node_ids {
                let ranges = topo.slot_ranges_for_node(&id);
                if let Some(n) = topo.nodes.get_mut(&id) {
                    n.slots = ranges;
                }
            }
        }
        self.migrations.write().remove(&slot);
        self.emit_metrics();
        if let Err(e) = self.persist_topology() {
            tracing::warn!(error = %e, "failed to persist cluster topology");
        }
        Ok(())
    }

    pub fn load_persisted_topology(&self) -> io::Result<bool> {
        let Some(path) = self.persist_path.read().clone() else {
            return Ok(false);
        };
        if !path.exists() {
            return Ok(false);
        }
        let raw = fs::read_to_string(&path)?;
        let mut lines = raw.lines();
        let Some(first) = lines.next() else {
            return Ok(false);
        };
        let epoch: u64 = first
            .trim()
            .parse()
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, format!("bad epoch: {e}")))?;
        let rest: Vec<&str> = lines.collect();
        let nodes_str = rest.join("\n");
        let parsed = parse_nodes_str(&nodes_str, epoch)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        *self.topology.write() = parsed;
        self.emit_metrics();
        Ok(true)
    }

    fn persist_topology(&self) -> io::Result<()> {
        let Some(path) = self.persist_path.read().clone() else {
            return Ok(());
        };
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent)?;
        }
        let topo = self.topology.read();
        let content = format!("{}\n{}\n", topo.epoch, topo.serialize_nodes());
        drop(topo);
        let tmp = temp_path_for(&path);
        fs::write(&tmp, content)?;
        fs::rename(&tmp, &path)?;
        Ok(())
    }

    pub fn route_keys<F>(
        &self,
        keys: &[&[u8]],
        is_write: bool,
        readonly_conn: bool,
        asking: bool,
        has_local_key: F,
    ) -> RouteDecision
    where
        F: Fn(&[u8]) -> bool,
    {
        if !self.is_enabled() || keys.is_empty() {
            return RouteDecision::Local;
        }

        let slot = key_slot(keys[0]);
        for k in &keys[1..] {
            if key_slot(k) != slot {
                metrics::counter!("kvns_cluster_redirects_total", "type" => "crossslot")
                    .increment(1);
                return RouteDecision::CrossSlot;
            }
        }

        let topo = self.topology.read();
        let Some(owner_id) = topo.slots[slot as usize].as_deref() else {
            return RouteDecision::ClusterDown;
        };
        let my_id = self.node_id.read();

        if let Some(mig) = self.migrations.read().get(&slot) {
            match mig {
                SlotMigration::Importing {
                    source_host,
                    source_port,
                    ..
                } => {
                    if asking {
                        return RouteDecision::Local;
                    }
                    metrics::counter!("kvns_cluster_redirects_total", "type" => "moved")
                        .increment(1);
                    return RouteDecision::Moved {
                        slot,
                        host: source_host.clone(),
                        port: *source_port,
                    };
                }
                SlotMigration::Migrating {
                    target_host,
                    target_port,
                    ..
                } => {
                    if keys.iter().all(|k| has_local_key(k)) {
                        return RouteDecision::Local;
                    }
                    metrics::counter!("kvns_cluster_redirects_total", "type" => "ask").increment(1);
                    return RouteDecision::Ask {
                        slot,
                        host: target_host.clone(),
                        port: *target_port,
                    };
                }
            }
        }

        if owner_id == my_id.as_str() {
            return RouteDecision::Local;
        }

        if !is_write
            && readonly_conn
            && let Some(me) = topo.nodes.get(my_id.as_str())
            && me.role == NodeRole::Replica
            && me.primary_id.as_deref() == Some(owner_id)
        {
            return RouteDecision::Local;
        }

        let Some(owner) = topo.nodes.get(owner_id) else {
            return RouteDecision::ClusterDown;
        };
        metrics::counter!("kvns_cluster_redirects_total", "type" => "moved").increment(1);
        RouteDecision::Moved {
            slot,
            host: owner.host.clone(),
            port: owner.port,
        }
    }

    pub fn emit_metrics(&self) {
        let topo = self.topology.read();
        let my_id = self.node_id.read();
        let assigned = topo.assigned_slots();
        let owned = topo
            .slots
            .iter()
            .filter(|s| s.as_deref() == Some(my_id.as_str()))
            .count();
        let primaries = topo
            .nodes
            .values()
            .filter(|n| n.role == NodeRole::Primary)
            .count();
        let replicas = topo
            .nodes
            .values()
            .filter(|n| n.role == NodeRole::Replica)
            .count();

        let healthy = topo.is_healthy();
        if let Some(flag) = self.ready_flag.read().as_ref() {
            flag.store(!self.is_enabled() || healthy, Ordering::Release);
        }
        metrics::gauge!("kvns_cluster_state").set(if healthy { 1.0 } else { 0.0 });
        metrics::gauge!("kvns_cluster_topology_epoch").set(topo.epoch as f64);
        metrics::gauge!("kvns_cluster_slots_assigned").set(assigned as f64);
        metrics::gauge!("kvns_cluster_slots_owned").set(owned as f64);
        metrics::gauge!("kvns_cluster_nodes_total", "role" => "primary").set(primaries as f64);
        metrics::gauge!("kvns_cluster_nodes_total", "role" => "replica").set(replicas as f64);
    }
}

fn temp_path_for(path: &Path) -> PathBuf {
    let mut os = path.as_os_str().to_os_string();
    os.push(".tmp");
    PathBuf::from(os)
}

fn default_node_id() -> String {
    use sha1::{Digest, Sha1};
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let pid = std::process::id();
    let mut hasher = Sha1::new();
    hasher.update(format!("kvns-{pid}-{nanos}"));
    let digest = hasher.finalize();
    let mut out = String::with_capacity(40);
    for b in digest {
        out.push_str(&format!("{b:02x}"));
    }
    out
}

pub fn parse_nodes_str(nodes_str: &str, epoch: u64) -> Result<ClusterTopology, String> {
    if epoch == 0 {
        return Err("topology epoch must be greater than 0".to_string());
    }
    let mut topo = ClusterTopology {
        epoch,
        nodes: BTreeMap::new(),
        slots: vec![None; CLUSTER_SLOTS],
    };

    for raw_line in nodes_str.lines() {
        let line = raw_line.trim();
        if line.is_empty() {
            continue;
        }
        let tokens: Vec<&str> = line.split_whitespace().collect();
        if tokens.len() < 5 {
            return Err(format!("invalid node specification: {line}"));
        }
        let id = tokens[0].to_string();
        let host = tokens[1].to_string();
        let port: u16 = tokens[2]
            .parse()
            .map_err(|_| format!("invalid port in node specification: {}", tokens[2]))?;
        if port == 0 {
            return Err("port must be greater than 0".to_string());
        }
        let role = match tokens[3].to_ascii_lowercase().as_str() {
            "master" | "primary" => NodeRole::Primary,
            "slave" | "replica" => NodeRole::Replica,
            other => return Err(format!("invalid role: {other}")),
        };
        let primary_id = if tokens[4] == "-" {
            None
        } else {
            Some(tokens[4].to_string())
        };
        if role == NodeRole::Replica && primary_id.is_none() {
            return Err(format!("replica {id} must specify a primary node id"));
        }

        let mut node_slots = Vec::new();
        if role == NodeRole::Primary {
            for &spec in &tokens[5..] {
                let (start, end) = parse_slot_range(spec)?;
                for slot in start..=end {
                    if let Some(existing) = &topo.slots[slot as usize] {
                        return Err(format!("slot {slot} assigned to both {existing} and {id}"));
                    }
                    topo.slots[slot as usize] = Some(id.clone());
                }
                node_slots.push((start, end));
            }
        }

        if topo.nodes.contains_key(&id) {
            return Err(format!("duplicate node id: {id}"));
        }
        topo.nodes.insert(
            id.clone(),
            ClusterNode {
                id,
                host,
                port,
                role,
                primary_id,
                slots: node_slots,
            },
        );
    }

    if topo.nodes.is_empty() {
        return Err("cluster topology must contain at least one node".to_string());
    }

    for node in topo.nodes.values() {
        if node.role == NodeRole::Replica {
            let pid = node.primary_id.as_deref().unwrap_or("");
            match topo.nodes.get(pid) {
                Some(primary) if primary.role == NodeRole::Primary => {}
                _ => {
                    return Err(format!(
                        "replica {} references unknown or non-primary node {}",
                        node.id, pid
                    ));
                }
            }
        }
    }

    Ok(topo)
}

fn parse_slot_range(spec: &str) -> Result<(u16, u16), String> {
    if let Some((a, b)) = spec.split_once('-') {
        let start: u16 = a
            .parse()
            .map_err(|_| format!("invalid slot range start: {spec}"))?;
        let end: u16 = b
            .parse()
            .map_err(|_| format!("invalid slot range end: {spec}"))?;
        if start > end || (end as usize) >= CLUSTER_SLOTS {
            return Err(format!("slot range out of bounds: {spec}"));
        }
        Ok((start, end))
    } else {
        let slot: u16 = spec
            .parse()
            .map_err(|_| format!("invalid slot number: {spec}"))?;
        if (slot as usize) >= CLUSTER_SLOTS {
            return Err(format!("slot out of bounds: {spec}"));
        }
        Ok((slot, slot))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn crc16_and_key_slot_match_redis_vectors() {
        assert_eq!(crc16(b"123456789"), 0x31C3);
        assert_eq!(key_slot(b"foo"), 12182);
        assert_eq!(key_slot(b"bar"), 5061);
        assert_eq!(key_slot(b"hello"), 866);
    }

    #[test]
    fn hash_tags_and_namespaces_colocate_slots() {
        assert_eq!(key_slot(b"{user:42}"), key_slot(b"user:42"));
        assert_eq!(
            key_slot(b"tenantA/{order:99}/items"),
            key_slot(b"tenantA/{order:99}/meta")
        );
        assert_eq!(key_slot(b"tenantA/{order:99}/items"), key_slot(b"order:99"));
        assert_eq!(key_slot(b"{}foo"), crc16(b"{}foo") & 0x3FFF);
        assert_eq!(key_slot(b"foo{bar"), crc16(b"foo{bar") & 0x3FFF);
    }

    #[test]
    fn topology_parsing_and_routing_decisions() {
        let cluster = ClusterState::new();
        cluster.configure(
            true,
            Some("node1".to_string()),
            "127.0.0.1".to_string(),
            6480,
            None,
        );
        let nodes = "\
node1 127.0.0.1 6480 master - 0-8191
node2 127.0.0.1 6481 master - 8192-16383
node3 127.0.0.1 6482 slave node1
";
        cluster.set_nodes(nodes, 1, false).unwrap();
        assert!(cluster.is_ready());

        assert_eq!(
            cluster.route_keys(&[b"bar"], true, false, false, |_| false),
            RouteDecision::Local
        );

        assert_eq!(
            cluster.route_keys(&[b"foo"], true, false, false, |_| false),
            RouteDecision::Moved {
                slot: 12182,
                host: "127.0.0.1".to_string(),
                port: 6481,
            }
        );

        assert_eq!(
            cluster.route_keys(&[b"bar", b"foo"], true, false, false, |_| false),
            RouteDecision::CrossSlot
        );
    }
}
