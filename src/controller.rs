use std::collections::HashMap;
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader, ReadHalf, WriteHalf};
use tokio::sync::watch;
use tokio::task::JoinSet;
use tracing::{info, warn};

use crate::cluster::{CLUSTER_SLOTS, ClusterTopology, NodeRole};
use crate::rebalance::{parse_cluster_nodes_reply, run_rebalance};
use crate::tls::{InterNodeStream, connect_internode};

#[derive(Debug, Clone)]
pub struct ControllerConfig {
    pub seeds: Vec<(String, u16)>,
    pub auth: Option<String>,
    pub poll_interval: Duration,
    pub probe_timeout: Duration,
    pub failover_threshold: u32,
    pub auto_rebalance: bool,
}

impl ControllerConfig {
    pub fn from_env(seeds: Vec<(String, u16)>, auth: Option<String>) -> Self {
        let poll_ms = std::env::var("KVNS_CONTROLLER_POLL_INTERVAL_MS")
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
            .filter(|&v| v > 0)
            .unwrap_or(1000);
        let timeout_ms = std::env::var("KVNS_CONTROLLER_PROBE_TIMEOUT_MS")
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
            .filter(|&v| v > 0)
            .unwrap_or(1000);
        let threshold = std::env::var("KVNS_CONTROLLER_FAILOVER_THRESHOLD")
            .ok()
            .and_then(|s| s.parse::<u32>().ok())
            .filter(|&v| v > 0)
            .unwrap_or(3);
        let auto_rebalance = std::env::var("KVNS_CONTROLLER_AUTO_REBALANCE")
            .ok()
            .map(|s| matches!(s.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
            .unwrap_or(false);
        Self {
            seeds,
            auth,
            poll_interval: Duration::from_millis(poll_ms),
            probe_timeout: Duration::from_millis(timeout_ms),
            failover_threshold: threshold,
            auto_rebalance,
        }
    }
}

#[derive(Debug, Clone)]
pub struct NodeProbe {
    pub node_id: String,
    pub role: String,
    pub repl_offset: u64,
    pub epoch: u64,
    pub topology: Option<ClusterTopology>,
}

#[derive(Debug, Clone, Default)]
pub struct ReconcileSummary {
    pub healthy_nodes: usize,
    pub unhealthy_nodes: usize,
    pub epoch: u64,
    pub failovers_triggered: usize,
    pub nodes_reconciled: usize,
}

#[derive(Debug)]
enum RespVal {
    Simple(String),
    Error(String),
    Int(i64),
    Bulk(Option<Vec<u8>>),
    Array(Vec<RespVal>),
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

fn read_resp_val<'a>(
    reader: &'a mut BufReader<ReadHalf<InterNodeStream>>,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = io::Result<RespVal>> + Send + 'a>> {
    Box::pin(async move {
        let mut line = String::new();
        let n = reader.read_line(&mut line).await?;
        if n == 0 {
            return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "eof"));
        }
        let trimmed = line.trim_end_matches(['\r', '\n']);
        if let Some(s) = trimmed.strip_prefix('+') {
            Ok(RespVal::Simple(s.to_string()))
        } else if let Some(e) = trimmed.strip_prefix('-') {
            Ok(RespVal::Error(e.to_string()))
        } else if let Some(i) = trimmed.strip_prefix(':') {
            let v: i64 = i
                .parse()
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "bad integer"))?;
            Ok(RespVal::Int(v))
        } else if let Some(len_s) = trimmed.strip_prefix('$') {
            let len: i64 = len_s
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
        } else if let Some(cnt_s) = trimmed.strip_prefix('*') {
            let cnt: i64 = cnt_s
                .parse()
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "bad array len"))?;
            if cnt < 0 {
                return Ok(RespVal::Array(Vec::new()));
            }
            let mut items = Vec::with_capacity(cnt as usize);
            for _ in 0..cnt {
                items.push(read_resp_val(reader).await?);
            }
            Ok(RespVal::Array(items))
        } else {
            Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("unexpected RESP prefix: {trimmed}"),
            ))
        }
    })
}

async fn send_cmd(
    writer: &mut WriteHalf<InterNodeStream>,
    reader: &mut BufReader<ReadHalf<InterNodeStream>>,
    parts: &[&[u8]],
) -> Result<RespVal, String> {
    let wire = encode_resp_cmd(parts);
    writer
        .write_all(&wire)
        .await
        .map_err(|e| format!("write failed: {e}"))?;
    let val = read_resp_val(reader)
        .await
        .map_err(|e| format!("read failed: {e}"))?;
    if let RespVal::Error(e) = val {
        return Err(e);
    }
    Ok(val)
}

fn resp_as_string(val: RespVal) -> Result<String, String> {
    match val {
        RespVal::Simple(s) => Ok(s),
        RespVal::Int(n) => Ok(n.to_string()),
        RespVal::Bulk(Some(b)) => Ok(String::from_utf8_lossy(&b).into_owned()),
        RespVal::Bulk(None) => Ok(String::new()),
        RespVal::Error(e) => Err(e),
        RespVal::Array(_) => Err("unexpected array reply".to_string()),
    }
}

fn parse_role_reply(val: RespVal) -> (String, u64) {
    let RespVal::Array(items) = val else {
        return ("unknown".to_string(), 0);
    };
    let role = items
        .first()
        .and_then(|v| match v {
            RespVal::Bulk(Some(b)) => Some(String::from_utf8_lossy(b).into_owned()),
            RespVal::Simple(s) => Some(s.clone()),
            _ => None,
        })
        .unwrap_or_else(|| "unknown".to_string());
    let offset = match role.as_str() {
        "master" => items
            .get(1)
            .and_then(|v| match v {
                RespVal::Int(n) if *n >= 0 => Some(*n as u64),
                _ => None,
            })
            .unwrap_or(0),
        "slave" => items
            .get(4)
            .and_then(|v| match v {
                RespVal::Int(n) if *n >= 0 => Some(*n as u64),
                _ => None,
            })
            .unwrap_or(0),
        _ => 0,
    };
    (role, offset)
}

async fn probe_node(
    host: &str,
    port: u16,
    auth: Option<&str>,
    timeout: Duration,
) -> Result<NodeProbe, String> {
    tokio::time::timeout(timeout, async {
        let stream = connect_internode(host, port)
            .await
            .map_err(|e| format!("connect {host}:{port} failed: {e}"))?;
        let (r, mut w) = tokio::io::split(stream);
        let mut reader = BufReader::new(r);
        if let Some(pass) = auth {
            send_cmd(&mut w, &mut reader, &[b"AUTH", pass.as_bytes()]).await?;
        }
        let pong = resp_as_string(send_cmd(&mut w, &mut reader, &[b"PING"]).await?)?;
        if !pong.eq_ignore_ascii_case("PONG") {
            return Err(format!("unexpected PING reply: {pong}"));
        }
        let node_id = resp_as_string(send_cmd(&mut w, &mut reader, &[b"CLUSTER", b"MYID"]).await?)?;
        let role_val = send_cmd(&mut w, &mut reader, &[b"ROLE"]).await?;
        let (role, repl_offset) = parse_role_reply(role_val);
        let epoch_str =
            resp_as_string(send_cmd(&mut w, &mut reader, &[b"CLUSTERX", b"VERSION"]).await?)?;
        let epoch: u64 = epoch_str.parse().unwrap_or(0);
        let topology = if epoch > 0 {
            let nodes_raw =
                resp_as_string(send_cmd(&mut w, &mut reader, &[b"CLUSTER", b"NODES"]).await?)?;
            parse_cluster_nodes_reply(&nodes_raw, epoch).ok()
        } else {
            None
        };
        Ok(NodeProbe {
            node_id,
            role,
            repl_offset,
            epoch,
            topology,
        })
    })
    .await
    .map_err(|_| format!("probe {host}:{port} timed out"))?
}

async fn push_topology_to_node(
    host: &str,
    port: u16,
    auth: Option<&str>,
    nodes_str: &str,
    epoch: u64,
    timeout: Duration,
) -> Result<(), String> {
    let epoch_str = epoch.to_string();
    tokio::time::timeout(timeout, async {
        let stream = connect_internode(host, port)
            .await
            .map_err(|e| format!("connect {host}:{port} failed: {e}"))?;
        let (r, mut w) = tokio::io::split(stream);
        let mut reader = BufReader::new(r);
        if let Some(pass) = auth {
            send_cmd(&mut w, &mut reader, &[b"AUTH", pass.as_bytes()]).await?;
        }
        send_cmd(
            &mut w,
            &mut reader,
            &[
                b"CLUSTERX",
                b"SETNODES",
                nodes_str.as_bytes(),
                epoch_str.as_bytes(),
                b"FORCE",
            ],
        )
        .await?;
        Ok(())
    })
    .await
    .map_err(|_| format!("push topology to {host}:{port} timed out"))?
}

pub fn plan_failover(
    topo: &ClusterTopology,
    failed_primary_id: &str,
    healthy_probes: &HashMap<String, NodeProbe>,
) -> Option<(String, ClusterTopology)> {
    let mut candidates: Vec<(&String, u64)> = topo
        .nodes
        .values()
        .filter(|n| {
            n.role == NodeRole::Replica && n.primary_id.as_deref() == Some(failed_primary_id)
        })
        .filter_map(|n| healthy_probes.get(&n.id).map(|p| (&n.id, p.repl_offset)))
        .collect();

    if candidates.is_empty() {
        return None;
    }

    candidates.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(b.0)));
    let promoted_id = candidates[0].0.clone();

    let mut next = topo.clone();
    next.epoch = topo.epoch.saturating_add(1);

    if let Some(promoted) = next.nodes.get_mut(&promoted_id) {
        promoted.role = NodeRole::Primary;
        promoted.primary_id = None;
    }
    if let Some(failed) = next.nodes.get_mut(failed_primary_id) {
        failed.role = NodeRole::Replica;
        failed.primary_id = Some(promoted_id.clone());
    }
    for node in next.nodes.values_mut() {
        if node.id != promoted_id
            && node.id != failed_primary_id
            && node.role == NodeRole::Replica
            && node.primary_id.as_deref() == Some(failed_primary_id)
        {
            node.primary_id = Some(promoted_id.clone());
        }
    }
    for slot_owner in &mut next.slots {
        if slot_owner.as_deref() == Some(failed_primary_id) {
            *slot_owner = Some(promoted_id.clone());
        }
    }

    Some((promoted_id, next))
}

pub struct Controller {
    config: ControllerConfig,
    known_topo: Option<ClusterTopology>,
    consecutive_failures: HashMap<String, u32>,
}

impl Controller {
    pub fn new(config: ControllerConfig) -> Self {
        Self {
            config,
            known_topo: None,
            consecutive_failures: HashMap::new(),
        }
    }

    pub fn known_topology(&self) -> Option<&ClusterTopology> {
        self.known_topo.as_ref()
    }

    pub async fn reconcile_once(&mut self) -> ReconcileSummary {
        let start = Instant::now();
        let targets: Vec<(Option<String>, String, u16)> = match &self.known_topo {
            Some(topo) => topo
                .nodes
                .values()
                .map(|n| (Some(n.id.clone()), n.host.clone(), n.port))
                .collect(),
            None => self
                .config
                .seeds
                .iter()
                .map(|(h, p)| (None, h.clone(), *p))
                .collect(),
        };

        let mut join_set = JoinSet::new();
        for (expected_id, host, port) in targets {
            let auth = self.config.auth.clone();
            let timeout = self.config.probe_timeout;
            join_set.spawn(async move {
                let res = probe_node(&host, port, auth.as_deref(), timeout).await;
                (expected_id, host, port, res)
            });
        }

        let mut healthy_by_id: HashMap<String, NodeProbe> = HashMap::new();
        let mut raw_healthy = 0usize;
        let mut raw_unhealthy = 0usize;

        while let Some(joined) = join_set.join_next().await {
            let Ok((_expected_id, _host, _port, res)) = joined else {
                raw_unhealthy += 1;
                continue;
            };
            match res {
                Ok(probe) => {
                    raw_healthy += 1;
                    if let Some(ref topo) = probe.topology {
                        let should_update = self
                            .known_topo
                            .as_ref()
                            .is_none_or(|cur| topo.epoch > cur.epoch);
                        if should_update {
                            self.known_topo = Some(topo.clone());
                        }
                    }
                    healthy_by_id.insert(probe.node_id.clone(), probe);
                }
                Err(_) => {
                    raw_unhealthy += 1;
                }
            }
        }

        metrics::histogram!("kvns_controller_probe_duration_seconds")
            .record(start.elapsed().as_secs_f64());

        let Some(topo) = self.known_topo.clone() else {
            metrics::gauge!("kvns_controller_nodes_healthy").set(raw_healthy as f64);
            metrics::gauge!("kvns_controller_nodes_unhealthy").set(raw_unhealthy as f64);
            return ReconcileSummary {
                healthy_nodes: raw_healthy,
                unhealthy_nodes: raw_unhealthy,
                ..Default::default()
            };
        };

        let missing: Vec<(String, String, u16)> = topo
            .nodes
            .values()
            .filter(|n| {
                !healthy_by_id.contains_key(&n.id) && !self.consecutive_failures.contains_key(&n.id)
            })
            .map(|n| (n.id.clone(), n.host.clone(), n.port))
            .collect();
        if !missing.is_empty() {
            let mut extra_set = JoinSet::new();
            for (_id, host, port) in missing {
                let auth = self.config.auth.clone();
                let timeout = self.config.probe_timeout;
                extra_set
                    .spawn(async move { probe_node(&host, port, auth.as_deref(), timeout).await });
            }
            while let Some(joined) = extra_set.join_next().await {
                if let Ok(Ok(probe)) = joined {
                    if let Some(ref discovered) = probe.topology
                        && self
                            .known_topo
                            .as_ref()
                            .is_none_or(|cur| discovered.epoch > cur.epoch)
                    {
                        self.known_topo = Some(discovered.clone());
                    }
                    healthy_by_id.insert(probe.node_id.clone(), probe);
                }
            }
        }
        let topo = self.known_topo.clone().unwrap_or(topo);

        let mut healthy_count = 0usize;
        let mut unhealthy_count = 0usize;
        for id in topo.nodes.keys() {
            if healthy_by_id.contains_key(id) {
                healthy_count += 1;
                self.consecutive_failures.insert(id.clone(), 0);
            } else {
                unhealthy_count += 1;
                let count = self.consecutive_failures.entry(id.clone()).or_insert(0);
                *count = count.saturating_add(1);
            }
        }

        metrics::gauge!("kvns_controller_nodes_healthy").set(healthy_count as f64);
        metrics::gauge!("kvns_controller_nodes_unhealthy").set(unhealthy_count as f64);

        let mut summary = ReconcileSummary {
            healthy_nodes: healthy_count,
            unhealthy_nodes: unhealthy_count,
            epoch: topo.epoch,
            failovers_triggered: 0,
            nodes_reconciled: 0,
        };

        let failed_primaries: Vec<String> = topo
            .nodes
            .values()
            .filter(|n| n.role == NodeRole::Primary)
            .filter(|n| {
                self.consecutive_failures.get(&n.id).copied().unwrap_or(0)
                    >= self.config.failover_threshold
            })
            .map(|n| n.id.clone())
            .collect();

        for failed_id in failed_primaries {
            let Some((promoted_id, next_topo)) = plan_failover(&topo, &failed_id, &healthy_by_id)
            else {
                warn!(
                    primary = %failed_id,
                    "primary failed but no healthy replica available for failover"
                );
                metrics::counter!("kvns_controller_failovers_total", "result" => "skipped")
                    .increment(1);
                continue;
            };

            let nodes_str = next_topo.serialize_nodes();
            let next_epoch = next_topo.epoch;
            let mut push_set = JoinSet::new();
            let mut target_count = 0usize;
            for node in next_topo.nodes.values() {
                if !healthy_by_id.contains_key(&node.id) {
                    continue;
                }
                target_count += 1;
                let node_id = node.id.clone();
                let host = node.host.clone();
                let port = node.port;
                let auth = self.config.auth.clone();
                let payload = nodes_str.clone();
                let timeout = self.config.probe_timeout;
                push_set.spawn(async move {
                    let res = push_topology_to_node(
                        &host,
                        port,
                        auth.as_deref(),
                        &payload,
                        next_epoch,
                        timeout,
                    )
                    .await;
                    (node_id, res)
                });
            }

            let mut accepted = 0usize;
            let mut promoted_accepted = false;
            while let Some(joined) = push_set.join_next().await {
                if let Ok((node_id, Ok(()))) = joined {
                    accepted += 1;
                    if node_id == promoted_id {
                        promoted_accepted = true;
                    }
                }
            }

            let majority = (target_count / 2) + 1;
            if promoted_accepted && accepted >= majority {
                info!(
                    failed_primary = %failed_id,
                    promoted_replica = %promoted_id,
                    epoch = next_epoch,
                    accepted,
                    target_count,
                    "failover completed"
                );
                metrics::counter!("kvns_controller_failovers_total", "result" => "ok").increment(1);
                self.known_topo = Some(next_topo);
                summary.epoch = next_epoch;
                summary.failovers_triggered += 1;
                return summary;
            } else {
                warn!(
                    failed_primary = %failed_id,
                    promoted_replica = %promoted_id,
                    accepted,
                    target_count,
                    "failover propagation failed to reach majority"
                );
                metrics::counter!("kvns_controller_failovers_total", "result" => "error")
                    .increment(1);
            }
        }

        let nodes_str = topo.serialize_nodes();
        let current_epoch = topo.epoch;
        for node in topo.nodes.values() {
            let Some(probe) = healthy_by_id.get(&node.id) else {
                continue;
            };
            if probe.epoch < current_epoch {
                match push_topology_to_node(
                    &node.host,
                    node.port,
                    self.config.auth.as_deref(),
                    &nodes_str,
                    current_epoch,
                    self.config.probe_timeout,
                )
                .await
                {
                    Ok(()) => {
                        info!(
                            node = %node.id,
                            old_epoch = probe.epoch,
                            new_epoch = current_epoch,
                            "reconciled stale node topology"
                        );
                        metrics::counter!("kvns_controller_topology_reconciles_total").increment(1);
                        summary.nodes_reconciled += 1;
                    }
                    Err(e) => {
                        warn!(node = %node.id, error = %e, "failed to reconcile stale node");
                    }
                }
            }
        }

        if self.config.auto_rebalance && unhealthy_count == 0 {
            let assigned = topo.slots.iter().filter(|s| s.is_some()).count();
            let has_empty_primary = topo.nodes.values().any(|n| {
                n.role == NodeRole::Primary
                    && !topo
                        .slots
                        .iter()
                        .any(|s| s.as_deref() == Some(n.id.as_str()))
            });
            if assigned == CLUSTER_SLOTS
                && has_empty_primary
                && let Some(seed) = topo.nodes.values().find(|n| n.role == NodeRole::Primary)
            {
                match run_rebalance(&seed.host, seed.port, None, self.config.auth.as_deref()).await
                {
                    Ok(moved) if moved > 0 => {
                        info!(moved, "controller auto-rebalance completed");
                    }
                    Ok(_) => {}
                    Err(e) => {
                        warn!(error = %e, "controller auto-rebalance failed");
                    }
                }
            }
        }

        summary
    }

    pub async fn run(&mut self, mut shutdown_rx: watch::Receiver<bool>, ready: Arc<AtomicBool>) {
        loop {
            if *shutdown_rx.borrow() {
                break;
            }
            let summary = self.reconcile_once().await;
            let is_ready = self.known_topo.is_some() && summary.healthy_nodes > 0;
            ready.store(is_ready, Ordering::Release);
            tokio::select! {
                _ = tokio::time::sleep(self.config.poll_interval) => {}
                _ = shutdown_rx.changed() => break,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::parse_nodes_str;

    fn make_probe(id: &str, role: &str, offset: u64, epoch: u64) -> NodeProbe {
        NodeProbe {
            node_id: id.to_string(),
            role: role.to_string(),
            repl_offset: offset,
            epoch,
            topology: None,
        }
    }

    #[test]
    fn plan_failover_selects_highest_offset_replica_and_demotes_old_primary() {
        let raw = "\
p1 127.0.0.1 6481 master - 0-8191
p2 127.0.0.1 6482 master - 8192-16383
r1a 127.0.0.1 6483 slave p1
r1b 127.0.0.1 6484 slave p1
r2a 127.0.0.1 6485 slave p2
";
        let topo = parse_nodes_str(raw, 5).unwrap();
        let mut healthy = HashMap::new();
        healthy.insert("p2".to_string(), make_probe("p2", "master", 100, 5));
        healthy.insert("r1a".to_string(), make_probe("r1a", "slave", 42, 5));
        healthy.insert("r1b".to_string(), make_probe("r1b", "slave", 99, 5));
        healthy.insert("r2a".to_string(), make_probe("r2a", "slave", 100, 5));

        let (promoted, next) = plan_failover(&topo, "p1", &healthy).expect("failover planned");
        assert_eq!(promoted, "r1b");
        assert_eq!(next.epoch, 6);
        assert_eq!(next.nodes["r1b"].role, NodeRole::Primary);
        assert_eq!(next.nodes["r1b"].primary_id, None);
        assert_eq!(next.nodes["p1"].role, NodeRole::Replica);
        assert_eq!(next.nodes["p1"].primary_id.as_deref(), Some("r1b"));
        assert_eq!(next.nodes["r1a"].role, NodeRole::Replica);
        assert_eq!(next.nodes["r1a"].primary_id.as_deref(), Some("r1b"));
        assert_eq!(next.slots[0].as_deref(), Some("r1b"));
        assert_eq!(next.slots[8191].as_deref(), Some("r1b"));
        assert_eq!(next.slots[8192].as_deref(), Some("p2"));
    }

    #[test]
    fn plan_failover_returns_none_when_no_healthy_replica_exists() {
        let raw = "\
p1 127.0.0.1 6481 master - 0-8191
p2 127.0.0.1 6482 master - 8192-16383
r1a 127.0.0.1 6483 slave p1
";
        let topo = parse_nodes_str(raw, 2).unwrap();
        let mut healthy = HashMap::new();
        healthy.insert("p2".to_string(), make_probe("p2", "master", 10, 2));

        assert!(plan_failover(&topo, "p1", &healthy).is_none());
    }
}
