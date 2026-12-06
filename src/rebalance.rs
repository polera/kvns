use std::collections::BTreeMap;
use std::io;
use std::time::Duration;

use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader, ReadHalf, WriteHalf};

use crate::cluster::{CLUSTER_SLOTS, ClusterTopology, NodeRole, parse_nodes_str};
use crate::tls::{InterNodeStream, connect_internode};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SlotMove {
    pub from_node: String,
    pub to_node: String,
    pub start_slot: u16,
    pub end_slot: u16,
}

pub fn compute_rebalance_plan(
    topo: &ClusterTopology,
    drain_node_id: Option<&str>,
) -> Result<Vec<SlotMove>, String> {
    let mut primaries: Vec<String> = topo
        .nodes
        .values()
        .filter(|n| n.role == NodeRole::Primary)
        .map(|n| n.id.clone())
        .collect();
    primaries.sort();

    let targets: Vec<String> = primaries
        .iter()
        .filter(|id| Some(id.as_str()) != drain_node_id)
        .cloned()
        .collect();

    if targets.is_empty() {
        return Err("no target primary nodes available for rebalancing".to_string());
    }

    let mut owned: BTreeMap<String, Vec<u16>> = BTreeMap::new();
    for p in &primaries {
        owned.insert(p.clone(), Vec::new());
    }
    for (slot, owner) in topo.slots.iter().enumerate() {
        if let Some(id) = owner
            && let Some(list) = owned.get_mut(id)
        {
            list.push(slot as u16);
        }
    }

    let base = CLUSTER_SLOTS / targets.len();
    let rem = CLUSTER_SLOTS % targets.len();
    let mut target_counts: BTreeMap<String, usize> = BTreeMap::new();
    for p in &primaries {
        target_counts.insert(p.clone(), 0);
    }
    for (idx, id) in targets.iter().enumerate() {
        let want = base + usize::from(idx < rem);
        target_counts.insert(id.clone(), want);
    }

    let mut surplus: Vec<(String, Vec<u16>)> = Vec::new();
    let mut deficit: Vec<(String, usize)> = Vec::new();
    for p in &primaries {
        let cur = owned.get(p).map(Vec::len).unwrap_or(0);
        let want = *target_counts.get(p).unwrap_or(&0);
        if cur > want {
            let take = cur - want;
            let slots = owned.get(p).unwrap();
            let extra = slots[slots.len() - take..].to_vec();
            surplus.push((p.clone(), extra));
        } else if cur < want {
            deficit.push((p.clone(), want - cur));
        }
    }

    let mut raw_moves: Vec<(String, String, u16)> = Vec::new();
    let mut def_idx = 0usize;
    for (from_id, slots) in surplus {
        for slot in slots {
            while def_idx < deficit.len() && deficit[def_idx].1 == 0 {
                def_idx += 1;
            }
            if def_idx >= deficit.len() {
                break;
            }
            raw_moves.push((from_id.clone(), deficit[def_idx].0.clone(), slot));
            deficit[def_idx].1 -= 1;
        }
    }

    Ok(coalesce_slot_moves(raw_moves))
}

fn coalesce_slot_moves(mut moves: Vec<(String, String, u16)>) -> Vec<SlotMove> {
    if moves.is_empty() {
        return Vec::new();
    }
    moves.sort_by(|a, b| {
        a.0.cmp(&b.0)
            .then_with(|| a.1.cmp(&b.1))
            .then_with(|| a.2.cmp(&b.2))
    });
    let mut out: Vec<SlotMove> = Vec::new();
    for (from_node, to_node, slot) in moves {
        if let Some(last) = out.last_mut()
            && last.from_node == from_node
            && last.to_node == to_node
            && last.end_slot + 1 == slot
        {
            last.end_slot = slot;
            continue;
        }
        out.push(SlotMove {
            from_node,
            to_node,
            start_slot: slot,
            end_slot: slot,
        });
    }
    out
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

async fn read_reply(
    reader: &mut BufReader<ReadHalf<InterNodeStream>>,
) -> io::Result<Result<String, String>> {
    let mut line = String::new();
    let n = reader.read_line(&mut line).await?;
    if n == 0 {
        return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "eof"));
    }
    let trimmed = line.trim_end_matches(['\r', '\n']);
    if let Some(s) = trimmed.strip_prefix('+') {
        Ok(Ok(s.to_string()))
    } else if let Some(s) = trimmed.strip_prefix(':') {
        Ok(Ok(s.to_string()))
    } else if let Some(e) = trimmed.strip_prefix('-') {
        Ok(Err(e.to_string()))
    } else if let Some(len_s) = trimmed.strip_prefix('$') {
        let len: i64 = len_s
            .parse()
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "bad bulk len"))?;
        if len < 0 {
            return Ok(Ok(String::new()));
        }
        let mut buf = vec![0u8; len as usize];
        reader.read_exact(&mut buf).await?;
        let mut crlf = [0u8; 2];
        reader.read_exact(&mut crlf).await?;
        Ok(Ok(String::from_utf8_lossy(&buf).into_owned()))
    } else {
        Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("unexpected RESP line: {trimmed}"),
        ))
    }
}

async fn run_cmd(
    writer: &mut WriteHalf<InterNodeStream>,
    reader: &mut BufReader<ReadHalf<InterNodeStream>>,
    parts: &[&[u8]],
) -> Result<String, String> {
    let wire = encode_resp_cmd(parts);
    writer
        .write_all(&wire)
        .await
        .map_err(|e| format!("write failed: {e}"))?;
    match tokio::time::timeout(Duration::from_secs(300), read_reply(reader)).await {
        Ok(Ok(Ok(v))) => Ok(v),
        Ok(Ok(Err(e))) => Err(e),
        Ok(Err(e)) => Err(format!("read failed: {e}")),
        Err(_) => Err("command timed out".to_string()),
    }
}

async fn connect_and_auth(
    host: &str,
    port: u16,
    auth: Option<&str>,
) -> Result<
    (
        BufReader<ReadHalf<InterNodeStream>>,
        WriteHalf<InterNodeStream>,
    ),
    String,
> {
    let stream = connect_internode(host, port)
        .await
        .map_err(|e| format!("connect {host}:{port} failed: {e}"))?;
    let (r, mut w) = tokio::io::split(stream);
    let mut reader = BufReader::new(r);
    if let Some(pass) = auth {
        run_cmd(&mut w, &mut reader, &[b"AUTH", pass.as_bytes()]).await?;
    }
    Ok((reader, w))
}

pub(crate) fn parse_cluster_nodes_reply(raw: &str, epoch: u64) -> Result<ClusterTopology, String> {
    let mut norm_lines = Vec::new();
    for line in raw.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let parts: Vec<&str> = trimmed.split_whitespace().collect();
        if parts.len() < 8 {
            continue;
        }
        let id = parts[0];
        let addr_part = parts[1].split('@').next().unwrap_or(parts[1]);
        let Some((host, port)) = addr_part.rsplit_once(':') else {
            return Err(format!("invalid node address: {}", parts[1]));
        };
        let role = if parts[2].contains("master") {
            "master"
        } else {
            "slave"
        };
        let primary = parts[3];
        let mut out = vec![id, host, port, role, primary];
        if parts.len() > 8 {
            out.extend_from_slice(&parts[8..]);
        }
        norm_lines.push(out.join(" "));
    }
    parse_nodes_str(&norm_lines.join("\n"), epoch)
}

pub async fn run_rebalance(
    seed_host: &str,
    seed_port: u16,
    drain_node_id: Option<&str>,
    auth: Option<&str>,
) -> Result<usize, String> {
    let (mut seed_r, mut seed_w) = connect_and_auth(seed_host, seed_port, auth).await?;
    let epoch_str = run_cmd(&mut seed_w, &mut seed_r, &[b"CLUSTERX", b"VERSION"]).await?;
    let epoch: u64 = epoch_str
        .parse()
        .map_err(|_| format!("invalid epoch from seed: {epoch_str}"))?;
    let nodes_raw = run_cmd(&mut seed_w, &mut seed_r, &[b"CLUSTER", b"NODES"]).await?;
    let mut topo = parse_cluster_nodes_reply(&nodes_raw, epoch)?;

    let plan = compute_rebalance_plan(&topo, drain_node_id)?;
    if plan.is_empty() {
        return Ok(0);
    }

    let mut moved_slots = 0usize;
    for mv in &plan {
        let Some(src) = topo.nodes.get(&mv.from_node).cloned() else {
            return Err(format!("missing source node {}", mv.from_node));
        };
        let (mut r, mut w) = connect_and_auth(&src.host, src.port, auth).await?;
        let range = if mv.start_slot == mv.end_slot {
            mv.start_slot.to_string()
        } else {
            format!("{}-{}", mv.start_slot, mv.end_slot)
        };
        run_cmd(
            &mut w,
            &mut r,
            &[
                b"CLUSTERX",
                b"MIGRATE",
                range.as_bytes(),
                mv.to_node.as_bytes(),
            ],
        )
        .await?;
        for slot in mv.start_slot..=mv.end_slot {
            topo.slots[slot as usize] = Some(mv.to_node.clone());
            moved_slots += 1;
        }
    }

    let final_epoch = epoch + (moved_slots as u64) + 1;
    let final_nodes = topo.serialize_nodes();
    let final_epoch_str = final_epoch.to_string();
    for node in topo.nodes.values() {
        let (mut r, mut w) = connect_and_auth(&node.host, node.port, auth).await?;
        run_cmd(
            &mut w,
            &mut r,
            &[
                b"CLUSTERX",
                b"SETNODES",
                final_nodes.as_bytes(),
                final_epoch_str.as_bytes(),
                b"FORCE",
            ],
        )
        .await?;
    }

    Ok(moved_slots)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusterInitNode {
    pub id: String,
    pub connect_host: String,
    pub announce_host: String,
    pub port: u16,
}

pub fn build_initial_topology(nodes: &[ClusterInitNode]) -> Result<String, String> {
    build_initial_topology_with_replicas(nodes, 0)
}

pub fn build_initial_topology_with_replicas(
    nodes: &[ClusterInitNode],
    replicas_per_shard: usize,
) -> Result<String, String> {
    if nodes.is_empty() {
        return Err("at least one node is required".to_string());
    }
    let group_size = 1 + replicas_per_shard;
    if !nodes.len().is_multiple_of(group_size) {
        return Err(format!(
            "node count {} must be a multiple of 1 + replicas_per_shard ({group_size})",
            nodes.len()
        ));
    }
    let num_primaries = nodes.len() / group_size;
    let base = CLUSTER_SLOTS / num_primaries;
    let rem = CLUSTER_SLOTS % num_primaries;
    let mut start = 0usize;
    let mut lines = Vec::with_capacity(nodes.len());
    for (idx, node) in nodes[..num_primaries].iter().enumerate() {
        let span = base + usize::from(idx < rem);
        let end = start + span - 1;
        lines.push(format!(
            "{} {} {} master - {}-{}",
            node.id, node.announce_host, node.port, start, end
        ));
        start = end + 1;
    }
    for (idx, node) in nodes[num_primaries..].iter().enumerate() {
        let primary = &nodes[idx % num_primaries];
        lines.push(format!(
            "{} {} {} slave {}",
            node.id, node.announce_host, node.port, primary.id
        ));
    }
    Ok(lines.join("\n"))
}

pub async fn run_cluster_init(
    nodes: &[ClusterInitNode],
    auth: Option<&str>,
) -> Result<bool, String> {
    run_cluster_init_with_replicas(nodes, 0, auth).await
}

pub async fn run_cluster_init_with_replicas(
    nodes: &[ClusterInitNode],
    replicas_per_shard: usize,
    auth: Option<&str>,
) -> Result<bool, String> {
    let topo_str = build_initial_topology_with_replicas(nodes, replicas_per_shard)?;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);

    for node in nodes {
        loop {
            if let Ok((mut r, mut w)) = connect_and_auth(&node.connect_host, node.port, auth).await
                && run_cmd(&mut w, &mut r, &[b"PING"]).await.is_ok()
            {
                break;
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(format!(
                    "timed out waiting for node {} ({}:{})",
                    node.id, node.connect_host, node.port
                ));
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }

    let (mut r0, mut w0) = connect_and_auth(&nodes[0].connect_host, nodes[0].port, auth).await?;
    let cur_epoch: u64 = run_cmd(&mut w0, &mut r0, &[b"CLUSTERX", b"VERSION"])
        .await?
        .parse()
        .unwrap_or(0);
    if cur_epoch >= 1 {
        return Ok(false);
    }

    for node in nodes {
        let (mut r, mut w) = connect_and_auth(&node.connect_host, node.port, auth).await?;
        run_cmd(
            &mut w,
            &mut r,
            &[b"CLUSTERX", b"SETNODES", topo_str.as_bytes(), b"1"],
        )
        .await?;
    }

    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rebalance_plan_balances_three_primaries_and_drains_node() {
        let nodes = "\
node1 127.0.0.1 6480 master - 0-8191
node2 127.0.0.1 6481 master - 8192-16383
node3 127.0.0.1 6482 master -
";
        let topo = parse_nodes_str(nodes, 1).unwrap();
        let plan = compute_rebalance_plan(&topo, None).unwrap();
        let moved_to_node3: usize = plan
            .iter()
            .filter(|m| m.to_node == "node3")
            .map(|m| (m.end_slot - m.start_slot + 1) as usize)
            .sum();
        assert_eq!(moved_to_node3, 5461);

        let drain_plan = compute_rebalance_plan(&topo, Some("node1")).unwrap();
        let drained: usize = drain_plan
            .iter()
            .filter(|m| m.from_node == "node1")
            .map(|m| (m.end_slot - m.start_slot + 1) as usize)
            .sum();
        assert_eq!(drained, 8192);
    }

    #[test]
    fn initial_topology_splits_all_slots_evenly() {
        let nodes = vec![
            ClusterInitNode {
                id: "node1".to_string(),
                connect_host: "kvns-node1".to_string(),
                announce_host: "127.0.0.1".to_string(),
                port: 6481,
            },
            ClusterInitNode {
                id: "node2".to_string(),
                connect_host: "kvns-node2".to_string(),
                announce_host: "127.0.0.1".to_string(),
                port: 6482,
            },
            ClusterInitNode {
                id: "node3".to_string(),
                connect_host: "kvns-node3".to_string(),
                announce_host: "127.0.0.1".to_string(),
                port: 6483,
            },
        ];
        let topo_str = build_initial_topology(&nodes).unwrap();
        let topo = parse_nodes_str(&topo_str, 1).unwrap();
        assert_eq!(topo.nodes.len(), 3);
        assert!(topo.slots.iter().all(Option::is_some));
    }
}
