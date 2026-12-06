use std::borrow::Cow;
use std::sync::Arc;

use super::ConnState;
use crate::cluster::{CLUSTER_SLOTS, NodeRole, SlotMigration, key_slot};
use crate::migration::{DEFAULT_MIGRATION_BATCH_KEYS, migrate_slot_range};
use crate::persist::decode_entry;
use crate::resp::{
    append_array_header, append_bulk, resp_array, resp_bulk, resp_err, resp_err_noperm,
    resp_err_not_integer, resp_err_unknown_subcommand, resp_int, resp_ok, wrong_args,
};
use crate::store::Store;

pub(super) async fn cmd_asking(args: &[Vec<u8>], conn: &mut ConnState) -> Cow<'static, [u8]> {
    if args.len() != 1 {
        return wrong_args(&args[0]);
    }
    conn.asking = true;
    resp_ok()
}

pub(super) async fn cmd_readonly(args: &[Vec<u8>], conn: &mut ConnState) -> Cow<'static, [u8]> {
    if args.len() != 1 {
        return wrong_args(&args[0]);
    }
    conn.readonly = true;
    resp_ok()
}

pub(super) async fn cmd_readwrite(args: &[Vec<u8>], conn: &mut ConnState) -> Cow<'static, [u8]> {
    if args.len() != 1 {
        return wrong_args(&args[0]);
    }
    conn.readonly = false;
    resp_ok()
}

pub(super) async fn cmd_cluster(args: &[Vec<u8>], store: &Store) -> Cow<'static, [u8]> {
    if args.len() < 2 {
        return wrong_args(&args[0]);
    }
    let sub = String::from_utf8_lossy(&args[1]).to_ascii_uppercase();
    match sub.as_str() {
        "KEYSLOT" => {
            if args.len() != 3 {
                return wrong_args(&args[0]);
            }
            resp_int(key_slot(&args[2]) as i64)
        }
        "MYID" => {
            if args.len() != 2 {
                return wrong_args(&args[0]);
            }
            resp_bulk(store.cluster().node_id().as_bytes())
        }
        "INFO" => {
            if !store.cluster().is_enabled() {
                return resp_err("This instance has cluster support disabled");
            }
            let topo = store.cluster().topology_snapshot();
            let assigned = topo.assigned_slots();
            let state = if topo.is_healthy() { "ok" } else { "fail" };
            let primaries = topo
                .nodes
                .values()
                .filter(|n| n.role == NodeRole::Primary)
                .count();
            let info = format!(
                "cluster_state:{state}\r\n\
                 cluster_slots_assigned:{assigned}\r\n\
                 cluster_slots_ok:{assigned}\r\n\
                 cluster_slots_pfail:0\r\n\
                 cluster_slots_fail:0\r\n\
                 cluster_known_nodes:{}\r\n\
                 cluster_size:{primaries}\r\n\
                 cluster_current_epoch:{}\r\n\
                 cluster_my_epoch:{}\r\n",
                topo.nodes.len(),
                topo.epoch,
                topo.epoch,
            );
            resp_bulk(info.as_bytes())
        }
        "NODES" => {
            if !store.cluster().is_enabled() {
                return resp_err("This instance has cluster support disabled");
            }
            let topo = store.cluster().topology_snapshot();
            let my_id = store.cluster().node_id();
            let mut out = String::new();
            for node in topo.nodes.values() {
                let role_flag = match node.role {
                    NodeRole::Primary => "master",
                    NodeRole::Replica => "slave",
                };
                let flags = if node.id == my_id {
                    format!("myself,{role_flag}")
                } else {
                    role_flag.to_string()
                };
                let primary = node.primary_id.as_deref().unwrap_or("-");
                out.push_str(&format!(
                    "{} {}:{}@{} {} {} 0 0 {} connected",
                    node.id, node.host, node.port, node.port, flags, primary, topo.epoch
                ));
                if node.role == NodeRole::Primary {
                    for (start, end) in topo.slot_ranges_for_node(&node.id) {
                        if start == end {
                            out.push_str(&format!(" {start}"));
                        } else {
                            out.push_str(&format!(" {start}-{end}"));
                        }
                    }
                }
                out.push('\n');
            }
            resp_bulk(out.as_bytes())
        }
        "SLOTS" => {
            if !store.cluster().is_enabled() {
                return resp_err("This instance has cluster support disabled");
            }
            let topo = store.cluster().topology_snapshot();
            let mut entries: Vec<(
                u16,
                u16,
                &crate::cluster::ClusterNode,
                Vec<&crate::cluster::ClusterNode>,
            )> = Vec::new();
            for node in topo.nodes.values() {
                if node.role != NodeRole::Primary {
                    continue;
                }
                let replicas: Vec<&crate::cluster::ClusterNode> = topo
                    .nodes
                    .values()
                    .filter(|n| {
                        n.role == NodeRole::Replica
                            && n.primary_id.as_deref() == Some(node.id.as_str())
                    })
                    .collect();
                for (start, end) in topo.slot_ranges_for_node(&node.id) {
                    entries.push((start, end, node, replicas.clone()));
                }
            }
            entries.sort_by_key(|(start, _, _, _)| *start);

            let mut out = Vec::new();
            append_array_header(&mut out, entries.len());
            for (start, end, primary, replicas) in entries {
                append_array_header(&mut out, 3 + replicas.len());
                out.extend_from_slice(format!(":{start}\r\n:{end}\r\n").as_bytes());
                append_array_header(&mut out, 3);
                append_bulk(&mut out, primary.host.as_bytes());
                out.extend_from_slice(format!(":{}\r\n", primary.port).as_bytes());
                append_bulk(&mut out, primary.id.as_bytes());
                for rep in replicas {
                    append_array_header(&mut out, 3);
                    append_bulk(&mut out, rep.host.as_bytes());
                    out.extend_from_slice(format!(":{}\r\n", rep.port).as_bytes());
                    append_bulk(&mut out, rep.id.as_bytes());
                }
            }
            Cow::Owned(out)
        }
        "SHARDS" => {
            if !store.cluster().is_enabled() {
                return resp_err("This instance has cluster support disabled");
            }
            let topo = store.cluster().topology_snapshot();
            let primaries: Vec<&crate::cluster::ClusterNode> = topo
                .nodes
                .values()
                .filter(|n| n.role == NodeRole::Primary)
                .collect();
            let mut out = Vec::new();
            append_array_header(&mut out, primaries.len());
            for primary in primaries {
                let ranges = topo.slot_ranges_for_node(&primary.id);
                let replicas: Vec<&crate::cluster::ClusterNode> = topo
                    .nodes
                    .values()
                    .filter(|n| {
                        n.role == NodeRole::Replica
                            && n.primary_id.as_deref() == Some(primary.id.as_str())
                    })
                    .collect();
                append_array_header(&mut out, 4);
                append_bulk(&mut out, b"slots");
                append_array_header(&mut out, ranges.len() * 2);
                for (start, end) in ranges {
                    out.extend_from_slice(format!(":{start}\r\n:{end}\r\n").as_bytes());
                }
                append_bulk(&mut out, b"nodes");
                append_array_header(&mut out, 1 + replicas.len());
                append_shard_node(&mut out, primary);
                for rep in replicas {
                    append_shard_node(&mut out, rep);
                }
            }
            Cow::Owned(out)
        }
        "COUNTKEYSINSLOT" => {
            if args.len() != 3 {
                return wrong_args(&args[0]);
            }
            let Some(slot) = parse_slot_arg(&args[2]) else {
                return resp_err("Invalid slot");
            };
            resp_int(store.count_keys_in_slot(slot) as i64)
        }
        "GETKEYSINSLOT" => {
            if args.len() != 4 {
                return wrong_args(&args[0]);
            }
            let Some(slot) = parse_slot_arg(&args[2]) else {
                return resp_err("Invalid slot");
            };
            let Ok(count) = std::str::from_utf8(&args[3]).unwrap_or("").parse::<usize>() else {
                return resp_err_not_integer();
            };
            let keys: Vec<Vec<u8>> = store
                .keys_in_slot(slot, count)
                .into_iter()
                .map(|(ns, k)| format_wire_key(&ns, &k).into_bytes())
                .collect();
            resp_array(&keys)
        }
        _ => resp_err_unknown_subcommand(),
    }
}

pub(super) async fn cmd_clusterx(
    args: &[Vec<u8>],
    store: &Store,
    conn: &ConnState,
) -> Cow<'static, [u8]> {
    if conn.pinned_namespace.is_some() {
        return resp_err_noperm();
    }
    if !store.cluster().is_enabled() {
        return resp_err("This instance has cluster support disabled");
    }
    if args.len() < 2 {
        return wrong_args(&args[0]);
    }
    let sub = String::from_utf8_lossy(&args[1]).to_ascii_uppercase();
    match sub.as_str() {
        "VERSION" => {
            if args.len() != 2 {
                return wrong_args(&args[0]);
            }
            resp_int(store.cluster().epoch() as i64)
        }
        "SETNODEID" => {
            if args.len() != 3 {
                return wrong_args(&args[0]);
            }
            let id = String::from_utf8_lossy(&args[2]).into_owned();
            match store.cluster().set_node_id(id) {
                Ok(()) => resp_ok(),
                Err(e) => resp_err(&e),
            }
        }
        "SETNODES" => {
            if args.len() < 4 || args.len() > 5 {
                return wrong_args(&args[0]);
            }
            let nodes_str = String::from_utf8_lossy(&args[2]);
            let Ok(epoch) = std::str::from_utf8(&args[3]).unwrap_or("").parse::<u64>() else {
                return resp_err_not_integer();
            };
            let force = if args.len() == 5 {
                if args[4].eq_ignore_ascii_case(b"FORCE") {
                    true
                } else {
                    return resp_err("syntax error");
                }
            } else {
                false
            };
            match store.cluster().set_nodes(&nodes_str, epoch, force) {
                Ok(()) => {
                    sync_replication_from_topology(store);
                    resp_ok()
                }
                Err(e) => resp_err(&e),
            }
        }
        "SETSLOT" => {
            if args.len() != 6 || !args[3].eq_ignore_ascii_case(b"NODE") {
                return wrong_args(&args[0]);
            }
            let Some(slot) = parse_slot_arg(&args[2]) else {
                return resp_err("Invalid slot");
            };
            let node_id = String::from_utf8_lossy(&args[4]);
            let Ok(epoch) = std::str::from_utf8(&args[5]).unwrap_or("").parse::<u64>() else {
                return resp_err_not_integer();
            };
            match store.cluster().set_slot_owner(slot, &node_id, epoch) {
                Ok(()) => resp_ok(),
                Err(e) => resp_err(&e),
            }
        }
        "MIGRATE" => {
            if args.len() != 4 {
                return wrong_args(&args[0]);
            }
            let spec = String::from_utf8_lossy(&args[2]);
            let Some((start, end)) = parse_slot_range_arg(&spec) else {
                return resp_err("Invalid slot or slot range");
            };
            let target_id = String::from_utf8_lossy(&args[3]);
            let batch_keys = std::env::var("KVNS_MIGRATION_BATCH_KEYS")
                .ok()
                .and_then(|s| s.parse::<usize>().ok())
                .filter(|&n| n > 0)
                .unwrap_or(DEFAULT_MIGRATION_BATCH_KEYS);
            let rate_limit_bytes = std::env::var("KVNS_MIGRATION_RATE_LIMIT_BYTES")
                .ok()
                .and_then(|s| s.parse::<usize>().ok())
                .unwrap_or(0);
            let auth = std::env::var("KVNS_REPLICA_AUTH")
                .ok()
                .filter(|s| !s.is_empty())
                .or_else(|| {
                    std::env::var("KVNS_REQUIREPASS")
                        .ok()
                        .filter(|s| !s.is_empty())
                });
            match migrate_slot_range(
                store,
                start,
                end,
                &target_id,
                batch_keys,
                rate_limit_bytes,
                auth.as_deref(),
            )
            .await
            {
                Ok(_) => resp_ok(),
                Err(e) => resp_err(&e),
            }
        }
        _ => resp_err_unknown_subcommand(),
    }
}

pub(super) async fn cmd_kvns_migrate_state(
    args: &[Vec<u8>],
    store: &Store,
    conn: &ConnState,
) -> Cow<'static, [u8]> {
    if conn.pinned_namespace.is_some() {
        return resp_err_noperm();
    }
    if args.len() < 3 {
        return wrong_args(&args[0]);
    }
    let Some(slot) = parse_slot_arg(&args[1]) else {
        return resp_err("Invalid slot");
    };
    let action = String::from_utf8_lossy(&args[2]).to_ascii_uppercase();
    match action.as_str() {
        "IMPORTING" => {
            if args.len() != 6 {
                return wrong_args(&args[0]);
            }
            let source_id = String::from_utf8_lossy(&args[3]).into_owned();
            let source_host = String::from_utf8_lossy(&args[4]).into_owned();
            let Ok(source_port) = std::str::from_utf8(&args[5]).unwrap_or("").parse::<u16>() else {
                return resp_err("Invalid port");
            };
            store.cluster().set_slot_migration(
                slot,
                Some(SlotMigration::Importing {
                    source_id,
                    source_host,
                    source_port,
                }),
            );
            resp_ok()
        }
        "CLEAR" => {
            store.cluster().set_slot_migration(slot, None);
            resp_ok()
        }
        _ => resp_err_unknown_subcommand(),
    }
}

pub(super) async fn cmd_kvns_import_batch(
    args: &[Vec<u8>],
    store: &Store,
    conn: &ConnState,
) -> Cow<'static, [u8]> {
    if conn.pinned_namespace.is_some() {
        return resp_err_noperm();
    }
    if args.len() < 2 || !(args.len() - 2).is_multiple_of(3) {
        return wrong_args(&args[0]);
    }
    let Some(_slot) = parse_slot_arg(&args[1]) else {
        return resp_err("Invalid slot");
    };
    let mut keys_imported = 0u64;
    let mut bytes_imported = 0u64;
    for chunk in args[2..].as_chunks::<3>().0 {
        let ns = String::from_utf8_lossy(&chunk[0]);
        let key = String::from_utf8_lossy(&chunk[1]);
        let entry = match decode_entry(&chunk[2]) {
            Ok(e) => e,
            Err(e) => return resp_err(&format!("import decode failed: {e}")),
        };
        if let Some(entry) = entry {
            store.apply_replicated_put(&ns, &key, entry);
            keys_imported += 1;
            bytes_imported += (chunk[0].len() + chunk[1].len() + chunk[2].len()) as u64;
        }
    }
    metrics::counter!("kvns_cluster_slot_migration_keys_total", "direction" => "in")
        .increment(keys_imported);
    metrics::counter!("kvns_cluster_slot_migration_bytes_total", "direction" => "in")
        .increment(bytes_imported);
    resp_ok()
}

fn append_shard_node(out: &mut Vec<u8>, node: &crate::cluster::ClusterNode) {
    append_array_header(out, 12);
    append_bulk(out, b"id");
    append_bulk(out, node.id.as_bytes());
    append_bulk(out, b"endpoint");
    append_bulk(out, node.host.as_bytes());
    append_bulk(out, b"ip");
    append_bulk(out, node.host.as_bytes());
    append_bulk(out, b"port");
    out.extend_from_slice(format!(":{}\r\n", node.port).as_bytes());
    append_bulk(out, b"role");
    append_bulk(
        out,
        match node.role {
            NodeRole::Primary => b"master",
            NodeRole::Replica => b"replica",
        },
    );
    append_bulk(out, b"health");
    append_bulk(out, b"online");
}

fn parse_slot_arg(raw: &[u8]) -> Option<u16> {
    let slot: u16 = std::str::from_utf8(raw).ok()?.parse().ok()?;
    ((slot as usize) < CLUSTER_SLOTS).then_some(slot)
}

fn parse_slot_range_arg(spec: &str) -> Option<(u16, u16)> {
    if let Some((a, b)) = spec.split_once('-') {
        let start: u16 = a.parse().ok()?;
        let end: u16 = b.parse().ok()?;
        (start <= end && (end as usize) < CLUSTER_SLOTS).then_some((start, end))
    } else {
        let slot: u16 = spec.parse().ok()?;
        ((slot as usize) < CLUSTER_SLOTS).then_some((slot, slot))
    }
}

fn format_wire_key(ns: &str, key: &str) -> String {
    if ns == "default" {
        key.to_string()
    } else {
        format!("{ns}/{key}")
    }
}

fn sync_replication_from_topology(store: &Store) {
    let topo = store.cluster().topology_snapshot();
    let my_id = store.cluster().node_id();
    let Some(me) = topo.nodes.get(&my_id) else {
        return;
    };
    match me.role {
        NodeRole::Primary => {
            if matches!(
                store.replication().role(),
                crate::replication::RoleInfo::Replica { .. }
            ) {
                store.replication().promote_to_master();
            }
        }
        NodeRole::Replica => {
            if let Some(pid) = me.primary_id.as_deref()
                && let Some(primary) = topo.nodes.get(pid)
            {
                let already_same = matches!(
                    store.replication().role(),
                    crate::replication::RoleInfo::Replica { ref host, port, .. }
                        if host == &primary.host && port == primary.port
                );
                if !already_same {
                    let auth = std::env::var("KVNS_REPLICA_AUTH")
                        .ok()
                        .filter(|s| !s.is_empty())
                        .or_else(|| {
                            std::env::var("KVNS_REQUIREPASS")
                                .ok()
                                .filter(|s| !s.is_empty())
                        });
                    store.replication().set_replica_of(
                        Arc::clone(store),
                        primary.host.clone(),
                        primary.port,
                        auth,
                    );
                }
            }
        }
    }
}
