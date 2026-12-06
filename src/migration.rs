use std::io;
use std::time::{Duration, Instant};

use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader, ReadHalf, WriteHalf};

use crate::cluster::{CLUSTER_SLOTS, NodeRole, SlotMigration};
use crate::store::Store;
use crate::tls::{InterNodeStream, connect_internode};

pub const DEFAULT_MIGRATION_BATCH_KEYS: usize = 128;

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

async fn read_simple_reply(
    reader: &mut BufReader<ReadHalf<InterNodeStream>>,
) -> io::Result<Result<String, String>> {
    let mut line = String::new();
    let n = reader.read_line(&mut line).await?;
    if n == 0 {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "migration target closed connection",
        ));
    }
    let trimmed = line.trim_end_matches(['\r', '\n']);
    if let Some(ok) = trimmed.strip_prefix('+') {
        Ok(Ok(ok.to_string()))
    } else if let Some(int_str) = trimmed.strip_prefix(':') {
        Ok(Ok(int_str.to_string()))
    } else if let Some(err) = trimmed.strip_prefix('-') {
        Ok(Err(err.to_string()))
    } else if let Some(len_str) = trimmed.strip_prefix('$') {
        let len: i64 = len_str
            .parse()
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid bulk len"))?;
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
            format!("unexpected RESP reply: {trimmed}"),
        ))
    }
}

async fn send_cmd(
    writer: &mut WriteHalf<InterNodeStream>,
    reader: &mut BufReader<ReadHalf<InterNodeStream>>,
    parts: &[&[u8]],
) -> Result<String, String> {
    let wire = encode_resp_cmd(parts);
    writer
        .write_all(&wire)
        .await
        .map_err(|e| format!("write failed: {e}"))?;
    match tokio::time::timeout(Duration::from_secs(10), read_simple_reply(reader)).await {
        Ok(Ok(Ok(val))) => Ok(val),
        Ok(Ok(Err(err))) => Err(err),
        Ok(Err(io_err)) => Err(format!("read failed: {io_err}")),
        Err(_) => Err("target timed out".to_string()),
    }
}

struct ActiveMigrationGuard;

impl ActiveMigrationGuard {
    fn new() -> Self {
        metrics::gauge!("kvns_cluster_slot_migrations_active").increment(1.0);
        Self
    }
}

impl Drop for ActiveMigrationGuard {
    fn drop(&mut self) {
        metrics::gauge!("kvns_cluster_slot_migrations_active").decrement(1.0);
    }
}

pub async fn migrate_slot_range(
    store: &Store,
    start_slot: u16,
    end_slot: u16,
    target_node_id: &str,
    batch_keys: usize,
    rate_limit_bytes: usize,
    auth: Option<&str>,
) -> Result<usize, String> {
    if start_slot > end_slot || (end_slot as usize) >= CLUSTER_SLOTS {
        return Err("slot range out of bounds".to_string());
    }
    let cluster = store.cluster();
    let my_id = cluster.node_id();
    if target_node_id == my_id {
        return Err("cannot migrate slots to self".to_string());
    }

    let (target_host, target_port, my_host, my_port) = {
        let topo = cluster.topology_snapshot();
        let Some(target) = topo.nodes.get(target_node_id) else {
            return Err(format!("unknown target node: {target_node_id}"));
        };
        if target.role != NodeRole::Primary {
            return Err(format!("target node {target_node_id} is not a primary"));
        }
        for slot in start_slot..=end_slot {
            if topo.slots[slot as usize].as_deref() != Some(my_id.as_str()) {
                return Err(format!("slot {slot} is not owned by this node ({my_id})"));
            }
        }
        let (my_h, my_p) = topo
            .nodes
            .get(&my_id)
            .map(|n| (n.host.clone(), n.port))
            .unwrap_or_else(|| cluster.announce_addr());
        (target.host.clone(), target.port, my_h, my_p)
    };

    let addr = format!("{target_host}:{target_port}");
    let stream = connect_internode(&target_host, target_port)
        .await
        .map_err(|e| format!("failed to connect to target {addr}: {e}"))?;
    let (read_half, mut writer) = tokio::io::split(stream);
    let mut reader = BufReader::new(read_half);

    if let Some(pass) = auth {
        send_cmd(&mut writer, &mut reader, &[b"AUTH", pass.as_bytes()]).await?;
    }

    let mut target_epoch: u64 = send_cmd(&mut writer, &mut reader, &[b"CLUSTERX", b"VERSION"])
        .await?
        .parse()
        .unwrap_or(0);

    let mut total_migrated_keys = 0usize;
    let effective_batch = batch_keys.max(1);

    for slot in start_slot..=end_slot {
        let _active = ActiveMigrationGuard::new();
        let slot_start = Instant::now();
        let slot_str = slot.to_string();
        let my_port_str = my_port.to_string();

        let res = migrate_single_slot(
            store,
            &mut writer,
            &mut reader,
            slot,
            &slot_str,
            &my_id,
            &my_host,
            &my_port_str,
            target_node_id,
            &target_host,
            target_port,
            effective_batch,
            rate_limit_bytes,
            &mut target_epoch,
        )
        .await;

        metrics::histogram!("kvns_cluster_slot_migration_duration_seconds", "direction" => "out")
            .record(slot_start.elapsed().as_secs_f64());

        match res {
            Ok(keys) => {
                total_migrated_keys += keys;
                metrics::counter!(
                    "kvns_cluster_slot_migrations_total",
                    "direction" => "out",
                    "result" => "ok"
                )
                .increment(1);
            }
            Err(err) => {
                cluster.set_slot_migration(slot, None);
                let _ = send_cmd(
                    &mut writer,
                    &mut reader,
                    &[b"KVNS.MIGRATE_STATE", slot_str.as_bytes(), b"CLEAR"],
                )
                .await;
                metrics::counter!(
                    "kvns_cluster_slot_migrations_total",
                    "direction" => "out",
                    "result" => "error"
                )
                .increment(1);
                return Err(format!("slot {slot} migration failed: {err}"));
            }
        }
    }

    Ok(total_migrated_keys)
}

#[allow(clippy::too_many_arguments)]
async fn migrate_single_slot(
    store: &Store,
    writer: &mut WriteHalf<InterNodeStream>,
    reader: &mut BufReader<ReadHalf<InterNodeStream>>,
    slot: u16,
    slot_str: &str,
    my_id: &str,
    my_host: &str,
    my_port_str: &str,
    target_node_id: &str,
    target_host: &str,
    target_port: u16,
    batch_keys: usize,
    rate_limit_bytes: usize,
    target_epoch: &mut u64,
) -> Result<usize, String> {
    let cluster = store.cluster();

    send_cmd(
        writer,
        reader,
        &[
            b"KVNS.MIGRATE_STATE",
            slot_str.as_bytes(),
            b"IMPORTING",
            my_id.as_bytes(),
            my_host.as_bytes(),
            my_port_str.as_bytes(),
        ],
    )
    .await?;

    cluster.set_slot_migration(
        slot,
        Some(SlotMigration::Migrating {
            target_id: target_node_id.to_string(),
            target_host: target_host.to_string(),
            target_port,
        }),
    );

    let mut migrated_keys = 0usize;

    loop {
        let batch = store.export_slot_batch(slot, batch_keys).await?;
        if batch.is_empty() {
            break;
        }
        let batch_bytes = send_import_batch(writer, reader, slot_str, &batch).await?;
        let mut deleted_any = false;
        for (ns, key, ver, _) in &batch {
            if store.delete_migrated_key_if_unchanged(ns, key, *ver) {
                deleted_any = true;
                migrated_keys += 1;
            }
        }
        metrics::counter!("kvns_cluster_slot_migration_keys_total", "direction" => "out")
            .increment(batch.len() as u64);
        metrics::counter!("kvns_cluster_slot_migration_bytes_total", "direction" => "out")
            .increment(batch_bytes as u64);

        if rate_limit_bytes > 0 && batch_bytes > 0 {
            let secs = (batch_bytes as f64) / (rate_limit_bytes as f64);
            if secs > 0.001 {
                tokio::time::sleep(Duration::from_secs_f64(secs.min(1.0))).await;
            }
        }
        if !deleted_any {
            tokio::task::yield_now().await;
        }
    }

    let _exec_guard = store.enter_exec().await;
    loop {
        let tail = store.export_slot_batch(slot, batch_keys).await?;
        if tail.is_empty() {
            break;
        }
        let batch_bytes = send_import_batch(writer, reader, slot_str, &tail).await?;
        for (ns, key, ver, _) in &tail {
            if store.delete_migrated_key_if_unchanged(ns, key, *ver) {
                migrated_keys += 1;
            }
        }
        metrics::counter!("kvns_cluster_slot_migration_keys_total", "direction" => "out")
            .increment(tail.len() as u64);
        metrics::counter!("kvns_cluster_slot_migration_bytes_total", "direction" => "out")
            .increment(batch_bytes as u64);
    }

    let new_epoch = cluster.epoch().max(*target_epoch) + 1;
    let epoch_str = new_epoch.to_string();
    send_cmd(
        writer,
        reader,
        &[
            b"CLUSTERX",
            b"SETSLOT",
            slot_str.as_bytes(),
            b"NODE",
            target_node_id.as_bytes(),
            epoch_str.as_bytes(),
        ],
    )
    .await?;

    cluster.set_slot_owner(slot, target_node_id, new_epoch)?;
    *target_epoch = new_epoch;
    Ok(migrated_keys)
}

async fn send_import_batch(
    writer: &mut WriteHalf<InterNodeStream>,
    reader: &mut BufReader<ReadHalf<InterNodeStream>>,
    slot_str: &str,
    batch: &[(String, String, u64, Vec<u8>)],
) -> Result<usize, String> {
    let mut parts: Vec<&[u8]> = Vec::with_capacity(2 + batch.len() * 3);
    parts.push(b"KVNS.IMPORT_BATCH");
    parts.push(slot_str.as_bytes());
    let mut total_bytes = 0usize;
    for (ns, key, _, encoded) in batch {
        parts.push(ns.as_bytes());
        parts.push(key.as_bytes());
        parts.push(encoded.as_slice());
        total_bytes += ns.len() + key.len() + encoded.len();
    }
    send_cmd(writer, reader, &parts).await?;
    Ok(total_bytes)
}
