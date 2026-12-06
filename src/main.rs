use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

#[cfg(target_os = "linux")]
use kvns::uring_server;
use kvns::{
    admin_http, auth, cold, commands, config, controller, persist, pubsub, rebalance, resp, server,
    store, tls,
};

use metrics_exporter_prometheus::PrometheusBuilder;
use tokio::sync::{Semaphore, watch};
use tracing::{error, info, warn};

fn maybe_run_healthcheck() {
    if std::env::args().any(|a| a == "--healthcheck") {
        let port = std::env::var("KVNS_METRICS_PORT")
            .ok()
            .and_then(|v| v.parse::<u16>().ok())
            .unwrap_or(9090);
        match admin_http::run_healthcheck(port) {
            Ok(()) => std::process::exit(0),
            Err(e) => {
                eprintln!("healthcheck failed: {e}");
                std::process::exit(1);
            }
        }
    }
}

fn maybe_run_rebalance() {
    let args: Vec<String> = std::env::args().collect();
    if !args.iter().any(|a| a == "--rebalance") {
        return;
    }
    let mut seed = format!(
        "{}:{}",
        std::env::var("KVNS_HOST").unwrap_or_else(|_| "127.0.0.1".to_string()),
        std::env::var("KVNS_PORT").unwrap_or_else(|_| "6379".to_string())
    );
    let mut drain: Option<String> = None;
    let mut i = 1;
    while i < args.len() {
        match args[i].as_str() {
            "--seed" if i + 1 < args.len() => {
                seed = args[i + 1].clone();
                i += 2;
            }
            "--drain" if i + 1 < args.len() => {
                drain = Some(args[i + 1].clone());
                i += 2;
            }
            _ => i += 1,
        }
    }
    let Some((host, port_str)) = seed.rsplit_once(':') else {
        eprintln!("invalid --seed address: {seed}");
        std::process::exit(1);
    };
    let Ok(port) = port_str.parse::<u16>() else {
        eprintln!("invalid --seed port: {port_str}");
        std::process::exit(1);
    };
    let auth = std::env::var("KVNS_REPLICA_AUTH")
        .ok()
        .filter(|s| !s.is_empty())
        .or_else(|| {
            std::env::var("KVNS_REQUIREPASS")
                .ok()
                .filter(|s| !s.is_empty())
        });
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("failed to build tokio runtime");
    match rt.block_on(rebalance::run_rebalance(
        host,
        port,
        drain.as_deref(),
        auth.as_deref(),
    )) {
        Ok(moved) => {
            println!("rebalance complete: moved {moved} slots");
            std::process::exit(0);
        }
        Err(e) => {
            eprintln!("rebalance failed: {e}");
            std::process::exit(1);
        }
    }
}

fn maybe_run_cluster_init() {
    let args: Vec<String> = std::env::args().collect();
    if !args.iter().any(|a| a == "--cluster-init") {
        return;
    }
    let mut nodes_spec = String::new();
    let mut announce_ip: Option<String> = None;
    let mut replicas_per_shard: usize = 0;
    let mut i = 1;
    while i < args.len() {
        match args[i].as_str() {
            "--nodes" if i + 1 < args.len() => {
                nodes_spec = args[i + 1].clone();
                i += 2;
            }
            "--announce-ip" if i + 1 < args.len() => {
                let val = args[i + 1].trim().to_string();
                if !val.is_empty() {
                    announce_ip = Some(val);
                }
                i += 2;
            }
            "--replicas-per-shard" if i + 1 < args.len() => {
                let Ok(n) = args[i + 1].parse::<usize>() else {
                    eprintln!("invalid --replicas-per-shard value: {}", args[i + 1]);
                    std::process::exit(1);
                };
                replicas_per_shard = n;
                i += 2;
            }
            _ => i += 1,
        }
    }
    let mut nodes = Vec::new();
    for entry in nodes_spec
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let parts: Vec<&str> = entry.split(':').collect();
        if parts.len() != 3 {
            eprintln!("invalid --nodes entry (expected id:host:port): {entry}");
            std::process::exit(1);
        }
        let Ok(port) = parts[2].parse::<u16>() else {
            eprintln!("invalid port in --nodes entry: {entry}");
            std::process::exit(1);
        };
        let connect_host = parts[1].to_string();
        let announce_host = announce_ip.clone().unwrap_or_else(|| connect_host.clone());
        nodes.push(rebalance::ClusterInitNode {
            id: parts[0].to_string(),
            connect_host,
            announce_host,
            port,
        });
    }
    let auth = std::env::var("KVNS_REPLICA_AUTH")
        .ok()
        .filter(|s| !s.is_empty())
        .or_else(|| {
            std::env::var("KVNS_REQUIREPASS")
                .ok()
                .filter(|s| !s.is_empty())
        });
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("failed to build tokio runtime");
    match rt.block_on(rebalance::run_cluster_init_with_replicas(
        &nodes,
        replicas_per_shard,
        auth.as_deref(),
    )) {
        Ok(true) => {
            println!("cluster initialized across {} nodes", nodes.len());
            std::process::exit(0);
        }
        Ok(false) => {
            println!("cluster already initialized");
            std::process::exit(0);
        }
        Err(e) => {
            eprintln!("cluster init failed: {e}");
            std::process::exit(1);
        }
    }
}

fn maybe_run_controller() {
    let args: Vec<String> = std::env::args().collect();
    if !args.iter().any(|a| a == "--controller") {
        return;
    }
    init_tracing();

    let mut seeds_spec = std::env::var("KVNS_CONTROLLER_SEEDS").unwrap_or_default();
    let mut i = 1;
    while i < args.len() {
        if args[i] == "--seeds" && i + 1 < args.len() {
            seeds_spec = args[i + 1].clone();
            i += 2;
        } else {
            i += 1;
        }
    }
    let mut seeds = Vec::new();
    for entry in seeds_spec
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let Some((h, p)) = entry.rsplit_once(':') else {
            eprintln!("invalid --seeds entry (expected host:port): {entry}");
            std::process::exit(1);
        };
        let Ok(port) = p.parse::<u16>() else {
            eprintln!("invalid port in --seeds entry: {entry}");
            std::process::exit(1);
        };
        seeds.push((h.to_string(), port));
    }
    if seeds.is_empty() {
        eprintln!("--controller requires at least one seed via --seeds or KVNS_CONTROLLER_SEEDS");
        std::process::exit(1);
    }

    let auth = std::env::var("KVNS_REPLICA_AUTH")
        .ok()
        .filter(|s| !s.is_empty())
        .or_else(|| {
            std::env::var("KVNS_REQUIREPASS")
                .ok()
                .filter(|s| !s.is_empty())
        });
    let ctrl_cfg = controller::ControllerConfig::from_env(seeds, auth);
    let metrics_host = std::env::var("KVNS_METRICS_HOST").unwrap_or_else(|_| "0.0.0.0".to_string());
    let metrics_port: u16 = std::env::var("KVNS_METRICS_PORT")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(9090);
    let metrics_addr: SocketAddr = format!("{metrics_host}:{metrics_port}")
        .parse()
        .expect("invalid metrics listen address");

    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("failed to build tokio runtime");
    rt.block_on(async move {
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let ready = Arc::new(AtomicBool::new(false));
        let cluster_ready = Arc::new(AtomicBool::new(true));
        let handle = PrometheusBuilder::new()
            .install_recorder()
            .expect("failed to install Prometheus recorder");
        metrics::describe_gauge!(
            "kvns_controller_nodes_healthy",
            "Number of cluster nodes responding to controller health probes"
        );
        metrics::describe_gauge!(
            "kvns_controller_nodes_unhealthy",
            "Number of cluster nodes failing controller health probes"
        );
        metrics::describe_counter!(
            "kvns_controller_failovers_total",
            "Total automatic failover attempts by result"
        );
        metrics::describe_counter!(
            "kvns_controller_topology_reconciles_total",
            "Total stale nodes reconciled with authoritative cluster topology"
        );
        metrics::describe_histogram!(
            "kvns_controller_probe_duration_seconds",
            "Duration of a full controller probe cycle in seconds"
        );

        let admin_ready = Arc::clone(&ready);
        let admin_shutdown = shutdown_rx.clone();
        tokio::spawn(async move {
            if let Err(e) = admin_http::serve_admin_http(
                metrics_addr,
                handle,
                admin_ready,
                cluster_ready,
                admin_shutdown,
            )
            .await
            {
                error!(error = %e, addr = %metrics_addr, "controller admin HTTP server failed");
            }
        });

        let sig_tx = shutdown_tx.clone();
        tokio::spawn(async move {
            #[cfg(unix)]
            {
                use tokio::signal::unix::{SignalKind, signal};
                let mut sigterm =
                    signal(SignalKind::terminate()).expect("failed to register SIGTERM handler");
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => info!("controller received SIGINT"),
                    _ = sigterm.recv() => info!("controller received SIGTERM"),
                }
            }
            #[cfg(not(unix))]
            {
                let _ = tokio::signal::ctrl_c().await;
            }
            let _ = sig_tx.send(true);
        });

        info!(
            seeds = ?ctrl_cfg.seeds,
            poll_ms = ctrl_cfg.poll_interval.as_millis() as u64,
            failover_threshold = ctrl_cfg.failover_threshold,
            auto_rebalance = ctrl_cfg.auto_rebalance,
            "kvns controller started"
        );
        let mut ctrl = controller::Controller::new(ctrl_cfg);
        ctrl.run(shutdown_rx, ready).await;
    });
    std::process::exit(0);
}

fn init_tracing() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_env("KVNS_LOG")
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();
}

/// Load configuration from the environment, exiting with a clear message if it
/// is invalid (e.g. an unknown `KVNS_EVICTION_POLICY`) so the server never
/// starts up silently misconfigured.
fn load_config() -> config::Config {
    config::Config::from_env().unwrap_or_else(|e| {
        error!("invalid configuration: {e}");
        std::process::exit(1);
    })
}

fn install_metrics(
    config: &config::Config,
    ready: Arc<AtomicBool>,
    cluster_ready: Arc<AtomicBool>,
    shutdown_rx: watch::Receiver<bool>,
) {
    let metrics_addr: SocketAddr = config
        .metrics_listen_addr()
        .parse()
        .expect("invalid metrics listen address");
    let handle = PrometheusBuilder::new()
        .install_recorder()
        .expect("failed to install Prometheus recorder");
    tokio::spawn(async move {
        if let Err(e) =
            admin_http::serve_admin_http(metrics_addr, handle, ready, cluster_ready, shutdown_rx)
                .await
        {
            error!(error = %e, addr = %metrics_addr, "admin HTTP server failed");
        }
    });

    metrics::describe_gauge!("kvns_keys_total", "Number of keys in the store");
    metrics::describe_gauge!(
        "kvns_memory_used_bytes",
        "Memory currently used by the store in bytes, per namespace"
    );
    metrics::describe_gauge!(
        "kvns_memory_used_bytes_total",
        "Total memory currently used by the store in bytes across all namespaces"
    );
    metrics::describe_gauge!(
        "kvns_memory_limit_bytes",
        "Configured memory limit in bytes"
    );
    metrics::describe_gauge!(
        "kvns_namespace_memory_limit_bytes",
        "Configured per-namespace memory quota in bytes"
    );
    metrics::describe_counter!(
        "kvns_commands_total",
        "Total number of commands processed by command name and status"
    );
    metrics::describe_histogram!(
        "kvns_command_duration_seconds",
        "Command processing latency in seconds"
    );
    metrics::describe_counter!(
        "kvns_oom_rejections_total",
        "Number of write commands rejected due to memory limit"
    );
    metrics::describe_counter!(
        "kvns_keyspace_lookups_total",
        "Number of keyspace read lookups by namespace and hit/miss result"
    );
    metrics::describe_counter!(
        "kvns_evictions_total",
        "Number of keys evicted from the store"
    );
    metrics::describe_counter!(
        "kvns_ear_evictions_total",
        "Number of keys deleted by the ExpireAfterRead sweep"
    );
    metrics::describe_counter!(
        "kvns_expirations_total",
        "Number of keys expired by namespace and expiration mode"
    );
    metrics::describe_gauge!(
        "kvns_cold_keys_total",
        "Number of keys currently spilled to cold disk storage, per namespace"
    );
    metrics::describe_counter!(
        "kvns_tier_demotions_total",
        "Number of keys demoted from RAM to cold disk storage"
    );
    metrics::describe_counter!(
        "kvns_tier_promotions_total",
        "Number of keys promoted from cold disk storage back to RAM"
    );
    metrics::describe_counter!(
        "kvns_wal_errors_total",
        "Number of WAL and cold-store I/O errors by operation"
    );
    metrics::describe_histogram!(
        "kvns_wal_operation_duration_seconds",
        "WAL and cold-store operation latency in seconds"
    );
    metrics::describe_counter!(
        "kvns_auth_attempts_total",
        "Number of authentication attempts by result"
    );
    metrics::describe_counter!(
        "kvns_auth_rejections_total",
        "Number of rejected commands due to missing authentication or insufficient permissions"
    );
    metrics::describe_counter!(
        "kvns_tls_handshakes_total",
        "Number of TLS handshakes by result"
    );
    metrics::describe_counter!(
        "kvns_tls_reloads_total",
        "Number of TLS certificate reloads by result"
    );
    metrics::describe_gauge!(
        "kvns_replication_offset",
        "Current monotonic replication offset"
    );
    metrics::describe_gauge!(
        "kvns_replication_connected",
        "Whether this replica is currently connected to its primary (1 or 0)"
    );
    metrics::describe_gauge!(
        "kvns_replication_replicas_connected",
        "Number of active replicas currently syncing from this primary"
    );
    metrics::describe_gauge!(
        "kvns_replication_lag_ops",
        "Replication lag in operations per connected replica"
    );
    metrics::describe_gauge!(
        "kvns_replication_backlog_bytes",
        "Approximate memory size of the primary replication backlog in bytes"
    );
    metrics::describe_gauge!(
        "kvns_replication_backlog_ops",
        "Number of operations currently retained in the primary replication backlog"
    );
    metrics::describe_counter!(
        "kvns_replication_full_syncs_total",
        "Total full snapshot syncs served to replicas"
    );
    metrics::describe_counter!(
        "kvns_replication_partial_syncs_total",
        "Total partial delta sync batches served to replicas"
    );
    metrics::describe_gauge!(
        "kvns_cluster_state",
        "Cluster health state (1 = ok, 0 = fail)"
    );
    metrics::describe_gauge!(
        "kvns_cluster_topology_epoch",
        "Current cluster topology version epoch"
    );
    metrics::describe_gauge!(
        "kvns_cluster_slots_assigned",
        "Total hash slots assigned across the cluster"
    );
    metrics::describe_gauge!("kvns_cluster_slots_owned", "Hash slots owned by this node");
    metrics::describe_gauge!(
        "kvns_cluster_nodes_total",
        "Number of known cluster nodes by role"
    );
    metrics::describe_counter!(
        "kvns_cluster_redirects_total",
        "Cluster command redirects and slot errors by type"
    );
    metrics::describe_gauge!(
        "kvns_cluster_slot_migrations_active",
        "Number of in-flight slot migrations"
    );
    metrics::describe_counter!(
        "kvns_cluster_slot_migrations_total",
        "Total slot migrations completed by direction and result"
    );
    metrics::describe_counter!(
        "kvns_cluster_slot_migration_keys_total",
        "Total keys transferred during slot migrations by direction"
    );
    metrics::describe_counter!(
        "kvns_cluster_slot_migration_bytes_total",
        "Total bytes transferred during slot migrations by direction"
    );
    metrics::describe_histogram!(
        "kvns_cluster_slot_migration_duration_seconds",
        "Duration of individual slot migrations in seconds by direction"
    );
    metrics::describe_gauge!(
        "kvns_connections_active",
        "Current number of active client connections"
    );
    metrics::describe_counter!(
        "kvns_connections_accepted_total",
        "Total number of accepted client connections"
    );
    metrics::describe_counter!(
        "kvns_connections_rejected_total",
        "Total number of rejected client connections by reason"
    );
    metrics::describe_counter!(
        "kvns_connection_errors_total",
        "Total number of connection errors and protocol-limit disconnects by reason"
    );
    metrics::describe_gauge!(
        "kvns_pubsub_channels",
        "Current number of active pub/sub channels"
    );
    metrics::describe_gauge!(
        "kvns_pubsub_patterns",
        "Current number of active pub/sub patterns"
    );
    metrics::describe_counter!(
        "kvns_pubsub_messages_total",
        "Total number of pub/sub messages by delivery status"
    );

    metrics::gauge!("kvns_connections_active").set(0.0);
    metrics::gauge!("kvns_pubsub_channels").set(0.0);
    metrics::gauge!("kvns_pubsub_patterns").set(0.0);
}

fn build_store(
    config: &config::Config,
    cluster_ready: Arc<AtomicBool>,
    shutdown_rx: watch::Receiver<bool>,
) -> (store::Store, Option<tokio::task::JoinHandle<()>>) {
    let mut store_shards = store::StoreShards::new(config.memory_limit, config.shard_count)
        .with_namespace_memory_limits(config.namespace_memory_limits.clone())
        .with_eviction(
            config.eviction_threshold,
            config.eviction_policy,
            config.namespace_eviction_policies.clone(),
        );
    if let Some(dir) = &config.data_dir {
        if config.persist_path.is_some() {
            warn!("KVNS_PERSIST_PATH is ignored when KVNS_DATA_DIR is set");
        }
        let cold = match cold::ColdStore::open(&PathBuf::from(dir), config.wal_sync) {
            Ok(c) => Arc::new(c),
            Err(e) => {
                error!(error = %e, path = %dir, "failed to open data directory");
                std::process::exit(1);
            }
        };
        store_shards = store_shards.with_cold_store(cold);
    }
    let store = Arc::new(store_shards);
    let flush_handle = if let Some(dir) = &config.data_dir {
        match store.load_from_cold() {
            Ok(keys) => {
                info!(
                    path = %dir,
                    keys,
                    cold_keys = store.cold_keys(),
                    "recovered store from data directory"
                );
            }
            Err(e) => {
                error!(error = %e, path = %dir, "failed to recover store from data directory");
                std::process::exit(1);
            }
        }
        None
    } else {
        if let Some(path) = &config.persist_path {
            let p = PathBuf::from(path);
            match persist::load(&p, config.memory_limit) {
                Ok(db) => {
                    let key_count: usize = db.entries.values().map(|ns| ns.len()).sum();
                    store.load_entries(db.entries);
                    info!(path = %path, keys = key_count, "loaded store from disk");
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    info!(path = %path, "no existing store file, starting fresh");
                }
                Err(e) => {
                    error!(error = %e, path = %path, "failed to load store from disk, refusing to overwrite existing data");
                    std::process::exit(1);
                }
            }
        }
        config.persist_path.as_ref().map(|path| {
            tokio::spawn(persist::run_periodic_flush(
                Arc::clone(&store),
                PathBuf::from(path),
                config.persist_interval_secs,
                shutdown_rx,
            ))
        })
    };
    if config.eviction_policy == config::EvictionPolicy::ExpireAfterRead
        || config
            .namespace_eviction_policies
            .values()
            .any(|p| *p == config::EvictionPolicy::ExpireAfterRead)
    {
        tokio::spawn(commands::run_ear_sweep(Arc::clone(&store)));
    }
    let backup_path = config.persist_path.as_ref().map(PathBuf::from).or_else(|| {
        config
            .data_dir
            .as_ref()
            .map(|dir| PathBuf::from(dir).join("checkpoint.bin"))
    });
    store.replication().set_backup_path(backup_path);
    store
        .replication()
        .configure_backlog(config.repl_backlog_max_bytes, config.repl_backlog_max_ops);
    if let Some((host, port)) = &config.replica_of {
        info!(host = %host, port = *port, "starting in replica mode");
        store.replication().set_replica_of(
            Arc::clone(&store),
            host.clone(),
            *port,
            config.replica_auth.clone(),
        );
    }
    if config.cluster_enabled {
        let announce_host = config
            .cluster_announce_ip
            .clone()
            .unwrap_or_else(|| config.host.clone());
        let announce_port = config.cluster_announce_port.unwrap_or(config.port);
        let topo_path = config
            .data_dir
            .as_ref()
            .map(|dir| PathBuf::from(dir).join("cluster_topology.conf"));
        store.cluster().configure(
            true,
            config.cluster_node_id.clone(),
            announce_host,
            announce_port,
            topo_path,
        );
        store.rebuild_slot_index();
        store.cluster().attach_ready_flag(cluster_ready);
        match store.cluster().load_persisted_topology() {
            Ok(true) => info!(
                epoch = store.cluster().epoch(),
                node_id = %store.cluster().node_id(),
                "loaded persisted cluster topology"
            ),
            Ok(false) => info!(
                node_id = %store.cluster().node_id(),
                "cluster mode enabled; awaiting CLUSTERX SETNODES"
            ),
            Err(e) => {
                error!(error = %e, "failed to load persisted cluster topology");
                std::process::exit(1);
            }
        }
    } else {
        cluster_ready.store(true, Ordering::Release);
    }
    (store, flush_handle)
}

fn build_server_limits(config: &config::Config) -> server::ServerLimits {
    server::ServerLimits {
        resp: resp::RespLimits {
            max_array_len: config.max_resp_args,
            max_bulk_len: config.max_resp_bulk_len,
            max_inline_len: config.max_resp_inline_len,
            max_cmd_bytes: config.max_resp_cmd_bytes,
        },
        idle_timeout: (config.idle_timeout_secs > 0)
            .then(|| std::time::Duration::from_secs(config.idle_timeout_secs)),
        write_timeout: (config.write_timeout_secs > 0)
            .then(|| std::time::Duration::from_secs(config.write_timeout_secs)),
        enable_debug: config.enable_debug,
        auth: Arc::new(auth::AuthConfig::new(
            config.requirepass.clone(),
            config.namespace_tokens.clone(),
        )),
    }
}

fn load_tls(config: &config::Config) -> Option<Arc<tls::ReloadableTlsAcceptor>> {
    let (Some(cert), Some(key)) = (&config.tls_cert, &config.tls_key) else {
        return None;
    };
    match tls::ReloadableTlsAcceptor::new(PathBuf::from(cert), PathBuf::from(key)) {
        Ok(acceptor) => Some(Arc::new(acceptor)),
        Err(e) => {
            error!(error = %e, cert = %cert, key = %key, "failed to load TLS configuration");
            std::process::exit(1);
        }
    }
}

async fn drain_connections(limiter: &Semaphore, max_clients: usize, drain_secs: u64) {
    if drain_secs == 0 {
        return;
    }
    let active = max_clients.saturating_sub(limiter.available_permits());
    if active == 0 {
        return;
    }
    info!(active, drain_secs, "draining active connections");
    let target = max_clients.min(u32::MAX as usize) as u32;
    let drain_timeout = std::time::Duration::from_secs(drain_secs);
    match tokio::time::timeout(drain_timeout, limiter.acquire_many(target)).await {
        Ok(Ok(_permits)) => info!("all active connections drained"),
        Ok(Err(_)) => {}
        Err(_) => {
            let remaining = max_clients.saturating_sub(limiter.available_permits());
            warn!(remaining, drain_secs, "shutdown drain timeout reached");
        }
    }
}

async fn shutdown_flush(
    data_dir: Option<&String>,
    persist_path: Option<&String>,
    store: &store::Store,
) {
    if let Some(dir) = data_dir {
        info!(path = %dir, "flushing wal to disk on shutdown");
        let store = Arc::clone(store);
        match tokio::task::spawn_blocking(move || store.flush_cold()).await {
            Ok(Ok(())) => info!(path = %dir, "wal flushed to disk"),
            Ok(Err(e)) => error!(error = %e, path = %dir, "failed to flush wal on shutdown"),
            Err(e) => error!(error = %e, path = %dir, "wal flush task join error"),
        }
        return;
    }
    if let Some(path) = persist_path {
        info!(path = %path, "flushing store to disk on shutdown");
        let snapshot = store.snapshot_entries();
        let shutdown_path = PathBuf::from(path);
        match tokio::task::spawn_blocking(move || persist::save_entries(&snapshot, &shutdown_path))
            .await
        {
            Ok(Ok(())) => info!(path = %path, "store flushed to disk"),
            Ok(Err(e)) => {
                error!(error = %e, path = %path, "failed to flush store to disk on shutdown")
            }
            Err(e) => error!(error = %e, path = %path, "shutdown flush task join error"),
        }
    }
}

#[cfg(target_os = "linux")]
fn main() {
    use tracing::debug;
    maybe_run_healthcheck();
    maybe_run_cluster_init();
    maybe_run_rebalance();
    maybe_run_controller();
    init_tracing();

    let config = load_config();
    store::set_shared_values(config.shared_values);
    if config.tls_cert.is_some() {
        let rt = tokio::runtime::Runtime::new().expect("failed to build Tokio runtime for TLS");
        rt.block_on(run_tokio_server(config));
        return;
    }
    if let Err(e) = tokio_uring::Runtime::new(&tokio_uring::builder()) {
        warn!(error = %e, "io_uring unavailable; falling back to tokio epoll runtime");
        let rt = tokio::runtime::Runtime::new().expect("failed to build Tokio runtime");
        rt.block_on(run_tokio_server(config));
        return;
    }
    let addr = config.listen_addr();

    let num_workers = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(4);

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let ready = Arc::new(AtomicBool::new(false));

    let (tx, rx) = std::sync::mpsc::sync_channel::<(
        store::Store,
        pubsub::PubSubHub,
        Arc<Semaphore>,
        server::ServerLimits,
        watch::Receiver<bool>,
    )>(0);

    let addr0 = addr.clone();
    let config0 = config.clone();
    let tx_clone = tx.clone();
    let shutdown_rx0 = shutdown_rx.clone();
    let ready0 = Arc::clone(&ready);
    let t0 = std::thread::spawn(move || {
        tokio_uring::start(async move {
            let cluster_ready0 = Arc::new(AtomicBool::new(!config0.cluster_enabled));
            install_metrics(
                &config0,
                Arc::clone(&ready0),
                Arc::clone(&cluster_ready0),
                shutdown_rx0.clone(),
            );
            let (store, flush_handle) = build_store(&config0, cluster_ready0, shutdown_rx0.clone());

            let hub = pubsub::new_hub();
            let max_clients = config0.max_clients.max(1);
            let client_limiter = Arc::new(Semaphore::new(max_clients));
            let limits = build_server_limits(&config0);
            let data_dir = config0.data_dir.clone();
            let persist_path = config0.persist_path.clone();

            for _ in 1..num_workers {
                let _ = tx_clone.send((
                    Arc::clone(&store),
                    hub.clone(),
                    Arc::clone(&client_limiter),
                    limits.clone(),
                    shutdown_rx0.clone(),
                ));
            }
            drop(tx_clone);

            info!(addr = %addr0, workers = num_workers, "kvns listening (io_uring)");
            let listener = uring_server::make_listener(&addr0).expect("failed to bind");
            ready0.store(true, Ordering::Release);

            #[cfg(unix)]
            let mut sigterm =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                    .expect("failed to install SIGTERM handler");

            loop {
                #[cfg(unix)]
                tokio::select! {
                    result = listener.accept() => {
                        match result {
                            Ok((stream, peer)) => {
                                debug!(%peer, "accepted connection");
                                let permit = match Arc::clone(&client_limiter).try_acquire_owned() {
                                    Ok(p) => p,
                                    Err(_) => {
                                        metrics::counter!("kvns_connections_rejected_total", "reason" => "max_clients").increment(1);
                                        debug!(%peer, "connection rejected: max clients reached");
                                        continue;
                                    }
                                };
                                tokio_uring::spawn(uring_server::handle_connection(stream, Arc::clone(&store), limits.clone(), permit, hub.clone()));
                            }
                            Err(e) => error!(?e, "accept error"),
                        }
                    }
                    _ = tokio::signal::ctrl_c() => { info!("received SIGINT, shutting down"); break; }
                    _ = sigterm.recv() => { info!("received SIGTERM, shutting down"); break; }
                }
                #[cfg(not(unix))]
                tokio::select! {
                    result = listener.accept() => {
                        match result {
                            Ok((stream, peer)) => {
                                debug!(%peer, "accepted connection");
                                let permit = match Arc::clone(&client_limiter).try_acquire_owned() {
                                    Ok(p) => p,
                                    Err(_) => {
                                        metrics::counter!("kvns_connections_rejected_total", "reason" => "max_clients").increment(1);
                                        debug!(%peer, "connection rejected: max clients reached");
                                        continue;
                                    }
                                };
                                tokio_uring::spawn(uring_server::handle_connection(stream, Arc::clone(&store), limits.clone(), permit, hub.clone()));
                            }
                            Err(e) => error!(?e, "accept error"),
                        }
                    }
                    _ = tokio::signal::ctrl_c() => { info!("received SIGINT, shutting down"); break; }
                }
            }

            ready0.store(false, Ordering::Release);
            drop(listener);
            drain_connections(&client_limiter, max_clients, config0.shutdown_drain_secs).await;
            let _ = shutdown_tx.send(true);
            if let Some(handle) = flush_handle {
                let _ = handle.await;
            }
            (data_dir, persist_path, store)
        })
    });

    let worker_handles: Vec<_> = (1..num_workers)
        .map(|_| {
            let state = rx.recv().expect("state channel closed unexpectedly");
            let addr_w = addr.clone();
            std::thread::spawn(move || {
                let (store, hub, client_limiter, limits, mut shutdown_rx_w) = state;
                tokio_uring::start(async move {
                    let listener = uring_server::make_listener(&addr_w).expect("failed to bind");
                    loop {
                        tokio::select! {
                            result = listener.accept() => {
                                match result {
                                    Ok((stream, _peer)) => {
                                        let permit = match Arc::clone(&client_limiter).try_acquire_owned() {
                                            Ok(p) => p,
                                            Err(_) => {
                                                metrics::counter!("kvns_connections_rejected_total", "reason" => "max_clients").increment(1);
                                                continue;
                                            }
                                        };
                                        tokio_uring::spawn(uring_server::handle_connection(stream, Arc::clone(&store), limits.clone(), permit, hub.clone()));
                                    }
                                    Err(e) => error!(?e, "worker accept error"),
                                }
                            }
                            _ = shutdown_rx_w.changed() => {
                                if *shutdown_rx_w.borrow() {
                                    break;
                                }
                            }
                        }
                    }
                });
            })
        })
        .collect();

    let flush_state = t0.join().ok();
    for h in worker_handles {
        h.join().ok();
    }
    if let Some((data_dir, persist_path, store)) = flush_state {
        if let Some(dir) = data_dir {
            info!(path = %dir, "flushing wal to disk on shutdown");
            match store.flush_cold() {
                Ok(()) => info!(path = %dir, "wal flushed to disk"),
                Err(e) => error!(error = %e, path = %dir, "failed to flush wal on shutdown"),
            }
        } else if let Some(path) = persist_path {
            info!(path = %path, "flushing store to disk on shutdown");
            let snapshot = store.snapshot_entries();
            match persist::save_entries(&snapshot, &PathBuf::from(&path)) {
                Ok(()) => info!(path = %path, "store flushed to disk"),
                Err(e) => {
                    error!(error = %e, path = %path, "failed to flush store to disk on shutdown")
                }
            }
        }
    }
}

fn spawn_accepted_connection(
    stream: tokio::net::TcpStream,
    store: store::Store,
    limits: server::ServerLimits,
    permit: tokio::sync::OwnedSemaphorePermit,
    hub: pubsub::PubSubHub,
    tls: Option<tokio_rustls::TlsAcceptor>,
) {
    let _ = stream.set_nodelay(true);
    match tls {
        Some(acceptor) => {
            tokio::spawn(async move {
                match acceptor.accept(stream).await {
                    Ok(tls_stream) => {
                        metrics::counter!("kvns_tls_handshakes_total", "result" => "ok")
                            .increment(1);
                        server::handle_connection(tls_stream, store, limits, permit, hub).await;
                    }
                    Err(e) => {
                        metrics::counter!("kvns_tls_handshakes_total", "result" => "error")
                            .increment(1);
                        tracing::warn!(error = %e, "TLS handshake failed");
                    }
                }
            });
        }
        None => {
            tokio::spawn(server::handle_connection(
                stream, store, limits, permit, hub,
            ));
        }
    }
}

async fn run_tokio_server(config: config::Config) {
    use tokio::net::TcpListener;
    use tokio::signal;
    use tracing::debug;

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let ready = Arc::new(AtomicBool::new(false));
    let cluster_ready = Arc::new(AtomicBool::new(!config.cluster_enabled));
    install_metrics(
        &config,
        Arc::clone(&ready),
        Arc::clone(&cluster_ready),
        shutdown_rx.clone(),
    );
    let tls_acceptor = load_tls(&config);
    let (store, flush_handle) = build_store(&config, cluster_ready, shutdown_rx);

    let hub = pubsub::new_hub();
    let addr = config.listen_addr();
    let listener = TcpListener::bind(&addr).await.expect("failed to bind");
    let max_clients = config.max_clients.max(1);
    let client_limiter = Arc::new(Semaphore::new(max_clients));
    let limits = build_server_limits(&config);
    ready.store(true, Ordering::Release);
    info!(addr = %addr, tls = tls_acceptor.is_some(), "kvns listening");

    #[cfg(unix)]
    let mut sigterm = signal::unix::signal(signal::unix::SignalKind::terminate())
        .expect("failed to install SIGTERM handler");
    #[cfg(unix)]
    let mut sighup = signal::unix::signal(signal::unix::SignalKind::hangup())
        .expect("failed to install SIGHUP handler");

    loop {
        #[cfg(unix)]
        tokio::select! {
            result = listener.accept() => {
                match result {
                    Ok((stream, peer)) => {
                        debug!(%peer, "accepted connection");
                        let permit = match Arc::clone(&client_limiter).try_acquire_owned() {
                            Ok(p) => p,
                            Err(_) => {
                                metrics::counter!("kvns_connections_rejected_total", "reason" => "max_clients").increment(1);
                                debug!(
                                    %peer,
                                    max_clients,
                                    "connection rejected: max clients reached"
                                );
                                continue;
                            }
                        };
                        let acceptor = tls_acceptor.as_ref().map(|t| t.acceptor());
                        spawn_accepted_connection(stream, Arc::clone(&store), limits.clone(), permit, hub.clone(), acceptor);
                    }
                    Err(e) => error!(?e, "accept error"),
                }
            }
            _ = sighup.recv() => {
                if let Some(tls) = &tls_acceptor {
                    match tls.reload() {
                        Ok(()) => {
                            metrics::counter!("kvns_tls_reloads_total", "result" => "ok").increment(1);
                            info!("reloaded TLS certificates on SIGHUP");
                        }
                        Err(e) => {
                            metrics::counter!("kvns_tls_reloads_total", "result" => "error").increment(1);
                            error!(error = %e, "failed to reload TLS certificates on SIGHUP; keeping previous certificates");
                        }
                    }
                }
            }
            _ = signal::ctrl_c() => {
                info!("received SIGINT, shutting down");
                break;
            }
            _ = sigterm.recv() => {
                info!("received SIGTERM, shutting down");
                break;
            }
        }

        #[cfg(not(unix))]
        tokio::select! {
            result = listener.accept() => {
                match result {
                    Ok((stream, peer)) => {
                        debug!(%peer, "accepted connection");
                        let permit = match Arc::clone(&client_limiter).try_acquire_owned() {
                            Ok(p) => p,
                            Err(_) => {
                                metrics::counter!("kvns_connections_rejected_total", "reason" => "max_clients").increment(1);
                                debug!(
                                    %peer,
                                    max_clients,
                                    "connection rejected: max clients reached"
                                );
                                continue;
                            }
                        };
                        let acceptor = tls_acceptor.as_ref().map(|t| t.acceptor());
                        spawn_accepted_connection(stream, Arc::clone(&store), limits.clone(), permit, hub.clone(), acceptor);
                    }
                    Err(e) => error!(?e, "accept error"),
                }
            }
            _ = signal::ctrl_c() => {
                info!("received SIGINT, shutting down");
                break;
            }
        }
    }

    ready.store(false, Ordering::Release);
    drop(listener);
    drain_connections(&client_limiter, max_clients, config.shutdown_drain_secs).await;
    let _ = shutdown_tx.send(true);
    if let Some(handle) = flush_handle {
        let _ = handle.await;
    }
    shutdown_flush(
        config.data_dir.as_ref(),
        config.persist_path.as_ref(),
        &store,
    )
    .await;
}

#[cfg(not(target_os = "linux"))]
#[tokio::main]
async fn main() {
    maybe_run_healthcheck();
    maybe_run_cluster_init();
    maybe_run_rebalance();
    maybe_run_controller();
    init_tracing();
    let config = load_config();
    store::set_shared_values(config.shared_values);
    run_tokio_server(config).await;
}
