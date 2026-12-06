use std::collections::HashMap;

pub const DEFAULT_MEMORY_LIMIT: usize = 1_073_741_824;
pub const DEFAULT_DATA_DIR: &str = "kvns-data";
pub const DEFAULT_PERSIST_INTERVAL_SECS: u64 = 300;
pub const DEFAULT_MEMORY_CLAMP_LIMIT: usize = 70; // 70%
pub const DEFAULT_MAX_CLIENTS: usize = 10_000;
pub const DEFAULT_MAX_RESP_ARGS: usize = 1_024;
pub const DEFAULT_MAX_RESP_BULK_LEN: usize = 16 * 1024 * 1024;
pub const DEFAULT_MAX_RESP_INLINE_LEN: usize = 64 * 1024;
pub const DEFAULT_MAX_RESP_CMD_BYTES: usize = 32 * 1024 * 1024;
pub const DEFAULT_IDLE_TIMEOUT_SECS: u64 = 300;
pub const DEFAULT_WRITE_TIMEOUT_SECS: u64 = 30;
pub const DEFAULT_SHUTDOWN_DRAIN_SECS: u64 = 15;
pub const DEFAULT_ENABLE_DEBUG: bool = false;
pub const DEFAULT_REPL_BACKLOG_MAX_BYTES: usize = 64 * 1024 * 1024;
pub const DEFAULT_REPL_BACKLOG_MAX_OPS: usize = 500_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum EvictionPolicy {
    #[default]
    None,
    /// Least-frequently-used: evict lowest-hit keys first.
    Lfu,
    /// Most-frequently-used: evict highest-hit keys first.
    Mfu,
    ExpireAfterRead,
    TierLfu,
    TierMfu,
}

impl EvictionPolicy {
    pub fn is_tiered(self) -> bool {
        matches!(self, EvictionPolicy::TierLfu | EvictionPolicy::TierMfu)
    }

    fn from_str(s: &str) -> Option<Self> {
        match s.to_ascii_lowercase().as_str() {
            "lfu" => Some(EvictionPolicy::Lfu),
            "mfu" => Some(EvictionPolicy::Mfu),
            "none" => Some(EvictionPolicy::None),
            "ear" | "expire_after_read" | "expireafterread" => {
                Some(EvictionPolicy::ExpireAfterRead)
            }
            "tier-lfu" | "tier_lfu" | "tierlfu" => Some(EvictionPolicy::TierLfu),
            "tier-mfu" | "tier_mfu" | "tiermfu" => Some(EvictionPolicy::TierMfu),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum WalSyncMode {
    #[default]
    Buffer,
    SyncData,
    SyncAll,
}

impl WalSyncMode {
    fn from_str(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "buffer" | "none" => Some(WalSyncMode::Buffer),
            "sync_data" | "sync-data" | "syncdata" => Some(WalSyncMode::SyncData),
            "sync_all" | "sync-all" | "syncall" => Some(WalSyncMode::SyncAll),
            _ => None,
        }
    }
}

/// Invalid configuration that should stop the server from starting rather than
/// have it run with a surprising default (e.g. eviction silently disabled).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConfigError {
    /// `KVNS_EVICTION_POLICY` was set to an unrecognised value.
    InvalidEvictionPolicy(String),
    /// A `namespace:policy` pair in `KVNS_NS_EVICTION` named an unknown policy.
    InvalidNsEvictionPolicy {
        namespace: String,
        policy: String,
    },
    InvalidWalSyncMode(String),
    TieredEvictionRequiresDataDir,
    InvalidNsToken(String),
    DuplicateAuthToken,
    IncompleteTlsConfig,
    InvalidNsMemoryLimit(String),
}

impl std::fmt::Display for ConfigError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ConfigError::InvalidEvictionPolicy(value) => write!(
                f,
                "invalid KVNS_EVICTION_POLICY {value:?}; expected one of: none, lfu, mfu, ear, tier-lfu, tier-mfu"
            ),
            ConfigError::InvalidNsEvictionPolicy { namespace, policy } => write!(
                f,
                "invalid eviction policy {policy:?} for namespace {namespace:?} in \
                 KVNS_NS_EVICTION; expected one of: none, lfu, mfu, ear, tier-lfu, tier-mfu"
            ),
            ConfigError::InvalidWalSyncMode(value) => write!(
                f,
                "invalid KVNS_WAL_SYNC {value:?}; expected one of: buffer, sync_data, sync_all"
            ),
            ConfigError::TieredEvictionRequiresDataDir => write!(
                f,
                "tiered eviction policies (tier-lfu, tier-mfu) require KVNS_DATA_DIR to be set"
            ),
            ConfigError::InvalidNsToken(pair) => write!(
                f,
                "invalid entry {pair:?} in KVNS_NS_TOKENS; expected non-empty namespace:token pairs"
            ),
            ConfigError::DuplicateAuthToken => write!(
                f,
                "duplicate auth token across KVNS_REQUIREPASS and KVNS_NS_TOKENS"
            ),
            ConfigError::IncompleteTlsConfig => write!(
                f,
                "both KVNS_TLS_CERT and KVNS_TLS_KEY must be set to enable TLS"
            ),
            ConfigError::InvalidNsMemoryLimit(pair) => write!(
                f,
                "invalid entry {pair:?} in KVNS_NS_MEMORY_LIMIT; expected namespace:bytes (e.g. tenant1:256Mi)"
            ),
        }
    }
}

impl std::error::Error for ConfigError {}

#[derive(Clone, Debug)]
pub struct Config {
    pub port: u16,
    pub host: String,
    pub memory_limit: usize,
    pub metrics_port: u16,
    pub metrics_host: String,
    /// Path to the persistence file. `None` disables disk persistence.
    pub persist_path: Option<String>,
    /// How often (in seconds) to flush the store to disk when persistence is enabled.
    pub persist_interval_secs: u64,
    pub data_dir: Option<String>,
    pub wal_sync: WalSyncMode,
    /// Fraction of `memory_limit` at which eviction triggers (0.0–1.0). Default: 1.0.
    pub eviction_threshold: f64,
    /// Global eviction policy. Default: `None` (disabled).
    pub eviction_policy: EvictionPolicy,
    pub namespace_eviction_policies: HashMap<String, EvictionPolicy>,
    pub namespace_memory_limits: HashMap<String, usize>,
    pub shard_count: usize,
    /// When true, entry values are wrapped in `Arc` so periodic persistence
    /// snapshots clone pointers rather than deep-copying payload bytes.
    /// Trades ~3–5% write throughput for ~58% lower tail latency while a
    /// snapshot is in flight.  Disable if persistence is off and raw write
    /// throughput matters more than snapshot-time tail latency.
    pub shared_values: bool,
    /// Maximum concurrent client connections.
    pub max_clients: usize,
    /// Maximum RESP array element count accepted per command.
    pub max_resp_args: usize,
    pub max_resp_bulk_len: usize,
    pub max_resp_inline_len: usize,
    pub max_resp_cmd_bytes: usize,
    pub idle_timeout_secs: u64,
    pub write_timeout_secs: u64,
    pub shutdown_drain_secs: u64,
    pub enable_debug: bool,
    pub requirepass: Option<String>,
    pub namespace_tokens: HashMap<String, String>,
    pub tls_cert: Option<String>,
    pub tls_key: Option<String>,
    pub replica_of: Option<(String, u16)>,
    pub replica_auth: Option<String>,
    pub repl_backlog_max_bytes: usize,
    pub repl_backlog_max_ops: usize,
    pub cluster_enabled: bool,
    pub cluster_node_id: Option<String>,
    pub cluster_announce_ip: Option<String>,
    pub cluster_announce_port: Option<u16>,
}

impl Default for Config {
    fn default() -> Self {
        let shard_count = std::thread::available_parallelism()
            .map(|n| n.get().saturating_mul(4))
            .unwrap_or(16);
        Self {
            port: 6480,
            host: "0.0.0.0".to_string(),
            memory_limit: DEFAULT_MEMORY_LIMIT,
            metrics_port: 9090,
            metrics_host: "0.0.0.0".to_string(),
            persist_path: None,
            persist_interval_secs: DEFAULT_PERSIST_INTERVAL_SECS,
            data_dir: Some(DEFAULT_DATA_DIR.to_string()),
            wal_sync: WalSyncMode::Buffer,
            eviction_threshold: 1.0,
            eviction_policy: EvictionPolicy::None,
            namespace_eviction_policies: HashMap::new(),
            namespace_memory_limits: HashMap::new(),
            shard_count: shard_count.max(1),
            shared_values: true,
            max_clients: DEFAULT_MAX_CLIENTS,
            max_resp_args: DEFAULT_MAX_RESP_ARGS,
            max_resp_bulk_len: DEFAULT_MAX_RESP_BULK_LEN,
            max_resp_inline_len: DEFAULT_MAX_RESP_INLINE_LEN,
            max_resp_cmd_bytes: DEFAULT_MAX_RESP_CMD_BYTES,
            idle_timeout_secs: DEFAULT_IDLE_TIMEOUT_SECS,
            write_timeout_secs: DEFAULT_WRITE_TIMEOUT_SECS,
            shutdown_drain_secs: DEFAULT_SHUTDOWN_DRAIN_SECS,
            enable_debug: DEFAULT_ENABLE_DEBUG,
            requirepass: None,
            namespace_tokens: HashMap::new(),
            tls_cert: None,
            tls_key: None,
            replica_of: None,
            replica_auth: None,
            repl_backlog_max_bytes: DEFAULT_REPL_BACKLOG_MAX_BYTES,
            repl_backlog_max_ops: DEFAULT_REPL_BACKLOG_MAX_OPS,
            cluster_enabled: false,
            cluster_node_id: None,
            cluster_announce_ip: None,
            cluster_announce_port: None,
        }
    }
}

impl Config {
    fn env_parse<T: std::str::FromStr>(var: &str, default: T, validate: impl Fn(&T) -> bool) -> T {
        std::env::var(var)
            .ok()
            .and_then(|s| s.parse().ok())
            .filter(|v| validate(v))
            .unwrap_or(default)
    }

    pub fn from_env() -> Result<Self, ConfigError> {
        let mut cfg = Self::from_vars(
            std::env::var("KVNS_PORT").ok().as_deref(),
            std::env::var("KVNS_HOST").ok().as_deref(),
            std::env::var("KVNS_MEMORY_LIMIT").ok().as_deref(),
            std::env::var("KVNS_METRICS_PORT").ok().as_deref(),
            std::env::var("KVNS_METRICS_HOST").ok().as_deref(),
            std::env::var("KVNS_PERSIST_PATH").ok().as_deref(),
            std::env::var("KVNS_PERSIST_INTERVAL").ok().as_deref(),
            std::env::var("KVNS_EVICTION_THRESHOLD").ok().as_deref(),
            std::env::var("KVNS_EVICTION_POLICY").ok().as_deref(),
            std::env::var("KVNS_NS_EVICTION").ok().as_deref(),
        )?;
        cfg.shard_count = Self::env_parse("KVNS_SHARD_COUNT", cfg.shard_count, |v| *v > 0);
        cfg.shared_values = std::env::var("KVNS_SHARED_VALUES")
            .ok()
            .as_deref()
            .and_then(Self::parse_bool)
            .unwrap_or(cfg.shared_values);
        cfg.max_clients = Self::env_parse("KVNS_MAX_CLIENTS", cfg.max_clients, |v| *v > 0);
        cfg.max_resp_args = Self::env_parse("KVNS_MAX_RESP_ARGS", cfg.max_resp_args, |v| *v > 0);
        cfg.max_resp_bulk_len =
            Self::env_parse("KVNS_MAX_RESP_BULK_LEN", cfg.max_resp_bulk_len, |v| *v > 0);
        cfg.max_resp_inline_len =
            Self::env_parse("KVNS_MAX_RESP_INLINE_LEN", cfg.max_resp_inline_len, |v| {
                *v > 0
            });
        cfg.max_resp_cmd_bytes =
            Self::env_parse("KVNS_MAX_RESP_CMD_BYTES", cfg.max_resp_cmd_bytes, |v| {
                *v > 0
            });
        cfg.idle_timeout_secs =
            Self::env_parse("KVNS_IDLE_TIMEOUT", cfg.idle_timeout_secs, |_| true);
        cfg.write_timeout_secs =
            Self::env_parse("KVNS_WRITE_TIMEOUT", cfg.write_timeout_secs, |_| true);
        cfg.shutdown_drain_secs =
            Self::env_parse("KVNS_SHUTDOWN_DRAIN_SECS", cfg.shutdown_drain_secs, |_| {
                true
            });
        cfg.enable_debug = std::env::var("KVNS_ENABLE_DEBUG")
            .ok()
            .as_deref()
            .and_then(Self::parse_bool)
            .unwrap_or(cfg.enable_debug);
        cfg.data_dir = Self::parse_data_dir(
            std::env::var("KVNS_DATA_DIR").ok().as_deref(),
            cfg.persist_path.is_some(),
        );
        if let Ok(raw) = std::env::var("KVNS_WAL_SYNC") {
            let trimmed = raw.trim();
            if !trimmed.is_empty() {
                cfg.wal_sync = WalSyncMode::from_str(trimmed)
                    .ok_or_else(|| ConfigError::InvalidWalSyncMode(trimmed.to_string()))?;
            }
        }
        cfg.requirepass = std::env::var("KVNS_REQUIREPASS")
            .ok()
            .filter(|s| !s.is_empty());
        if let Ok(raw) = std::env::var("KVNS_NS_TOKENS") {
            cfg.namespace_tokens = Self::parse_ns_tokens(&raw)?;
        }
        if let Ok(raw) = std::env::var("KVNS_NS_MEMORY_LIMIT") {
            cfg.namespace_memory_limits = Self::parse_ns_memory_limits(&raw)?;
        }
        cfg.tls_cert = std::env::var("KVNS_TLS_CERT")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        cfg.tls_key = std::env::var("KVNS_TLS_KEY")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        cfg.replica_of = std::env::var("KVNS_REPLICAOF").ok().and_then(|raw| {
            let s = raw.trim();
            let (h, p) = s.rsplit_once(':')?;
            let port: u16 = p.parse().ok()?;
            if h.is_empty() || port == 0 {
                return None;
            }
            Some((h.to_string(), port))
        });
        cfg.replica_auth = std::env::var("KVNS_REPLICA_AUTH")
            .ok()
            .filter(|s| !s.is_empty())
            .or_else(|| cfg.requirepass.clone());
        if let Ok(raw) = std::env::var("KVNS_REPL_BACKLOG_MAX_BYTES") {
            let trimmed = raw.trim();
            if trimmed == "0" {
                cfg.repl_backlog_max_bytes = 0;
            } else if let Some(bytes) = Self::parse_byte_size(trimmed) {
                cfg.repl_backlog_max_bytes = bytes;
            }
        }
        cfg.repl_backlog_max_ops =
            Self::env_parse("KVNS_REPL_BACKLOG_MAX_OPS", cfg.repl_backlog_max_ops, |v| {
                *v > 0
            });
        cfg.cluster_enabled = std::env::var("KVNS_CLUSTER_ENABLED")
            .ok()
            .map(|s| matches!(s.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
            .unwrap_or(false);
        cfg.cluster_node_id = std::env::var("KVNS_CLUSTER_NODE_ID")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        cfg.cluster_announce_ip = std::env::var("KVNS_CLUSTER_ANNOUNCE_IP")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        cfg.cluster_announce_port = std::env::var("KVNS_CLUSTER_ANNOUNCE_PORT")
            .ok()
            .and_then(|s| s.trim().parse().ok())
            .filter(|&p| p > 0);
        cfg.validate()?;
        Ok(cfg)
    }

    fn parse_data_dir(raw: Option<&str>, persist_path_set: bool) -> Option<String> {
        match raw {
            Some(s) => {
                let trimmed = s.trim();
                if trimmed.is_empty()
                    || trimmed.eq_ignore_ascii_case("none")
                    || trimmed.eq_ignore_ascii_case("off")
                {
                    None
                } else {
                    Some(trimmed.to_string())
                }
            }
            None => {
                if persist_path_set {
                    None
                } else {
                    Some(DEFAULT_DATA_DIR.to_string())
                }
            }
        }
    }

    fn parse_byte_size(raw: &str) -> Option<usize> {
        let s = raw.trim();
        if s.is_empty() {
            return None;
        }
        let lower = s.to_ascii_lowercase();
        let (num_str, mult): (&str, usize) = if let Some(n) = lower
            .strip_suffix("gib")
            .or_else(|| lower.strip_suffix("gi"))
            .or_else(|| lower.strip_suffix("gb"))
            .or_else(|| lower.strip_suffix('g'))
        {
            (n, 1024 * 1024 * 1024)
        } else if let Some(n) = lower
            .strip_suffix("mib")
            .or_else(|| lower.strip_suffix("mi"))
            .or_else(|| lower.strip_suffix("mb"))
            .or_else(|| lower.strip_suffix('m'))
        {
            (n, 1024 * 1024)
        } else if let Some(n) = lower
            .strip_suffix("kib")
            .or_else(|| lower.strip_suffix("ki"))
            .or_else(|| lower.strip_suffix("kb"))
            .or_else(|| lower.strip_suffix('k'))
        {
            (n, 1024)
        } else {
            (lower.as_str(), 1)
        };
        let base: usize = num_str.trim().parse().ok()?;
        if base == 0 {
            return None;
        }
        base.checked_mul(mult)
    }

    fn parse_ns_memory_limits(s: &str) -> Result<HashMap<String, usize>, ConfigError> {
        let mut map = HashMap::new();
        for pair in s.split(',').filter(|p| !p.trim().is_empty()) {
            let Some((ns, raw_limit)) = pair.split_once(':') else {
                return Err(ConfigError::InvalidNsMemoryLimit(pair.to_string()));
            };
            let ns = ns.trim();
            if ns.is_empty() || ns.contains('/') {
                return Err(ConfigError::InvalidNsMemoryLimit(pair.to_string()));
            }
            let bytes = Self::parse_byte_size(raw_limit)
                .ok_or_else(|| ConfigError::InvalidNsMemoryLimit(pair.to_string()))?;
            map.insert(ns.to_string(), bytes);
        }
        Ok(map)
    }

    fn parse_ns_tokens(s: &str) -> Result<HashMap<String, String>, ConfigError> {
        let mut map = HashMap::new();
        for pair in s.split(',').filter(|p| !p.trim().is_empty()) {
            let Some((ns, token)) = pair.split_once(':') else {
                return Err(ConfigError::InvalidNsToken(pair.to_string()));
            };
            let ns = ns.trim();
            let token = token.trim();
            if ns.is_empty() || token.is_empty() || ns.contains('/') {
                return Err(ConfigError::InvalidNsToken(pair.to_string()));
            }
            map.insert(ns.to_string(), token.to_string());
        }
        Ok(map)
    }

    pub fn validate(&self) -> Result<(), ConfigError> {
        let uses_tiering = self.eviction_policy.is_tiered()
            || self
                .namespace_eviction_policies
                .values()
                .any(|p| p.is_tiered());
        if uses_tiering && self.data_dir.is_none() {
            return Err(ConfigError::TieredEvictionRequiresDataDir);
        }
        if self.tls_cert.is_some() != self.tls_key.is_some() {
            return Err(ConfigError::IncompleteTlsConfig);
        }
        let mut seen_tokens = std::collections::HashSet::new();
        if let Some(pw) = self.requirepass.as_deref() {
            seen_tokens.insert(pw);
        }
        for tok in self.namespace_tokens.values() {
            if !seen_tokens.insert(tok.as_str()) {
                return Err(ConfigError::DuplicateAuthToken);
            }
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn from_vars(
        port: Option<&str>,
        host: Option<&str>,
        memory_limit: Option<&str>,
        metrics_port: Option<&str>,
        metrics_host: Option<&str>,
        persist_path: Option<&str>,
        persist_interval: Option<&str>,
        eviction_threshold: Option<&str>,
        eviction_policy: Option<&str>,
        ns_eviction: Option<&str>,
    ) -> Result<Self, ConfigError> {
        let defaults = Self::default();
        // Eviction settings fail loudly on a bad value rather than silently
        // falling back to "no eviction" — a misconfigured cache should not
        // quietly behave as if eviction were disabled.
        let eviction_policy = match eviction_policy {
            None => defaults.eviction_policy,
            Some(s) => EvictionPolicy::from_str(s)
                .ok_or_else(|| ConfigError::InvalidEvictionPolicy(s.to_string()))?,
        };
        let namespace_eviction_policies = match ns_eviction {
            None => HashMap::new(),
            Some(s) => Self::parse_ns_eviction(s)?,
        };
        Ok(Self {
            port: port.and_then(|s| s.parse().ok()).unwrap_or(defaults.port),
            host: host.map(|s| s.to_string()).unwrap_or(defaults.host),
            memory_limit: Self::parse_memory_limit(memory_limit, defaults.memory_limit),
            metrics_port: metrics_port
                .and_then(|s| s.parse().ok())
                .unwrap_or(defaults.metrics_port),
            metrics_host: metrics_host
                .map(|s| s.to_string())
                .unwrap_or(defaults.metrics_host),
            persist_path: persist_path
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string),
            persist_interval_secs: persist_interval
                .and_then(|s| s.parse::<u64>().ok())
                .filter(|v| *v > 0)
                .unwrap_or(defaults.persist_interval_secs),
            data_dir: defaults.data_dir,
            wal_sync: defaults.wal_sync,
            eviction_threshold: eviction_threshold
                .and_then(|s| s.parse::<f64>().ok())
                .filter(|v| v.is_finite() && (0.0..=1.0).contains(v))
                .unwrap_or(defaults.eviction_threshold),
            eviction_policy,
            namespace_eviction_policies,
            namespace_memory_limits: HashMap::new(),
            shard_count: defaults.shard_count,
            shared_values: defaults.shared_values,
            max_clients: defaults.max_clients,
            max_resp_args: defaults.max_resp_args,
            max_resp_bulk_len: defaults.max_resp_bulk_len,
            max_resp_inline_len: defaults.max_resp_inline_len,
            max_resp_cmd_bytes: defaults.max_resp_cmd_bytes,
            idle_timeout_secs: defaults.idle_timeout_secs,
            write_timeout_secs: defaults.write_timeout_secs,
            shutdown_drain_secs: defaults.shutdown_drain_secs,
            enable_debug: defaults.enable_debug,
            requirepass: defaults.requirepass,
            namespace_tokens: defaults.namespace_tokens,
            tls_cert: defaults.tls_cert,
            tls_key: defaults.tls_key,
            replica_of: defaults.replica_of,
            replica_auth: defaults.replica_auth,
            repl_backlog_max_bytes: defaults.repl_backlog_max_bytes,
            repl_backlog_max_ops: defaults.repl_backlog_max_ops,
            cluster_enabled: defaults.cluster_enabled,
            cluster_node_id: defaults.cluster_node_id,
            cluster_announce_ip: defaults.cluster_announce_ip,
            cluster_announce_port: defaults.cluster_announce_port,
        })
    }

    fn parse_bool(s: &str) -> Option<bool> {
        match s.trim().to_ascii_lowercase().as_str() {
            "1" | "true" | "yes" | "on" => Some(true),
            "0" | "false" | "no" | "off" => Some(false),
            _ => None,
        }
    }

    fn parse_memory_limit(memory_limit: Option<&str>, default_limit: usize) -> usize {
        let Some(configured_limit) = memory_limit.and_then(|s| s.parse::<usize>().ok()) else {
            return default_limit;
        };

        match Self::total_system_memory_bytes() {
            Some(total_memory_bytes) => {
                Self::clamp_memory_limit_to_system(configured_limit, total_memory_bytes)
            }
            // If we cannot determine total memory, preserve previous behavior.
            None if configured_limit == 0 => default_limit,
            None => configured_limit,
        }
    }

    fn clamp_memory_limit_to_system(configured_limit: usize, total_memory_bytes: usize) -> usize {
        let cap = total_memory_bytes.saturating_mul(DEFAULT_MEMORY_CLAMP_LIMIT) / 100;
        if configured_limit == 0 || configured_limit > cap {
            cap
        } else {
            configured_limit
        }
    }

    fn total_system_memory_bytes() -> Option<usize> {
        Self::linux_total_memory_bytes().or_else(Self::sysctl_total_memory_bytes)
    }

    fn parse_cgroup_memory_limit(raw: &str) -> Option<usize> {
        let trimmed = raw.trim();
        if trimmed.is_empty() || trimmed == "max" {
            return None;
        }
        let val = trimmed.parse::<u64>().ok()?;
        if val == 0 || val >= (1u64 << 60) {
            return None;
        }
        usize::try_from(val).ok()
    }

    fn linux_cgroup_memory_bytes() -> Option<usize> {
        if let Ok(raw) = std::fs::read_to_string("/sys/fs/cgroup/memory.max")
            && let Some(limit) = Self::parse_cgroup_memory_limit(&raw)
        {
            return Some(limit);
        }
        if let Ok(raw) = std::fs::read_to_string("/sys/fs/cgroup/memory/memory.limit_in_bytes")
            && let Some(limit) = Self::parse_cgroup_memory_limit(&raw)
        {
            return Some(limit);
        }
        None
    }

    fn linux_total_memory_bytes() -> Option<usize> {
        let host_mem = std::fs::read_to_string("/proc/meminfo")
            .ok()
            .and_then(|meminfo| {
                let line = meminfo.lines().find(|line| line.starts_with("MemTotal:"))?;
                let kilobytes = line.split_whitespace().nth(1)?.parse::<usize>().ok()?;
                kilobytes.checked_mul(1024)
            });
        match (Self::linux_cgroup_memory_bytes(), host_mem) {
            (Some(cg), Some(host)) => Some(cg.min(host)),
            (Some(cg), None) => Some(cg),
            (None, host) => host,
        }
    }

    fn sysctl_total_memory_bytes() -> Option<usize> {
        use std::sync::OnceLock;
        static CACHED: OnceLock<Option<usize>> = OnceLock::new();
        *CACHED.get_or_init(|| {
            let output = std::process::Command::new("/usr/sbin/sysctl")
                .args(["-n", "hw.memsize"])
                .output()
                .ok()?;
            if !output.status.success() {
                return None;
            }
            String::from_utf8(output.stdout)
                .ok()
                .and_then(|s| s.trim().parse::<usize>().ok())
        })
    }

    /// Parse `"ns1:lfu,ns2:mfu"` into a `HashMap<String, EvictionPolicy>`.
    ///
    /// Empty segments (e.g. a trailing comma) are ignored, but a segment that
    /// names an unknown policy is rejected rather than silently dropped.
    fn parse_ns_eviction(s: &str) -> Result<HashMap<String, EvictionPolicy>, ConfigError> {
        s.split(',')
            .filter(|pair| !pair.trim().is_empty())
            .map(|pair| {
                let mut parts = pair.splitn(2, ':');
                let namespace = parts.next().unwrap_or("").trim().to_string();
                let policy_str = parts.next().unwrap_or("").trim();
                let policy = EvictionPolicy::from_str(policy_str).ok_or_else(|| {
                    ConfigError::InvalidNsEvictionPolicy {
                        namespace: namespace.clone(),
                        policy: policy_str.to_string(),
                    }
                })?;
                Ok((namespace, policy))
            })
            .collect()
    }

    fn format_host_port(host: &str, port: u16) -> String {
        if host.contains(':') && !host.starts_with('[') {
            format!("[{host}]:{port}")
        } else {
            format!("{host}:{port}")
        }
    }

    pub fn listen_addr(&self) -> String {
        Self::format_host_port(&self.host, self.port)
    }

    pub fn metrics_listen_addr(&self) -> String {
        Self::format_host_port(&self.metrics_host, self.metrics_port)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Thin wrapper for tests that expect a valid configuration; panics if
    /// `from_vars` rejects the inputs. Tests that exercise the error path call
    /// `Config::from_vars` directly and inspect the `Result`.
    #[allow(clippy::too_many_arguments)]
    fn from_vars(
        port: Option<&str>,
        host: Option<&str>,
        memory_limit: Option<&str>,
        metrics_port: Option<&str>,
        metrics_host: Option<&str>,
        persist_path: Option<&str>,
        persist_interval: Option<&str>,
        eviction_threshold: Option<&str>,
        eviction_policy: Option<&str>,
        ns_eviction: Option<&str>,
    ) -> Config {
        Config::from_vars(
            port,
            host,
            memory_limit,
            metrics_port,
            metrics_host,
            persist_path,
            persist_interval,
            eviction_threshold,
            eviction_policy,
            ns_eviction,
        )
        .expect("test config should be valid")
    }

    #[test]
    fn defaults_are_correct() {
        let c = Config::default();
        assert_eq!(c.port, 6480);
        assert_eq!(c.host, "0.0.0.0");
        assert_eq!(c.memory_limit, DEFAULT_MEMORY_LIMIT);
        assert_eq!(c.max_clients, DEFAULT_MAX_CLIENTS);
        assert_eq!(c.max_resp_args, DEFAULT_MAX_RESP_ARGS);
        assert_eq!(c.max_resp_bulk_len, DEFAULT_MAX_RESP_BULK_LEN);
        assert_eq!(c.max_resp_inline_len, DEFAULT_MAX_RESP_INLINE_LEN);
    }

    #[test]
    fn from_vars_all_none_returns_defaults() {
        let c = from_vars(None, None, None, None, None, None, None, None, None, None);
        assert_eq!(c.port, 6480);
        assert_eq!(c.host, "0.0.0.0");
        assert_eq!(c.memory_limit, DEFAULT_MEMORY_LIMIT);
        assert_eq!(c.max_clients, DEFAULT_MAX_CLIENTS);
        assert_eq!(c.max_resp_args, DEFAULT_MAX_RESP_ARGS);
        assert_eq!(c.max_resp_bulk_len, DEFAULT_MAX_RESP_BULK_LEN);
        assert_eq!(c.max_resp_inline_len, DEFAULT_MAX_RESP_INLINE_LEN);
    }

    #[test]
    fn from_vars_port_override() {
        let c = from_vars(
            Some("7000"),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
        );
        assert_eq!(c.port, 7000);
    }

    #[test]
    fn from_vars_host_override() {
        let c = from_vars(
            None,
            Some("127.0.0.1"),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
        );
        assert_eq!(c.host, "127.0.0.1");
    }

    #[test]
    fn from_vars_memory_limit_override() {
        let c = from_vars(
            None,
            None,
            Some("2048"),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
        );
        assert_eq!(c.memory_limit, 2048);
    }

    #[test]
    fn clamp_memory_limit_keeps_values_within_cap() {
        assert_eq!(Config::clamp_memory_limit_to_system(69, 100), 69);
        assert_eq!(Config::clamp_memory_limit_to_system(70, 100), 70);
    }

    #[test]
    fn clamp_memory_limit_caps_values_above_cap() {
        assert_eq!(
            Config::clamp_memory_limit_to_system(71, 100),
            DEFAULT_MEMORY_CLAMP_LIMIT
        );
        assert_eq!(
            Config::clamp_memory_limit_to_system(200, 100),
            DEFAULT_MEMORY_CLAMP_LIMIT
        );
    }

    #[test]
    fn clamp_memory_limit_zero_uses_cap() {
        assert_eq!(
            Config::clamp_memory_limit_to_system(0, 100),
            DEFAULT_MEMORY_CLAMP_LIMIT
        );
    }

    #[test]
    fn from_vars_zero_memory_limit_uses_detected_cap() {
        let c = from_vars(
            None,
            None,
            Some("0"),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
        );

        let expected = Config::total_system_memory_bytes()
            .map(|total| Config::clamp_memory_limit_to_system(0, total))
            .unwrap_or(DEFAULT_MEMORY_LIMIT);
        assert_eq!(c.memory_limit, expected);
    }

    #[test]
    fn from_vars_memory_limit_above_detected_cap_is_clamped() {
        let Some(total_memory_bytes) = Config::total_system_memory_bytes() else {
            return;
        };

        let cap = Config::clamp_memory_limit_to_system(0, total_memory_bytes);
        let configured = cap.saturating_add(1);
        let configured_str = configured.to_string();
        let c = from_vars(
            None,
            None,
            Some(&configured_str),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
        );
        assert_eq!(c.memory_limit, cap);
    }

    #[test]
    fn from_vars_invalid_port_falls_back_to_default() {
        let c = from_vars(
            Some("not_a_port"),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
        );
        assert_eq!(c.port, 6480);
    }

    #[test]
    fn from_vars_invalid_memory_limit_falls_back_to_default() {
        let c = from_vars(
            None,
            None,
            Some("not_a_number"),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
        );
        assert_eq!(c.memory_limit, DEFAULT_MEMORY_LIMIT);
    }

    #[test]
    fn listen_addr_formats_correctly() {
        let c = Config::default();
        assert_eq!(c.listen_addr(), "0.0.0.0:6480");
    }

    #[test]
    fn listen_addr_custom_host_and_port() {
        let c = from_vars(
            Some("9000"),
            Some("127.0.0.1"),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
        );
        assert_eq!(c.listen_addr(), "127.0.0.1:9000");
    }

    #[test]
    fn metrics_defaults_are_correct() {
        let c = Config::default();
        assert_eq!(c.metrics_port, 9090);
        assert_eq!(c.metrics_host, "0.0.0.0");
    }

    #[test]
    fn from_vars_metrics_port_override() {
        let c = from_vars(
            None,
            None,
            None,
            Some("9999"),
            None,
            None,
            None,
            None,
            None,
            None,
        );
        assert_eq!(c.metrics_port, 9999);
    }

    #[test]
    fn from_vars_metrics_host_override() {
        let c = from_vars(
            None,
            None,
            None,
            None,
            Some("127.0.0.1"),
            None,
            None,
            None,
            None,
            None,
        );
        assert_eq!(c.metrics_host, "127.0.0.1");
    }

    #[test]
    fn from_vars_invalid_metrics_port_falls_back_to_default() {
        let c = from_vars(
            None,
            None,
            None,
            Some("not_a_port"),
            None,
            None,
            None,
            None,
            None,
            None,
        );
        assert_eq!(c.metrics_port, 9090);
    }

    #[test]
    fn metrics_listen_addr_formats_correctly() {
        let c = Config::default();
        assert_eq!(c.metrics_listen_addr(), "0.0.0.0:9090");
    }

    #[test]
    fn persist_defaults_are_disabled() {
        let c = Config::default();
        assert!(c.persist_path.is_none());
        assert_eq!(c.persist_interval_secs, DEFAULT_PERSIST_INTERVAL_SECS);
    }

    #[test]
    fn from_vars_persist_path_set() {
        let c = from_vars(
            None,
            None,
            None,
            None,
            None,
            Some("/tmp/kvns.bin"),
            None,
            None,
            None,
            None,
        );
        assert_eq!(c.persist_path.as_deref(), Some("/tmp/kvns.bin"));
    }

    #[test]
    fn from_vars_persist_interval_override() {
        let c = from_vars(
            None,
            None,
            None,
            None,
            None,
            None,
            Some("60"),
            None,
            None,
            None,
        );
        assert_eq!(c.persist_interval_secs, 60);
    }

    #[test]
    fn from_vars_persist_interval_invalid_falls_back_to_default() {
        let c = from_vars(
            None,
            None,
            None,
            None,
            None,
            None,
            Some("not_a_number"),
            None,
            None,
            None,
        );
        assert_eq!(c.persist_interval_secs, DEFAULT_PERSIST_INTERVAL_SECS);
    }

    // ── Eviction config ───────────────────────────────────────────────────────

    #[test]
    fn eviction_defaults() {
        let c = Config::default();
        assert_eq!(c.eviction_threshold, 1.0);
        assert_eq!(c.eviction_policy, EvictionPolicy::None);
        assert!(c.namespace_eviction_policies.is_empty());
    }

    #[test]
    fn eviction_policy_from_str_parses_lfu() {
        assert_eq!(EvictionPolicy::from_str("lfu"), Some(EvictionPolicy::Lfu));
    }

    #[test]
    fn eviction_policy_from_str_parses_mfu() {
        assert_eq!(EvictionPolicy::from_str("mfu"), Some(EvictionPolicy::Mfu));
    }

    #[test]
    fn eviction_policy_from_str_parses_none() {
        assert_eq!(EvictionPolicy::from_str("none"), Some(EvictionPolicy::None));
    }

    #[test]
    fn eviction_policy_from_str_case_insensitive() {
        assert_eq!(EvictionPolicy::from_str("LFU"), Some(EvictionPolicy::Lfu));
        assert_eq!(EvictionPolicy::from_str("MFU"), Some(EvictionPolicy::Mfu));
        assert_eq!(EvictionPolicy::from_str("NONE"), Some(EvictionPolicy::None));
    }

    #[test]
    fn eviction_policy_from_str_invalid_returns_none() {
        assert_eq!(EvictionPolicy::from_str("fifo"), None);
        assert_eq!(EvictionPolicy::from_str(""), None);
    }

    #[test]
    fn eviction_policy_from_str_parses_ear() {
        assert_eq!(
            EvictionPolicy::from_str("ear"),
            Some(EvictionPolicy::ExpireAfterRead)
        );
        assert_eq!(
            EvictionPolicy::from_str("expire_after_read"),
            Some(EvictionPolicy::ExpireAfterRead)
        );
        assert_eq!(
            EvictionPolicy::from_str("expireafterread"),
            Some(EvictionPolicy::ExpireAfterRead)
        );
        assert_eq!(
            EvictionPolicy::from_str("EAR"),
            Some(EvictionPolicy::ExpireAfterRead)
        );
    }

    #[test]
    fn from_vars_ns_eviction_ear() {
        let c = from_vars(
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            Some("session:ear"),
        );
        assert_eq!(
            c.namespace_eviction_policies.get("session"),
            Some(&EvictionPolicy::ExpireAfterRead)
        );
    }

    #[test]
    fn parse_ns_eviction_single_pair() {
        let map = Config::parse_ns_eviction("ns1:lfu").unwrap();
        assert_eq!(map.get("ns1"), Some(&EvictionPolicy::Lfu));
    }

    #[test]
    fn parse_ns_eviction_multiple_pairs() {
        let map = Config::parse_ns_eviction("ns1:lfu,ns2:mfu").unwrap();
        assert_eq!(map.get("ns1"), Some(&EvictionPolicy::Lfu));
        assert_eq!(map.get("ns2"), Some(&EvictionPolicy::Mfu));
    }

    #[test]
    fn parse_ns_eviction_empty_string_returns_empty_map() {
        let map = Config::parse_ns_eviction("").unwrap();
        assert!(map.is_empty());
    }

    #[test]
    fn parse_ns_eviction_trailing_comma_is_ignored() {
        let map = Config::parse_ns_eviction("ns1:lfu,").unwrap();
        assert_eq!(map.get("ns1"), Some(&EvictionPolicy::Lfu));
        assert_eq!(map.len(), 1);
    }

    #[test]
    fn parse_ns_eviction_invalid_policy_errors() {
        let err = Config::parse_ns_eviction("ns1:lfu,ns2:fifo,ns3:mfu").unwrap_err();
        assert_eq!(
            err,
            ConfigError::InvalidNsEvictionPolicy {
                namespace: "ns2".to_string(),
                policy: "fifo".to_string(),
            }
        );
    }

    #[test]
    fn from_vars_eviction_threshold_override() {
        let c = from_vars(
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            Some("0.75"),
            None,
            None,
        );
        assert_eq!(c.eviction_threshold, 0.75);
    }

    #[test]
    fn from_vars_eviction_policy_override() {
        let c = from_vars(
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            Some("lfu"),
            None,
        );
        assert_eq!(c.eviction_policy, EvictionPolicy::Lfu);
    }

    #[test]
    fn from_vars_ns_eviction_override() {
        let c = from_vars(
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            Some("ns1:lfu,ns2:mfu"),
        );
        assert_eq!(
            c.namespace_eviction_policies.get("ns1"),
            Some(&EvictionPolicy::Lfu)
        );
        assert_eq!(
            c.namespace_eviction_policies.get("ns2"),
            Some(&EvictionPolicy::Mfu)
        );
    }

    #[test]
    fn from_vars_invalid_eviction_threshold_falls_back_to_default() {
        let c = from_vars(
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            Some("not_a_float"),
            None,
            None,
        );
        assert_eq!(c.eviction_threshold, 1.0);
    }

    #[test]
    fn from_vars_invalid_eviction_policy_errors() {
        let err = Config::from_vars(
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            Some("fifo"),
            None,
        )
        .unwrap_err();
        assert_eq!(err, ConfigError::InvalidEvictionPolicy("fifo".to_string()));
    }

    #[test]
    fn from_vars_invalid_ns_eviction_policy_errors() {
        let err = Config::from_vars(
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            Some("cache:bogus"),
        )
        .unwrap_err();
        assert_eq!(
            err,
            ConfigError::InvalidNsEvictionPolicy {
                namespace: "cache".to_string(),
                policy: "bogus".to_string(),
            }
        );
    }

    #[test]
    fn empty_persist_path_and_zero_persist_interval_handled_safely() {
        let c = from_vars(
            None,
            None,
            None,
            None,
            None,
            Some("  "),
            Some("0"),
            None,
            None,
            None,
        );
        assert!(c.persist_path.is_none());
        assert_eq!(c.persist_interval_secs, DEFAULT_PERSIST_INTERVAL_SECS);
    }

    #[test]
    fn out_of_range_eviction_threshold_falls_back_to_default() {
        for bad in ["-0.5", "1.5", "NaN", "inf"] {
            let c = from_vars(
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                Some(bad),
                None,
                None,
            );
            assert_eq!(c.eviction_threshold, 1.0);
        }
    }

    #[test]
    fn ipv6_hosts_are_bracketed_in_listen_addrs() {
        let c = from_vars(
            Some("6480"),
            Some("::1"),
            None,
            Some("9090"),
            Some("::"),
            None,
            None,
            None,
            None,
            None,
        );
        assert_eq!(c.listen_addr(), "[::1]:6480");
        assert_eq!(c.metrics_listen_addr(), "[::]:9090");
    }

    #[test]
    fn parse_cgroup_memory_limit_handles_max_and_numeric() {
        assert_eq!(Config::parse_cgroup_memory_limit("max\n"), None);
        assert_eq!(Config::parse_cgroup_memory_limit("0\n"), None);
        assert_eq!(
            Config::parse_cgroup_memory_limit("536870912\n"),
            Some(536_870_912)
        );
    }

    #[test]
    fn eviction_policy_parses_tiered_variants() {
        assert_eq!(
            EvictionPolicy::from_str("tier-lfu"),
            Some(EvictionPolicy::TierLfu)
        );
        assert_eq!(
            EvictionPolicy::from_str("TIER_LFU"),
            Some(EvictionPolicy::TierLfu)
        );
        assert_eq!(
            EvictionPolicy::from_str("tier-mfu"),
            Some(EvictionPolicy::TierMfu)
        );
        assert_eq!(
            EvictionPolicy::from_str("tiermfu"),
            Some(EvictionPolicy::TierMfu)
        );
        assert!(EvictionPolicy::TierLfu.is_tiered());
        assert!(EvictionPolicy::TierMfu.is_tiered());
        assert!(!EvictionPolicy::Lfu.is_tiered());
    }

    #[test]
    fn wal_sync_mode_parsing() {
        assert_eq!(WalSyncMode::from_str("buffer"), Some(WalSyncMode::Buffer));
        assert_eq!(WalSyncMode::from_str("none"), Some(WalSyncMode::Buffer));
        assert_eq!(
            WalSyncMode::from_str("sync_data"),
            Some(WalSyncMode::SyncData)
        );
        assert_eq!(
            WalSyncMode::from_str("sync-all"),
            Some(WalSyncMode::SyncAll)
        );
        assert_eq!(WalSyncMode::from_str("unknown"), None);
    }

    #[test]
    fn tiered_eviction_requires_data_dir() {
        let mut cfg = Config {
            eviction_policy: EvictionPolicy::TierLfu,
            data_dir: None,
            ..Config::default()
        };
        assert_eq!(
            cfg.validate(),
            Err(ConfigError::TieredEvictionRequiresDataDir)
        );

        cfg.data_dir = Some("/tmp/kvns-data".to_string());
        assert_eq!(cfg.validate(), Ok(()));

        let mut ns_cfg = Config {
            data_dir: None,
            ..Config::default()
        };
        ns_cfg
            .namespace_eviction_policies
            .insert("sessions".to_string(), EvictionPolicy::TierMfu);
        assert_eq!(
            ns_cfg.validate(),
            Err(ConfigError::TieredEvictionRequiresDataDir)
        );
    }

    #[test]
    fn data_dir_defaults_to_wal_and_can_be_disabled() {
        assert_eq!(
            Config::parse_data_dir(None, false),
            Some(DEFAULT_DATA_DIR.to_string())
        );
        assert_eq!(Config::parse_data_dir(None, true), None);
        assert_eq!(Config::parse_data_dir(Some(""), false), None);
        assert_eq!(Config::parse_data_dir(Some("none"), false), None);
        assert_eq!(Config::parse_data_dir(Some("OFF"), false), None);
        assert_eq!(
            Config::parse_data_dir(Some("/var/lib/kvns"), true),
            Some("/var/lib/kvns".to_string())
        );
    }

    #[test]
    fn parse_ns_memory_limits_supports_suffixes_and_rejects_invalid() {
        let parsed =
            Config::parse_ns_memory_limits("app1:256Mi,app2:1G,app3:4096,app4:512Ki").unwrap();
        assert_eq!(parsed.get("app1"), Some(&(256 * 1024 * 1024)));
        assert_eq!(parsed.get("app2"), Some(&(1024 * 1024 * 1024)));
        assert_eq!(parsed.get("app3"), Some(&4096));
        assert_eq!(parsed.get("app4"), Some(&(512 * 1024)));

        assert!(Config::parse_ns_memory_limits("app1:0").is_err());
        assert!(Config::parse_ns_memory_limits("bad/ns:1Mi").is_err());
        assert!(Config::parse_ns_memory_limits("missing_colon").is_err());
        assert!(Config::parse_ns_memory_limits("app1:notanumber").is_err());
    }

    #[test]
    fn parse_ns_tokens_and_validate_security_config() {
        let tokens = Config::parse_ns_tokens("app1:tok1,app2:tok2,").unwrap();
        assert_eq!(tokens.get("app1").map(String::as_str), Some("tok1"));
        assert_eq!(tokens.get("app2").map(String::as_str), Some("tok2"));
        assert!(Config::parse_ns_tokens("badpair").is_err());
        assert!(Config::parse_ns_tokens("a/b:tok").is_err());
        assert!(Config::parse_ns_tokens(":tok").is_err());

        let dup_cfg = Config {
            requirepass: Some("shared".to_string()),
            namespace_tokens: HashMap::from([("app1".to_string(), "shared".to_string())]),
            ..Config::default()
        };
        assert_eq!(dup_cfg.validate(), Err(ConfigError::DuplicateAuthToken));

        let half_tls = Config {
            tls_cert: Some("/tmp/cert.pem".to_string()),
            ..Config::default()
        };
        assert_eq!(half_tls.validate(), Err(ConfigError::IncompleteTlsConfig));
    }
}
