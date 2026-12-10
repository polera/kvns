mod network;
#[cfg(test)]
mod recovery_test;
mod storage;

use std::borrow::Cow;
use std::collections::{BTreeMap, HashSet};
use std::io::{self, Cursor};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use openraft::{BasicNode, ServerState, error::ClientWriteError};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::net::TcpListener;
use tokio::sync::Semaphore;
use tokio::task::{JoinHandle, JoinSet};

use crate::cluster::{CLUSTER_SLOTS, key_slot};
use crate::resp::{
    append_array_header, append_bulk, append_int, resp_bulk, resp_err, resp_err_not_integer,
    resp_int, resp_null, resp_ok, wrong_args,
};

openraft::declare_raft_types!(pub(super) TypeConfig: D = Request, R = Response);
type Raft = openraft::Raft<TypeConfig>;

const SNAPSHOT_RPC_TIMEOUT_MS: u64 = 30_000;

fn raft_config() -> openraft::Config {
    openraft::Config {
        heartbeat_interval: 150,
        election_timeout_min: 650,
        election_timeout_max: 1200,
        max_payload_entries: 4,
        install_snapshot_timeout: SNAPSHOT_RPC_TIMEOUT_MS,
        snapshot_max_chunk_size: 7 * 1024 * 1024,
        ..Default::default()
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(super) enum Request {
    Get(Vec<u8>),
    Set(Vec<u8>, Vec<u8>),
    Del(Vec<u8>),
    IncrBy(Vec<u8>, i64),
    Cas(Vec<u8>, Option<Vec<u8>>, Vec<u8>),
    Timed(u64, Box<Request>),
    SetOptions(Vec<u8>, Vec<u8>, SetOptions),
    Expire(Vec<u8>, u64, ExpireCondition),
    DelMany(Vec<Vec<u8>>),
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
pub(super) enum ExpireCondition {
    Always,
    Nx,
    Xx,
    Gt,
    Lt,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize)]
pub(super) struct SetOptions {
    nx: bool,
    xx: bool,
    get: bool,
    keep_ttl: bool,
    deadline: Option<u64>,
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub(super) enum Response {
    Value(Option<Vec<u8>>),
    Ok,
    Integer(i64),
    InvalidInteger,
}

#[derive(Debug, Deserialize, Serialize)]
pub(super) struct ForwardCommand {
    pub(super) cmd: Vec<u8>,
    pub(super) args: Vec<Vec<u8>>,
    pub(super) namespace: Option<String>,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Voter {
    resp: String,
    rpc: String,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Shard {
    start: u16,
    end: u16,
    voters: BTreeMap<u64, Voter>,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Layout {
    cluster_id: String,
    shards: Vec<Shard>,
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

fn resp_endpoint(endpoint: &str) -> Option<(&str, u16)> {
    let (host, port) = endpoint.rsplit_once(':')?;
    let port = port.parse::<u16>().ok().filter(|port| *port != 0)?;
    if host.is_empty()
        || !host
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'.' | b'-'))
    {
        return None;
    }
    Some((host, port))
}

impl Layout {
    fn validate(&self, id: u64) -> io::Result<(usize, bool)> {
        if self.cluster_id.is_empty() || self.cluster_id.len() > 128 {
            return Err(invalid("Raft cluster_id must contain 1 to 128 bytes"));
        }
        let mut next = 0;
        let mut ids = HashSet::new();
        let mut resp_addrs = HashSet::new();
        let mut rpc_addrs = HashSet::new();
        let mut rpc_scheme = None;
        let mut local = None;
        for (index, shard) in self.shards.iter().enumerate() {
            if usize::from(shard.start) != next
                || shard.start > shard.end
                || usize::from(shard.end) >= CLUSTER_SLOTS
            {
                return Err(invalid(
                    "Raft slot ranges must be sorted, contiguous and non-overlapping",
                ));
            }
            next = usize::from(shard.end) + 1;
            if shard.voters.len() < 3 || shard.voters.len() % 2 == 0 {
                return Err(invalid(
                    "each Raft shard requires an odd number of voters, at least three",
                ));
            }
            for (&voter_id, voter) in &shard.voters {
                let rpc = reqwest::Url::parse(&voter.rpc).map_err(io::Error::other)?;
                if rpc_scheme.is_some_and(|scheme| scheme != rpc.scheme()) {
                    return Err(invalid(
                        "all Raft RPC endpoints must use the same HTTP or HTTPS scheme",
                    ));
                }
                rpc_scheme = Some(if rpc.scheme() == "https" {
                    "https"
                } else {
                    "http"
                });
                if voter_id == 0
                    || !ids.insert(voter_id)
                    || !resp_addrs.insert(voter.resp.as_str())
                    || !rpc_addrs.insert(rpc.clone())
                {
                    return Err(invalid(
                        "Raft voters require distinct nonzero IDs, RESP endpoints and RPC endpoints",
                    ));
                }
                if resp_endpoint(&voter.resp).is_none()
                    || !matches!(rpc.scheme(), "http" | "https")
                    || rpc.host_str().is_none()
                    || rpc.port_or_known_default().is_none()
                    || rpc.path() != "/"
                    || rpc.query().is_some()
                    || rpc.fragment().is_some()
                    || !rpc.username().is_empty()
                    || rpc.password().is_some()
                {
                    return Err(invalid(
                        "invalid Raft voter endpoint; expected RESP host:port and HTTP(S) RPC origin",
                    ));
                }
                if voter_id == id {
                    local = Some(index);
                }
            }
        }
        if next != CLUSTER_SLOTS {
            return Err(invalid("Raft shards must cover all 16384 slots"));
        }
        Ok((
            local.ok_or_else(|| invalid("KVNS_RAFT_NODE_ID is not a voter in the layout"))?,
            rpc_scheme == Some("https"),
        ))
    }
}

pub(super) struct LocalNode {
    id: u64,
    local: usize,
    layout: Layout,
    pub(super) raft: Raft,
    machine: storage::StateMachine,
    pending: Arc<Semaphore>,
}

enum LocalOutcome {
    Reply(Cow<'static, [u8]>),
    Redirect {
        shard: usize,
        slot: u16,
        leader: Option<u64>,
    },
}

pub struct Consensus {
    node: Arc<LocalNode>,
    network: network::Network,
    leader_status: network::LeaderStatus,
    rpc_task: JoinHandle<()>,
    forward: bool,
}

fn raft_forward_enabled() -> bool {
    std::env::var("KVNS_RAFT_FORWARD").ok().is_some_and(|raw| {
        matches!(
            raw.trim().to_ascii_lowercase().as_str(),
            "1" | "true" | "yes" | "on"
        )
    })
}

pub fn requested() -> bool {
    std::env::var_os("KVNS_RAFT_CONFIG").is_some()
}

fn required_env(key: &'static str) -> io::Result<String> {
    std::env::var(key)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, format!("{key}: {error}")))
}

impl Consensus {
    pub async fn from_env(data_dir: &Path) -> io::Result<Self> {
        let layout: Layout =
            serde_json::from_slice(&std::fs::read(required_env("KVNS_RAFT_CONFIG")?)?)?;
        let id = required_env("KVNS_RAFT_NODE_ID")?
            .parse()
            .map_err(io::Error::other)?;
        let listen = required_env("KVNS_RAFT_LISTEN")?;
        let token = required_env("KVNS_RAFT_TOKEN")?;
        let (local, https) = layout.validate(id)?;
        if token.len() < 32 || !token.bytes().all(|b| b.is_ascii_graphic()) {
            return Err(invalid(
                "KVNS_RAFT_TOKEN requires at least 32 printable, non-space ASCII characters",
            ));
        }
        let (ca, tls) = if https {
            let ca = std::fs::read(required_env("KVNS_RAFT_TLS_CA")?)?;
            let cert = required_env("KVNS_RAFT_TLS_CERT")?;
            let key = required_env("KVNS_RAFT_TLS_KEY")?;
            let tls = axum_server::tls_rustls::RustlsConfig::from_pem_file(cert, key)
                .await
                .map_err(io::Error::other)?;
            (Some(ca), Some(tls))
        } else {
            if [
                "KVNS_RAFT_TLS_CA",
                "KVNS_RAFT_TLS_CERT",
                "KVNS_RAFT_TLS_KEY",
            ]
            .iter()
            .any(|key| std::env::var_os(key).is_some())
            {
                return Err(invalid("Raft TLS settings require HTTPS RPC endpoints"));
            }
            (None, None)
        };
        let listener = TcpListener::bind(listen).await?;
        let data_dir = data_dir.to_path_buf();
        let mut digest = Sha256::new();
        digest.update(b"kvns-raft-v1\0");
        digest.update(serde_json::to_vec(&layout)?);
        let fingerprint = format!("{:x}", digest.finalize());
        let identity = format!("{fingerprint}:{id}");
        let network = network::Network::new(token, fingerprint, ca.as_deref())?;
        let (log, machine) = tokio::task::spawn_blocking(move || {
            storage::create_directory(&data_dir)?;
            for entry in std::fs::read_dir(&data_dir)? {
                if entry?.file_name() != "raft" {
                    return Err(invalid(
                        "Raft requires a dedicated data directory, without legacy kvns data",
                    ));
                }
            }
            storage::open(&data_dir.join("raft"), identity.as_bytes())
        })
        .await
        .map_err(io::Error::other)??;
        let config = raft_config().validate().map_err(io::Error::other)?;
        let raft = Raft::new(
            id,
            Arc::new(config),
            network.for_shard(local),
            log,
            machine.clone(),
        )
        .await
        .map_err(io::Error::other)?;
        let voters = &layout.shards[local].voters;
        if voters.first_key_value().map(|(&id, _)| id) == Some(id)
            && !raft.is_initialized().await.map_err(io::Error::other)?
        {
            raft.initialize(
                voters
                    .iter()
                    .map(|(&id, node)| (id, BasicNode::new(node.rpc.clone())))
                    .collect::<BTreeMap<_, _>>(),
            )
            .await
            .map_err(io::Error::other)?;
        }
        let node = Arc::new(LocalNode {
            id,
            local,
            layout,
            raft,
            machine,
            pending: Arc::new(Semaphore::new(64)),
        });
        let (rpc_task, leader_status) = network.for_shard(local).serve(
            listener,
            node.raft.clone(),
            Some(Arc::clone(&node)),
            tls,
        )?;
        Ok(Self {
            node,
            network,
            leader_status,
            rpc_task,
            forward: raft_forward_enabled(),
        })
    }

    pub async fn shutdown(&self) {
        if let Err(error) = self.node.raft.shutdown().await {
            tracing::warn!(%error, "Raft shutdown failed");
        }
        self.rpc_task.abort();
    }

    pub fn monitor_readiness(
        &self,
        ready: Arc<std::sync::atomic::AtomicBool>,
        mut shutdown: tokio::sync::watch::Receiver<bool>,
    ) {
        let metrics = self.node.raft.metrics();
        let leader_status = self.leader_status.clone();
        let network = self.network.for_shard(self.node.local);
        let id = self.node.id;
        let peers: BTreeMap<_, _> = self.node.layout.shards[self.node.local]
            .voters
            .iter()
            .map(|(&id, voter)| (id, voter.rpc.clone()))
            .collect();
        tokio::spawn(async move {
            let mut checks = tokio::time::interval(Duration::from_secs(1));
            checks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    _ = shutdown.changed() => break,
                    _ = checks.tick() => {}
                }
                let leader = metrics.borrow().current_leader;
                let healthy = match leader {
                    Some(leader) if leader == id => leader_status.confirmed_leader() == Some(id),
                    Some(leader) => match peers.get(&leader) {
                        Some(addr) => network.leader(addr, leader).await,
                        None => false,
                    },
                    None => false,
                };
                ready.store(healthy, std::sync::atomic::Ordering::Release);
            }
            ready.store(false, std::sync::atomic::Ordering::Release);
        });
    }

    fn local_leader(&self) -> Option<u64> {
        self.node.raft.metrics().borrow().current_leader
    }

    async fn leader(&self, index: usize) -> Option<u64> {
        if index == self.node.local {
            return self.local_leader();
        }
        let mut tasks = JoinSet::new();
        for (&id, voter) in &self.node.layout.shards[index].voters {
            let network = self.network.for_shard(index);
            let addr = voter.rpc.clone();
            tasks.spawn(async move { network.leader(&addr, id).await.then_some(id) });
        }
        while let Some(result) = tasks.join_next().await {
            if let Ok(Some(id)) = result {
                return Some(id);
            }
        }
        None
    }

    async fn leaders(&self) -> Vec<Option<u64>> {
        let mut leaders = vec![None; self.node.layout.shards.len()];
        leaders[self.node.local] = self.local_leader();
        let mut tasks = JoinSet::new();
        for (index, shard) in self
            .node
            .layout
            .shards
            .iter()
            .enumerate()
            .filter(|(index, _)| *index != self.node.local)
        {
            for (&id, voter) in &shard.voters {
                let network = self.network.for_shard(index);
                let addr = voter.rpc.clone();
                tasks.spawn(async move { (index, id, network.leader(&addr, id).await) });
            }
        }
        while let Some(result) = tasks.join_next().await {
            if let Ok((index, id, true)) = result {
                leaders[index] = Some(id);
            }
        }
        leaders
    }

    pub(crate) fn role_name(&self) -> &'static [u8] {
        if self.node.raft.metrics().borrow().state == ServerState::Leader {
            b"master"
        } else {
            b"slave"
        }
    }

    fn role(&self) -> Cow<'static, [u8]> {
        let metrics = self.node.raft.metrics();
        let metrics = metrics.borrow();
        let index = metrics
            .last_applied
            .map(|entry| entry.index as i64)
            .unwrap_or(0);
        let mut out = Vec::new();
        if metrics.state == ServerState::Leader {
            append_array_header(&mut out, 3);
            append_bulk(&mut out, b"master");
            append_int(&mut out, index);
            append_array_header(&mut out, 0);
        } else {
            let leader = metrics
                .current_leader
                .and_then(|id| self.node.layout.shards[self.node.local].voters.get(&id));
            let (host, port) = leader
                .and_then(|node| resp_endpoint(&node.resp))
                .unwrap_or(("", 0));
            append_array_header(&mut out, 5);
            append_bulk(&mut out, b"slave");
            append_bulk(&mut out, host.as_bytes());
            append_int(&mut out, i64::from(port));
            append_bulk(
                &mut out,
                if leader.is_some() {
                    b"connected"
                } else {
                    b"connect"
                },
            );
            append_int(&mut out, index);
        }
        Cow::Owned(out)
    }

    async fn cluster(&self, args: &[Vec<u8>], namespace: Option<&str>) -> Cow<'static, [u8]> {
        match args {
            [_, sub, key] if sub.eq_ignore_ascii_case(b"KEYSLOT") => {
                resp_int(i64::from(key_slot(&scoped_key(key, namespace))))
            }
            [_, sub] if sub.eq_ignore_ascii_case(b"SLOTS") => {
                let leaders = self.leaders().await;
                let mut out = Vec::new();
                append_array_header(&mut out, self.node.layout.shards.len());
                for (shard, leader) in self.node.layout.shards.iter().zip(leaders) {
                    append_array_header(&mut out, 2 + shard.voters.len());
                    append_int(&mut out, i64::from(shard.start));
                    append_int(&mut out, i64::from(shard.end));
                    let leader = leader.unwrap_or_else(|| {
                        *shard.voters.first_key_value().expect("validated voters").0
                    });
                    for id in std::iter::once(leader)
                        .chain(shard.voters.keys().copied().filter(|id| *id != leader))
                    {
                        let (host, port) = resp_endpoint(&shard.voters[&id].resp)
                            .expect("validated RESP endpoint");
                        append_array_header(&mut out, 3);
                        append_bulk(&mut out, host.as_bytes());
                        append_int(&mut out, i64::from(port));
                        append_bulk(&mut out, id.to_string().as_bytes());
                    }
                }
                Cow::Owned(out)
            }
            [_, sub] if sub.eq_ignore_ascii_case(b"NODES") => {
                let leaders = self.leaders().await;
                let mut out = String::new();
                use std::fmt::Write;
                for (shard, leader) in self.node.layout.shards.iter().zip(leaders) {
                    for (&id, voter) in &shard.voters {
                        let local = if id == self.node.id { "myself," } else { "" };
                        let leader_id = leader
                            .map(|id| id.to_string())
                            .unwrap_or_else(|| "-".to_owned());
                        if leader == Some(id) {
                            let _ = writeln!(
                                out,
                                "{id} {}@0 {local}master - 0 0 0 connected {}-{}",
                                voter.resp, shard.start, shard.end
                            );
                        } else {
                            let _ = writeln!(
                                out,
                                "{id} {}@0 {local}slave {leader_id} 0 0 0 connected",
                                voter.resp
                            );
                        }
                    }
                }
                resp_bulk(out.as_bytes())
            }
            _ => resp_err("unsupported CLUSTER subcommand in Raft mode"),
        }
    }

    pub(crate) async fn dispatch(
        &self,
        cmd: &[u8],
        args: &[Vec<u8>],
        namespace: Option<&str>,
    ) -> Cow<'static, [u8]> {
        match cmd {
            b"CLUSTER" => return self.cluster(args, namespace).await,
            b"ROLE" if args.len() == 1 => return self.role(),
            _ => {}
        }
        match self.node.dispatch_local(cmd, args, namespace).await {
            LocalOutcome::Reply(reply) => reply,
            LocalOutcome::Redirect {
                shard,
                slot,
                leader,
            } => {
                let leader = match leader {
                    Some(id) => Some(id),
                    None => self.leader(shard).await,
                };
                if self.forward
                    && let Some(leader_id) = leader.filter(|id| *id != self.node.id)
                    && let Some(voter) = self.node.layout.shards[shard].voters.get(&leader_id)
                {
                    let command = ForwardCommand {
                        cmd: cmd.to_vec(),
                        args: args.to_vec(),
                        namespace: namespace.map(str::to_owned),
                    };
                    if let Some(reply) = self
                        .network
                        .for_shard(shard)
                        .forward(&voter.rpc, leader_id, &command)
                        .await
                    {
                        return Cow::Owned(reply);
                    }
                    return Cow::Borrowed(b"-TRYAGAIN Raft leader unavailable\r\n");
                }
                self.node.redirect(shard, slot, leader)
            }
        }
    }
}

impl LocalNode {
    fn shard_for_slot(&self, slot: u16) -> usize {
        self.layout.shards.partition_point(|shard| shard.end < slot)
    }

    fn redirect(&self, index: usize, slot: u16, leader: Option<u64>) -> Cow<'static, [u8]> {
        if let Some(leader) = leader.filter(|id| *id != self.id)
            && let Some(voter) = self.layout.shards[index].voters.get(&leader)
        {
            return Cow::Owned(format!("-MOVED {slot} {}\r\n", voter.resp).into_bytes());
        }
        Cow::Borrowed(b"-CLUSTERDOWN Raft leader unavailable\r\n")
    }

    pub(super) async fn execute_forwarded(
        &self,
        cmd: &[u8],
        args: &[Vec<u8>],
        namespace: Option<&str>,
    ) -> Cow<'static, [u8]> {
        match self.dispatch_local(cmd, args, namespace).await {
            LocalOutcome::Reply(reply) => reply,
            LocalOutcome::Redirect { .. } => {
                Cow::Borrowed(b"-TRYAGAIN Raft leader unavailable\r\n")
            }
        }
    }

    async fn execute(&self, slot: u16, request: Request) -> LocalOutcome {
        let index = self.shard_for_slot(slot);
        if index != self.local {
            return LocalOutcome::Redirect {
                shard: index,
                slot,
                leader: None,
            };
        }
        let Ok(permit) = Arc::clone(&self.pending).try_acquire_owned() else {
            return LocalOutcome::Reply(Cow::Borrowed(
                b"-CLUSTERDOWN too many pending Raft commands\r\n",
            ));
        };
        if let Request::Get(key) = request {
            return self.read(slot, key, permit).await;
        }
        let raft = self.raft.clone();
        let task = tokio::spawn(async move {
            let _permit = permit;
            raft.client_write(request).await
        });
        match tokio::time::timeout(Duration::from_secs(2), task).await {
            Ok(Ok(Ok(response))) => LocalOutcome::Reply(match response.data {
                Response::Value(Some(value)) => resp_bulk(&value),
                Response::Value(None) => resp_null(),
                Response::Ok => resp_ok(),
                Response::Integer(value) => resp_int(value),
                Response::InvalidInteger => resp_err_not_integer(),
            }),
            Ok(Ok(Err(openraft::error::RaftError::APIError(
                ClientWriteError::ForwardToLeader(forward),
            )))) => LocalOutcome::Redirect {
                shard: index,
                slot,
                leader: forward.leader_id,
            },
            _ => LocalOutcome::Reply(Cow::Borrowed(b"-TRYAGAIN Raft command outcome unknown\r\n")),
        }
    }

    async fn read(
        &self,
        slot: u16,
        key: Vec<u8>,
        permit: tokio::sync::OwnedSemaphorePermit,
    ) -> LocalOutcome {
        enum ReadError {
            Forward(Option<u64>),
            Unavailable,
        }

        let raft = self.raft.clone();
        let machine = self.machine.clone();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        let task = tokio::spawn(async move {
            let _permit = permit;
            tokio::time::timeout_at(deadline, raft.ensure_linearizable())
                .await
                .map_err(|_| ReadError::Unavailable)?
                .map_err(|error| match error.forward_to_leader() {
                    Some(forward) => ReadError::Forward(forward.leader_id),
                    None => ReadError::Unavailable,
                })?;
            machine.get(key).await.map_err(|_| ReadError::Unavailable)
        });
        match tokio::time::timeout_at(deadline, task).await {
            Ok(Ok(Ok(Some(value)))) => LocalOutcome::Reply(resp_bulk(&value)),
            Ok(Ok(Ok(None))) => LocalOutcome::Reply(resp_null()),
            Ok(Ok(Err(ReadError::Forward(leader)))) => LocalOutcome::Redirect {
                shard: self.local,
                slot,
                leader,
            },
            _ => LocalOutcome::Reply(Cow::Borrowed(b"-TRYAGAIN Raft read unavailable\r\n")),
        }
    }

    async fn dispatch_local(
        &self,
        cmd: &[u8],
        args: &[Vec<u8>],
        namespace: Option<&str>,
    ) -> LocalOutcome {
        match cmd {
            b"SCAN" => return self.scan(args, namespace).await,
            b"GET" | b"SET" | b"DEL" | b"EXPIRE" | b"INCR" | b"INCRBY" | b"CAS" => {}
            _ => return LocalOutcome::Reply(resp_err("command not supported in Raft mode")),
        }
        if args
            .iter()
            .skip(1)
            .fold(0usize, |size, arg| size.saturating_add(arg.len()))
            > 1024 * 1024
        {
            return LocalOutcome::Reply(resp_err("Raft command arguments exceed 1 MiB"));
        }
        let Some(key) = args.get(1).map(|key| scoped_key(key, namespace)) else {
            return LocalOutcome::Reply(wrong_args(cmd));
        };
        if key.len() > 32768 {
            return LocalOutcome::Reply(resp_err("Raft key exceeds 32 KiB"));
        }
        let slot = key_slot(&key);
        let shard = self.shard_for_slot(slot);
        let now = now_ms();
        let request = match (cmd, args) {
            (b"GET", [_, _]) => return self.execute(slot, Request::Get(key)).await,
            (b"SET", [_, _, value]) => Request::Set(key, value.clone()),
            (b"SET", [_, _, value, options @ ..]) => match parse_set_options(options, now) {
                Ok(options) => Request::SetOptions(key, value.clone(), options),
                Err(error) => return LocalOutcome::Reply(error),
            },
            (b"EXPIRE", [_, _, seconds, options @ ..]) if options.len() <= 1 => {
                let Some(seconds) = parse_integer::<i64>(seconds) else {
                    return LocalOutcome::Reply(resp_err_not_integer());
                };
                let Some(deadline) = (seconds.max(0) as u64)
                    .checked_mul(1000)
                    .and_then(|ms| now.checked_add(ms))
                else {
                    return LocalOutcome::Reply(resp_err(
                        "invalid expire time in 'expire' command",
                    ));
                };
                let condition = match options
                    .first()
                    .map(|option| option.to_ascii_uppercase())
                    .as_deref()
                {
                    None => ExpireCondition::Always,
                    Some(b"NX") => ExpireCondition::Nx,
                    Some(b"XX") => ExpireCondition::Xx,
                    Some(b"GT") => ExpireCondition::Gt,
                    Some(b"LT") => ExpireCondition::Lt,
                    _ => return LocalOutcome::Reply(crate::resp::resp_err_syntax()),
                };
                Request::Expire(key, deadline, condition)
            }
            (b"DEL", [_, _]) => Request::Del(key),
            (b"DEL", [_, _, rest @ ..]) => {
                let mut keys = vec![key];
                for raw in rest {
                    let key = scoped_key(raw, namespace);
                    if key.len() > 32768 {
                        return LocalOutcome::Reply(resp_err("Raft key exceeds 32 KiB"));
                    }
                    if self.shard_for_slot(key_slot(&key)) != shard {
                        return LocalOutcome::Reply(Cow::Borrowed(
                            b"-CROSSSLOT Keys in request don't hash to the same slot\r\n",
                        ));
                    }
                    keys.push(key);
                }
                Request::DelMany(keys)
            }
            (b"INCR", [_, _]) => Request::IncrBy(key, 1),
            (b"INCRBY", [_, _, delta]) => {
                let Some(delta) = std::str::from_utf8(delta).ok().and_then(|s| s.parse().ok())
                else {
                    return LocalOutcome::Reply(resp_err_not_integer());
                };
                Request::IncrBy(key, delta)
            }
            (b"CAS", [_, _, value]) => Request::Cas(key, None, value.clone()),
            (b"CAS", [_, _, expected, value]) => {
                Request::Cas(key, Some(expected.clone()), value.clone())
            }
            _ => return LocalOutcome::Reply(wrong_args(cmd)),
        };
        self.execute(slot, Request::Timed(now, Box::new(request)))
            .await
    }

    async fn scan(&self, args: &[Vec<u8>], namespace: Option<&str>) -> LocalOutcome {
        if args.len() < 2 {
            return LocalOutcome::Reply(wrong_args(b"SCAN"));
        }
        let Some(cursor) = parse_integer::<usize>(&args[1]) else {
            return LocalOutcome::Reply(resp_err("invalid cursor"));
        };
        let mut count = 10usize;
        let mut pattern = None;
        let mut strings = true;
        let mut i = 2;
        while i < args.len() {
            if i + 1 >= args.len() {
                return LocalOutcome::Reply(crate::resp::resp_err_syntax());
            }
            if args[i].eq_ignore_ascii_case(b"MATCH") {
                pattern = Some(args[i + 1].clone());
            } else if args[i].eq_ignore_ascii_case(b"COUNT") {
                let Some(value) = parse_integer::<usize>(&args[i + 1]).filter(|value| *value > 0)
                else {
                    return LocalOutcome::Reply(crate::resp::resp_err_syntax());
                };
                count = value.min(10000);
            } else if args[i].eq_ignore_ascii_case(b"TYPE") {
                strings = args[i + 1].eq_ignore_ascii_case(b"string");
            } else {
                return LocalOutcome::Reply(crate::resp::resp_err_syntax());
            }
            i += 2;
        }
        let Ok(_permit) = Arc::clone(&self.pending).try_acquire_owned() else {
            return LocalOutcome::Reply(Cow::Borrowed(
                b"-CLUSTERDOWN too many pending Raft commands\r\n",
            ));
        };
        match tokio::time::timeout(Duration::from_secs(2), self.raft.ensure_linearizable()).await {
            Ok(Ok(_)) => {}
            Ok(Err(error)) if error.forward_to_leader().is_some() => {
                return LocalOutcome::Redirect {
                    shard: self.local,
                    slot: self.layout.shards[self.local].start,
                    leader: error
                        .forward_to_leader()
                        .and_then(|forward| forward.leader_id),
                };
            }
            _ => return LocalOutcome::Reply(Cow::Borrowed(b"-TRYAGAIN Raft read unavailable\r\n")),
        }
        let prefix = namespace
            .map(|ns| [ns.as_bytes(), b"/"].concat())
            .unwrap_or_default();
        match tokio::time::timeout(
            Duration::from_secs(2),
            self.machine.scan(prefix, cursor, count, pattern, strings),
        )
        .await
        {
            Ok(Ok((next, keys))) => {
                let mut out = Vec::new();
                append_array_header(&mut out, 2);
                append_bulk(&mut out, next.to_string().as_bytes());
                append_array_header(&mut out, keys.len());
                for key in keys {
                    append_bulk(&mut out, &key);
                }
                LocalOutcome::Reply(Cow::Owned(out))
            }
            _ => LocalOutcome::Reply(Cow::Borrowed(b"-TRYAGAIN Raft read unavailable\r\n")),
        }
    }
}

fn parse_integer<T: std::str::FromStr>(raw: &[u8]) -> Option<T> {
    std::str::from_utf8(raw).ok()?.parse().ok()
}

fn parse_set_options(args: &[Vec<u8>], now: u64) -> Result<SetOptions, Cow<'static, [u8]>> {
    let mut options = SetOptions::default();
    let mut i = 0;
    while i < args.len() {
        let arg = &args[i];
        if arg.eq_ignore_ascii_case(b"NX") && !options.nx && !options.xx {
            options.nx = true;
        } else if arg.eq_ignore_ascii_case(b"XX") && !options.nx && !options.xx {
            options.xx = true;
        } else if arg.eq_ignore_ascii_case(b"GET") {
            options.get = true;
        } else if arg.eq_ignore_ascii_case(b"KEEPTTL")
            && !options.keep_ttl
            && options.deadline.is_none()
        {
            options.keep_ttl = true;
        } else if [b"EX".as_slice(), b"PX", b"EXAT", b"PXAT"]
            .iter()
            .any(|opt| arg.eq_ignore_ascii_case(opt))
            && !options.keep_ttl
            && options.deadline.is_none()
            && i + 1 < args.len()
        {
            i += 1;
            let amount = parse_integer::<u64>(&args[i])
                .filter(|amount| *amount > 0)
                .ok_or_else(crate::resp::resp_err_invalid_expire_time)?;
            let millis = if arg.eq_ignore_ascii_case(b"EX") || arg.eq_ignore_ascii_case(b"EXAT") {
                amount.checked_mul(1000)
            } else {
                Some(amount)
            };
            options.deadline = Some(
                millis
                    .and_then(|ms| {
                        if arg.eq_ignore_ascii_case(b"EX") || arg.eq_ignore_ascii_case(b"PX") {
                            now.checked_add(ms)
                        } else {
                            Some(ms)
                        }
                    })
                    .ok_or_else(crate::resp::resp_err_invalid_expire_time)?,
            );
        } else {
            return Err(crate::resp::resp_err_syntax());
        }
        i += 1;
    }
    Ok(options)
}

fn scoped_key(key: &[u8], namespace: Option<&str>) -> Vec<u8> {
    if let Some(namespace) = namespace {
        [namespace.as_bytes(), b"/", key].concat()
    } else {
        key.to_vec()
    }
}
