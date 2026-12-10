use std::{error::Error, future::Future, io, sync::Arc, time::Duration};

use axum::{
    Router,
    body::to_bytes,
    extract::{Request, State},
    http::{HeaderMap, HeaderName, HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use bincode::Options;
use openraft::{
    BasicNode, RaftMetrics, RaftNetwork, RaftNetworkFactory, ServerState,
    error::{
        InstallSnapshotError, NetworkError, PayloadTooLarge, RPCError, RaftError, RemoteError,
        Unreachable,
    },
    network::RPCOption,
    raft::{
        AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest,
        InstallSnapshotResponse, VoteRequest, VoteResponse,
    },
};
use reqwest::{Client, Url};
use serde::{Serialize, de::DeserializeOwned};
use subtle::ConstantTimeEq;
use tokio::{
    net::TcpListener,
    sync::{Semaphore, watch},
    task::JoinHandle,
    time::{Instant, MissedTickBehavior, interval, timeout, timeout_at},
};

use super::{ForwardCommand, LocalNode, Raft, TypeConfig};

const VOTE: &str = "/_kvns/raft/v1/vote";
const APPEND: &str = "/_kvns/raft/v1/append";
const SNAPSHOT: &str = "/_kvns/raft/v1/snapshot";
const LEADER: &str = "/_kvns/raft/v1/leader";
const FORWARD: &str = "/_kvns/raft/v1/forward";
const GROUP: HeaderName = HeaderName::from_static("x-kvns-raft-group");
const SHARD: HeaderName = HeaderName::from_static("x-kvns-raft-shard");
const TARGET: HeaderName = HeaderName::from_static("x-kvns-raft-target");
const BINARY: HeaderValue = HeaderValue::from_static("application/octet-stream");
const JSON: HeaderValue = HeaderValue::from_static("application/json");
const BEARER_PREFIX: &str = "Bearer ";
const MAX_AUTH_BYTES: usize = 512;
const MAX_GROUP_BYTES: usize = 256;
const MAX_VOTE_BYTES: usize = 1024;
const MAX_APPEND_BYTES: usize = 32 * 1024 * 1024;
const MAX_SNAPSHOT_RPC_BYTES: usize = 8 * 1024 * 1024;
const MAX_FORWARD_BYTES: usize = 2 * 1024 * 1024;
const MAX_RESPONSE_BYTES: usize = 64 * 1024;
const MAX_FORWARD_RESPONSE_BYTES: usize = 4 * 1024 * 1024;
const MAX_IN_FLIGHT: usize = 16;
const MAX_IN_FLIGHT_BYTES: usize = 64 * 1024 * 1024;
const MAX_RPC_TIME: Duration = Duration::from_secs(5);
const SNAPSHOT_RPC_TIME: Duration = Duration::from_millis(super::SNAPSHOT_RPC_TIMEOUT_MS);
const CONNECT_TIME: Duration = Duration::from_secs(1);

type PeerResult<T, E = openraft::error::Infallible> =
    Result<T, RPCError<u64, BasicNode, RaftError<u64, E>>>;

#[derive(Clone)]
struct Identity {
    authorization: HeaderValue,
    auth_bytes: [u8; MAX_AUTH_BYTES],
    group: HeaderValue,
}

impl Identity {
    fn authenticate(&self, headers: &HeaderMap) -> Result<(), StatusCode> {
        let supplied = single_header(headers, &header::AUTHORIZATION)
            .and_then(|value| padded_auth(value.as_bytes()));
        if !supplied.is_some_and(|bytes| bool::from(self.auth_bytes.ct_eq(&bytes))) {
            return Err(StatusCode::UNAUTHORIZED);
        }
        if single_header(headers, &GROUP) != Some(&self.group) {
            return Err(StatusCode::CONFLICT);
        }
        Ok(())
    }
}

#[derive(Clone)]
pub(super) struct Network {
    client: Client,
    identity: Arc<Identity>,
    shard: HeaderValue,
}

impl Network {
    pub(super) fn new(token: String, group: String, ca: Option<&[u8]>) -> io::Result<Self> {
        if token.is_empty()
            || token.len() > MAX_AUTH_BYTES - BEARER_PREFIX.len()
            || !token.bytes().all(|b| b.is_ascii_graphic())
        {
            return Err(invalid_input("invalid Raft bearer token"));
        }
        let mut authorization = HeaderValue::from_str(&format!("{BEARER_PREFIX}{token}"))
            .map_err(|_| invalid_input("invalid Raft bearer token"))?;
        let auth_bytes = padded_auth(authorization.as_bytes())
            .ok_or_else(|| invalid_input("Raft bearer token is too long"))?;
        authorization.set_sensitive(true);

        if group.is_empty()
            || group.len() > MAX_GROUP_BYTES
            || !group.bytes().all(|b| b.is_ascii_graphic())
        {
            return Err(invalid_input("invalid Raft group identity"));
        }
        let group = HeaderValue::from_str(&group)
            .map_err(|_| invalid_input("invalid Raft group identity"))?;
        let mut client = Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .no_proxy()
            .connect_timeout(CONNECT_TIME)
            .timeout(MAX_RPC_TIME)
            .pool_max_idle_per_host(2);
        if let Some(ca) = ca {
            let certificates =
                reqwest::Certificate::from_pem_bundle(ca).map_err(io::Error::other)?;
            if certificates.is_empty() {
                return Err(invalid_input("empty Raft CA certificate bundle"));
            }
            client = client.https_only(true).tls_built_in_root_certs(false);
            for certificate in certificates {
                client = client.add_root_certificate(certificate);
            }
        }
        let client = client.build().map_err(io::Error::other)?;
        Ok(Self {
            client,
            identity: Arc::new(Identity {
                authorization,
                auth_bytes,
                group,
            }),
            shard: HeaderValue::from(0_u64),
        })
    }

    pub(super) fn for_shard(&self, shard: usize) -> Self {
        let mut network = self.clone();
        network.shard = HeaderValue::from(shard);
        network
    }

    pub(super) async fn leader(&self, addr: &str, id: u64) -> bool {
        self.discover(addr, id).await == Some(id)
    }

    async fn discover(&self, addr: &str, id: u64) -> Option<u64> {
        let mut url = peer_url(addr)?;
        url.set_path(LEADER);
        let target = HeaderValue::from(id);
        let response = self
            .client
            .get(url)
            .header(header::AUTHORIZATION, self.identity.authorization.clone())
            .header(GROUP, self.identity.group.clone())
            .header(SHARD, self.shard.clone())
            .header(TARGET, target.clone())
            .timeout(CONNECT_TIME)
            .send()
            .await
            .ok()?;
        if response.status() != StatusCode::OK
            || single_header(response.headers(), &GROUP) != Some(&self.identity.group)
            || single_header(response.headers(), &SHARD) != Some(&self.shard)
            || single_header(response.headers(), &TARGET) != Some(&target)
        {
            return None;
        }
        let body = response_bytes(response).await.ok()?;
        serde_json::from_slice::<Option<u64>>(&body).ok().flatten()
    }

    pub(super) async fn forward(
        &self,
        addr: &str,
        id: u64,
        command: &ForwardCommand,
    ) -> Option<Vec<u8>> {
        let mut url = peer_url(addr)?;
        url.set_path(FORWARD);
        let body = codec(MAX_FORWARD_BYTES).serialize(command).ok()?;
        let target = HeaderValue::from(id);
        let response = self
            .client
            .post(url)
            .header(header::AUTHORIZATION, self.identity.authorization.clone())
            .header(header::CONTENT_TYPE, BINARY)
            .header(GROUP, self.identity.group.clone())
            .header(SHARD, self.shard.clone())
            .header(TARGET, target.clone())
            .timeout(MAX_RPC_TIME)
            .body(body)
            .send()
            .await
            .ok()?;
        if response.status() != StatusCode::OK
            || single_header(response.headers(), &GROUP) != Some(&self.identity.group)
            || single_header(response.headers(), &SHARD) != Some(&self.shard)
            || single_header(response.headers(), &TARGET) != Some(&target)
        {
            return None;
        }
        binary_response_bytes(response, MAX_FORWARD_RESPONSE_BYTES)
            .await
            .ok()
    }

    pub(super) fn serve(
        self,
        listener: TcpListener,
        raft: Raft,
        node: Option<Arc<LocalNode>>,
        tls: Option<axum_server::tls_rustls::RustlsConfig>,
    ) -> io::Result<(JoinHandle<()>, LeaderStatus)> {
        let metrics = raft.metrics();
        let target = HeaderValue::from(metrics.borrow().id);
        let (quorum_tx, quorum) = watch::channel(None);
        let leader_status = LeaderStatus { metrics, quorum };
        let refresh = refresh_quorum(raft.clone(), quorum_tx);
        let server = Arc::new(Server {
            identity: self.identity,
            shard: self.shard,
            target,
            raft,
            node,
            leader_status: leader_status.clone(),
            in_flight: Semaphore::new(MAX_IN_FLIGHT),
            in_flight_bytes: Semaphore::new(MAX_IN_FLIGHT_BYTES),
        });
        let router = Router::new()
            .route(VOTE, post(vote))
            .route(APPEND, post(append))
            .route(SNAPSHOT, post(snapshot))
            .route(LEADER, get(leader))
            .route(FORWARD, post(forward))
            .with_state(server);
        let listener = listener.into_std()?;
        let handle = axum_server::Handle::new();
        let shutdown_handle = handle.clone();
        let server = async move {
            match tls {
                Some(tls) => {
                    axum_server::from_tcp_rustls(listener, tls)?
                        .handle(handle)
                        .serve(router.into_make_service())
                        .await
                }
                None => {
                    axum_server::from_tcp(listener)?
                        .handle(handle)
                        .serve(router.into_make_service())
                        .await
                }
            }
        };
        let task = tokio::spawn(async move {
            tokio::pin!(server);
            let result = tokio::select! {
                result = &mut server => result,
                _ = refresh => {
                    shutdown_handle.graceful_shutdown(Some(MAX_RPC_TIME));
                    server.await
                }
            };
            if let Err(error) = result {
                tracing::error!(%error, "Raft RPC listener stopped");
            }
        });
        Ok((task, leader_status))
    }
}

#[derive(Clone, Copy)]
struct QuorumStatus {
    term: u64,
    expires_at: Instant,
}

#[derive(Clone)]
pub(super) struct LeaderStatus {
    metrics: watch::Receiver<RaftMetrics<u64, BasicNode>>,
    quorum: watch::Receiver<Option<QuorumStatus>>,
}

impl LeaderStatus {
    pub(super) fn confirmed_leader(&self) -> Option<u64> {
        let quorum = (*self.quorum.borrow())?;
        let metrics = self.metrics.borrow();
        (local_leadership_term(&metrics) == Some(quorum.term) && Instant::now() < quorum.expires_at)
            .then_some(metrics.id)
    }
}

fn local_leadership_term(metrics: &RaftMetrics<u64, BasicNode>) -> Option<u64> {
    (metrics.running_state.is_ok()
        && metrics.state == ServerState::Leader
        && metrics.current_leader == Some(metrics.id))
    .then_some(metrics.current_term)
}

async fn refresh_quorum(raft: Raft, quorum: watch::Sender<Option<QuorumStatus>>) {
    let mut metrics = raft.metrics();
    let mut checks = interval(Duration::from_millis(raft.config().heartbeat_interval) * 2);
    checks.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let validity = Duration::from_millis(raft.config().election_timeout_min);
    loop {
        tokio::select! {
            result = metrics.changed() => {
                if result.is_err() {
                    return;
                }
            }
            _ = checks.tick() => {
                let term = local_leadership_term(&metrics.borrow());
                let Some(term) = term else {
                    quorum.send_replace(None);
                    continue;
                };
                let expires_at = Instant::now() + validity;
                let confirmed = timeout_at(expires_at, raft.ensure_linearizable())
                    .await
                    .is_ok_and(|result| result.is_ok());
                quorum.send_replace(confirmed.then_some(QuorumStatus { term, expires_at }));
            }
        }
    }
}

fn invalid_input(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

fn padded_auth(value: &[u8]) -> Option<[u8; MAX_AUTH_BYTES]> {
    let mut bytes = [0; MAX_AUTH_BYTES];
    bytes.get_mut(..value.len())?.copy_from_slice(value);
    Some(bytes)
}

fn single_header<'a>(headers: &'a HeaderMap, name: &HeaderName) -> Option<&'a HeaderValue> {
    let mut values = headers.get_all(name).into_iter();
    let value = values.next()?;
    values.next().is_none().then_some(value)
}

fn peer_url(addr: &str) -> Option<Url> {
    let url = Url::parse(addr).ok()?;
    (matches!(url.scheme(), "http" | "https")
        && url.host().is_some()
        && url.username().is_empty()
        && url.password().is_none()
        && url.path() == "/"
        && url.query().is_none()
        && url.fragment().is_none())
    .then_some(url)
}

fn codec(limit: usize) -> impl Options {
    bincode::DefaultOptions::new()
        .with_limit(limit as u64)
        .reject_trailing_bytes()
}

fn decode<T: DeserializeOwned>(bytes: &[u8], limit: usize) -> bincode::Result<T> {
    if bytes.len() > limit {
        return Err(Box::new(bincode::ErrorKind::SizeLimit));
    }
    codec(limit).deserialize(bytes)
}

struct Server {
    identity: Arc<Identity>,
    shard: HeaderValue,
    target: HeaderValue,
    raft: Raft,
    node: Option<Arc<LocalNode>>,
    leader_status: LeaderStatus,
    in_flight: Semaphore,
    in_flight_bytes: Semaphore,
}

impl Server {
    fn authenticate(&self, headers: &HeaderMap) -> Result<(), StatusCode> {
        self.identity.authenticate(headers)?;
        if single_header(headers, &SHARD) != Some(&self.shard)
            || single_header(headers, &TARGET) != Some(&self.target)
        {
            return Err(StatusCode::CONFLICT);
        }
        Ok(())
    }

    fn reply(&self, value: &impl Serialize) -> Result<Response, StatusCode> {
        let body = serde_json::to_vec(value).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        if body.len() > MAX_RESPONSE_BYTES {
            return Err(StatusCode::INTERNAL_SERVER_ERROR);
        }
        let mut response = body.into_response();
        let headers = response.headers_mut();
        headers.insert(header::CONTENT_TYPE, JSON);
        headers.insert(GROUP, self.identity.group.clone());
        headers.insert(SHARD, self.shard.clone());
        headers.insert(TARGET, self.target.clone());
        Ok(response)
    }

    fn reply_binary(&self, body: Vec<u8>) -> Result<Response, StatusCode> {
        if body.len() > MAX_FORWARD_RESPONSE_BYTES {
            return Err(StatusCode::INTERNAL_SERVER_ERROR);
        }
        let mut response = body.into_response();
        let headers = response.headers_mut();
        headers.insert(header::CONTENT_TYPE, BINARY);
        headers.insert(GROUP, self.identity.group.clone());
        headers.insert(SHARD, self.shard.clone());
        headers.insert(TARGET, self.target.clone());
        Ok(response)
    }

    async fn dispatch<Req, Resp, Fut>(
        &self,
        request: Request,
        limit: usize,
        rpc_time: Duration,
        rpc: impl FnOnce(Req) -> Fut,
    ) -> Result<Response, StatusCode>
    where
        Req: DeserializeOwned,
        Resp: Serialize,
        Fut: Future<Output = Resp>,
    {
        let headers = request.headers();
        self.authenticate(headers)?;
        if single_header(headers, &header::CONTENT_TYPE) != Some(&BINARY) {
            return Err(StatusCode::UNSUPPORTED_MEDIA_TYPE);
        }
        let size = single_header(headers, &header::CONTENT_LENGTH)
            .and_then(|value| value.to_str().ok()?.parse::<usize>().ok())
            .ok_or(StatusCode::LENGTH_REQUIRED)?;
        if size > limit {
            return Err(StatusCode::PAYLOAD_TOO_LARGE);
        }
        let _permit = self
            .in_flight
            .try_acquire()
            .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
        let _byte_permit = self
            .in_flight_bytes
            .try_acquire_many(size as u32)
            .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
        timeout(rpc_time, async {
            let body = to_bytes(request.into_body(), size)
                .await
                .map_err(|_| StatusCode::BAD_REQUEST)?;
            if body.len() != size {
                return Err(StatusCode::BAD_REQUEST);
            }
            let value = decode(&body, limit).map_err(|_| StatusCode::BAD_REQUEST)?;
            drop(body);
            self.reply(&rpc(value).await)
        })
        .await
        .map_err(|_| StatusCode::REQUEST_TIMEOUT)?
    }
}

async fn vote(State(server): State<Arc<Server>>, request: Request) -> Result<Response, StatusCode> {
    server
        .dispatch(request, MAX_VOTE_BYTES, MAX_RPC_TIME, |rpc| {
            server.raft.vote(rpc)
        })
        .await
}

async fn append(
    State(server): State<Arc<Server>>,
    request: Request,
) -> Result<Response, StatusCode> {
    server
        .dispatch(request, MAX_APPEND_BYTES, MAX_RPC_TIME, |rpc| {
            server.raft.append_entries(rpc)
        })
        .await
}

async fn snapshot(
    State(server): State<Arc<Server>>,
    request: Request,
) -> Result<Response, StatusCode> {
    server
        .dispatch(request, MAX_SNAPSHOT_RPC_BYTES, SNAPSHOT_RPC_TIME, |rpc| {
            server.raft.install_snapshot(rpc)
        })
        .await
}

async fn leader(
    State(server): State<Arc<Server>>,
    request: Request,
) -> Result<Response, StatusCode> {
    server.authenticate(request.headers())?;
    server.reply(&server.leader_status.confirmed_leader())
}

async fn forward(
    State(server): State<Arc<Server>>,
    request: Request,
) -> Result<Response, StatusCode> {
    let headers = request.headers();
    server.authenticate(headers)?;
    if single_header(headers, &header::CONTENT_TYPE) != Some(&BINARY) {
        return Err(StatusCode::UNSUPPORTED_MEDIA_TYPE);
    }
    let size = single_header(headers, &header::CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok()?.parse::<usize>().ok())
        .ok_or(StatusCode::LENGTH_REQUIRED)?;
    if size > MAX_FORWARD_BYTES {
        return Err(StatusCode::PAYLOAD_TOO_LARGE);
    }
    let _permit = server
        .in_flight
        .try_acquire()
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    let _byte_permit = server
        .in_flight_bytes
        .try_acquire_many(size as u32)
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    timeout(MAX_RPC_TIME, async {
        let body = to_bytes(request.into_body(), size)
            .await
            .map_err(|_| StatusCode::BAD_REQUEST)?;
        if body.len() != size {
            return Err(StatusCode::BAD_REQUEST);
        }
        let command: ForwardCommand =
            decode(&body, MAX_FORWARD_BYTES).map_err(|_| StatusCode::BAD_REQUEST)?;
        drop(body);
        let Some(node) = server.node.as_deref() else {
            return Err(StatusCode::NOT_FOUND);
        };
        let reply = node
            .execute_forwarded(&command.cmd, &command.args, command.namespace.as_deref())
            .await;
        server.reply_binary(reply.into_owned())
    })
    .await
    .map_err(|_| StatusCode::REQUEST_TIMEOUT)?
}

pub(super) struct Peer {
    network: Network,
    target: u64,
    node: BasicNode,
    url: Option<Url>,
}

impl RaftNetworkFactory<TypeConfig> for Network {
    type Network = Peer;

    async fn new_client(&mut self, target: u64, node: &BasicNode) -> Self::Network {
        Peer {
            network: self.clone(),
            target,
            node: node.clone(),
            url: peer_url(&node.addr),
        }
    }
}

impl Peer {
    #[allow(clippy::result_large_err)]
    async fn call<Req, Resp, E>(
        &self,
        path: &str,
        rpc: Req,
        option: RPCOption,
        rpc_time: Duration,
        limit: usize,
        entries_hint: Option<u64>,
    ) -> PeerResult<Resp, E>
    where
        Req: Serialize,
        Resp: DeserializeOwned,
        E: Error + DeserializeOwned + 'static,
    {
        let Some(mut url) = self.url.clone() else {
            return Err(unreachable("Raft peer address must be an HTTP(S) origin"));
        };
        url.set_path(path);
        let too_large = || match entries_hint {
            Some(entries) => PayloadTooLarge::new_entries_hint(entries).into(),
            None => unreachable("Raft RPC exceeds the request size limit"),
        };
        let body = codec(limit).serialize(&rpc).map_err(|error| match *error {
            bincode::ErrorKind::SizeLimit => too_large(),
            _ => unreachable("Raft RPC could not be encoded"),
        })?;
        drop(rpc);
        let target = HeaderValue::from(self.target);
        let response = self
            .network
            .client
            .post(url)
            .header(
                header::AUTHORIZATION,
                self.network.identity.authorization.clone(),
            )
            .header(header::CONTENT_TYPE, BINARY)
            .header(GROUP, self.network.identity.group.clone())
            .header(SHARD, self.network.shard.clone())
            .header(TARGET, target.clone())
            .timeout(option.soft_ttl().min(rpc_time))
            .body(body)
            .send()
            .await
            .map_err(classify_transport)?;
        match response.status() {
            StatusCode::OK => {}
            StatusCode::PAYLOAD_TOO_LARGE => return Err(too_large()),
            StatusCode::REQUEST_TIMEOUT => {
                return Err(NetworkError::new(&io::Error::new(
                    io::ErrorKind::TimedOut,
                    "Raft peer timed out",
                ))
                .into());
            }
            status => {
                return Err(Unreachable::new(&io::Error::other(format!(
                    "Raft peer rejected RPC: {status}"
                )))
                .into());
            }
        }
        let headers = response.headers();
        if single_header(headers, &GROUP) != Some(&self.network.identity.group)
            || single_header(headers, &SHARD) != Some(&self.network.shard)
            || single_header(headers, &TARGET) != Some(&target)
        {
            return Err(unreachable("Raft peer response identity does not match"));
        }
        let body = response_bytes(response)
            .await
            .map_err(|error| match error {
                ResponseError::Transport(error) => classify_transport(error),
                ResponseError::Invalid => unreachable("invalid Raft peer response framing"),
            })?;
        let result: Result<Resp, RaftError<u64, E>> = serde_json::from_slice(&body)
            .map_err(|_| unreachable("invalid Raft peer response payload"))?;
        result.map_err(|error| {
            RemoteError::new_with_node(self.target, self.node.clone(), error).into()
        })
    }
}

impl RaftNetwork<TypeConfig> for Peer {
    async fn vote(
        &mut self,
        rpc: VoteRequest<u64>,
        option: RPCOption,
    ) -> PeerResult<VoteResponse<u64>> {
        self.call(VOTE, rpc, option, MAX_RPC_TIME, MAX_VOTE_BYTES, None)
            .await
    }

    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<TypeConfig>,
        option: RPCOption,
    ) -> PeerResult<AppendEntriesResponse<u64>> {
        let entries_hint = (rpc.entries.len() / 2).max(1) as u64;
        self.call(
            APPEND,
            rpc,
            option,
            MAX_RPC_TIME,
            MAX_APPEND_BYTES,
            Some(entries_hint),
        )
        .await
    }

    async fn install_snapshot(
        &mut self,
        rpc: InstallSnapshotRequest<TypeConfig>,
        option: RPCOption,
    ) -> PeerResult<InstallSnapshotResponse<u64>, InstallSnapshotError> {
        self.call(
            SNAPSHOT,
            rpc,
            option,
            SNAPSHOT_RPC_TIME,
            MAX_SNAPSHOT_RPC_BYTES,
            None,
        )
        .await
    }
}

fn unreachable<E: Error>(message: &'static str) -> RPCError<u64, BasicNode, E> {
    Unreachable::new(&io::Error::other(message)).into()
}

fn classify_transport<E: Error>(error: reqwest::Error) -> RPCError<u64, BasicNode, E> {
    if error.is_connect() || error.is_builder() {
        Unreachable::new(&error.without_url()).into()
    } else {
        NetworkError::new(&error.without_url()).into()
    }
}

#[derive(Debug)]
enum ResponseError {
    Transport(reqwest::Error),
    Invalid,
}

async fn response_bytes(mut response: reqwest::Response) -> Result<Vec<u8>, ResponseError> {
    let Some(size) = response
        .content_length()
        .filter(|&size| size <= MAX_RESPONSE_BYTES as u64)
    else {
        return Err(ResponseError::Invalid);
    };
    if single_header(response.headers(), &header::CONTENT_TYPE) != Some(&JSON) {
        return Err(ResponseError::Invalid);
    }
    let size = size as usize;
    let mut body = Vec::with_capacity(size);
    while let Some(chunk) = response.chunk().await.map_err(ResponseError::Transport)? {
        if chunk.len() > size - body.len() {
            return Err(ResponseError::Invalid);
        }
        body.extend_from_slice(&chunk);
    }
    if size != body.len() {
        return Err(ResponseError::Invalid);
    }
    Ok(body)
}

async fn binary_response_bytes(
    mut response: reqwest::Response,
    limit: usize,
) -> Result<Vec<u8>, ResponseError> {
    let Some(size) = response
        .content_length()
        .filter(|&size| size <= limit as u64)
    else {
        return Err(ResponseError::Invalid);
    };
    if single_header(response.headers(), &header::CONTENT_TYPE) != Some(&BINARY) {
        return Err(ResponseError::Invalid);
    }
    let size = size as usize;
    let mut body = Vec::with_capacity(size);
    while let Some(chunk) = response.chunk().await.map_err(ResponseError::Transport)? {
        if chunk.len() > size - body.len() {
            return Err(ResponseError::Invalid);
        }
        body.extend_from_slice(&chunk);
    }
    if size != body.len() {
        return Err(ResponseError::Invalid);
    }
    Ok(body)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn discovery_requires_fresh_quorum_in_the_local_leadership_term() {
        let mut metrics = RaftMetrics::new_initial(7);
        metrics.state = ServerState::Leader;
        metrics.current_leader = Some(7);
        metrics.current_term = 4;
        let (metrics_tx, metrics) = watch::channel(metrics);
        let (quorum_tx, quorum) = watch::channel(None);
        let status = LeaderStatus { metrics, quorum };
        assert_eq!(status.confirmed_leader(), None);

        quorum_tx.send_replace(Some(QuorumStatus {
            term: 4,
            expires_at: Instant::now(),
        }));
        assert_eq!(status.confirmed_leader(), None);

        quorum_tx.send_replace(Some(QuorumStatus {
            term: 4,
            expires_at: Instant::now() + Duration::from_secs(60),
        }));
        assert_eq!(status.confirmed_leader(), Some(7));

        metrics_tx.send_modify(|metrics| metrics.state = ServerState::Follower);
        assert_eq!(status.confirmed_leader(), None);

        metrics_tx.send_modify(|metrics| {
            metrics.state = ServerState::Leader;
            metrics.current_term = 5;
        });
        assert_eq!(status.confirmed_leader(), None);
    }
}
