use std::collections::BTreeMap;
use std::net::TcpListener as StdTcpListener;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use axum::Router;
use axum::body::{Body, to_bytes};
use axum::extract::{Request as HttpRequest, State};
use axum::http::{StatusCode, header};
use axum::response::Response;
use openraft::storage::{RaftLogStorage, RaftStateMachine};
use openraft::{BasicNode, ServerState};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout};

use super::{Raft, Request, network, storage};

const TOKEN: &str = "snapshot-recovery-integration-token";
const GROUP: &str = "snapshot-recovery-integration";
const PAYLOAD_SIZE: usize = 768 * 1024;
const CHUNK_SIZE: usize = 7 * 1024 * 1024;

static DIRECTORIES: AtomicU64 = AtomicU64::new(0);

struct TestDirectory(PathBuf);

impl TestDirectory {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!(
            "kvns-raft-recovery-{}-{}",
            std::process::id(),
            DIRECTORIES.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }
}

impl Drop for TestDirectory {
    fn drop(&mut self) {
        std::fs::remove_dir_all(&self.0).ok();
    }
}

struct Voter {
    raft: Raft,
    rpc_task: JoinHandle<()>,
}

fn config() -> openraft::Config {
    super::raft_config().validate().unwrap()
}

async fn start_voter(root: &Path, id: u64, listener: StdTcpListener) -> (Voter, storage::LogStore) {
    let directory = root.join(id.to_string());
    let identity = format!("{GROUP}:{id}");
    let (log, machine) = tokio::task::spawn_blocking(move || {
        storage::create_directory(&directory)?;
        storage::open(&directory.join("raft"), identity.as_bytes())
    })
    .await
    .unwrap()
    .unwrap();
    let network = network::Network::new(TOKEN.to_string(), GROUP.to_string(), None).unwrap();
    let raft = Raft::new(
        id,
        Arc::new(config()),
        network.for_shard(0),
        log.clone(),
        machine,
    )
    .await
    .unwrap();
    let listener = TcpListener::from_std(listener).unwrap();
    let (rpc_task, _) = network
        .for_shard(0)
        .serve(listener, raft.clone(), None, None)
        .unwrap();
    (Voter { raft, rpc_task }, log)
}

async fn write(raft: &Raft, request: Request) -> u64 {
    timeout(Duration::from_secs(15), raft.client_write(request))
        .await
        .expect("write deadline")
        .unwrap()
        .log_id
        .index
}

async fn stop(voter: &mut Voter) {
    timeout(Duration::from_secs(5), voter.raft.shutdown())
        .await
        .expect("shutdown deadline")
        .unwrap();
    timeout(Duration::from_secs(6), &mut voter.rpc_task)
        .await
        .expect("RPC shutdown deadline")
        .unwrap();
}

async fn delayed_snapshot_proxy(
    State((address, client)): State<(String, reqwest::Client)>,
    request: HttpRequest,
) -> Result<Response, StatusCode> {
    let (mut parts, body) = request.into_parts();
    let path = parts.uri.path();
    let body = to_bytes(body, 8 * 1024 * 1024)
        .await
        .map_err(|_| StatusCode::BAD_REQUEST)?;
    if path == "/_kvns/raft/v1/snapshot" && body.len() >= CHUNK_SIZE {
        sleep(Duration::from_millis(5500)).await;
    }
    parts.headers.remove(header::HOST);
    let response = client
        .request(parts.method, format!("http://{address}{path}"))
        .headers(parts.headers)
        .body(body)
        .send()
        .await
        .map_err(|_| StatusCode::BAD_GATEWAY)?;
    let status = response.status();
    let headers = response.headers().clone();
    let bytes = response
        .bytes()
        .await
        .map_err(|_| StatusCode::BAD_GATEWAY)?;
    let mut response = Response::new(Body::from(bytes));
    *response.status_mut() = status;
    *response.headers_mut() = headers;
    Ok(response)
}

fn start_proxy(listener: StdTcpListener, address: String) -> JoinHandle<()> {
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(15))
        .build()
        .unwrap();
    tokio::spawn(async move {
        let listener = TcpListener::from_std(listener).unwrap();
        let router = Router::new()
            .fallback(delayed_snapshot_proxy)
            .with_state((address, client));
        axum::serve(listener, router).await.unwrap();
    })
}

fn free_listener() -> StdTcpListener {
    let listener = StdTcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    listener
}

fn address(listener: &StdTcpListener) -> String {
    listener.local_addr().unwrap().to_string()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lagging_voter_installs_multi_chunk_snapshot_after_log_purge() {
    let root = TestDirectory::new();
    timeout(Duration::from_secs(60), verify_snapshot_recovery(&root.0))
        .await
        .expect("snapshot recovery test deadline");
}

async fn verify_snapshot_recovery(root: &Path) {
    let mut listeners: Vec<_> = (0..4).map(|_| free_listener()).collect();
    let voters = BTreeMap::from([
        (
            1,
            BasicNode::new(format!("http://{}", address(&listeners[0]))),
        ),
        (
            2,
            BasicNode::new(format!("http://{}", address(&listeners[1]))),
        ),
        (
            3,
            BasicNode::new(format!("http://{}", address(&listeners[3]))),
        ),
    ]);
    let (first, first_log) = start_voter(root, 1, listeners.remove(0)).await;
    let (second, second_log) = start_voter(root, 2, listeners.remove(0)).await;
    first.raft.initialize(voters.clone()).await.unwrap();
    let mut online = [(first, first_log), (second, second_log)];
    let leader_index = timeout(Duration::from_secs(15), async {
        loop {
            if let Some(index) = online
                .iter()
                .position(|(voter, _)| voter.raft.metrics().borrow().state == ServerState::Leader)
            {
                return index;
            }
            sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("leader election");
    let (leader, leader_log) = &mut online[leader_index];
    let raft = leader.raft.clone();
    let mut payload_index = 0;
    for index in 0..12_u8 {
        payload_index = write(
            &raft,
            Request::Set(
                format!("snapshot-{index}").into_bytes(),
                vec![b'a' + index; PAYLOAD_SIZE],
            ),
        )
        .await;
    }
    raft.trigger().snapshot().await.unwrap();
    raft.wait(Some(Duration::from_secs(15)))
        .metrics(
            |metrics| metrics.snapshot.is_some_and(|id| id.index >= payload_index),
            "payload snapshot",
        )
        .await
        .unwrap();
    raft.trigger().purge_log(payload_index).await.unwrap();
    timeout(Duration::from_secs(15), async {
        loop {
            if leader_log
                .get_log_state()
                .await
                .unwrap()
                .last_purged_log_id
                .is_some_and(|id| id.index >= payload_index)
            {
                return;
            }
            sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("durable log purge");
    let committed = write(
        &raft,
        Request::Set(b"tail".to_vec(), b"after-purge".to_vec()),
    )
    .await;

    let recovering_address = address(&listeners[0]);
    let mut recovering = start_voter(root, 3, listeners.remove(0)).await.0;
    let proxy_task = start_proxy(listeners.remove(0), recovering_address);
    recovering
        .raft
        .wait(Some(Duration::from_secs(20)))
        .applied_index_at_least(Some(committed), "snapshot and subsequent append")
        .await
        .unwrap();
    stop(&mut recovering).await;
    for (voter, _) in &mut online {
        stop(voter).await;
    }
    proxy_task.abort();
    let _ = timeout(Duration::from_secs(5), proxy_task)
        .await
        .expect("proxy shutdown deadline");
    drop(recovering);
    drop(online);

    let (_, mut machine) = tokio::task::spawn_blocking({
        let root = root.to_path_buf();
        move || storage::open(&root.join("3/raft"), format!("{GROUP}:3").as_bytes())
    })
    .await
    .unwrap()
    .unwrap();
    let snapshot = machine.get_current_snapshot().await.unwrap().unwrap();
    assert_eq!(snapshot.meta.last_log_id.unwrap().index, payload_index);
    assert!(snapshot.snapshot.get_ref().len() > CHUNK_SIZE);
    for index in 0..12_u8 {
        let value = machine
            .get(format!("snapshot-{index}").into_bytes())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(value.len(), PAYLOAD_SIZE);
        assert!(value.iter().all(|&byte| byte == b'a' + index));
    }
    let tail = machine.get(b"tail".to_vec()).await.unwrap();
    assert_eq!(tail.as_deref(), Some(&b"after-purge"[..]));
}
