use std::io;
use std::process::Command;
use std::sync::Arc;

use kvns::auth::AuthConfig;
use kvns::pubsub;
use kvns::resp::RespLimits;
use kvns::server::{ServerLimits, handle_connection};
use kvns::store::StoreShards;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;
use tokio::task::JoinHandle;

struct TestNode {
    id: String,
    port: u16,
    task: JoinHandle<()>,
}

impl TestNode {
    async fn start(id: &str) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let store = Arc::new(StoreShards::new(64 * 1024 * 1024, 4));
        store.cluster().configure(
            true,
            Some(id.to_string()),
            "127.0.0.1".to_string(),
            port,
            None,
        );
        let hub = pubsub::new_hub();
        let limiter = Arc::new(Semaphore::new(64));
        let store_srv = Arc::clone(&store);
        let task = tokio::spawn(async move {
            let limits = ServerLimits {
                resp: RespLimits::default(),
                idle_timeout: None,
                write_timeout: None,
                enable_debug: false,
                auth: Arc::new(AuthConfig::default()),
            };
            while let Ok((stream, _)) = listener.accept().await {
                let _ = stream.set_nodelay(true);
                let permit = Arc::clone(&limiter).acquire_owned().await.unwrap();
                tokio::spawn(handle_connection(
                    stream,
                    Arc::clone(&store_srv),
                    limits.clone(),
                    permit,
                    hub.clone(),
                ));
            }
        });
        Self {
            id: id.to_string(),
            port,
            task,
        }
    }
}

impl Drop for TestNode {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn encode_cmd(parts: &[&str]) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(format!("*{}\r\n", parts.len()).as_bytes());
    for p in parts {
        out.extend_from_slice(format!("${}\r\n{}\r\n", p.len(), p).as_bytes());
    }
    out
}

async fn send_raw(port: u16, parts: &[&str]) -> io::Result<String> {
    let stream = TcpStream::connect(("127.0.0.1", port)).await?;
    let (r, mut w) = stream.into_split();
    let mut reader = BufReader::new(r);
    w.write_all(&encode_cmd(parts)).await?;
    read_reply(&mut reader).await
}

async fn read_reply(reader: &mut BufReader<tokio::net::tcp::OwnedReadHalf>) -> io::Result<String> {
    let mut line = String::new();
    let n = reader.read_line(&mut line).await?;
    if n == 0 {
        return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "eof"));
    }
    let trimmed = line.trim_end_matches(['\r', '\n']);
    if let Some(len_s) = trimmed.strip_prefix('$') {
        let len: i64 = len_s.parse().unwrap();
        if len < 0 {
            return Ok("NIL".to_string());
        }
        let mut buf = vec![0u8; len as usize];
        reader.read_exact(&mut buf).await?;
        let mut crlf = [0u8; 2];
        reader.read_exact(&mut crlf).await?;
        Ok(String::from_utf8_lossy(&buf).into_owned())
    } else {
        Ok(trimmed.to_string())
    }
}

#[test]
fn legacy_controller_cli_is_rejected() {
    let output = Command::new(env!("CARGO_BIN_EXE_kvns"))
        .arg("--controller")
        .output()
        .unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("--controller is no longer supported"));
    assert!(stderr.contains("KVNS_RAFT_CONFIG"));
}

#[test]
fn legacy_cluster_init_rejects_replicas() {
    let output = Command::new(env!("CARGO_BIN_EXE_kvns"))
        .args(["--cluster-init", "--replicas-per-shard", "1"])
        .output()
        .unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("--replicas-per-shard must be 0"));
    assert!(stderr.contains("KVNS_RAFT_CONFIG"));
}

#[tokio::test]
async fn legacy_cluster_rejects_async_replication_without_changing_topology() {
    let p1 = TestNode::start("p1").await;
    let p2 = TestNode::start("p2").await;
    let replica = TestNode::start("r1").await;
    let primary_topology = format!(
        "p1 127.0.0.1 {} master - 0-8191\np2 127.0.0.1 {} master - 8192-16383",
        p1.port, p2.port
    );

    for port in [p1.port, p2.port] {
        let reply = send_raw(port, &["CLUSTERX", "SETNODES", &primary_topology, "1"])
            .await
            .unwrap();
        assert_eq!(reply, "+OK");
    }

    let replicaof = send_raw(p1.port, &["REPLICAOF", "127.0.0.1", &p2.port.to_string()])
        .await
        .unwrap();
    assert!(replicaof.starts_with("-ERR REPLICAOF is not supported in legacy cluster mode"));

    let slaveof = send_raw(p1.port, &["SLAVEOF", "NO", "ONE"]).await.unwrap();
    assert!(slaveof.starts_with("-ERR REPLICAOF is not supported in legacy cluster mode"));

    let replica_topology = format!(
        "{primary_topology}\n{} 127.0.0.1 {} slave p1",
        replica.id, replica.port
    );
    let rejected = send_raw(
        p1.port,
        &["CLUSTERX", "SETNODES", &replica_topology, "2", "FORCE"],
    )
    .await
    .unwrap();
    assert!(rejected.starts_with("-ERR legacy cluster mode does not support replica nodes"));
    let rejected_local_replica = send_raw(
        replica.port,
        &[
            "CLUSTERX",
            "SETNODES",
            &replica_topology.replace("slave", "REPLICA"),
            "1",
        ],
    )
    .await
    .unwrap();
    assert!(
        rejected_local_replica
            .starts_with("-ERR legacy cluster mode does not support replica nodes")
    );

    let version = send_raw(p1.port, &["CLUSTERX", "VERSION"]).await.unwrap();
    assert_eq!(version, ":1");
    let replica_version = send_raw(replica.port, &["CLUSTERX", "VERSION"])
        .await
        .unwrap();
    assert_eq!(replica_version, ":0");

    let info = send_raw(p1.port, &["INFO"]).await.unwrap();
    assert!(info.contains("role:master\r\n"));
    let replica_info = send_raw(replica.port, &["INFO"]).await.unwrap();
    assert!(replica_info.contains("role:master\r\n"));
    let set = send_raw(p1.port, &["SET", "bar", "value"]).await.unwrap();
    assert_eq!(set, "+OK");
    let get = send_raw(p1.port, &["GET", "bar"]).await.unwrap();
    assert_eq!(get, "value");
}
