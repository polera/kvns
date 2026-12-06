use std::io;
use std::sync::Arc;
use std::time::Duration;

use kvns::auth::AuthConfig;
use kvns::cluster::{NodeRole, key_slot};
use kvns::controller::{Controller, ControllerConfig};
use kvns::pubsub;
use kvns::rebalance::{ClusterInitNode, run_cluster_init_with_replicas};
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
    async fn start_on_port(id: &str, bind_port: u16) -> Self {
        let listener = TcpListener::bind(("127.0.0.1", bind_port)).await.unwrap();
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

    async fn start(id: &str) -> Self {
        Self::start_on_port(id, 0).await
    }

    fn stop(self) -> u16 {
        let port = self.port;
        self.task.abort();
        port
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
    if let Some(s) = trimmed.strip_prefix('+') {
        Ok(s.to_string())
    } else if let Some(s) = trimmed.strip_prefix(':') {
        Ok(s.to_string())
    } else if let Some(e) = trimmed.strip_prefix('-') {
        Ok(format!("ERR:{e}"))
    } else if let Some(len_s) = trimmed.strip_prefix('$') {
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

async fn routed_cmd(seed_port: u16, parts: &[&str]) -> String {
    let mut port = seed_port;
    for _ in 0..8 {
        let reply = send_raw(port, parts).await.unwrap();
        if let Some(moved) = reply.strip_prefix("ERR:MOVED ") {
            let addr = moved.split_whitespace().nth(1).unwrap();
            port = addr.rsplit_once(':').unwrap().1.parse().unwrap();
            continue;
        }
        return reply;
    }
    panic!("too many redirects for {parts:?}");
}

#[tokio::test]
async fn controller_auto_failover_and_stale_primary_rejoin() {
    let p0 = TestNode::start("node0").await;
    let p1 = TestNode::start("node1").await;
    let p2 = TestNode::start("node2").await;
    let r0 = TestNode::start("node3").await;
    let r1 = TestNode::start("node4").await;
    let r2 = TestNode::start("node5").await;

    let init_nodes = vec![
        ClusterInitNode {
            id: p0.id.clone(),
            connect_host: "127.0.0.1".to_string(),
            announce_host: "127.0.0.1".to_string(),
            port: p0.port,
        },
        ClusterInitNode {
            id: p1.id.clone(),
            connect_host: "127.0.0.1".to_string(),
            announce_host: "127.0.0.1".to_string(),
            port: p1.port,
        },
        ClusterInitNode {
            id: p2.id.clone(),
            connect_host: "127.0.0.1".to_string(),
            announce_host: "127.0.0.1".to_string(),
            port: p2.port,
        },
        ClusterInitNode {
            id: r0.id.clone(),
            connect_host: "127.0.0.1".to_string(),
            announce_host: "127.0.0.1".to_string(),
            port: r0.port,
        },
        ClusterInitNode {
            id: r1.id.clone(),
            connect_host: "127.0.0.1".to_string(),
            announce_host: "127.0.0.1".to_string(),
            port: r1.port,
        },
        ClusterInitNode {
            id: r2.id.clone(),
            connect_host: "127.0.0.1".to_string(),
            announce_host: "127.0.0.1".to_string(),
            port: r2.port,
        },
    ];

    let initialized = run_cluster_init_with_replicas(&init_nodes, 1, None)
        .await
        .expect("cluster init");
    assert!(initialized);

    let mut p0_keys = Vec::new();
    for i in 0..200 {
        let key = format!("ha/key-{i}");
        let slot = key_slot(key.as_bytes());
        if slot <= 5461 {
            let val = format!("val-{i}");
            assert_eq!(routed_cmd(p1.port, &["SET", &key, &val]).await, "OK");
            p0_keys.push((key, val));
            if p0_keys.len() >= 15 {
                break;
            }
        }
    }
    assert_eq!(p0_keys.len(), 15);

    let acked = send_raw(p0.port, &["WAIT", "1", "3000"]).await.unwrap();
    assert_eq!(acked, "1");

    let mut controller = Controller::new(ControllerConfig {
        seeds: vec![
            ("127.0.0.1".to_string(), p0.port),
            ("127.0.0.1".to_string(), p1.port),
            ("127.0.0.1".to_string(), p2.port),
        ],
        auth: None,
        poll_interval: Duration::from_millis(50),
        probe_timeout: Duration::from_millis(500),
        failover_threshold: 3,
        auto_rebalance: false,
    });

    let initial = controller.reconcile_once().await;
    assert_eq!(initial.healthy_nodes, 6);
    assert_eq!(initial.unhealthy_nodes, 0);
    assert_eq!(initial.epoch, 1);

    let p0_port = p0.stop();
    tokio::time::sleep(Duration::from_millis(50)).await;

    let s1 = controller.reconcile_once().await;
    assert_eq!(s1.failovers_triggered, 0);
    let s2 = controller.reconcile_once().await;
    assert_eq!(s2.failovers_triggered, 0);
    let s3 = controller.reconcile_once().await;
    assert_eq!(s3.failovers_triggered, 1);
    assert_eq!(s3.epoch, 2);

    let topo = controller.known_topology().expect("topology known");
    assert_eq!(topo.nodes["node3"].role, NodeRole::Primary);
    assert_eq!(topo.nodes["node0"].role, NodeRole::Replica);
    assert_eq!(topo.nodes["node0"].primary_id.as_deref(), Some("node3"));

    for (key, val) in &p0_keys {
        assert_eq!(routed_cmd(p1.port, &["GET", key]).await, *val);
    }

    let post_failover_key = &p0_keys[0].0;
    assert_eq!(
        routed_cmd(p1.port, &["SET", post_failover_key, "after-failover"]).await,
        "OK"
    );
    assert_eq!(
        routed_cmd(r0.port, &["GET", post_failover_key]).await,
        "after-failover"
    );

    let p0_restarted = TestNode::start_on_port("node0", p0_port).await;
    let rejoin = controller.reconcile_once().await;
    assert_eq!(rejoin.healthy_nodes, 6);
    assert_eq!(rejoin.unhealthy_nodes, 0);
    assert_eq!(rejoin.nodes_reconciled, 1);

    assert_eq!(
        send_raw(p0_restarted.port, &["CLUSTERX", "VERSION"])
            .await
            .unwrap(),
        "2"
    );

    let acked_after = send_raw(r0.port, &["WAIT", "1", "3000"]).await.unwrap();
    assert_eq!(acked_after, "1");
    let r0_dbsize = send_raw(r0.port, &["DBSIZE"]).await.unwrap();
    let p0_dbsize = send_raw(p0_restarted.port, &["DBSIZE"]).await.unwrap();
    assert_eq!(p0_dbsize, r0_dbsize);
    assert_eq!(p0_dbsize, "15");
    drop(p0_restarted);
    drop(p1);
    drop(p2);
    drop(r0);
    drop(r1);
    drop(r2);
}
