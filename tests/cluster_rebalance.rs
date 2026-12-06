use std::collections::HashMap;
use std::io;
use std::sync::Arc;
use std::time::Duration;

use kvns::auth::AuthConfig;
use kvns::cluster::key_slot;
use kvns::pubsub;
use kvns::rebalance::run_rebalance;
use kvns::resp::RespLimits;
use kvns::server::{ServerLimits, handle_connection};
use kvns::store::{Store, StoreShards};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;
use tokio::task::JoinHandle;

struct TestNode {
    port: u16,
    store: Store,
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
        Self { port, store, task }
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
        let len: i64 = len_s
            .parse()
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "bad bulk len"))?;
        if len < 0 {
            return Ok("(nil)".to_string());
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

async fn cluster_exec(mut port: u16, parts: &[&str]) -> String {
    for _ in 0..8 {
        let reply = send_raw(port, parts).await.unwrap();
        if let Some(rest) = reply.strip_prefix("-MOVED ") {
            let addr = rest.split_whitespace().nth(1).unwrap();
            port = addr.rsplit_once(':').unwrap().1.parse().unwrap();
            continue;
        }
        if let Some(rest) = reply.strip_prefix("-ASK ") {
            let addr = rest.split_whitespace().nth(1).unwrap();
            let ask_port: u16 = addr.rsplit_once(':').unwrap().1.parse().unwrap();
            let stream = TcpStream::connect(("127.0.0.1", ask_port)).await.unwrap();
            let (r, mut w) = stream.into_split();
            let mut reader = BufReader::new(r);
            w.write_all(&encode_cmd(&["ASKING"])).await.unwrap();
            let _ = read_reply(&mut reader).await.unwrap();
            w.write_all(&encode_cmd(parts)).await.unwrap();
            return read_reply(&mut reader).await.unwrap();
        }
        return reply;
    }
    panic!("too many cluster redirects for {parts:?}");
}

#[tokio::test]
async fn cluster_scale_out_rebalance_and_replica_failover() {
    let p1 = TestNode::start("p1").await;
    let p2 = TestNode::start("p2").await;
    let p3 = TestNode::start("p3").await;
    let r1 = TestNode::start("r1").await;
    let r2 = TestNode::start("r2").await;
    let r3 = TestNode::start("r3").await;

    let initial_topo = format!(
        "p1 127.0.0.1 {} master - 0-5460\n\
         p2 127.0.0.1 {} master - 5461-10922\n\
         p3 127.0.0.1 {} master - 10923-16383\n\
         r1 127.0.0.1 {} slave p1\n\
         r2 127.0.0.1 {} slave p2\n\
         r3 127.0.0.1 {} slave p3\n",
        p1.port, p2.port, p3.port, r1.port, r2.port, r3.port
    );

    for port in [p1.port, p2.port, p3.port, r1.port, r2.port, r3.port] {
        let res = send_raw(port, &["CLUSTERX", "SETNODES", &initial_topo, "1"])
            .await
            .unwrap();
        assert_eq!(res, "+OK");
    }

    let mut expected: HashMap<String, String> = HashMap::new();
    for i in 0..120 {
        let key = format!("tenant/key:{i}");
        let val = format!("val-{i}");
        let res = cluster_exec(p1.port, &["SET", &key, &val]).await;
        assert_eq!(res, "+OK");
        expected.insert(key, val);
    }

    for primary_port in [p1.port, p2.port, p3.port] {
        let acked = send_raw(primary_port, &["WAIT", "1", "3000"])
            .await
            .unwrap();
        assert_eq!(acked, ":1");
    }

    let p4 = TestNode::start("p4").await;
    let topo_with_p4 = format!("{initial_topo}p4 127.0.0.1 {} master -\n", p4.port);
    for port in [
        p1.port, p2.port, p3.port, r1.port, r2.port, r3.port, p4.port,
    ] {
        let res = send_raw(port, &["CLUSTERX", "SETNODES", &topo_with_p4, "2"])
            .await
            .unwrap();
        assert_eq!(res, "+OK");
    }

    let moved = run_rebalance("127.0.0.1", p1.port, None, None)
        .await
        .unwrap();
    assert_eq!(moved, 4096);

    for (k, v) in &expected {
        let got = cluster_exec(p4.port, &["GET", k]).await;
        assert_eq!(&got, v, "key {k} mismatch after rebalance");
    }

    let p4_slots: usize = (0..16384u16)
        .filter(|&s| {
            p4.store.cluster().topology_snapshot().slots[s as usize].as_deref() == Some("p4")
        })
        .count();
    assert_eq!(p4_slots, 4096);

    let p1_key = expected
        .keys()
        .find(|k| {
            let s = key_slot(k.as_bytes());
            p1.store.cluster().topology_snapshot().slots[s as usize].as_deref() == Some("p1")
        })
        .unwrap()
        .clone();

    let acked = send_raw(p1.port, &["WAIT", "1", "3000"]).await.unwrap();
    assert_eq!(acked, ":1");

    let mut failover_topo = p1.store.cluster().topology_snapshot();
    for slot in &mut failover_topo.slots {
        if slot.as_deref() == Some("p1") {
            *slot = Some("r1".to_string());
        }
    }
    failover_topo.nodes.remove("p1");
    if let Some(r1_node) = failover_topo.nodes.get_mut("r1") {
        r1_node.role = kvns::cluster::NodeRole::Primary;
        r1_node.primary_id = None;
    }
    let failover_epoch = failover_topo.epoch + 10;
    let failover_nodes = failover_topo.serialize_nodes();
    let failover_epoch_str = failover_epoch.to_string();

    p1.task.abort();
    tokio::time::sleep(Duration::from_millis(20)).await;

    for port in [p2.port, p3.port, p4.port, r1.port, r2.port, r3.port] {
        let res = send_raw(
            port,
            &[
                "CLUSTERX",
                "SETNODES",
                &failover_nodes,
                &failover_epoch_str,
                "FORCE",
            ],
        )
        .await
        .unwrap();
        assert_eq!(res, "+OK");
    }

    let got_after_failover = cluster_exec(p2.port, &["GET", &p1_key]).await;
    assert_eq!(got_after_failover, expected[&p1_key]);

    let write_after_failover = cluster_exec(p2.port, &["SET", &p1_key, "after-failover"]).await;
    assert_eq!(write_after_failover, "+OK");
    let read_back = cluster_exec(r1.port, &["GET", &p1_key]).await;
    assert_eq!(read_back, "after-failover");
}
