use std::fs::File;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bincode::Options;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::watch;

static CLUSTER_SEQUENCE: AtomicUsize = AtomicUsize::new(0);

struct Node {
    id: usize,
    resp: u16,
    rpc: u16,
    metrics: u16,
    forward: bool,
    child: Option<Child>,
}

struct Cluster {
    root: PathBuf,
    nodes: Vec<Node>,
    proxies: Option<PeerProxies>,
}

struct PeerProxies {
    _runtime: tokio::runtime::Runtime,
    partition: watch::Sender<Option<u64>>,
    blocked: Arc<[[AtomicBool; 3]; 3]>,
}

impl PeerProxies {
    fn start(listeners: Vec<TcpListener>, nodes: &[Node]) -> Self {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let (partition, _) = watch::channel(None);
        let blocked = Arc::new(std::array::from_fn(|_| {
            std::array::from_fn(|_| AtomicBool::new(false))
        }));
        for (listener, node) in listeners.into_iter().zip(nodes) {
            listener.set_nonblocking(true).unwrap();
            let listener = {
                let _guard = runtime.enter();
                tokio::net::TcpListener::from_std(listener).unwrap()
            };
            let destination = node.id as u64;
            let rpc = node.rpc;
            let partition = partition.clone();
            let blocked = Arc::clone(&blocked);
            runtime.spawn(async move {
                while let Ok((stream, _)) = listener.accept().await {
                    let partition = partition.subscribe();
                    let blocked = Arc::clone(&blocked);
                    tokio::spawn(async move {
                        proxy_peer(stream, rpc, destination, partition, blocked).await;
                    });
                }
            });
        }
        Self {
            _runtime: runtime,
            partition,
            blocked,
        }
    }

    fn isolate(&self, id: u64) {
        for link in self.blocked.iter().flatten() {
            link.store(false, Ordering::Relaxed);
        }
        self.partition.send_replace(Some(id));
    }

    fn heal(&self) {
        self.partition.send_replace(None);
    }

    fn blocked(&self, source: usize, destination: usize) -> bool {
        self.blocked[source][destination].load(Ordering::Relaxed)
    }
}

async fn proxy_peer(
    mut client: tokio::net::TcpStream,
    rpc: u16,
    destination: u64,
    mut partition: watch::Receiver<Option<u64>>,
    blocked: Arc<[[AtomicBool; 3]; 3]>,
) {
    let identify = async {
        let mut bytes = Vec::new();
        let mut chunk = [0; 4096];
        loop {
            let count = client.read(&mut chunk).await.ok()?;
            if count == 0 || bytes.len() + count > 65536 {
                return None;
            }
            bytes.extend_from_slice(&chunk[..count]);
            if let Some(header) = bytes.windows(4).position(|part| part == b"\r\n\r\n") {
                if !bytes.starts_with(b"POST /_kvns/raft/v1/") {
                    return None;
                }
                if let Ok(vote) = bincode::DefaultOptions::new()
                    .allow_trailing_bytes()
                    .deserialize::<openraft::Vote<u64>>(&bytes[header + 4..])
                    && let Some(source) = vote.leader_id.voted_for()
                    && (1..=3).contains(&source)
                    && source != destination
                {
                    return Some((source, bytes));
                }
            }
        }
    };
    let Some((source, bytes)) = (tokio::select! {
        result = tokio::time::timeout(Duration::from_secs(5), identify) => result.ok().flatten(),
        _ = partition.changed() => None,
    }) else {
        return;
    };
    let relay = async {
        let mut server = tokio::net::TcpStream::connect(("127.0.0.1", rpc)).await?;
        server.write_all(&bytes).await?;
        tokio::io::copy_bidirectional(&mut client, &mut server).await?;
        io::Result::Ok(())
    };
    tokio::pin!(relay);
    loop {
        if partition
            .borrow_and_update()
            .is_some_and(|id| id == source || id == destination)
        {
            blocked[source as usize - 1][destination as usize - 1].store(true, Ordering::Relaxed);
            return;
        }
        tokio::select! {
            biased;
            result = partition.changed() => if result.is_err() { return; },
            _ = &mut relay => return,
        }
    }
}

impl Node {
    fn start(&mut self, root: &Path) {
        assert!(self.child.is_none());
        let log = File::options()
            .create(true)
            .append(true)
            .open(root.join(format!("node-{}.log", self.id)))
            .unwrap();
        let errors = log.try_clone().unwrap();
        let mut command = Command::new(env!("CARGO_BIN_EXE_kvns"));
        command
            .env_clear()
            .env("KVNS_HOST", "127.0.0.1")
            .env("KVNS_PORT", self.resp.to_string())
            .env("KVNS_METRICS_HOST", "127.0.0.1")
            .env("KVNS_METRICS_PORT", self.metrics.to_string())
            .env("KVNS_DATA_DIR", root.join(self.id.to_string()))
            .env("KVNS_CLUSTER_ENABLED", "true")
            .env("KVNS_RAFT_CONFIG", root.join("layout.json"))
            .env("KVNS_RAFT_NODE_ID", self.id.to_string())
            .env("KVNS_RAFT_LISTEN", format!("127.0.0.1:{}", self.rpc))
            .env(
                "KVNS_RAFT_TOKEN",
                "integration-test-secret-12345678901234567890",
            )
            .env("KVNS_LOG", "warn")
            .stdout(Stdio::from(log))
            .stderr(Stdio::from(errors));
        if self.forward {
            command.env("KVNS_RAFT_FORWARD", "true");
        }
        self.child = Some(command.spawn().expect("spawn Raft voter"));
    }

    fn stop(&mut self) {
        if let Some(mut child) = self.child.take() {
            child.kill().ok();
            child.wait().expect("reap Raft voter");
        }
    }

    fn call(&self, args: &[&str], timeout: Duration) -> io::Result<String> {
        let mut stream = TcpStream::connect(("127.0.0.1", self.resp))?;
        stream.set_read_timeout(Some(timeout))?;
        let mut cmd = format!("*{}\r\n", args.len());
        for arg in args {
            cmd.push_str(&format!("${}\r\n{arg}\r\n", arg.len()));
        }
        stream.write_all(cmd.as_bytes())?;
        let mut reader = BufReader::new(stream);
        let mut reply = String::new();
        let mut pending = 1;
        while pending > 0 {
            let start = reply.len();
            reader.read_line(&mut reply)?;
            let line = reply[start..]
                .strip_suffix("\r\n")
                .ok_or(io::ErrorKind::UnexpectedEof)?;
            pending -= 1;
            if let Some(count) = line.strip_prefix('*') {
                pending += count.parse::<usize>().map_err(io::Error::other)?;
            } else if let Some(len) = line.strip_prefix('$').filter(|len| *len != "-1") {
                let mut bytes = vec![0; len.parse::<usize>().map_err(io::Error::other)? + 2];
                reader.read_exact(&mut bytes)?;
                reply.push_str(std::str::from_utf8(&bytes).map_err(io::Error::other)?);
            }
        }
        Ok(reply)
    }

    fn command(&self, args: &[&str]) -> String {
        self.call(args, Duration::from_secs(5))
            .expect("Raft RESP response")
    }

    fn applied_index(&self) -> u64 {
        self.command(&["ROLE"])
            .strip_prefix("*3\r\n$6\r\nmaster\r\n:")
            .and_then(|reply| reply.split("\r\n").next())
            .and_then(|index| index.parse().ok())
            .expect("leader ROLE response with an applied index")
    }
}

impl Cluster {
    fn start() -> Self {
        Self::start_with_options(false, false)
    }

    fn start_forwarding() -> Self {
        Self::start_with_options(false, true)
    }

    fn start_with_proxies(use_proxies: bool) -> Self {
        Self::start_with_options(use_proxies, false)
    }

    fn start_with_options(use_proxies: bool, forward: bool) -> Self {
        let suffix = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let sequence = CLUSTER_SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let root = std::env::temp_dir().join(format!(
            "kvns-raft-{}-{suffix}-{sequence}",
            std::process::id()
        ));
        std::fs::create_dir(&root).unwrap();
        let ports: Vec<_> = (0..9)
            .map(|_| TcpListener::bind("127.0.0.1:0").unwrap())
            .collect();
        let mut free = ports.iter().map(|port| port.local_addr().unwrap().port());
        let nodes: Vec<_> = (1..=3)
            .map(|id| Node {
                id,
                resp: free.next().unwrap(),
                rpc: free.next().unwrap(),
                metrics: free.next().unwrap(),
                forward,
                child: None,
            })
            .collect();
        let listeners: Vec<_> = if use_proxies {
            nodes
                .iter()
                .map(|_| TcpListener::bind("127.0.0.1:0").unwrap())
                .collect()
        } else {
            Vec::new()
        };
        let voters: serde_json::Map<_, _> = nodes
            .iter()
            .enumerate()
            .map(|(index, node)| {
                let rpc = listeners
                    .get(index)
                    .map_or(node.rpc, |listener| listener.local_addr().unwrap().port());
                (
                    node.id.to_string(),
                    serde_json::json!({
                        "resp": format!("127.0.0.1:{}", node.resp),
                        "rpc": format!("http://127.0.0.1:{rpc}"),
                    }),
                )
            })
            .collect();
        let layout = serde_json::json!({
            "cluster_id": "raft-integration",
            "shards": [{"start": 0, "end": 16383, "voters": voters}],
        });
        std::fs::write(root.join("layout.json"), layout.to_string()).unwrap();
        drop(ports);
        let proxies = use_proxies.then(|| PeerProxies::start(listeners, &nodes));
        let mut cluster = Self {
            root,
            nodes,
            proxies,
        };
        for node in &mut cluster.nodes {
            node.start(&cluster.root);
        }
        cluster
    }

    fn leader(&self) -> usize {
        self.leader_excluding(None)
    }

    fn leader_excluding(&self, excluded: Option<usize>) -> usize {
        wait_for(|| {
            self.nodes.iter().enumerate().find_map(|(index, node)| {
                if Some(index) != excluded
                    && node.child.is_some()
                    && node
                        .call(&["GET", "leader-probe"], Duration::from_millis(400))
                        .is_ok_and(|reply| reply == "$-1\r\n")
                {
                    Some(index)
                } else {
                    None
                }
            })
        })
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        for node in &mut self.nodes {
            node.stop();
            if std::thread::panicking()
                && let Ok(log) =
                    std::fs::read_to_string(self.root.join(format!("node-{}.log", node.id)))
            {
                eprintln!("voter {}:\n{log}", node.id);
            }
        }
        std::fs::remove_dir_all(&self.root).ok();
    }
}

#[track_caller]
fn wait_for<T>(mut condition: impl FnMut() -> Option<T>) -> T {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if let Some(result) = condition() {
            return result;
        }
        assert!(Instant::now() < deadline, "Raft convergence timed out");
        std::thread::sleep(Duration::from_millis(75));
    }
}

#[test]
fn linearizable_reads_do_not_grow_the_raft_log() {
    let cluster = Cluster::start();
    let leader = &cluster.nodes[cluster.leader()];
    let initial = leader.applied_index();
    assert_eq!(leader.command(&["SET", "key", "value"]), "+OK\r\n");
    let applied = wait_for(|| {
        let index = leader.applied_index();
        (index > initial).then_some(index)
    });
    for _ in 0..32 {
        assert_eq!(leader.command(&["GET", "key"]), "$5\r\nvalue\r\n");
        assert_eq!(leader.command(&["GET", "missing"]), "$-1\r\n");
    }
    assert_eq!(leader.applied_index(), applied);
    assert_eq!(leader.command(&["SET", "key", "next"]), "+OK\r\n");
    assert_eq!(leader.command(&["GET", "key"]), "$4\r\nnext\r\n");
    let written = wait_for(|| {
        let index = leader.applied_index();
        (index > applied).then_some(index)
    });
    assert_eq!(written, applied + 1);
}

#[test]
fn expiry_scan_and_multikey_delete_survive_failover() {
    let mut cluster = Cluster::start();
    let old = cluster.leader();
    let leader = &cluster.nodes[old];
    assert_eq!(
        leader.command(&["SET", "alpha", "one", "EX", "30"]),
        "+OK\r\n"
    );
    assert_eq!(
        leader.command(&["SET", "alpha", "ignored", "NX"]),
        "$-1\r\n"
    );
    assert_eq!(leader.command(&["SET", "beta", "two"]), "+OK\r\n");
    assert_eq!(leader.command(&["EXPIRE", "beta", "30", "NX"]), ":1\r\n");
    assert_eq!(leader.command(&["EXPIRE", "beta", "60", "NX"]), ":0\r\n");
    assert_eq!(
        leader.command(&["SET", "ephemeral", "short", "PX", "100"]),
        "+OK\r\n"
    );
    cluster.nodes[old].stop();
    let elected = cluster.leader_excluding(Some(old));
    let leader = &cluster.nodes[elected];
    assert_eq!(leader.command(&["GET", "alpha"]), "$3\r\none\r\n");
    wait_for(|| (leader.command(&["GET", "ephemeral"]) == "$-1\r\n").then_some(()));
    let scan = leader.command(&["SCAN", "0", "MATCH", "*", "COUNT", "100"]);
    assert!(scan.contains("alpha\r\n"), "{scan:?}");
    assert!(scan.contains("beta\r\n"), "{scan:?}");
    assert!(!scan.contains("ephemeral\r\n"), "{scan:?}");
    assert_eq!(leader.command(&["DEL", "alpha", "alpha", "beta"]), ":2\r\n");
    assert_eq!(leader.command(&["GET", "alpha"]), "$-1\r\n");
    assert_eq!(leader.command(&["GET", "beta"]), "$-1\r\n");
}

#[test]
fn follower_forwarding_handles_non_cluster_clients_across_failover() {
    let mut cluster = Cluster::start_forwarding();
    let old = cluster.leader();
    let follower = (old + 1) % cluster.nodes.len();
    assert_eq!(
        cluster.nodes[follower].command(&["SET", "rate:a", "1", "EX", "60"]),
        "+OK\r\n"
    );
    assert_eq!(
        cluster.nodes[follower].command(&["SET", "rate:b", "2"]),
        "+OK\r\n"
    );
    assert_eq!(
        cluster.nodes[follower].command(&["EXPIRE", "rate:b", "60"]),
        ":1\r\n"
    );
    assert_eq!(
        cluster.nodes[follower].command(&["GET", "rate:a"]),
        "$1\r\n1\r\n"
    );
    let scan = cluster.nodes[follower].command(&["SCAN", "0", "MATCH", "rate:*", "COUNT", "100"]);
    assert!(scan.contains("rate:a\r\n"), "{scan:?}");
    assert!(scan.contains("rate:b\r\n"), "{scan:?}");

    cluster.nodes[old].stop();
    let elected = cluster.leader_excluding(Some(old));
    let remaining_follower = (0..cluster.nodes.len())
        .find(|&idx| idx != old && idx != elected)
        .unwrap();
    wait_for(|| {
        (cluster.nodes[remaining_follower].command(&["GET", "rate:a"]) == "$1\r\n1\r\n")
            .then_some(())
    });
    assert_eq!(
        cluster.nodes[remaining_follower].command(&["DEL", "rate:a", "rate:b"]),
        ":2\r\n"
    );
    assert_eq!(
        cluster.nodes[remaining_follower].command(&["GET", "rate:a"]),
        "$-1\r\n"
    );
}

#[test]
fn quorum_loss_election_and_sigkill_recovery() {
    let mut cluster = Cluster::start();
    let old = cluster.leader();
    assert_eq!(
        cluster.nodes[old].command(&["SET", "key", "before"]),
        "+OK\r\n"
    );
    assert!(
        cluster.nodes[old]
            .command(&["FLUSHALL"])
            .starts_with("-ERR ")
    );
    assert!(
        cluster.nodes[old]
            .command(&["CLUSTERX", "SETNODES", "unsafe", "42"])
            .starts_with("-ERR ")
    );
    for (index, node) in cluster.nodes.iter_mut().enumerate() {
        if index != old {
            node.stop();
        }
    }
    let reply = cluster.nodes[old].command(&["SET", "uncommitted", "speculative"]);
    assert!(
        reply.starts_with("-TRYAGAIN ") || reply.starts_with("-CLUSTERDOWN "),
        "{reply:?}"
    );
    let reply = cluster.nodes[old].command(&["GET", "key"]);
    assert!(
        reply.starts_with("-TRYAGAIN ") || reply.starts_with("-CLUSTERDOWN "),
        "{reply:?}"
    );
    cluster.nodes[old].stop();
    for (index, node) in cluster.nodes.iter_mut().enumerate() {
        if index != old {
            node.start(&cluster.root);
        }
    }
    let elected = cluster.leader();
    let leader = &cluster.nodes[elected];
    assert_eq!(leader.command(&["GET", "key"]), "$6\r\nbefore\r\n");
    assert_eq!(leader.command(&["GET", "uncommitted"]), "$-1\r\n");
    assert_eq!(
        leader.command(&["CAS", "key", "wrong", "ignored"]),
        ":0\r\n"
    );
    assert_eq!(leader.command(&["CAS", "key", "before", "after"]), ":1\r\n");
    let endpoint = format!("127.0.0.1:{}\r\n", leader.resp);
    cluster.nodes[old].start(&cluster.root);
    wait_for(|| {
        let reply = cluster.nodes[old]
            .call(&["GET", "key"], Duration::from_millis(400))
            .ok()?;
        (reply.starts_with("-MOVED ") && reply.ends_with(&endpoint)).then_some(())
    });
    let reply = cluster.nodes[old].command(&["SET", "key", "follower"]);
    assert!(reply.starts_with("-MOVED ") && reply.ends_with(&endpoint));
    for node in &mut cluster.nodes {
        node.stop();
    }
    for node in &mut cluster.nodes {
        node.start(&cluster.root);
    }
    let recovered = &cluster.nodes[cluster.leader()];
    assert_eq!(recovered.command(&["GET", "key"]), "$5\r\nafter\r\n");
    assert_eq!(recovered.command(&["GET", "uncommitted"]), "$-1\r\n");
}

#[test]
fn live_leader_isolation_and_rejoin() {
    let cluster = Cluster::start_with_proxies(true);
    let old = cluster.leader();
    let old_leader = &cluster.nodes[old];
    let proxies = cluster.proxies.as_ref().unwrap();
    assert_eq!(old_leader.command(&["SET", "key", "before"]), "+OK\r\n");

    proxies.isolate(old_leader.id as u64);
    let elected = cluster.leader_excluding(Some(old));
    wait_for(|| (proxies.blocked(old, elected) && proxies.blocked(elected, old)).then_some(()));
    let leader = &cluster.nodes[elected];
    assert_eq!(leader.command(&["GET", "key"]), "$6\r\nbefore\r\n");
    assert_eq!(leader.command(&["SET", "key", "majority"]), "+OK\r\n");
    assert_eq!(leader.command(&["GET", "key"]), "$8\r\nmajority\r\n");

    assert_eq!(old_leader.command(&["PING"]), "+PONG\r\n");
    assert!(old_leader.applied_index() < leader.applied_index());
    for args in [&["GET", "key"][..], &["SET", "key", "minority"]] {
        let reply = old_leader.command(args);
        assert!(
            reply.starts_with("-TRYAGAIN ") || reply.starts_with("-CLUSTERDOWN "),
            "{args:?}: {reply:?}"
        );
    }

    proxies.heal();
    wait_for(|| {
        let reply = old_leader
            .call(&["GET", "key"], Duration::from_millis(400))
            .ok()?;
        (reply.starts_with("-MOVED ") || reply == "$8\r\nmajority\r\n").then_some(())
    });
    let other = (0..cluster.nodes.len())
        .find(|&index| index != old && index != elected)
        .unwrap();
    proxies.isolate(cluster.nodes[other].id as u64);
    let recovered = cluster.leader_excluding(Some(other));
    wait_for(|| proxies.blocked(recovered, other).then_some(()));
    let recovered = &cluster.nodes[recovered];
    assert_eq!(recovered.command(&["GET", "key"]), "$8\r\nmajority\r\n");
    assert_eq!(
        recovered.command(&["CAS", "key", "majority", "majority"]),
        ":1\r\n"
    );
}
