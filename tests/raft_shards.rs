use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io;
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use reqwest::{Client, RequestBuilder, StatusCode};
use serde::Serialize;
use sha2::{Digest, Sha256};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::time::{Instant, sleep, timeout};

const HOST: &str = "127.0.0.1";
const TOKEN: &str = "raft-shards-integration-token-0123456789";
const GROUP: &str = "x-kvns-raft-group";
const SHARD: &str = "x-kvns-raft-shard";
const TARGET: &str = "x-kvns-raft-target";
const SLOT_RANGES: [(u16, u16); 2] = [(0, 8191), (8192, 16383)];

#[derive(Serialize)]
struct Layout {
    cluster_id: &'static str,
    shards: [Shard; 2],
}

#[derive(Serialize)]
struct Shard {
    start: u16,
    end: u16,
    voters: BTreeMap<u64, Endpoints>,
}

#[derive(Serialize)]
struct Endpoints {
    resp: String,
    rpc: String,
}

struct Voter {
    id: u64,
    resp: u16,
    rpc: u16,
    metrics: u16,
    child: Option<Child>,
}

impl Voter {
    fn log_path(&self, root: &Path) -> PathBuf {
        root.join(format!("voter-{}.log", self.id))
    }

    fn start(&mut self, root: &Path) {
        let log = File::options()
            .create(true)
            .append(true)
            .open(self.log_path(root))
            .unwrap();
        self.child = Some(
            Command::new(env!("CARGO_BIN_EXE_kvns"))
                .env_clear()
                .env("TOKIO_WORKER_THREADS", "2")
                .env("KVNS_HOST", HOST)
                .env("KVNS_PORT", self.resp.to_string())
                .env("KVNS_METRICS_HOST", HOST)
                .env("KVNS_METRICS_PORT", self.metrics.to_string())
                .env("KVNS_DATA_DIR", root.join(self.id.to_string()))
                .env("KVNS_CLUSTER_ENABLED", "true")
                .env("KVNS_RAFT_CONFIG", root.join("layout.json"))
                .env("KVNS_RAFT_NODE_ID", self.id.to_string())
                .env("KVNS_RAFT_LISTEN", format!("{HOST}:{}", self.rpc))
                .env("KVNS_RAFT_TOKEN", TOKEN)
                .env("KVNS_LOG", "warn")
                .stdout(Stdio::from(log.try_clone().unwrap()))
                .stderr(Stdio::from(log))
                .spawn()
                .expect("spawn Raft voter"),
        );
    }

    fn stop(&mut self) {
        if let Some(mut child) = self.child.take() {
            child.kill().ok();
            child.wait().ok();
        }
    }

    async fn command(&self, args: &[&str]) -> String {
        timeout(Duration::from_secs(5), self.call(args))
            .await
            .unwrap_or_else(|_| panic!("voter {} timed out: {args:?}", self.id))
            .unwrap_or_else(|error| panic!("voter {}: {args:?}: {error}", self.id))
    }

    async fn call(&self, args: &[&str]) -> io::Result<String> {
        let mut stream = TcpStream::connect((HOST, self.resp)).await?;
        let mut request = format!("*{}\r\n", args.len());
        for arg in args {
            request.push_str(&format!("${}\r\n{arg}\r\n", arg.len()));
        }
        stream.write_all(request.as_bytes()).await?;

        let mut reader = BufReader::new(stream);
        let mut reply = String::new();
        let mut pending = 1;
        while pending > 0 {
            let start = reply.len();
            reader.read_line(&mut reply).await?;
            let line = reply[start..]
                .strip_suffix("\r\n")
                .ok_or(io::ErrorKind::UnexpectedEof)?;
            pending -= 1;
            if let Some(count) = line.strip_prefix('*') {
                pending += count.parse::<usize>().map_err(io::Error::other)?;
            } else if let Some(len) = line.strip_prefix('$').filter(|len| *len != "-1") {
                let mut payload = vec![0; len.parse::<usize>().map_err(io::Error::other)? + 2];
                reader.read_exact(&mut payload).await?;
                reply.push_str(std::str::from_utf8(&payload).map_err(io::Error::other)?);
            }
        }
        Ok(reply)
    }
}

struct Cluster {
    root: PathBuf,
    voters: [[Voter; 3]; 2],
    group: String,
    http: Client,
}

impl Cluster {
    fn start() -> Self {
        let ports: Vec<_> = (0..18)
            .map(|_| TcpListener::bind((HOST, 0)).unwrap())
            .collect();
        let mut free = ports.iter().map(|port| port.local_addr().unwrap().port());
        let voters = std::array::from_fn(|shard| {
            std::array::from_fn(|index| Voter {
                id: (shard * 3 + index + 1) as u64,
                resp: free.next().unwrap(),
                rpc: free.next().unwrap(),
                metrics: free.next().unwrap(),
                child: None,
            })
        });
        let layout = Layout {
            cluster_id: "raft-shards-integration",
            shards: std::array::from_fn(|index| {
                let (start, end) = SLOT_RANGES[index];
                let voters = voters[index]
                    .iter()
                    .map(|voter| {
                        (
                            voter.id,
                            Endpoints {
                                resp: format!("{HOST}:{}", voter.resp),
                                rpc: format!("http://{HOST}:{}", voter.rpc),
                            },
                        )
                    })
                    .collect();
                Shard { start, end, voters }
            }),
        };
        let layout = serde_json::to_vec(&layout).unwrap();
        let mut digest = Sha256::new();
        digest.update(b"kvns-raft-v1\0");
        digest.update(&layout);
        let suffix = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let mut cluster = Self {
            root: std::env::temp_dir()
                .join(format!("kvns-raft-shards-{}-{suffix}", std::process::id())),
            voters,
            group: format!("{:x}", digest.finalize()),
            http: Client::builder()
                .no_proxy()
                .timeout(Duration::from_secs(2))
                .build()
                .unwrap(),
        };
        fs::create_dir(&cluster.root).unwrap();
        fs::write(cluster.root.join("layout.json"), layout).unwrap();
        drop(ports);
        for voter in cluster.voters.iter_mut().flatten() {
            voter.start(&cluster.root);
        }
        cluster
    }

    fn discovery(&self, voter: &Voter, shard: usize, target: u64) -> RequestBuilder {
        self.http
            .get(format!("http://{HOST}:{}/_kvns/raft/v1/leader", voter.rpc))
            .header(GROUP, &self.group)
            .header(SHARD, shard)
            .header(TARGET, target)
    }

    async fn discovered_leader(&self, shard: usize, voter: &Voter) -> Option<Option<u64>> {
        let response = self
            .discovery(voter, shard, voter.id)
            .bearer_auth(TOKEN)
            .send()
            .await
            .ok()?;
        assert_eq!(response.status(), StatusCode::OK, "voter {}", voter.id);
        assert_eq!(response.headers()[GROUP], self.group.as_str());
        assert_eq!(response.headers()[SHARD], shard.to_string());
        assert_eq!(response.headers()[TARGET], voter.id.to_string());
        let leader = response.json::<Option<u64>>().await.unwrap();
        assert!(
            leader.is_none() || leader == Some(voter.id),
            "voter {} claimed {leader:?}",
            voter.id
        );
        Some(leader)
    }

    async fn wait_for_leader(&self, shard: usize) -> usize {
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            let mut leader = None;
            let mut all_reachable = true;
            for (index, voter) in self.voters[shard].iter().enumerate() {
                if voter.child.is_none() {
                    continue;
                }
                match self.discovered_leader(shard, voter).await {
                    Some(Some(_)) => assert!(
                        leader.replace(index).is_none(),
                        "shard {shard} has two leaders"
                    ),
                    Some(None) => {}
                    None => all_reachable = false,
                }
            }
            if all_reachable && let Some(leader) = leader {
                return leader;
            }
            assert!(
                Instant::now() < deadline,
                "shard {shard} did not elect a reachable leader"
            );
            sleep(Duration::from_millis(75)).await;
        }
    }

    fn slots_reply(&self, leaders: [usize; 2]) -> String {
        let mut reply = String::from("*2\r\n");
        for (shard, (start, end)) in SLOT_RANGES.into_iter().enumerate() {
            reply.push_str(&format!("*5\r\n:{start}\r\n:{end}\r\n"));
            let leader = leaders[shard];
            for index in std::iter::once(leader).chain((0..3).filter(|&index| index != leader)) {
                let voter = &self.voters[shard][index];
                reply.push_str(&format!(
                    "*3\r\n$9\r\n{HOST}\r\n:{}\r\n$1\r\n{}\r\n",
                    voter.resp, voter.id
                ));
            }
        }
        reply
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        for voter in self.voters.iter_mut().flatten() {
            voter.stop();
            if std::thread::panicking()
                && let Ok(log) = fs::read_to_string(voter.log_path(&self.root))
            {
                eprintln!("voter {}:\n{log}", voter.id);
            }
        }
        fs::remove_dir_all(&self.root).ok();
    }
}

#[tokio::test]
async fn two_shards_discover_leaders_and_route_boundary_slots() {
    let mut cluster = Cluster::start();
    if cluster.wait_for_leader(1).await == 0 {
        cluster.voters[1][0].stop();
        cluster.wait_for_leader(1).await;
        cluster.voters[1][0].start(&cluster.root);
    }
    let (left, right) = tokio::join!(cluster.wait_for_leader(0), cluster.wait_for_leader(1));
    assert_ne!(
        right, 0,
        "remote leader must differ from the CLUSTER SLOTS fallback"
    );
    let leaders = [&cluster.voters[0][left], &cluster.voters[1][right]];
    let slots_reply = cluster.slots_reply([left, right]);

    for (shard, (key, slot, value)) in [
        ("boundary-7280", 8191, "left"),
        ("boundary-3243", 8192, "right"),
    ]
    .into_iter()
    .enumerate()
    {
        let leader = leaders[shard];
        let remote = leaders[1 - shard];
        let other_target = cluster.voters[shard]
            .iter()
            .find(|voter| voter.id != leader.id)
            .unwrap()
            .id;
        for (request, status) in [
            (
                cluster.discovery(leader, shard, leader.id),
                StatusCode::UNAUTHORIZED,
            ),
            (
                cluster
                    .discovery(leader, 1 - shard, leader.id)
                    .bearer_auth(TOKEN),
                StatusCode::CONFLICT,
            ),
            (
                cluster
                    .discovery(leader, shard, other_target)
                    .bearer_auth(TOKEN),
                StatusCode::CONFLICT,
            ),
        ] {
            assert_eq!(
                request.send().await.unwrap().status(),
                status,
                "shard {shard}, voter {}",
                leader.id
            );
        }

        assert_eq!(remote.command(&["CLUSTER", "SLOTS"]).await, slots_reply);
        assert_eq!(leader.command(&["SET", key, value]).await, "+OK\r\n");
        let redirect = format!("-MOVED {slot} {HOST}:{}\r\n", leader.resp);
        assert_eq!(remote.command(&["SET", key, "wrong-shard"]).await, redirect);
        assert_eq!(remote.command(&["GET", key]).await, redirect);
        assert_eq!(
            leader.command(&["GET", key]).await,
            format!("${}\r\n{value}\r\n", value.len())
        );
    }

    let mut stream = TcpStream::connect((HOST, leaders[0].resp)).await.unwrap();
    stream
        .write_all(b"*0\r\n*1\r\n$4\r\nPING\r\n")
        .await
        .unwrap();
    let mut reader = BufReader::new(stream);
    let mut pong = String::new();
    timeout(Duration::from_secs(5), reader.read_line(&mut pong))
        .await
        .expect("subsequent PING response timed out")
        .unwrap();
    assert_eq!(pong, "+PONG\r\n");
}
