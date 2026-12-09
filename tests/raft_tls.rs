use std::fs::File;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const TLS_CA: &str = "KVNS_RAFT_TLS_CA";
const TLS_CERT: &str = "KVNS_RAFT_TLS_CERT";
const TLS_KEY: &str = "KVNS_RAFT_TLS_KEY";
const PROBE_TIMEOUT: Duration = Duration::from_millis(500);

struct Workspace(PathBuf);

impl Workspace {
    fn new(name: &str) -> Self {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let root =
            std::env::temp_dir().join(format!("kvns-raft-tls-{name}-{}-{now}", std::process::id()));
        std::fs::create_dir(&root).unwrap();
        Self(root)
    }

    fn openssl(&self, args: &[&str]) {
        let output = Command::new("openssl")
            .current_dir(&self.0)
            .args(args)
            .output()
            .expect("run openssl");
        assert!(
            output.status.success(),
            "openssl {args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    fn ca(&self, name: &str) {
        std::fs::write(self.0.join("ca.conf"), "[req]\ndistinguished_name=dn\nx509_extensions=ca\n[dn]\n[ca]\nbasicConstraints=critical,CA:TRUE\nkeyUsage=critical,keyCertSign,cRLSign\n").unwrap();
        self.openssl(&[
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-sha256",
            "-nodes",
            "-days",
            "1",
            "-config",
            "ca.conf",
            "-subj",
            &format!("/CN=kvns-{name}"),
            "-keyout",
            &format!("{name}.key"),
            "-out",
            &format!("{name}.pem"),
        ]);
    }

    fn certificate(&self, name: &str, ca: &str, san: &str) {
        let key = format!("{name}.key");
        let request = format!("{name}.csr");
        let extensions = format!("{name}.ext");
        std::fs::write(
            self.0.join(&extensions),
            format!("basicConstraints=critical,CA:FALSE\nextendedKeyUsage=serverAuth\nsubjectAltName={san}\n"),
        ).unwrap();
        self.openssl(&[
            "req",
            "-newkey",
            "rsa:2048",
            "-sha256",
            "-nodes",
            "-config",
            "ca.conf",
            "-subj",
            &format!("/CN={name}"),
            "-keyout",
            &key,
            "-out",
            &request,
        ]);
        self.openssl(&[
            "x509",
            "-req",
            "-sha256",
            "-days",
            "1",
            "-in",
            &request,
            "-CA",
            &format!("{ca}.pem"),
            "-CAkey",
            &format!("{ca}.key"),
            "-CAcreateserial",
            "-extfile",
            &extensions,
            "-out",
            &format!("{name}.pem"),
        ]);
    }
}

impl Drop for Workspace {
    fn drop(&mut self) {
        std::fs::remove_dir_all(&self.0).ok();
    }
}

struct Node {
    id: usize,
    resp: SocketAddr,
    rpc: SocketAddr,
    metrics: SocketAddr,
    child: Option<Child>,
}

impl Node {
    fn command(&self, root: &Path) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_kvns"));
        command
            .env_clear()
            .env("KVNS_HOST", "127.0.0.1")
            .env("KVNS_PORT", self.resp.port().to_string())
            .env("KVNS_METRICS_HOST", "127.0.0.1")
            .env("KVNS_METRICS_PORT", self.metrics.port().to_string())
            .env("KVNS_DATA_DIR", root.join(self.id.to_string()))
            .env("KVNS_CLUSTER_ENABLED", "true")
            .env("KVNS_RAFT_CONFIG", root.join("layout.json"))
            .env("KVNS_RAFT_NODE_ID", self.id.to_string())
            .env("KVNS_RAFT_LISTEN", self.rpc.to_string())
            .env(
                "KVNS_RAFT_TOKEN",
                "integration-test-secret-12345678901234567890",
            )
            .env("KVNS_LOG", "warn");
        command
    }

    fn log(&self, root: &Path) -> PathBuf {
        root.join(format!("node-{}.log", self.id))
    }

    fn spawn(&mut self, root: &Path, command: &mut Command) {
        assert!(self.child.is_none());
        let log = File::options()
            .create(true)
            .append(true)
            .open(self.log(root))
            .unwrap();
        let errors = log.try_clone().unwrap();
        self.child = Some(
            command
                .stdout(Stdio::from(log))
                .stderr(Stdio::from(errors))
                .spawn()
                .unwrap(),
        );
    }

    fn start(&mut self, root: &Path, certificate: &str) {
        self.spawn(
            root,
            self.command(root)
                .env(TLS_CA, root.join("trusted.pem"))
                .env(TLS_CERT, root.join(format!("{certificate}.pem")))
                .env(TLS_KEY, root.join(format!("{certificate}.key"))),
        );
    }

    fn stop(&mut self) {
        if let Some(mut child) = self.child.take() {
            child.kill().ok();
            child.wait().expect("reap HTTPS Raft voter");
        }
    }

    fn call(&self, args: &[&str], timeout: Duration) -> io::Result<String> {
        let mut request = format!("*{}\r\n", args.len());
        for arg in args {
            request.push_str(&format!("${}\r\n{arg}\r\n", arg.len()));
        }
        let mut reader = send(self.resp, request.as_bytes(), timeout)?;
        let mut reply = String::new();
        if reader.read_line(&mut reply)? == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        if let Some(len) = reply
            .strip_prefix('$')
            .and_then(|len| len.trim_end().parse::<usize>().ok())
        {
            let mut bytes = vec![0; len + 2];
            reader.read_exact(&mut bytes)?;
            reply.push_str(&String::from_utf8(bytes).map_err(io::Error::other)?);
        }
        Ok(reply)
    }

    fn ready(&self) -> io::Result<bool> {
        let mut reader = send(
            self.metrics,
            b"GET /readyz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
            PROBE_TIMEOUT,
        )?;
        let mut status = String::new();
        reader.read_line(&mut status)?;
        match status.split_whitespace().nth(1) {
            Some("200") => Ok(true),
            Some("503") => Ok(false),
            _ => Err(io::Error::other(format!(
                "unexpected readiness response: {status:?}"
            ))),
        }
    }
}

struct Cluster {
    root: Workspace,
    nodes: [Node; 3],
}

impl Cluster {
    fn new(root: Workspace) -> Self {
        let listeners: [_; 9] = std::array::from_fn(|_| TcpListener::bind("127.0.0.1:0").unwrap());
        let mut addresses = listeners
            .iter()
            .map(|listener| listener.local_addr().unwrap());
        let nodes = std::array::from_fn(|index| Node {
            id: index + 1,
            resp: addresses.next().unwrap(),
            rpc: addresses.next().unwrap(),
            metrics: addresses.next().unwrap(),
            child: None,
        });
        let voters: serde_json::Map<_, _> = nodes.iter().map(|node| {
            (node.id.to_string(), serde_json::json!({"resp": node.resp.to_string(), "rpc": format!("https://{}", node.rpc)}))
        }).collect();
        let layout = serde_json::json!({
            "cluster_id": "raft-tls-integration",
            "shards": [{"start": 0, "end": 16383, "voters": voters}],
        });
        std::fs::write(root.0.join("layout.json"), layout.to_string()).unwrap();
        Self { root, nodes }
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        for node in &mut self.nodes {
            node.stop();
            if std::thread::panicking()
                && let Ok(log) = std::fs::read_to_string(node.log(&self.root.0))
            {
                eprintln!("voter {}:\n{log}", node.id);
            }
        }
    }
}

fn send(addr: SocketAddr, bytes: &[u8], timeout: Duration) -> io::Result<BufReader<TcpStream>> {
    let mut stream = TcpStream::connect_timeout(&addr, timeout)?;
    stream.set_read_timeout(Some(timeout))?;
    stream.set_write_timeout(Some(timeout))?;
    stream.write_all(bytes)?;
    Ok(BufReader::new(stream))
}

fn wait_for<T>(description: &str, mut condition: impl FnMut() -> Option<T>) -> T {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if let Some(result) = condition() {
            return result;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for {description}"
        );
        std::thread::sleep(Duration::from_millis(75));
    }
}

fn openssl_available() -> bool {
    Command::new("openssl")
        .arg("version")
        .output()
        .is_ok_and(|output| output.status.success())
}

#[test]
fn https_quorum_requires_trusted_certificates_with_matching_names() {
    if !openssl_available() {
        eprintln!("openssl is unavailable; skipping Raft TLS quorum test");
        return;
    }
    let root = Workspace::new("quorum");
    root.ca("trusted");
    root.ca("rogue");
    for name in ["node-1", "node-2", "node-3"] {
        root.certificate(name, "trusted", "IP:127.0.0.1");
    }
    root.certificate("untrusted", "rogue", "IP:127.0.0.1");
    root.certificate("wrong-name", "trusted", "DNS:wrong.invalid");

    let mut cluster = Cluster::new(root);
    for (node, certificate) in cluster
        .nodes
        .iter_mut()
        .zip(["node-1", "untrusted", "wrong-name"])
    {
        node.start(&cluster.root.0, certificate);
    }
    wait_for("all three RESP listeners", || {
        cluster
            .nodes
            .iter()
            .all(|node| {
                node.call(&["PING"], PROBE_TIMEOUT)
                    .is_ok_and(|reply| reply == "+PONG\r\n")
            })
            .then_some(())
    });
    let deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < deadline {
        for node in &cluster.nodes {
            assert!(
                !node.ready().expect("readiness response"),
                "voter {} formed quorum with an invalid peer certificate",
                node.id
            );
        }
        std::thread::sleep(Duration::from_millis(75));
    }
    let reply = cluster.nodes[0]
        .call(&["SET", "rejected", "no-quorum"], Duration::from_secs(5))
        .unwrap();
    assert!(
        reply.starts_with("-CLUSTERDOWN ") || reply.starts_with("-TRYAGAIN "),
        "{reply:?}"
    );

    cluster.nodes[1].stop();
    cluster.nodes[1].start(&cluster.root.0, "node-2");
    let leader = wait_for("a committed write with two valid peers", || {
        cluster.nodes[..2].iter().position(|node| {
            node.call(&["SET", "tls-key", "replicated"], PROBE_TIMEOUT)
                .is_ok_and(|reply| reply == "+OK\r\n")
        })
    });
    cluster.nodes[2].stop();
    cluster.nodes[2].start(&cluster.root.0, "node-3");
    wait_for("all three valid HTTPS peers to become ready", || {
        cluster
            .nodes
            .iter()
            .all(|node| node.ready().unwrap_or(false))
            .then_some(())
    });

    cluster.nodes[leader].stop();
    wait_for(
        "a new leader to read the committed value over the HTTPS quorum",
        || {
            cluster.nodes.iter().enumerate().find_map(|(index, node)| {
                (index != leader
                    && node
                        .call(&["GET", "tls-key"], PROBE_TIMEOUT)
                        .is_ok_and(|reply| reply == "$10\r\nreplicated\r\n"))
                .then_some(())
            })
        },
    );
}

#[test]
fn https_startup_rejects_incomplete_tls_configuration() {
    let root = Workspace::new("startup");
    let missing_settings: &[_] = if openssl_available() {
        root.ca("trusted");
        root.certificate("node-1", "trusted", "IP:127.0.0.1");
        &[TLS_CA, TLS_CERT, TLS_KEY]
    } else {
        &[TLS_CA]
    };
    let mut cluster = Cluster::new(root);
    let root = &cluster.root.0;
    let node = &mut cluster.nodes[0];
    for &missing in missing_settings {
        let mut command = node.command(root);
        command
            .env(TLS_CA, root.join("trusted.pem"))
            .env(TLS_CERT, root.join("node-1.pem"))
            .env(TLS_KEY, root.join("node-1.key"))
            .env_remove(missing);
        let log = node.log(root);
        File::create(&log).unwrap();
        node.spawn(root, &mut command);
        let status = wait_for(&format!("startup rejection without {missing}"), || {
            node.child.as_mut().unwrap().try_wait().unwrap()
        });
        node.stop();
        let log = std::fs::read_to_string(log).unwrap();
        assert!(
            !status.success(),
            "server accepted configuration missing {missing}: {log}"
        );
        assert!(
            log.contains(missing),
            "startup error did not identify {missing}: {log}"
        );
    }
}
