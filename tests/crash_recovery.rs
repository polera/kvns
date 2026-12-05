use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

fn free_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    listener.local_addr().unwrap().port()
}

fn send_resp(stream: &mut TcpStream, parts: &[&str]) -> String {
    let mut cmd = format!("*{}\r\n", parts.len());
    for p in parts {
        cmd.push_str(&format!("${}\r\n{}\r\n", p.len(), p));
    }
    stream.write_all(cmd.as_bytes()).expect("write RESP");
    let mut buf = [0u8; 4096];
    let n = stream.read(&mut buf).expect("read RESP");
    String::from_utf8_lossy(&buf[..n]).into_owned()
}

fn spawn_kvns(port: u16, metrics_port: u16, data_dir: &std::path::Path, wal_sync: &str) -> Child {
    let bin = env!("CARGO_BIN_EXE_kvns");
    Command::new(bin)
        .env("KVNS_HOST", "127.0.0.1")
        .env("KVNS_PORT", port.to_string())
        .env("KVNS_METRICS_HOST", "127.0.0.1")
        .env("KVNS_METRICS_PORT", metrics_port.to_string())
        .env("KVNS_DATA_DIR", data_dir)
        .env("KVNS_WAL_SYNC", wal_sync)
        .env("KVNS_LOG", "error")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn kvns binary")
}

fn wait_ready(port: u16) -> TcpStream {
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        if let Ok(mut stream) = TcpStream::connect(("127.0.0.1", port)) {
            stream.set_read_timeout(Some(Duration::from_secs(2))).ok();
            stream.set_write_timeout(Some(Duration::from_secs(2))).ok();
            if send_resp(&mut stream, &["PING"]).contains("PONG") {
                return stream;
            }
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    panic!("kvns failed to become ready on port {port}");
}

fn run_sigkill_recovery_for_mode(wal_sync: &str) {
    let unique = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let data_dir = std::env::temp_dir().join(format!("kvns_sigkill_{wal_sync}_{unique}"));
    std::fs::create_dir_all(&data_dir).unwrap();

    let port1 = free_port();
    let metrics1 = free_port();
    let mut child1 = spawn_kvns(port1, metrics1, &data_dir, wal_sync);
    let mut client1 = wait_ready(port1);

    assert_eq!(
        send_resp(&mut client1, &["SET", "orders/k1", "v1"]),
        "+OK\r\n"
    );
    assert_eq!(
        send_resp(&mut client1, &["SET", "orders/k2", "v2"]),
        "+OK\r\n"
    );
    assert_eq!(
        send_resp(&mut client1, &["HSET", "orders/h1", "f", "val"]),
        ":1\r\n"
    );
    assert_eq!(send_resp(&mut client1, &["DEL", "orders/k2"]), ":1\r\n");
    drop(client1);

    child1.kill().expect("SIGKILL child1");
    let _ = child1.wait();

    let port2 = free_port();
    let metrics2 = free_port();
    let mut child2 = spawn_kvns(port2, metrics2, &data_dir, wal_sync);
    let mut client2 = wait_ready(port2);

    assert_eq!(
        send_resp(&mut client2, &["GET", "orders/k1"]),
        "$2\r\nv1\r\n"
    );
    assert_eq!(send_resp(&mut client2, &["GET", "orders/k2"]), "$-1\r\n");
    assert_eq!(
        send_resp(&mut client2, &["HGET", "orders/h1", "f"]),
        "$3\r\nval\r\n"
    );
    drop(client2);

    child2.kill().expect("kill child2");
    let _ = child2.wait();
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[test]
fn sigkill_crash_recovery_buffer() {
    run_sigkill_recovery_for_mode("buffer");
}

#[test]
fn sigkill_crash_recovery_sync_data() {
    run_sigkill_recovery_for_mode("sync_data");
}

#[test]
fn sigkill_crash_recovery_sync_all() {
    run_sigkill_recovery_for_mode("sync_all");
}
