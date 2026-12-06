use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use metrics_exporter_prometheus::PrometheusHandle;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

const MAX_REQUEST_BYTES: usize = 8 * 1024;
const READ_TIMEOUT: Duration = Duration::from_secs(5);
const WRITE_TIMEOUT: Duration = Duration::from_secs(5);

pub async fn serve_admin_http(
    addr: SocketAddr,
    prometheus: PrometheusHandle,
    ready: Arc<AtomicBool>,
    cluster_ready: Arc<AtomicBool>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> io::Result<()> {
    let listener = TcpListener::bind(addr).await?;
    serve_admin_listener_with_cluster(listener, prometheus, ready, cluster_ready, &mut shutdown_rx)
        .await
}

pub async fn serve_admin_listener(
    listener: TcpListener,
    prometheus: PrometheusHandle,
    ready: Arc<AtomicBool>,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> io::Result<()> {
    let cluster_ready = Arc::new(AtomicBool::new(true));
    serve_admin_listener_with_cluster(listener, prometheus, ready, cluster_ready, shutdown_rx).await
}

pub async fn serve_admin_listener_with_cluster(
    listener: TcpListener,
    prometheus: PrometheusHandle,
    ready: Arc<AtomicBool>,
    cluster_ready: Arc<AtomicBool>,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> io::Result<()> {
    loop {
        tokio::select! {
            res = listener.accept() => {
                match res {
                    Ok((stream, _peer)) => {
                        let prom = prometheus.clone();
                        let ready = Arc::clone(&ready);
                        let cluster_ready = Arc::clone(&cluster_ready);
                        tokio::spawn(async move {
                            let _ = handle_http_connection(stream, prom, ready, cluster_ready).await;
                        });
                    }
                    Err(e) => {
                        tracing::error!(error = %e, "admin HTTP accept error");
                    }
                }
            }
            changed = shutdown_rx.changed() => {
                if changed.is_err() || *shutdown_rx.borrow() {
                    break;
                }
            }
        }
    }
    Ok(())
}

async fn handle_http_connection(
    mut stream: TcpStream,
    prometheus: PrometheusHandle,
    ready: Arc<AtomicBool>,
    cluster_ready: Arc<AtomicBool>,
) -> io::Result<()> {
    let mut buf = vec![0u8; MAX_REQUEST_BYTES];
    let n = tokio::time::timeout(READ_TIMEOUT, stream.read(&mut buf))
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "admin HTTP read timeout"))??;
    if n == 0 {
        return Ok(());
    }

    let req = std::str::from_utf8(&buf[..n]).unwrap_or("");
    let first_line = req.lines().next().unwrap_or("");
    let mut parts = first_line.split_whitespace();
    let method = parts.next().unwrap_or("");
    let raw_path = parts.next().unwrap_or("/");
    let path = raw_path.split('?').next().unwrap_or(raw_path);

    let (status, content_type, body): (&str, &str, String) = if method != "GET" && method != "HEAD"
    {
        (
            "405 Method Not Allowed",
            "text/plain; charset=utf-8",
            "method not allowed\n".to_string(),
        )
    } else {
        match path {
            "/healthz" => ("200 OK", "text/plain; charset=utf-8", "ok\n".to_string()),
            "/readyz" => {
                if ready.load(Ordering::Acquire) && cluster_ready.load(Ordering::Acquire) {
                    ("200 OK", "text/plain; charset=utf-8", "ready\n".to_string())
                } else {
                    (
                        "503 Service Unavailable",
                        "text/plain; charset=utf-8",
                        "not ready\n".to_string(),
                    )
                }
            }
            "/metrics" => (
                "200 OK",
                "text/plain; version=0.0.4; charset=utf-8",
                prometheus.render(),
            ),
            _ => (
                "404 Not Found",
                "text/plain; charset=utf-8",
                "not found\n".to_string(),
            ),
        }
    };

    let header = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    tokio::time::timeout(WRITE_TIMEOUT, async {
        stream.write_all(header.as_bytes()).await?;
        if method != "HEAD" {
            stream.write_all(body.as_bytes()).await?;
        }
        stream.flush().await
    })
    .await
    .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "admin HTTP write timeout"))?
}

pub fn run_healthcheck(port: u16) -> io::Result<()> {
    use std::io::{Read, Write};
    use std::net::TcpStream as StdTcpStream;

    let addr = SocketAddr::from(([127, 0, 0, 1], port));
    let mut stream = StdTcpStream::connect_timeout(&addr, Duration::from_secs(2))?;
    stream.set_read_timeout(Some(Duration::from_secs(2)))?;
    stream.set_write_timeout(Some(Duration::from_secs(2)))?;
    stream.write_all(b"GET /healthz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")?;
    let mut resp = String::new();
    stream.read_to_string(&mut resp)?;
    if resp.starts_with("HTTP/1.1 200") || resp.starts_with("HTTP/1.0 200") {
        Ok(())
    } else {
        Err(io::Error::other(format!(
            "unhealthy response: {}",
            resp.lines().next().unwrap_or("")
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use metrics_exporter_prometheus::PrometheusBuilder;

    async fn http_get(addr: SocketAddr, path: &str) -> String {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        let req = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
        stream.write_all(req.as_bytes()).await.unwrap();
        let mut out = String::new();
        stream.read_to_string(&mut out).await.unwrap();
        out
    }

    #[tokio::test]
    async fn admin_http_serves_healthz_readyz_and_metrics() {
        let recorder = PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        let ready = Arc::new(AtomicBool::new(false));
        let (shutdown_tx, mut shutdown_rx) = watch::channel(false);

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let ready_server = Arc::clone(&ready);
        let task = tokio::spawn(async move {
            let _ = serve_admin_listener(listener, handle, ready_server, &mut shutdown_rx).await;
        });

        let health = http_get(addr, "/healthz").await;
        assert!(health.starts_with("HTTP/1.1 200 OK"));
        assert!(health.ends_with("\r\n\r\nok\n"));

        let not_ready = http_get(addr, "/readyz").await;
        assert!(not_ready.starts_with("HTTP/1.1 503 Service Unavailable"));

        ready.store(true, Ordering::Release);
        let is_ready = http_get(addr, "/readyz").await;
        assert!(is_ready.starts_with("HTTP/1.1 200 OK"));
        assert!(is_ready.ends_with("\r\n\r\nready\n"));

        let metrics = http_get(addr, "/metrics").await;
        assert!(metrics.starts_with("HTTP/1.1 200 OK"));

        let missing = http_get(addr, "/nope").await;
        assert!(missing.starts_with("HTTP/1.1 404 Not Found"));

        let port = addr.port();
        tokio::task::spawn_blocking(move || run_healthcheck(port))
            .await
            .unwrap()
            .unwrap();

        let _ = shutdown_tx.send(true);
        let _ = task.await;
    }
}
