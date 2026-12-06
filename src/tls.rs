use std::io;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use parking_lot::RwLock;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;
use tokio_rustls::rustls::pki_types::pem::{Error as PemError, PemObject};
use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use tokio_rustls::rustls::{ClientConfig, RootCertStore, ServerConfig};
use tokio_rustls::{TlsAcceptor, TlsConnector};

fn pem_err_to_io(err: PemError) -> io::Error {
    match err {
        PemError::Io(io_err) => io_err,
        other => io::Error::new(io::ErrorKind::InvalidData, other.to_string()),
    }
}

pub fn load_tls_acceptor(cert_path: &Path, key_path: &Path) -> io::Result<TlsAcceptor> {
    let certs = CertificateDer::pem_file_iter(cert_path)
        .map_err(pem_err_to_io)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(pem_err_to_io)?;
    if certs.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "no certificates found in TLS certificate file",
        ));
    }

    let key = PrivateKeyDer::from_pem_file(key_path).map_err(pem_err_to_io)?;

    let config = ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;

    Ok(TlsAcceptor::from(Arc::new(config)))
}

pub struct ReloadableTlsAcceptor {
    cert_path: PathBuf,
    key_path: PathBuf,
    inner: RwLock<TlsAcceptor>,
}

impl ReloadableTlsAcceptor {
    pub fn new(cert_path: PathBuf, key_path: PathBuf) -> io::Result<Self> {
        let acceptor = load_tls_acceptor(&cert_path, &key_path)?;
        Ok(Self {
            cert_path,
            key_path,
            inner: RwLock::new(acceptor),
        })
    }

    pub fn acceptor(&self) -> TlsAcceptor {
        self.inner.read().clone()
    }

    pub fn reload(&self) -> io::Result<()> {
        let next = load_tls_acceptor(&self.cert_path, &self.key_path)?;
        *self.inner.write() = next;
        Ok(())
    }
}

pub enum InterNodeStream {
    Plain(TcpStream),
    Tls(Box<tokio_rustls::client::TlsStream<TcpStream>>),
}

impl AsyncRead for InterNodeStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match self.get_mut() {
            InterNodeStream::Plain(s) => Pin::new(s).poll_read(cx, buf),
            InterNodeStream::Tls(s) => Pin::new(s.as_mut()).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for InterNodeStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            InterNodeStream::Plain(s) => Pin::new(s).poll_write(cx, buf),
            InterNodeStream::Tls(s) => Pin::new(s.as_mut()).poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            InterNodeStream::Plain(s) => Pin::new(s).poll_flush(cx),
            InterNodeStream::Tls(s) => Pin::new(s.as_mut()).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            InterNodeStream::Plain(s) => Pin::new(s).poll_shutdown(cx),
            InterNodeStream::Tls(s) => Pin::new(s.as_mut()).poll_shutdown(cx),
        }
    }
}

pub fn build_tls_connector(ca_cert_path: &Path) -> io::Result<TlsConnector> {
    let mut roots = RootCertStore::empty();
    let certs = CertificateDer::pem_file_iter(ca_cert_path)
        .map_err(pem_err_to_io)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(pem_err_to_io)?;
    if certs.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "no CA certificates found in KVNS_INTERNODE_CA_CERT",
        ));
    }
    for cert in certs {
        roots
            .add(cert)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
    }
    let config = ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    Ok(TlsConnector::from(Arc::new(config)))
}

pub async fn connect_internode(host: &str, port: u16) -> io::Result<InterNodeStream> {
    let stream = TcpStream::connect((host, port)).await?;
    let _ = stream.set_nodelay(true);
    let tls_enabled = std::env::var("KVNS_INTERNODE_TLS")
        .ok()
        .map(|s| matches!(s.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
        .unwrap_or(false);
    if !tls_enabled {
        return Ok(InterNodeStream::Plain(stream));
    }
    let ca_path = std::env::var("KVNS_INTERNODE_CA_CERT")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "KVNS_INTERNODE_TLS requires KVNS_INTERNODE_CA_CERT",
            )
        })?;
    let connector = build_tls_connector(Path::new(&ca_path))?;
    let server_name = ServerName::try_from(host.to_string())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "invalid TLS server name"))?;
    let tls_stream = connector.connect(server_name, stream).await?;
    Ok(InterNodeStream::Tls(Box::new(tls_stream)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn missing_cert_file_returns_not_found() {
        let err = load_tls_acceptor(
            Path::new("/nonexistent/kvns/cert.pem"),
            Path::new("/nonexistent/kvns/key.pem"),
        )
        .err()
        .expect("missing files should fail");
        assert_eq!(err.kind(), io::ErrorKind::NotFound);
    }

    #[test]
    fn reloadable_acceptor_returns_not_found_on_missing_files() {
        let err = ReloadableTlsAcceptor::new(
            PathBuf::from("/nonexistent/kvns/cert.pem"),
            PathBuf::from("/nonexistent/kvns/key.pem"),
        )
        .err()
        .expect("missing files should fail");
        assert_eq!(err.kind(), io::ErrorKind::NotFound);
    }
}
