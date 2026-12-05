use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use parking_lot::RwLock;
use tokio_rustls::TlsAcceptor;
use tokio_rustls::rustls::ServerConfig;
use tokio_rustls::rustls::pki_types::pem::{Error as PemError, PemObject};
use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer};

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
