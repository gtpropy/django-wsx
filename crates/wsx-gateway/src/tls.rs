//! TLS termination (rustls). Certificates can be reloaded without dropping connections.

use std::io;
use std::sync::{Arc, RwLock};

use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::version::{TLS12, TLS13};
use rustls::ServerConfig;
use tokio_rustls::TlsAcceptor;

#[derive(Debug, Clone)]
pub struct TlsSettings {
    pub cert: String,
    pub key: String,
    /// Refuse TLS 1.2 and older.
    pub min_tls13: bool,
}

fn invalid(msg: String) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg)
}

pub fn load(s: &TlsSettings) -> io::Result<TlsAcceptor> {
    let certs: Vec<CertificateDer<'static>> =
        rustls_pemfile::certs(&mut io::BufReader::new(std::fs::File::open(&s.cert)?))
            .collect::<Result<_, _>>()
            .map_err(|e| invalid(format!("{}: {e}", s.cert)))?;
    if certs.is_empty() {
        return Err(invalid(format!("{}: no certificates found", s.cert)));
    }
    let key: PrivateKeyDer<'static> =
        rustls_pemfile::private_key(&mut io::BufReader::new(std::fs::File::open(&s.key)?))
            .map_err(|e| invalid(format!("{}: {e}", s.key)))?
            .ok_or_else(|| invalid(format!("{}: no private key found", s.key)))?;
    let versions: &[&'static rustls::SupportedProtocolVersion] = if s.min_tls13 {
        &[&TLS13]
    } else {
        &[&TLS13, &TLS12]
    };
    let mut cfg =
        ServerConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
            .with_protocol_versions(versions)
            .map_err(|e| invalid(e.to_string()))?
            .with_no_client_auth()
            .with_single_cert(certs, key)
            .map_err(|e| invalid(format!("certificate and key do not match: {e}")))?;
    cfg.alpn_protocols = vec![b"http/1.1".to_vec()];
    Ok(TlsAcceptor::from(Arc::new(cfg)))
}

/// The live acceptor; `reload` swaps it atomically, existing connections keep their session.
pub struct Tls {
    settings: TlsSettings,
    acceptor: RwLock<TlsAcceptor>,
}

impl Tls {
    pub fn new(settings: TlsSettings) -> io::Result<Arc<Tls>> {
        let acceptor = load(&settings)?;
        Ok(Arc::new(Tls {
            settings,
            acceptor: RwLock::new(acceptor),
        }))
    }

    pub fn acceptor(&self) -> TlsAcceptor {
        self.acceptor.read().unwrap().clone()
    }

    /// Re-read the certificate and key. On failure the previous certificate stays in use.
    pub fn reload(&self) -> io::Result<()> {
        let fresh = load(&self.settings)?;
        *self.acceptor.write().unwrap() = fresh;
        Ok(())
    }
}

/// Client side of a TLS link between gateways: verify the peer against our own CA, by name.
pub fn connector(ca_path: &str) -> io::Result<tokio_rustls::TlsConnector> {
    let mut roots = rustls::RootCertStore::empty();
    let certs: Vec<CertificateDer<'static>> =
        rustls_pemfile::certs(&mut io::BufReader::new(std::fs::File::open(ca_path)?))
            .collect::<Result<_, _>>()
            .map_err(|e| invalid(format!("{ca_path}: {e}")))?;
    let (added, _) = roots.add_parsable_certificates(certs);
    if added == 0 {
        return Err(invalid(format!("{ca_path}: no usable CA certificates")));
    }
    let cfg = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_protocol_versions(&[&TLS13, &TLS12])
    .map_err(|e| invalid(e.to_string()))?
    .with_root_certificates(roots)
    .with_no_client_auth();
    Ok(tokio_rustls::TlsConnector::from(Arc::new(cfg)))
}
