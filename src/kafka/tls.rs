//! rustls configuration for broker and Schema Registry connections.

use std::io::BufReader;
use std::sync::Arc;

use anyhow::{Context, Result, anyhow, bail};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use rustls::{ClientConfig, DigitallySignedStruct, RootCertStore, SignatureScheme};

use crate::config::Tls;

fn read_pem(pem: &str, file: &str, resolve: &dyn Fn(&str) -> String) -> Result<Option<Vec<u8>>> {
    if !pem.trim().is_empty() {
        return Ok(Some(pem.as_bytes().to_vec()));
    }
    if file.is_empty() {
        return Ok(None);
    }
    let p = resolve(file);
    std::fs::read(&p)
        .map(Some)
        .with_context(|| format!("read {file}"))
}

/// The ring crypto provider: pure Rust plus a little C, no extra build
/// tools. (aws-lc-rs would add post-quantum key exchange but needs NASM.)
#[allow(deprecated)]
pub fn ring_provider() -> rustls::crypto::CryptoProvider {
    rustls::crypto::ring::default_provider()
}

fn provider() -> Arc<rustls::crypto::CryptoProvider> {
    Arc::new(ring_provider())
}

/// Builds a client TLS config. Without a CA, the Windows certificate store
/// and the Mozilla roots are trusted.
pub fn client_config(t: &Tls, resolve: &dyn Fn(&str) -> String) -> Result<Arc<ClientConfig>> {
    let builder = ClientConfig::builder_with_provider(provider())
        .with_protocol_versions(&[&rustls::version::TLS13, &rustls::version::TLS12])?;
    let builder = if t.insecure_skip_verify {
        builder
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(NoVerify(provider())))
    } else {
        let mut roots = RootCertStore::empty();
        if let Some(ca) = read_pem(&t.ca_pem, &t.ca_file, resolve)? {
            let mut n = 0;
            for c in rustls_pemfile::certs(&mut BufReader::new(&ca[..])) {
                roots
                    .add(c.context("CA certificate")?)
                    .context("CA certificate")?;
                n += 1;
            }
            if n == 0 {
                bail!("CA certificate: no valid PEM certificates found");
            }
        } else {
            let native = rustls_native_certs::load_native_certs();
            for c in native.certs {
                let _ = roots.add(c);
            }
            roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        }
        builder.with_root_certificates(roots)
    };
    let cert = read_pem(&t.cert_pem, &t.cert_file, resolve)?;
    let key = read_pem(t.key_pem.as_str(), &t.key_file, resolve)?;
    let cfg = match (cert, key) {
        (None, None) => builder.with_no_client_auth(),
        (Some(cert), Some(key)) => {
            let chain: Vec<CertificateDer<'static>> =
                rustls_pemfile::certs(&mut BufReader::new(&cert[..]))
                    .collect::<std::result::Result<_, _>>()
                    .context("client certificate")?;
            if chain.is_empty() {
                bail!("client certificate: no PEM certificate found");
            }
            let key: PrivateKeyDer<'static> = rustls_pemfile::private_key(&mut BufReader::new(
                &key[..],
            ))
            .context("client key")?
            .ok_or_else(|| {
                anyhow!("client key: no PEM private key found (encrypted keys are not supported)")
            })?;
            builder
                .with_client_auth_cert(chain, key)
                .context("client certificate")?
        }
        _ => bail!("client certificate and key must both be set"),
    };
    Ok(Arc::new(cfg))
}

pub fn server_name(host: &str) -> Result<ServerName<'static>> {
    ServerName::try_from(host.to_string()).map_err(|_| anyhow!("invalid TLS server name {host:?}"))
}

/// Accepts any server certificate (the user opted in for testing).
#[derive(Debug)]
struct NoVerify(Arc<rustls::crypto::CryptoProvider>);

impl ServerCertVerifier for NoVerify {
    fn verify_server_cert(
        &self,
        _: &CertificateDer<'_>,
        _: &[CertificateDer<'_>],
        _: &ServerName<'_>,
        _: &[u8],
        _: UnixTime,
    ) -> std::result::Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }
    fn verify_tls12_signature(
        &self,
        m: &[u8],
        c: &CertificateDer<'_>,
        d: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(m, c, d, &self.0.signature_verification_algorithms)
    }
    fn verify_tls13_signature(
        &self,
        m: &[u8],
        c: &CertificateDer<'_>,
        d: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(m, c, d, &self.0.signature_verification_algorithms)
    }
    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.signature_verification_algorithms.supported_schemes()
    }
}
