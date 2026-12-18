//! One blocking connection to one broker: TCP or TLS, ApiVersions, SASL, and
//! request/response framing.

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use bytes::{BufMut, Bytes, BytesMut};
use kafka_protocol::messages::{
    ApiKey, ApiVersionsRequest, RequestHeader, ResponseHeader, SaslAuthenticateRequest,
    SaslHandshakeRequest,
};
use kafka_protocol::protocol::{Decodable, Encodable, HeaderVersion, Request, StrBytes};
use rustls::{ClientConfig, ClientConnection, StreamOwned};

use super::errors::kerr;
use super::sasl::Mechanism;

pub const SOFTWARE_NAME: &str = "kafkaclient-ui";
pub const SOFTWARE_VERSION: &str = crate::VERSION;

/// What every broker connection of a cluster needs.
#[derive(Clone)]
pub struct Settings {
    pub client_id: String,
    pub tls: Option<Arc<ClientConfig>>,
    pub sasl: Option<Arc<dyn Mechanism>>,
    pub dial_timeout: Duration,
    pub request_timeout: Duration,
}

enum Stream {
    Plain(TcpStream),
    Tls(Box<StreamOwned<ClientConnection, TcpStream>>),
}

impl Stream {
    fn tcp(&self) -> &TcpStream {
        match self {
            Stream::Plain(s) => s,
            Stream::Tls(s) => &s.sock,
        }
    }
}

impl Read for Stream {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        match self {
            Stream::Plain(s) => s.read(buf),
            Stream::Tls(s) => s.read(buf),
        }
    }
}

impl Write for Stream {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        match self {
            Stream::Plain(s) => s.write(buf),
            Stream::Tls(s) => s.write(buf),
        }
    }
    fn flush(&mut self) -> std::io::Result<()> {
        match self {
            Stream::Plain(s) => s.flush(),
            Stream::Tls(s) => s.flush(),
        }
    }
}

/// Splits "host:port" (or "[v6]:port").
pub fn split_host_port(addr: &str) -> Result<(String, u16)> {
    let addr = addr.trim();
    let (host, port) = if let Some(rest) = addr.strip_prefix('[') {
        let (h, p) = rest
            .split_once("]:")
            .ok_or_else(|| anyhow!("invalid address {addr:?}"))?;
        (h.to_string(), p)
    } else {
        let (h, p) = addr
            .rsplit_once(':')
            .ok_or_else(|| anyhow!("address {addr:?} needs a port, e.g. {addr}:9092"))?;
        (h.to_string(), p)
    };
    let port: u16 = port
        .parse()
        .map_err(|_| anyhow!("invalid port in {addr:?}"))?;
    if host.is_empty() {
        bail!("invalid address {addr:?}");
    }
    Ok((host, port))
}

pub struct BrokerConn {
    stream: Stream,
    corr: i32,
    versions: HashMap<i16, (i16, i16)>,
    pub addr: String,
    pub last_used: Instant,
    /// When the SASL session must be renewed (KIP-368); reconnecting renews it.
    pub reauth_at: Option<Instant>,
    /// Set after an I/O or framing error: the connection must not be reused.
    pub broken: bool,
    client_id: StrBytes,
}

impl BrokerConn {
    pub fn connect(addr: &str, s: &Settings) -> Result<BrokerConn> {
        let (host, port) = split_host_port(addr)?;
        let addrs: Vec<_> = (host.as_str(), port)
            .to_socket_addrs()
            .with_context(|| format!("cannot resolve {host}"))?
            .collect();
        let mut last_err = None;
        let mut tcp = None;
        for a in addrs {
            match TcpStream::connect_timeout(&a, s.dial_timeout) {
                Ok(t) => {
                    tcp = Some(t);
                    break;
                }
                Err(e) => last_err = Some(e),
            }
        }
        let tcp = match tcp {
            Some(t) => t,
            None => {
                let e = last_err
                    .map(|e| e.to_string())
                    .unwrap_or_else(|| "no addresses".into());
                bail!("connect {addr}: {e}");
            }
        };
        tcp.set_nodelay(true).ok();
        tcp.set_read_timeout(Some(s.request_timeout)).ok();
        tcp.set_write_timeout(Some(s.request_timeout)).ok();
        let stream = match &s.tls {
            None => Stream::Plain(tcp),
            Some(cfg) => {
                let conn = ClientConnection::new(cfg.clone(), super::tls::server_name(&host)?)?;
                let mut st = StreamOwned::new(conn, tcp);
                // Complete the handshake now so certificate errors are clear.
                while st.conn.is_handshaking() {
                    st.conn
                        .complete_io(&mut st.sock)
                        .map_err(|e| tls_error(addr, e))?;
                }
                Stream::Tls(Box::new(st))
            }
        };
        let mut c = BrokerConn {
            stream,
            corr: 0,
            versions: HashMap::new(),
            addr: addr.to_string(),
            last_used: Instant::now(),
            reauth_at: None,
            broken: false,
            client_id: StrBytes::from_string(s.client_id.clone()),
        };
        c.api_versions(s)
            .with_context(|| format!("broker {addr}"))?;
        if let Some(m) = &s.sasl {
            c.authenticate(m.as_ref(), &host, s)
                .with_context(|| format!("SASL authentication with {addr}"))?;
        }
        Ok(c)
    }

    pub fn all_versions(&self) -> &HashMap<i16, (i16, i16)> {
        &self.versions
    }

    /// Chooses the highest version both sides support, capped at `cap`.
    pub fn version<R: Request>(&self, cap: i16) -> Result<i16> {
        let ours = R::VERSIONS;
        let (bmin, bmax) =
            self.versions.get(&R::KEY).copied().ok_or_else(|| {
                anyhow!("the broker does not support the {} API", api_name(R::KEY))
            })?;
        let v = bmax.min(ours.max).min(cap);
        if v < bmin.max(ours.min) {
            bail!(
                "the broker's {} API versions ({bmin}-{bmax}) are not supported",
                api_name(R::KEY)
            );
        }
        Ok(v)
    }

    /// Sends a request with the best common version (at most `cap`).
    pub fn send<R: Request>(&mut self, req: &R, cap: i16) -> Result<R::Response> {
        let v = self.version::<R>(cap)?;
        self.send_version(req, v)
    }

    pub fn send_version<R: Request>(&mut self, req: &R, version: i16) -> Result<R::Response> {
        let mut body = self.roundtrip::<R>(req, version)?;
        R::Response::decode(&mut body, version).map_err(|e| {
            self.broken = true;
            anyhow!("decode {} response: {e}", api_name(R::KEY))
        })
    }

    /// Changes the socket read timeout (e.g. for a long-poll fetch).
    pub fn set_read_timeout(&self, d: Duration) {
        self.stream.tcp().set_read_timeout(Some(d)).ok();
    }

    fn roundtrip<R: Request>(&mut self, req: &R, version: i16) -> Result<Bytes> {
        self.corr = self.corr.wrapping_add(1);
        let corr = self.corr;
        let mut buf = BytesMut::with_capacity(256);
        buf.put_i32(0); // size, patched below
        let header = RequestHeader::default()
            .with_request_api_key(R::KEY)
            .with_request_api_version(version)
            .with_correlation_id(corr)
            .with_client_id(Some(self.client_id.clone()));
        let hv = ApiKey::try_from(R::KEY)
            .map_err(|_| anyhow!("unknown api key"))?
            .request_header_version(version);
        header.encode(&mut buf, hv)?;
        req.encode(&mut buf, version)?;
        let len = (buf.len() - 4) as i32;
        buf[0..4].copy_from_slice(&len.to_be_bytes());
        let res = self.write_read(&buf);
        let mut resp = match res {
            Ok(b) => b,
            Err(e) => {
                self.broken = true;
                return Err(e);
            }
        };
        let rh = ResponseHeader::decode(&mut resp, R::Response::header_version(version)).map_err(
            |e| {
                self.broken = true;
                anyhow!("decode response header: {e}")
            },
        )?;
        if rh.correlation_id != corr {
            self.broken = true;
            bail!(
                "correlation id mismatch (got {}, want {corr})",
                rh.correlation_id
            );
        }
        self.last_used = Instant::now();
        Ok(resp)
    }

    fn write_read(&mut self, frame: &[u8]) -> Result<Bytes> {
        self.stream
            .write_all(frame)
            .map_err(|e| io_error(&self.addr, e))?;
        self.stream.flush().map_err(|e| io_error(&self.addr, e))?;
        let mut size = [0u8; 4];
        self.stream
            .read_exact(&mut size)
            .map_err(|e| io_error(&self.addr, e))?;
        let n = i32::from_be_bytes(size);
        if !(0..=256 << 20).contains(&n) {
            bail!(
                "invalid response size {n} from {} (is the security protocol right?)",
                self.addr
            );
        }
        let mut data = vec![0u8; n as usize];
        self.stream
            .read_exact(&mut data)
            .map_err(|e| io_error(&self.addr, e))?;
        Ok(Bytes::from(data))
    }

    fn api_versions(&mut self, _s: &Settings) -> Result<()> {
        let req = ApiVersionsRequest::default()
            .with_client_software_name(StrBytes::from_static_str(SOFTWARE_NAME))
            .with_client_software_version(StrBytes::from_static_str(SOFTWARE_VERSION));
        let mut body = self.roundtrip::<ApiVersionsRequest>(&req, 3)?;
        let raw = body.clone();
        let resp = match kafka_protocol::messages::ApiVersionsResponse::decode(&mut body, 3) {
            Ok(r) if r.error_code == 0 => r,
            _ => {
                // An old broker answers with a v0 response.
                let mut b = raw;
                let r = kafka_protocol::messages::ApiVersionsResponse::decode(&mut b, 0).map_err(
                    |e| {
                        anyhow!(
                            "unexpected ApiVersions response ({e}); is the security protocol right?"
                        )
                    },
                )?;
                if r.error_code != 0 && r.api_keys.is_empty() {
                    bail!("ApiVersions failed: {}", kerr(r.error_code));
                }
                r
            }
        };
        self.versions = resp
            .api_keys
            .iter()
            .map(|k| (k.api_key, (k.min_version, k.max_version)))
            .collect();
        Ok(())
    }

    fn authenticate(&mut self, m: &dyn Mechanism, host: &str, _s: &Settings) -> Result<()> {
        let hs = SaslHandshakeRequest::default()
            .with_mechanism(StrBytes::from_string(m.name().to_string()));
        let hv = self.version::<SaslHandshakeRequest>(1)?;
        let resp = self.send_version(&hs, hv)?;
        if resp.error_code != 0 {
            let offered: Vec<_> = resp
                .mechanisms
                .iter()
                .map(|s| s.as_str().to_string())
                .collect();
            bail!(
                "the broker does not accept {} (it offers: {})",
                m.name(),
                offered.join(", ")
            );
        }
        let mut session = m.start(host)?;
        let mut msg = session.first()?;
        let av = self.version::<SaslAuthenticateRequest>(2)?;
        loop {
            let req = SaslAuthenticateRequest::default().with_auth_bytes(Bytes::from(msg));
            let r = self.send_version(&req, av)?;
            if r.error_code != 0 {
                let detail = r
                    .error_message
                    .as_ref()
                    .map(|s| s.as_str().to_string())
                    .unwrap_or_default();
                bail!(
                    "{}{}",
                    kerr(r.error_code),
                    if detail.is_empty() {
                        String::new()
                    } else {
                        format!(": {detail}")
                    }
                );
            }
            if r.session_lifetime_ms > 0 {
                let ms = (r.session_lifetime_ms as f64 * 0.85) as u64;
                self.reauth_at = Some(Instant::now() + Duration::from_millis(ms));
            }
            match session.next(&r.auth_bytes)? {
                Some(next) => msg = next,
                None => break,
            }
        }
        Ok(())
    }
}

fn io_error(addr: &str, e: std::io::Error) -> anyhow::Error {
    use std::io::ErrorKind::*;
    match e.kind() {
        TimedOut | WouldBlock => anyhow!("{addr}: timed out waiting for the broker"),
        UnexpectedEof | ConnectionReset | ConnectionAborted => anyhow!(
            "{addr}: the broker closed the connection (check the security protocol, SASL settings and ACLs)"
        ),
        _ => anyhow!("{addr}: {e}"),
    }
}

fn tls_error(addr: &str, e: std::io::Error) -> anyhow::Error {
    let msg = e.to_string();
    if msg.contains("UnknownIssuer") || msg.contains("certificate") {
        anyhow!(
            "{addr}: TLS: {msg} (TLS certificate not trusted: set the CA certificate, or enable skip verify for testing)"
        )
    } else if msg.contains("InvalidContentType") || msg.contains("corrupt message") {
        anyhow!(
            "{addr}: TLS handshake failed: {msg} (the listener may not use TLS: try PLAINTEXT or SASL_PLAINTEXT)"
        )
    } else {
        anyhow!("{addr}: TLS: {msg}")
    }
}

pub fn api_name(key: i16) -> String {
    ApiKey::try_from(key)
        .map(|k| format!("{k:?}"))
        .unwrap_or_else(|_| format!("api {key}"))
}
