//! A Confluent-compatible Schema Registry client with caching, and Avro /
//! Protobuf / JSON Schema serializers. The app never registers a schema on
//! its own: only the Schemas page writes to the registry, on request.

mod avro;
mod jsonschema;
mod protobuf;

use std::collections::HashMap;
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Result, anyhow, bail};
use base64::Engine;
use serde::{Deserialize, Serialize};

use crate::config::Cluster;

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct Reference {
    pub name: String,
    pub subject: String,
    pub version: i32,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
#[serde(default, rename_all = "camelCase")]
pub struct Schema {
    pub id: i32,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub subject: String,
    #[serde(skip_serializing_if = "is_zero")]
    pub version: i32,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub schema_type: String,
    pub schema: String,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub references: Vec<Reference>,
}
fn is_zero(n: &i32) -> bool {
    *n == 0
}

impl Schema {
    /// AVRO (the registry's default), PROTOBUF or JSON.
    pub fn kind(&self) -> &str {
        if self.schema_type.is_empty() {
            "AVRO"
        } else {
            &self.schema_type
        }
    }
}

/// A registry HTTP error.
#[derive(Debug)]
pub struct RegError {
    pub status: u16,
    pub message: String,
}

impl std::fmt::Display for RegError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.message.is_empty() {
            write!(f, "schema registry: HTTP {}", self.status)
        } else {
            write!(
                f,
                "schema registry: {} (HTTP {})",
                self.message, self.status
            )
        }
    }
}
impl std::error::Error for RegError {}

pub fn is_not_found(e: &anyhow::Error) -> bool {
    e.downcast_ref::<RegError>()
        .is_some_and(|r| r.status == 404)
}

/// Decoded wire-format data.
pub struct DecodedWire {
    pub text: String,
    pub schema_type: String,
    /// Protobuf message name.
    pub info: String,
}

/// A compiled schema that can turn payloads into JSON text and back.
pub trait Codec: Send + Sync {
    fn decode(&self, payload: &[u8]) -> Result<(String, String)>;
    fn encode(&self, text: &str, message: &str) -> Result<Vec<u8>>;
    /// Protobuf message names (empty for other types).
    fn messages(&self) -> Vec<String> {
        vec![]
    }
}

/// A once-per-key cache entry shared by concurrent callers.
struct Entry<T> {
    value: Mutex<Option<(std::result::Result<T, String>, Instant)>>,
    ready: Condvar,
}

impl<T: Clone> Entry<T> {
    fn new() -> Arc<Self> {
        Arc::new(Entry {
            value: Mutex::new(None),
            ready: Condvar::new(),
        })
    }
}

/// Errors are remembered for this long.
const NEGATIVE_TTL: Duration = Duration::from_secs(60);

struct Cache<T> {
    map: Mutex<HashMap<String, Arc<Entry<T>>>>,
}

impl<T: Clone> Cache<T> {
    fn new() -> Self {
        Cache {
            map: Mutex::new(HashMap::new()),
        }
    }

    /// Runs fetch once per key; concurrent callers wait for the same result.
    fn get(&self, key: &str, fetch: impl FnOnce() -> Result<T>) -> Result<T> {
        let (entry, owner) = {
            let mut m = self.map.lock().unwrap();
            let stale = m.get(key).is_some_and(|e| {
                let v = e.value.lock().unwrap();
                matches!(&*v, Some((Err(_), at)) if at.elapsed() > NEGATIVE_TTL)
            });
            if stale {
                m.remove(key);
            }
            match m.get(key) {
                Some(e) => (e.clone(), false),
                None => {
                    let e = Entry::new();
                    m.insert(key.to_string(), e.clone());
                    (e, true)
                }
            }
        };
        if owner {
            let r = fetch().map_err(|e| format!("{e:#}"));
            let mut v = entry.value.lock().unwrap();
            *v = Some((r.clone(), Instant::now()));
            entry.ready.notify_all();
            return r.map_err(|e| anyhow!(e));
        }
        let mut v = entry.value.lock().unwrap();
        while v.is_none() {
            v = entry.ready.wait(v).unwrap();
        }
        v.as_ref().unwrap().0.clone().map_err(|e| anyhow!(e))
    }
}

pub struct Registry {
    base: String,
    agent: ureq::Agent,
    auth: Option<String>,
    by_id: Cache<Arc<Schema>>,
    by_version: Cache<Arc<Schema>>,
    codecs: Cache<Arc<dyn Codec>>,
}

impl Registry {
    pub fn new(c: &Cluster, resolve: &dyn Fn(&str) -> String) -> Result<Registry> {
        let r = &c.schema_registry;
        let base = r.url.trim().trim_end_matches('/').to_string();
        if !(base.starts_with("http://") || base.starts_with("https://")) {
            bail!("invalid Schema Registry URL {:?}", r.url);
        }
        let mut tls = if r.use_cluster_tls {
            c.tls.clone()
        } else {
            Default::default()
        };
        tls.insecure_skip_verify = tls.insecure_skip_verify || r.insecure_skip_verify;
        let agent = http_agent(&tls, resolve).map_err(|e| anyhow!("schema registry TLS: {e:#}"))?;
        let auth = if !r.token.is_empty() {
            Some(format!("Bearer {}", r.token.as_str()))
        } else if !r.username.is_empty() {
            Some(format!(
                "Basic {}",
                base64::engine::general_purpose::STANDARD.encode(format!(
                    "{}:{}",
                    r.username,
                    r.password.as_str()
                ))
            ))
        } else {
            None
        };
        Ok(Registry {
            base,
            agent,
            auth,
            by_id: Cache::new(),
            by_version: Cache::new(),
            codecs: Cache::new(),
        })
    }

    fn call(
        &self,
        method: &str,
        path: &str,
        body: Option<serde_json::Value>,
    ) -> Result<serde_json::Value> {
        let url = format!("{}{path}", self.base);
        let accept = "application/vnd.schemaregistry.v1+json, application/json";
        let mut resp = match (method, body) {
            ("GET", _) => {
                let mut r = self.agent.get(&url).header("Accept", accept);
                if let Some(a) = &self.auth {
                    r = r.header("Authorization", a);
                }
                r.call()
            }
            ("DELETE", _) => {
                let mut r = self.agent.delete(&url).header("Accept", accept);
                if let Some(a) = &self.auth {
                    r = r.header("Authorization", a);
                }
                r.call()
            }
            (m, b) => {
                let mut r = if m == "PUT" {
                    self.agent.put(&url)
                } else {
                    self.agent.post(&url)
                };
                r = r
                    .header("Accept", accept)
                    .header("Content-Type", "application/vnd.schemaregistry.v1+json");
                if let Some(a) = &self.auth {
                    r = r.header("Authorization", a);
                }
                r.send(b.unwrap_or(serde_json::Value::Null).to_string())
            }
        }
        .map_err(|e| anyhow!("schema registry: {e}"))?;
        let status = resp.status().as_u16();
        let text = resp
            .body_mut()
            .with_config()
            .limit(64 << 20)
            .read_to_string()
            .unwrap_or_default();
        if status >= 300 {
            let v: serde_json::Value = serde_json::from_str(&text).unwrap_or_default();
            let mut message = v["message"].as_str().unwrap_or_default().to_string();
            if message.is_empty() && status == 401 {
                message =
                    "unauthorized: check the Schema Registry username/password or token".into();
            }
            return Err(RegError { status, message }.into());
        }
        if text.trim().is_empty() {
            return Ok(serde_json::Value::Null);
        }
        serde_json::from_str(&text)
            .map_err(|e| anyhow!("schema registry: unexpected response: {e}"))
    }

    pub fn schema_by_id(&self, id: u32) -> Result<Arc<Schema>> {
        self.by_id.get(&id.to_string(), || {
            let v = self.call("GET", &format!("/schemas/ids/{id}"), None)?;
            let mut s: Schema = serde_json::from_value(v)?;
            s.id = id as i32;
            Ok(Arc::new(s))
        })
    }

    /// A subject version ("latest" or a number). Numeric versions are
    /// immutable and cached; "latest" is always fetched.
    pub fn subject_version(&self, subject: &str, version: &str) -> Result<Arc<Schema>> {
        let version = if version.is_empty() {
            "latest"
        } else {
            version
        };
        let fetch = || -> Result<Arc<Schema>> {
            let v = self.call(
                "GET",
                &format!("/subjects/{}/versions/{}", enc(subject), enc(version)),
                None,
            )?;
            Ok(Arc::new(serde_json::from_value(v)?))
        };
        if version.parse::<i32>().is_err() {
            return fetch();
        }
        self.by_version.get(&format!("{subject}\0{version}"), fetch)
    }

    /// Subject names; with deleted, soft-deleted subjects too.
    pub fn subjects(&self, deleted: bool) -> Result<Vec<String>> {
        let v = self.call(
            "GET",
            if deleted {
                "/subjects?deleted=true"
            } else {
                "/subjects"
            },
            None,
        )?;
        Ok(serde_json::from_value(v)?)
    }

    /// The latest schema of every subject in one request (Confluent 7+);
    /// None if the registry does not support it.
    pub fn latest_schemas(&self) -> Result<Option<Vec<Schema>>> {
        match self.call("GET", "/schemas?latestOnly=true", None) {
            Ok(v) => Ok(Some(serde_json::from_value(v)?)),
            Err(e) => {
                if let Some(r) = e.downcast_ref::<RegError>()
                    && matches!(r.status, 404 | 405 | 400)
                {
                    return Ok(None);
                }
                Err(e)
            }
        }
    }

    pub fn versions(&self, subject: &str) -> Result<Vec<i32>> {
        Ok(serde_json::from_value(self.call(
            "GET",
            &format!("/subjects/{}/versions", enc(subject)),
            None,
        )?)?)
    }

    /// A subject's compatibility level, and whether it is the global default.
    pub fn compatibility(&self, subject: &str) -> Result<(String, bool)> {
        let (v, global) = match self.call("GET", &format!("/config/{}", enc(subject)), None) {
            Ok(v) => (v, false),
            Err(e) if is_not_found(&e) => (self.call("GET", "/config", None)?, true),
            Err(e) => return Err(e),
        };
        let level = v["compatibilityLevel"]
            .as_str()
            .or(v["compatibility"].as_str())
            .unwrap_or_default()
            .to_string();
        Ok((level, global))
    }

    pub fn set_compatibility(&self, subject: &str, level: &str) -> Result<()> {
        self.call(
            "PUT",
            &format!("/config/{}", enc(subject)),
            Some(serde_json::json!({ "compatibility": level })),
        )?;
        Ok(())
    }

    fn body(s: &Schema) -> serde_json::Value {
        serde_json::json!({ "schema": s.schema, "schemaType": s.kind(), "references": s.references })
    }

    /// Tests a schema against the latest version without registering it.
    pub fn check_compatibility(&self, subject: &str, s: &Schema) -> Result<(bool, Vec<String>)> {
        match self.call(
            "POST",
            &format!(
                "/compatibility/subjects/{}/versions/latest?verbose=true",
                enc(subject)
            ),
            Some(Self::body(s)),
        ) {
            Ok(v) => Ok((
                v["is_compatible"].as_bool().unwrap_or(false),
                v["messages"]
                    .as_array()
                    .map(|a| {
                        a.iter()
                            .filter_map(|m| m.as_str().map(String::from))
                            .collect()
                    })
                    .unwrap_or_default(),
            )),
            Err(e) if is_not_found(&e) => Ok((true, vec!["subject has no versions yet".into()])),
            Err(e) => Err(e),
        }
    }

    pub fn register(&self, subject: &str, s: &Schema) -> Result<i32> {
        let v = self.call(
            "POST",
            &format!("/subjects/{}/versions", enc(subject)),
            Some(Self::body(s)),
        )?;
        Ok(v["id"].as_i64().unwrap_or(0) as i32)
    }

    pub fn delete_subject(&self, subject: &str) -> Result<()> {
        self.call("DELETE", &format!("/subjects/{}", enc(subject)), None)?;
        Ok(())
    }

    pub fn delete_version(&self, subject: &str, version: i32) -> Result<()> {
        self.call(
            "DELETE",
            &format!("/subjects/{}/versions/{version}", enc(subject)),
            None,
        )?;
        Ok(())
    }

    /// Fetches all (transitive) references of a schema, keyed by reference name.
    pub fn resolve_refs(
        &self,
        s: &Schema,
        into: &mut Vec<(String, Arc<Schema>)>,
        depth: usize,
    ) -> Result<()> {
        if depth > 32 {
            bail!("schema references nested too deeply");
        }
        for r in &s.references {
            if into.iter().any(|(n, _)| *n == r.name) {
                continue;
            }
            let rs = self
                .subject_version(&r.subject, &r.version.to_string())
                .map_err(|e| {
                    anyhow!("reference {} ({} v{}): {e:#}", r.name, r.subject, r.version)
                })?;
            self.resolve_refs(&rs, into, depth + 1)?;
            into.push((r.name.clone(), rs));
        }
        Ok(())
    }

    fn compile(&self, s: &Schema) -> Result<Arc<dyn Codec>> {
        let mut refs = vec![];
        self.resolve_refs(s, &mut refs, 0)?;
        Ok(match s.kind() {
            "AVRO" => Arc::new(avro::compile(s, &refs)?),
            "PROTOBUF" => Arc::new(protobuf::compile(s, &refs)?),
            "JSON" => Arc::new(jsonschema::compile(s, &refs)?),
            t => bail!("unsupported schema type {t}"),
        })
    }

    /// The compiled codec of a schema id (cached for the session).
    pub fn codec_by_id(&self, id: u32) -> Result<(Arc<Schema>, Arc<dyn Codec>)> {
        let s = self.schema_by_id(id)?;
        let c = self.codecs.get(&format!("id:{id}"), || self.compile(&s))?;
        Ok((s, c))
    }

    /// Decodes Confluent wire-format bytes to JSON text.
    pub fn decode_wire(&self, b: &[u8]) -> Result<DecodedWire> {
        let (id, payload) = crate::kafka::codec::split_wire(b)
            .ok_or_else(|| anyhow!("not in Schema Registry wire format"))?;
        let (s, c) = self.codec_by_id(id)?;
        let (text, info) = c.decode(payload)?;
        Ok(DecodedWire {
            text,
            schema_type: s.kind().to_string(),
            info,
        })
    }

    /// Serializes JSON text with a resolved subject version.
    pub fn encode_with(
        &self,
        subject: &str,
        sv: &Schema,
        text: &str,
        message: &str,
    ) -> Result<Vec<u8>> {
        if sv.id <= 0 {
            bail!("subject {subject} version {} has no schema id", sv.version);
        }
        let c = self
            .codecs
            .get(&format!("id:{}", sv.id), || self.compile(sv))?;
        let payload = c.encode(text, message)?;
        let mut out = vec![0u8];
        out.extend_from_slice(&(sv.id as u32).to_be_bytes());
        out.extend_from_slice(&payload);
        Ok(out)
    }

    /// Protobuf message names of a subject version.
    pub fn subject_messages(
        &self,
        subject: &str,
        version: &str,
    ) -> Result<(Arc<Schema>, Vec<String>)> {
        let sv = self.subject_version(subject, version)?;
        let c = self
            .codecs
            .get(&format!("id:{}", sv.id), || self.compile(&sv))?;
        Ok((sv.clone(), c.messages()))
    }
}

fn enc(s: &str) -> String {
    let mut out = String::new();
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char)
            }
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

fn read(pem: &str, file: &str, resolve: &dyn Fn(&str) -> String) -> Result<Option<Vec<u8>>> {
    if !pem.trim().is_empty() {
        return Ok(Some(pem.as_bytes().to_vec()));
    }
    if file.is_empty() {
        return Ok(None);
    }
    std::fs::read(resolve(file))
        .map(Some)
        .map_err(|e| anyhow!("read {file}: {e}"))
}

/// An HTTP agent with the registry's TLS settings (CA, client certificate,
/// skip verify) and at most 4 connections.
pub fn http_agent(t: &crate::config::Tls, resolve: &dyn Fn(&str) -> String) -> Result<ureq::Agent> {
    use ureq::tls::{Certificate, ClientCert, PrivateKey, RootCerts, TlsConfig, TlsProvider};
    let mut tc = TlsConfig::builder()
        .provider(TlsProvider::Rustls)
        .unversioned_rustls_crypto_provider(Arc::new(crate::kafka::tls::ring_provider()))
        .disable_verification(t.insecure_skip_verify);
    if let Some(ca) = read(&t.ca_pem, &t.ca_file, resolve)? {
        let certs: Vec<Certificate<'static>> = ureq::tls::parse_pem(&ca)
            .filter_map(|i| match i {
                Ok(ureq::tls::PemItem::Certificate(c)) => Some(c),
                _ => None,
            })
            .collect();
        if certs.is_empty() {
            bail!("CA certificate: no valid PEM certificates found");
        }
        tc = tc.root_certs(RootCerts::Specific(Arc::new(certs)));
    } else {
        tc = tc.root_certs(RootCerts::WebPki);
    }
    let cert = read(&t.cert_pem, &t.cert_file, resolve)?;
    let key = read(t.key_pem.as_str(), &t.key_file, resolve)?;
    if let (Some(cert), Some(key)) = (cert, key) {
        let chain: Vec<Certificate<'static>> = ureq::tls::parse_pem(&cert)
            .filter_map(|i| match i {
                Ok(ureq::tls::PemItem::Certificate(c)) => Some(c),
                _ => None,
            })
            .collect();
        let key = PrivateKey::from_pem(&key).map_err(|e| anyhow!("client key: {e}"))?;
        tc = tc.client_cert(Some(ClientCert::new_with_certs(&chain, key)));
    }
    Ok(ureq::Agent::config_builder()
        .timeout_global(Some(Duration::from_secs(15)))
        .http_status_as_error(false)
        .max_idle_connections_per_host(4)
        .user_agent("kafkaclient-ui")
        .tls_config(tc.build())
        .build()
        .into())
}
