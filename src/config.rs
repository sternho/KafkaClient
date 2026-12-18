//! Cluster profiles and message templates, stored in a YAML file next to the
//! executable so the whole app stays portable. The file format is the same
//! as the earlier Go version, so an existing config.yaml keeps working.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, Ordering};

use anyhow::{Context, Result, anyhow, bail};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::secret;

static DECRYPT_FAILURES: AtomicU32 = AtomicU32::new(0);

/// A sensitive string: plain in memory, encrypted in config.yaml (Windows
/// DPAPI for the current user).
#[derive(Clone, Default, PartialEq, Eq)]
pub struct Secret(pub String);

impl Secret {
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Debug for Secret {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(if self.0.is_empty() { "\"\"" } else { "\"***\"" })
    }
}

impl Serialize for Secret {
    fn serialize<S: Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        if self.0.is_empty() {
            return s.serialize_str("");
        }
        let enc = secret::encrypt(&self.0).map_err(serde::ser::Error::custom)?;
        s.serialize_str(&enc)
    }
}

impl<'de> Deserialize<'de> for Secret {
    fn deserialize<D: Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        let raw = String::deserialize(d)?;
        match secret::decrypt(&raw) {
            Ok(v) => Ok(Secret(v)),
            Err(_) => {
                DECRYPT_FAILURES.fetch_add(1, Ordering::Relaxed);
                Ok(Secret::default())
            }
        }
    }
}

fn is_false(b: &bool) -> bool {
    !*b
}
fn is_zero(n: &i32) -> bool {
    *n == 0
}

pub const SEC_PLAINTEXT: &str = "PLAINTEXT";
pub const SEC_SSL: &str = "SSL";
pub const SEC_SASL_PLAINTEXT: &str = "SASL_PLAINTEXT";
pub const SEC_SASL_SSL: &str = "SASL_SSL";
pub const SECURITY_PROTOCOLS: [&str; 4] =
    [SEC_PLAINTEXT, SEC_SSL, SEC_SASL_PLAINTEXT, SEC_SASL_SSL];

pub const MECH_PLAIN: &str = "PLAIN";
pub const MECH_SCRAM_256: &str = "SCRAM-SHA-256";
pub const MECH_SCRAM_512: &str = "SCRAM-SHA-512";
pub const MECH_OAUTH: &str = "OAUTHBEARER";
pub const MECH_AWS: &str = "AWS_MSK_IAM";
pub const SASL_MECHANISMS: [&str; 5] = [
    MECH_PLAIN,
    MECH_SCRAM_256,
    MECH_SCRAM_512,
    MECH_OAUTH,
    MECH_AWS,
];

/// SASL/OAUTHBEARER settings.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
#[serde(default, rename_all = "camelCase")]
pub struct OAuth {
    /// "static" (a fixed token) or "clientCredentials".
    #[serde(skip_serializing_if = "String::is_empty")]
    pub mode: String,
    #[serde(skip_serializing_if = "Secret::is_empty")]
    pub token: Secret,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub token_url: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub client_id: String,
    #[serde(skip_serializing_if = "Secret::is_empty")]
    pub client_secret: Secret,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub scope: String,
    #[serde(skip_serializing_if = "indexmap::IndexMap::is_empty")]
    pub extensions: indexmap::IndexMap<String, String>,
}

/// SASL/AWS_MSK_IAM settings.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
#[serde(default, rename_all = "camelCase")]
pub struct Aws {
    /// "default" (the AWS credential chain) or "static" (keys below).
    #[serde(skip_serializing_if = "String::is_empty")]
    pub mode: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub profile: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub access_key_id: String,
    #[serde(skip_serializing_if = "Secret::is_empty")]
    pub secret_access_key: Secret,
    #[serde(skip_serializing_if = "Secret::is_empty")]
    pub session_token: Secret,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
#[serde(default, rename_all = "camelCase")]
pub struct Sasl {
    pub mechanism: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub username: String,
    #[serde(skip_serializing_if = "Secret::is_empty")]
    pub password: Secret,
    #[serde(skip_serializing_if = "oauth_empty")]
    pub oauth: OAuth,
    #[serde(skip_serializing_if = "aws_empty")]
    pub aws: Aws,
}
fn oauth_empty(o: &OAuth) -> bool {
    *o == OAuth::default()
}
fn aws_empty(a: &Aws) -> bool {
    *a == Aws::default()
}

/// TLS settings. Files may be absolute or relative to the config dir; pasted
/// PEM contents take priority over files.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
#[serde(default, rename_all = "camelCase")]
pub struct Tls {
    #[serde(skip_serializing_if = "String::is_empty")]
    pub ca_file: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub cert_file: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub key_file: String,
    #[serde(rename = "caPem", skip_serializing_if = "String::is_empty")]
    pub ca_pem: String,
    #[serde(rename = "certPem", skip_serializing_if = "String::is_empty")]
    pub cert_pem: String,
    #[serde(rename = "keyPem", skip_serializing_if = "Secret::is_empty")]
    pub key_pem: Secret,
    #[serde(skip_serializing_if = "is_false")]
    pub insecure_skip_verify: bool,
}

/// A Confluent-compatible Schema Registry.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
#[serde(default, rename_all = "camelCase")]
pub struct SchemaRegistry {
    #[serde(skip_serializing_if = "String::is_empty")]
    pub url: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub username: String,
    #[serde(skip_serializing_if = "Secret::is_empty")]
    pub password: Secret,
    /// Bearer token, instead of username/password.
    #[serde(skip_serializing_if = "Secret::is_empty")]
    pub token: Secret,
    /// Reuse the cluster's CA and client certificate.
    #[serde(rename = "useClusterTls", skip_serializing_if = "is_false")]
    pub use_cluster_tls: bool,
    #[serde(skip_serializing_if = "is_false")]
    pub insecure_skip_verify: bool,
}

impl SchemaRegistry {
    pub fn enabled(&self) -> bool {
        !self.url.is_empty()
    }
}

/// One saved connection profile.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
#[serde(default, rename_all = "camelCase")]
pub struct Cluster {
    pub id: String,
    pub name: String,
    pub bootstrap_servers: Vec<String>,
    pub security: String,
    #[serde(skip_serializing_if = "sasl_empty")]
    pub sasl: Sasl,
    #[serde(skip_serializing_if = "tls_empty")]
    pub tls: Tls,
    #[serde(skip_serializing_if = "sr_empty")]
    pub schema_registry: SchemaRegistry,
    #[serde(skip_serializing_if = "is_false")]
    pub read_only: bool,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub color: String,
    /// Read-speed cap for browsing/searching in MB/s; 0 = default.
    #[serde(rename = "maxReadMBps", skip_serializing_if = "is_zero")]
    pub max_read_mbps: i32,
}
fn sasl_empty(s: &Sasl) -> bool {
    *s == Sasl::default()
}
fn tls_empty(t: &Tls) -> bool {
    *t == Tls::default()
}
fn sr_empty(r: &SchemaRegistry) -> bool {
    *r == SchemaRegistry::default()
}

pub const DEFAULT_MAX_READ_MBPS: i32 = 10;

impl Cluster {
    pub fn new_default() -> Self {
        Cluster {
            bootstrap_servers: vec!["localhost:9092".into()],
            security: SEC_PLAINTEXT.into(),
            read_only: true,
            sasl: Sasl {
                mechanism: MECH_PLAIN.into(),
                ..Default::default()
            },
            ..Default::default()
        }
    }

    /// Effective read-speed cap in bytes per second.
    pub fn read_bytes_per_sec(&self) -> f64 {
        let mb = if self.max_read_mbps <= 0 {
            DEFAULT_MAX_READ_MBPS
        } else {
            self.max_read_mbps
        };
        mb as f64 * 1024.0 * 1024.0
    }

    pub fn uses_tls(&self) -> bool {
        self.security == SEC_SSL || self.security == SEC_SASL_SSL
    }

    pub fn uses_sasl(&self) -> bool {
        self.security == SEC_SASL_PLAINTEXT || self.security == SEC_SASL_SSL
    }

    /// Checks that a profile is usable (and fills in defaults).
    pub fn validate(&mut self) -> Result<()> {
        self.name = self.name.trim().to_string();
        if self.name.is_empty() {
            bail!("name is required");
        }
        self.bootstrap_servers = self
            .bootstrap_servers
            .iter()
            .flat_map(|s| s.split([',', ' ', '\n']))
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect();
        if self.bootstrap_servers.is_empty() {
            bail!("at least one bootstrap server is required");
        }
        if self.security.is_empty() {
            self.security = SEC_PLAINTEXT.into();
        }
        if !SECURITY_PROTOCOLS.contains(&self.security.as_str()) {
            bail!("unknown security protocol {:?}", self.security);
        }
        if self.max_read_mbps < 0 || self.max_read_mbps > 200 {
            bail!("max read speed must be between 1 and 200 MB/s");
        }
        if self.uses_sasl() {
            match self.sasl.mechanism.as_str() {
                MECH_PLAIN | MECH_SCRAM_256 | MECH_SCRAM_512 => {
                    if self.sasl.username.is_empty() {
                        bail!("SASL username is required");
                    }
                }
                MECH_OAUTH => {
                    let o = &self.sasl.oauth;
                    match o.mode.as_str() {
                        "" | "static" => {
                            if o.token.is_empty() {
                                bail!("OAUTHBEARER: a token is required");
                            }
                        }
                        "clientCredentials" => {
                            if o.token_url.is_empty() || o.client_id.is_empty() {
                                bail!("OAUTHBEARER: token URL and client ID are required");
                            }
                            if !(o.token_url.starts_with("https://")
                                || o.token_url.starts_with("http://"))
                            {
                                bail!("OAUTHBEARER: token URL must start with https://");
                            }
                        }
                        m => bail!("OAUTHBEARER: unknown mode {m:?}"),
                    }
                }
                MECH_AWS => {
                    if self.security != SEC_SASL_SSL {
                        bail!("AWS_MSK_IAM requires the SASL_SSL security protocol");
                    }
                    let a = &self.sasl.aws;
                    match a.mode.as_str() {
                        "" | "default" => {}
                        "static" => {
                            if a.access_key_id.is_empty() || a.secret_access_key.is_empty() {
                                bail!(
                                    "AWS_MSK_IAM: access key ID and secret access key are required"
                                );
                            }
                        }
                        m => bail!("AWS_MSK_IAM: unknown mode {m:?}"),
                    }
                }
                m => bail!("unknown SASL mechanism {m:?}"),
            }
        }
        let r = &self.schema_registry;
        if !r.url.is_empty() {
            let ok = (r.url.starts_with("https://") || r.url.starts_with("http://"))
                && r.url.split("://").nth(1).is_some_and(|h| !h.is_empty());
            if !ok {
                bail!("Schema Registry URL must look like https://host:8081");
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct Header {
    pub key: String,
    pub value: String,
}

/// Selects a registered schema in a template.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
#[serde(default)]
pub struct SchemaRef {
    pub subject: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub version: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub message: String,
}

/// A saved message for the producer.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
#[serde(default, rename_all = "camelCase")]
pub struct Template {
    pub id: String,
    pub name: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub topic: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub key: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub key_format: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub value: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub value_format: String,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub headers: Vec<Header>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub key_schema: Option<SchemaRef>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub value_schema: Option<SchemaRef>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
struct FileData {
    client_id: String,
    clusters: Vec<Cluster>,
    templates: Vec<Template>,
    /// UI settings (theme). Ignored by the Go version.
    #[serde(skip_serializing_if = "String::is_empty")]
    theme: String,
}

pub const CLIENT_ID_PREFIX: &str = "kafkaclient-ui-";

/// "kafkaclient-ui-" plus 16 random hex digits, so it cannot collide with
/// the client.id of any other application.
pub fn new_client_id() -> String {
    format!(
        "{CLIENT_ID_PREFIX}{}",
        hex::encode(rand::random::<[u8; 8]>())
    )
}

fn valid_client_id(id: &str) -> bool {
    id.strip_prefix(CLIENT_ID_PREFIX)
        .is_some_and(|h| h.len() == 16 && h.chars().all(|c| c.is_ascii_hexdigit()))
}

pub fn new_id() -> String {
    hex::encode(rand::random::<[u8; 8]>())
}

/// A file-backed config store. Owned by the UI thread; worker threads get
/// copies of the profiles they need.
pub struct Store {
    path: PathBuf,
    data: FileData,
    pub warnings: Vec<String>,
}

/// config.yaml next to the running executable.
pub fn default_path() -> PathBuf {
    std::env::current_exe()
        .ok()
        .and_then(|p| p.canonicalize().ok().or(Some(p)))
        .and_then(|p| p.parent().map(|d| d.join("config.yaml")))
        .unwrap_or_else(|| PathBuf::from("config.yaml"))
}

impl Store {
    pub fn load(path: &Path) -> Result<Store> {
        DECRYPT_FAILURES.store(0, Ordering::Relaxed);
        let mut s = Store {
            path: path.to_path_buf(),
            data: FileData::default(),
            warnings: vec![],
        };
        match std::fs::read_to_string(path) {
            Ok(text) => {
                if !text.trim().is_empty() {
                    s.data = serde_yaml::from_str(&text)
                        .with_context(|| format!("parse {}", path.display()))?;
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e).with_context(|| format!("read {}", path.display())),
        }
        let n = DECRYPT_FAILURES.load(Ordering::Relaxed);
        if n > 0 {
            s.warnings.push(format!(
                "{n} saved password(s)/key(s) could not be decrypted (they were saved by another Windows user or on another computer); please enter them again"
            ));
        }
        if !valid_client_id(&s.data.client_id) {
            s.data.client_id = new_client_id();
            if let Err(e) = s.save() {
                s.warnings.push(format!(
                    "cannot write {}: {e} (settings will not be saved)",
                    path.display()
                ));
            }
        }
        Ok(s)
    }

    pub fn client_id(&self) -> &str {
        &self.data.client_id
    }
    pub fn path(&self) -> &Path {
        &self.path
    }
    pub fn dir(&self) -> PathBuf {
        self.path
            .parent()
            .map(Path::to_path_buf)
            .unwrap_or_default()
    }

    fn save(&self) -> Result<()> {
        let text = serde_yaml::to_string(&self.data)?;
        let tmp = self.path.with_extension("yaml.tmp");
        std::fs::write(&tmp, text)?;
        std::fs::rename(&tmp, &self.path)?;
        Ok(())
    }

    pub fn theme(&self) -> &str {
        &self.data.theme
    }
    pub fn set_theme(&mut self, t: &str) -> Result<()> {
        self.data.theme = t.to_string();
        self.save()
    }

    pub fn clusters(&self) -> &[Cluster] {
        &self.data.clusters
    }
    pub fn cluster(&self, id: &str) -> Option<&Cluster> {
        self.data.clusters.iter().find(|c| c.id == id)
    }

    /// Inserts (empty id) or replaces a cluster and writes the file.
    pub fn save_cluster(&mut self, mut c: Cluster) -> Result<Cluster> {
        c.validate()?;
        if c.id.is_empty() {
            c.id = new_id();
            self.data.clusters.push(c.clone());
        } else {
            let slot = self
                .data
                .clusters
                .iter_mut()
                .find(|x| x.id == c.id)
                .ok_or_else(|| anyhow!("cluster {} not found", c.id))?;
            *slot = c.clone();
        }
        self.save()?;
        Ok(c)
    }

    pub fn delete_cluster(&mut self, id: &str) -> Result<()> {
        let n = self.data.clusters.len();
        self.data.clusters.retain(|c| c.id != id);
        if self.data.clusters.len() == n {
            bail!("cluster {id} not found");
        }
        self.save()
    }

    pub fn templates(&self) -> &[Template] {
        &self.data.templates
    }

    pub fn save_template(&mut self, mut t: Template) -> Result<Template> {
        if t.name.trim().is_empty() {
            bail!("template name is required");
        }
        if t.id.is_empty() {
            t.id = new_id();
            self.data.templates.push(t.clone());
        } else {
            let slot = self
                .data
                .templates
                .iter_mut()
                .find(|x| x.id == t.id)
                .ok_or_else(|| anyhow!("template {} not found", t.id))?;
            *slot = t.clone();
        }
        self.save()?;
        Ok(t)
    }

    pub fn delete_template(&mut self, id: &str) -> Result<()> {
        self.data.templates.retain(|t| t.id != id);
        self.save()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn save_load_keeps_secrets_out_of_plaintext() {
        let dir = std::env::temp_dir().join(format!("kc-test-{}", new_id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("config.yaml");
        let mut s = Store::load(&path).unwrap();
        assert!(valid_client_id(s.client_id()));
        let c = s
            .save_cluster(Cluster {
                name: "prod".into(),
                bootstrap_servers: vec!["b:9092".into()],
                security: SEC_SASL_SSL.into(),
                sasl: Sasl {
                    mechanism: MECH_SCRAM_512.into(),
                    username: "u".into(),
                    password: Secret("s3cret!".into()),
                    ..Default::default()
                },
                ..Default::default()
            })
            .unwrap();
        let raw = std::fs::read_to_string(&path).unwrap();
        assert!(!raw.contains("s3cret!"), "password stored in plain text");
        let s2 = Store::load(&path).unwrap();
        assert_eq!(s2.cluster(&c.id).unwrap().sasl.password.as_str(), "s3cret!");
        assert!(s2.warnings.is_empty());
        assert_eq!(s2.client_id(), s.client_id());
        let mut bad = Cluster {
            name: "x".into(),
            bootstrap_servers: vec!["b".into()],
            security: SEC_SASL_SSL.into(),
            sasl: Sasl {
                mechanism: "GSSAPI".into(),
                username: "u".into(),
                ..Default::default()
            },
            ..Default::default()
        };
        assert!(bad.validate().is_err());
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn reads_go_config_format() {
        let yaml = "clientId: kafkaclient-ui-6857b594277e2234\nclusters:\n- id: abc\n  name: local\n  bootstrapServers:\n  - localhost:9092\n  security: PLAINTEXT\n  readOnly: true\n  maxReadMBps: 20\n  schemaRegistry:\n    url: http://localhost:8081\n    useClusterTls: true\ntemplates: []\n";
        let d: FileData = serde_yaml::from_str(yaml).unwrap();
        assert_eq!(d.client_id, "kafkaclient-ui-6857b594277e2234");
        assert_eq!(d.clusters[0].max_read_mbps, 20);
        assert!(d.clusters[0].read_only);
        assert!(d.clusters[0].schema_registry.use_cluster_tls);
    }
}
