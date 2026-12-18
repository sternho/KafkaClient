//! A small blocking Kafka client built on the kafka-protocol crate, with the
//! operations the UI needs.

pub mod acl;
pub mod admin;
pub mod aws;
pub mod client;
pub mod codec;
pub mod conn;
pub mod consume;
pub mod errors;
pub mod filter;
pub mod groups;
pub mod murmur;
pub mod produce;
pub mod sasl;
pub mod tls;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;

use anyhow::{Result, bail};

use crate::config::Cluster;
use crate::schemareg;

/// How many browse/search sessions may read from one cluster at the same
/// time, to bound connections and load on the brokers.
pub const MAX_CONSUME_SESSIONS: usize = 3;

/// Everything needed to talk to one cluster (and its Schema Registry).
pub struct Conn {
    pub cluster: Cluster,
    pub client: client::Client,
    pub registry: Option<schemareg::Registry>,
    sessions: AtomicUsize,
}

/// Releases a consume slot when dropped.
pub struct SessionSlot(Arc<Conn>);

impl Drop for SessionSlot {
    fn drop(&mut self) {
        self.0.sessions.fetch_sub(1, Ordering::SeqCst);
    }
}

/// How relative certificate paths are resolved, and the client id.
#[derive(Clone)]
pub struct Env {
    pub client_id: String,
    pub config_dir: std::path::PathBuf,
}

impl Env {
    pub fn resolve(&self, p: &str) -> String {
        if p.is_empty() || std::path::Path::new(p).is_absolute() {
            p.to_string()
        } else {
            self.config_dir.join(p).to_string_lossy().into_owned()
        }
    }
}

impl Conn {
    /// Creates a connection for a profile (does not contact the brokers).
    pub fn open(c: &Cluster, env: &Env) -> Result<Arc<Conn>> {
        let resolve = |p: &str| env.resolve(p);
        let settings = client::settings_for(c, &env.client_id, &resolve)?;
        let registry = if c.schema_registry.enabled() {
            Some(schemareg::Registry::new(c, &resolve)?)
        } else {
            None
        };
        Ok(Arc::new(Conn {
            cluster: c.clone(),
            client: client::Client::new(c.bootstrap_servers.clone(), settings),
            registry,
            sessions: AtomicUsize::new(0),
        }))
    }

    pub fn check_writable(&self) -> Result<()> {
        if self.cluster.read_only {
            bail!("cluster is in read-only mode (edit the cluster to allow changes)");
        }
        Ok(())
    }

    pub fn registry(&self) -> Result<&schemareg::Registry> {
        self.registry.as_ref().ok_or_else(|| {
            anyhow::anyhow!(
                "no Schema Registry is configured for this cluster (edit the cluster to add one)"
            )
        })
    }

    /// Reserves a consume slot.
    pub fn acquire_session(self: &Arc<Self>) -> Result<SessionSlot> {
        let n = self.sessions.fetch_add(1, Ordering::SeqCst);
        if n >= MAX_CONSUME_SESSIONS {
            self.sessions.fetch_sub(1, Ordering::SeqCst);
            bail!(
                "already {MAX_CONSUME_SESSIONS} message searches running on this cluster; stop one first"
            );
        }
        Ok(SessionSlot(self.clone()))
    }
}

#[derive(Clone, Debug, Default)]
pub struct TestResult {
    pub ok: bool,
    pub error: String,
    pub brokers: usize,
    pub cluster_id: String,
    pub version: String,
    pub latency_ms: u128,
    /// Set when the profile has a registry: Ok(subject count) or an error.
    pub registry: Option<std::result::Result<usize, String>>,
}

/// Connects with a profile and fetches metadata.
pub fn test(c: &Cluster, env: &Env) -> TestResult {
    let start = Instant::now();
    let conn = match Conn::open(c, env) {
        Ok(c) => c,
        Err(e) => {
            return TestResult {
                error: format!("{e:#}"),
                ..Default::default()
            };
        }
    };
    let md = match conn.client.metadata(Some(&[])) {
        Ok(m) => m,
        Err(e) => {
            return TestResult {
                error: friendly_error(&e),
                ..Default::default()
            };
        }
    };
    let mut r = TestResult {
        ok: true,
        brokers: md.brokers.len(),
        cluster_id: md
            .cluster_id
            .as_ref()
            .map(|s| s.as_str().to_string())
            .unwrap_or_default(),
        latency_ms: start.elapsed().as_millis(),
        ..Default::default()
    };
    if let Ok(v) = conn
        .client
        .with_any(|c| Ok(admin::version_guess(c.all_versions())))
    {
        r.version = v;
    }
    if let Some(reg) = &conn.registry {
        r.registry = Some(
            reg.subjects(false)
                .map(|s| s.len())
                .map_err(|e| format!("{e:#}")),
        );
    }
    conn.client.close();
    r
}

/// Adds hints to common connection errors.
pub fn friendly_error(e: &anyhow::Error) -> String {
    let msg = format!("{e:#}");
    if msg.contains("timed out") {
        return format!(
            "{msg} (check the bootstrap servers, firewall/VPN, and whether the security protocol matches the broker listener)"
        );
    }
    msg
}

#[cfg(test)]
mod live_tests;
