//! A cluster client: a small pool of broker connections, metadata, and
//! routing to any broker, a specific broker, the controller or a group
//! coordinator.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use kafka_protocol::messages::{
    BrokerId, FindCoordinatorRequest, MetadataRequest, MetadataResponse, TopicName,
    metadata_request::MetadataRequestTopic,
};
use kafka_protocol::protocol::{Request, StrBytes};

use super::conn::{BrokerConn, Settings};
use super::errors::kerr;
use crate::config::Cluster;

/// Idle connections are closed after this long (brokers close them after
/// connections.max.idle.ms, 10 minutes by default).
const MAX_IDLE: Duration = Duration::from_secs(4 * 60);

type Slot = Arc<Mutex<Option<BrokerConn>>>;

#[derive(Default)]
struct Meta {
    brokers: HashMap<i32, String>,
    controller: i32,
    coordinators: HashMap<String, i32>,
}

pub struct Client {
    pub settings: Settings,
    seeds: Vec<String>,
    meta: Mutex<Meta>,
    pool: Mutex<HashMap<String, Slot>>,
}

pub fn sname(s: &str) -> StrBytes {
    StrBytes::from_string(s.to_string())
}
pub fn tname(s: &str) -> TopicName {
    TopicName(sname(s))
}

/// Builds the connection settings for a profile.
pub fn settings_for(c: &Cluster, client_id: &str, resolve: &dyn Fn(&str) -> String) -> Result<Settings> {
    if client_id.is_empty() {
        bail!("client id is required");
    }
    let tls = if c.uses_tls() { Some(super::tls::client_config(&c.tls, resolve)?) } else { None };
    let sasl = if c.uses_sasl() { Some(super::sasl::mechanism(&c.sasl)?) } else { None };
    Ok(Settings {
        client_id: client_id.to_string(),
        tls,
        sasl,
        dial_timeout: Duration::from_secs(10),
        request_timeout: Duration::from_secs(30),
    })
}

impl Client {
    pub fn new(seeds: Vec<String>, settings: Settings) -> Client {
        Client { settings, seeds, meta: Mutex::new(Meta::default()), pool: Mutex::new(HashMap::new()) }
    }

    fn slot(&self, addr: &str) -> Slot {
        let mut pool = self.pool.lock().unwrap();
        // Drop idle connections that nobody is using.
        pool.retain(|_, s| match s.try_lock() {
            Ok(g) => g.as_ref().is_none_or(|c| c.last_used.elapsed() < MAX_IDLE * 2),
            Err(_) => true,
        });
        pool.entry(addr.to_string()).or_default().clone()
    }

    /// Runs f on a pooled connection to addr, connecting if needed. With
    /// retry, a request that failed on a stale connection is sent once more
    /// on a new one.
    pub fn with_addr<T>(&self, addr: &str, retry: bool, mut f: impl FnMut(&mut BrokerConn) -> Result<T>) -> Result<T> {
        let slot = self.slot(addr);
        let mut g = slot.lock().unwrap();
        let mut attempts = if retry { 2 } else { 1 };
        loop {
            attempts -= 1;
            if let Some(c) = g.as_ref() {
                let stale = c.broken
                    || c.last_used.elapsed() > MAX_IDLE
                    || c.reauth_at.is_some_and(|t| Instant::now() >= t);
                if stale {
                    *g = None;
                }
            }
            let fresh = g.is_none();
            if fresh {
                *g = Some(BrokerConn::connect(addr, &self.settings)?);
            }
            let conn = g.as_mut().unwrap();
            let res = f(conn);
            let broken = conn.broken;
            if broken {
                *g = None;
            }
            match res {
                Err(e) if broken && !fresh && attempts > 0 => {
                    let _ = e;
                    continue;
                }
                r => return r,
            }
        }
    }

    /// A dedicated (unpooled) connection, e.g. for a consume session.
    pub fn dedicated(&self, broker: i32) -> Result<BrokerConn> {
        let addr = self.broker_addr(broker)?;
        BrokerConn::connect(&addr, &self.settings)
    }

    fn known_addrs(&self) -> Vec<String> {
        let meta = self.meta.lock().unwrap();
        let mut v: Vec<String> = meta.brokers.values().cloned().collect();
        v.sort();
        for s in &self.seeds {
            if !v.contains(s) {
                v.push(s.clone());
            }
        }
        v
    }

    /// Runs f on any reachable broker (known brokers first, then seeds).
    pub fn with_any<T>(&self, mut f: impl FnMut(&mut BrokerConn) -> Result<T>) -> Result<T> {
        let addrs = self.known_addrs();
        // Prefer a broker we are already connected to.
        let connected: Vec<String> = {
            let pool = self.pool.lock().unwrap();
            addrs
                .iter()
                .filter(|a| pool.get(*a).is_some_and(|s| s.try_lock().map(|g| g.is_some()).unwrap_or(true)))
                .cloned()
                .collect()
        };
        let mut order = connected;
        for a in addrs {
            if !order.contains(&a) {
                order.push(a);
            }
        }
        let mut last = None;
        for a in &order {
            match self.with_addr(a, true, &mut f) {
                Ok(v) => return Ok(v),
                Err(e) => {
                    // A broker answered with an error: do not try others.
                    if !is_connect_error(&e) {
                        return Err(e);
                    }
                    last = Some(e);
                }
            }
        }
        Err(last.unwrap_or_else(|| anyhow!("no bootstrap servers")))
    }

    pub fn broker_addr(&self, id: i32) -> Result<String> {
        if let Some(a) = self.meta.lock().unwrap().brokers.get(&id) {
            return Ok(a.clone());
        }
        self.metadata(Some(&[]))?;
        self.meta.lock().unwrap().brokers.get(&id).cloned().ok_or_else(|| anyhow!("broker {id} is not in the cluster metadata"))
    }

    pub fn with_broker<T>(&self, id: i32, retry: bool, f: impl FnMut(&mut BrokerConn) -> Result<T>) -> Result<T> {
        let addr = self.broker_addr(id)?;
        self.with_addr(&addr, retry, f)
    }

    /// Sends a request to any broker.
    pub fn send_any<R: Request>(&self, req: &R, cap: i16) -> Result<R::Response> {
        self.with_any(|c| c.send(req, cap))
    }

    pub fn send_broker<R: Request>(&self, id: i32, req: &R, cap: i16) -> Result<R::Response> {
        self.with_broker(id, true, |c| c.send(req, cap))
    }

    /// Fetches metadata. None = all topics; Some(&[]) = brokers only.
    pub fn metadata(&self, topics: Option<&[String]>) -> Result<MetadataResponse> {
        let resp = self.with_any(|c| {
            let v = c.version::<MetadataRequest>(12)?;
            let req = MetadataRequest::default()
                .with_topics(topics.map(|ts| {
                    ts.iter().map(|t| MetadataRequestTopic::default().with_name(Some(tname(t)))).collect()
                }))
                .with_allow_auto_topic_creation(v < 4);
            c.send_version(&req, v)
        })?;
        let mut meta = self.meta.lock().unwrap();
        if !resp.brokers.is_empty() {
            meta.brokers = resp
                .brokers
                .iter()
                .map(|b| (b.node_id.0, format_addr(b.host.as_str(), b.port)))
                .collect();
        }
        meta.controller = resp.controller_id.0;
        Ok(resp)
    }

    pub fn controller(&self) -> Result<i32> {
        let md = self.metadata(Some(&[]))?;
        if md.controller_id.0 < 0 {
            bail!("the cluster has no active controller");
        }
        Ok(md.controller_id.0)
    }

    /// The coordinator broker of a consumer group.
    pub fn coordinator(&self, group: &str) -> Result<i32> {
        if let Some(id) = self.meta.lock().unwrap().coordinators.get(group) {
            return Ok(*id);
        }
        let resp = self.with_any(|c| {
            let v = c.version::<FindCoordinatorRequest>(3)?; // v4+ batches keys differently
            let req = FindCoordinatorRequest::default().with_key(sname(group)).with_key_type(0);
            c.send_version(&req, v)
        })?;
        if resp.error_code != 0 {
            bail!("find coordinator for {group}: {}", kerr(resp.error_code));
        }
        let id = resp.node_id.0;
        let mut meta = self.meta.lock().unwrap();
        meta.brokers.entry(id).or_insert_with(|| format_addr(resp.host.as_str(), resp.port));
        meta.coordinators.insert(group.to_string(), id);
        Ok(id)
    }

    /// Forgets a cached coordinator (after NOT_COORDINATOR).
    pub fn forget_coordinator(&self, group: &str) {
        self.meta.lock().unwrap().coordinators.remove(group);
    }

    pub fn broker_ids(&self) -> Vec<i32> {
        let mut v: Vec<i32> = self.meta.lock().unwrap().brokers.keys().copied().collect();
        v.sort();
        v
    }

    /// Closes every pooled connection.
    pub fn close(&self) {
        self.pool.lock().unwrap().clear();
    }
}

pub fn format_addr(host: &str, port: i32) -> String {
    if host.contains(':') { format!("[{host}]:{port}") } else { format!("{host}:{port}") }
}

/// True for errors that mean "could not talk to this broker" (so another
/// broker may work), rather than an answer from the broker.
pub fn is_connect_error(e: &anyhow::Error) -> bool {
    let s = format!("{e:#}");
    s.contains("connect ")
        || s.contains("cannot resolve")
        || s.contains("timed out")
        || s.contains("closed the connection")
        || s.contains("TLS")
        || s.contains("os error")
}

/// Groups partitions by their leader broker.
pub fn leaders(md: &MetadataResponse, topic: &str) -> Result<HashMap<i32, i32>> {
    let t = md
        .topics
        .iter()
        .find(|t| t.name.as_ref().is_some_and(|n| n.0.as_str() == topic))
        .ok_or_else(|| anyhow!("topic not found"))?;
    if t.error_code != 0 {
        return Err(anyhow!("{}", kerr(t.error_code))).context(format!("topic {topic}"));
    }
    Ok(t.partitions.iter().map(|p| (p.partition_index, p.leader_id.0)).collect())
}

pub fn bid(b: &BrokerId) -> i32 {
    b.0
}
