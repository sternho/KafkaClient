//! Cluster overview, topics, offsets, configs and log dirs.

use std::collections::{BTreeMap, HashMap};

use anyhow::{Result, anyhow, bail};
use kafka_protocol::messages::{
    ApiKey, CreatePartitionsRequest, CreateTopicsRequest, DeleteRecordsRequest,
    DeleteTopicsRequest, DescribeConfigsRequest, DescribeLogDirsRequest,
    IncrementalAlterConfigsRequest, ListGroupsRequest, ListOffsetsRequest, MetadataResponse,
    create_partitions_request::CreatePartitionsTopic,
    create_topics_request::{CreatableTopic, CreatableTopicConfig},
    delete_records_request::{DeleteRecordsPartition, DeleteRecordsTopic},
    delete_topics_request::DeleteTopicState,
    describe_configs_request::DescribeConfigsResource,
    describe_log_dirs_request::DescribableLogDirTopic,
    incremental_alter_configs_request::{AlterConfigsResource, AlterableConfig},
    list_offsets_request::{ListOffsetsPartition, ListOffsetsTopic},
};

use super::Conn;
use super::client::{sname, tname};
use super::errors::{code_err, kerr};

pub const EARLIEST: i64 = -2;
pub const LATEST: i64 = -1;

#[derive(Clone, Debug, Default)]
pub struct Broker {
    pub id: i32,
    pub host: String,
    pub port: i32,
    pub rack: String,
    pub controller: bool,
    pub leaders: usize,
    pub replicas: usize,
    pub version: String,
}

#[derive(Clone, Debug, Default)]
pub struct Overview {
    pub cluster_id: String,
    pub controller: i32,
    pub version: String,
    pub brokers: Vec<Broker>,
    pub topics: usize,
    pub internal_topics: usize,
    pub partitions: usize,
    pub under_replicated: usize,
    pub offline: usize,
    pub consumer_groups: Option<usize>,
    pub consumer_groups_error: String,
}

#[derive(Clone, Debug, Default)]
pub struct TopicSummary {
    pub name: String,
    pub internal: bool,
    pub partitions: usize,
    pub replication_factor: usize,
    pub messages: i64,
    /// None if unknown.
    pub size: Option<i64>,
    pub under_replicated: usize,
    pub error: String,
}

#[derive(Clone, Debug, Default)]
pub struct PartitionInfo {
    pub partition: i32,
    pub leader: i32,
    pub replicas: Vec<i32>,
    pub isr: Vec<i32>,
    pub offline: Vec<i32>,
    pub start_offset: i64,
    pub end_offset: i64,
    pub messages: i64,
    pub size: Option<i64>,
    pub error: String,
}

#[derive(Clone, Debug, Default)]
pub struct TopicDetail {
    pub internal: bool,
    pub replication_factor: usize,
    pub partitions: Vec<PartitionInfo>,
    pub messages: i64,
    pub size: Option<i64>,
}

#[derive(Clone, Debug, Default)]
pub struct ConfigEntry {
    pub name: String,
    pub value: Option<String>,
    pub sensitive: bool,
    pub read_only: bool,
    pub source: String,
    pub is_default: bool,
    pub default: Option<String>,
}

#[derive(Clone, Debug, Default)]
pub struct CreateTopicReq {
    pub name: String,
    /// -1 = broker default.
    pub partitions: i32,
    pub replication_factor: i16,
    pub configs: Vec<(String, String)>,
}

fn config_source(s: i8) -> &'static str {
    match s {
        1 => "DYNAMIC_TOPIC_CONFIG",
        2 => "DYNAMIC_BROKER_CONFIG",
        3 => "DYNAMIC_DEFAULT_BROKER_CONFIG",
        4 => "STATIC_BROKER_CONFIG",
        5 => "DEFAULT_CONFIG",
        6 => "DYNAMIC_BROKER_LOGGER_CONFIG",
        7 => "CLIENT_METRICS_CONFIG",
        8 => "GROUP_CONFIG",
        _ => "UNKNOWN",
    }
}

/// Guesses the Kafka version from the broker's API versions.
pub fn version_guess(v: &HashMap<i16, (i16, i16)>) -> String {
    let max = |k: ApiKey| v.get(&(k as i16)).map(|r| r.1).unwrap_or(-1);
    let produce = max(ApiKey::Produce);
    let fetch = max(ApiKey::Fetch);
    let has = |k: i16| v.contains_key(&k);
    let s = if produce >= 13 {
        "v4.1+"
    } else if produce >= 12 {
        "v4.0"
    } else if produce >= 11 {
        "v3.8+"
    } else if produce >= 10 {
        "v3.7"
    } else if fetch >= 15 {
        "v3.5+"
    } else if fetch >= 13 {
        "v3.1+"
    } else if produce >= 9 {
        "v3.0"
    } else if fetch >= 12 {
        "v2.7+"
    } else if fetch >= 11 {
        "v2.3+"
    } else if fetch >= 10 {
        "v2.1+"
    } else if fetch >= 8 {
        "v2.0"
    } else if fetch >= 7 {
        "v1.1"
    } else if fetch >= 6 {
        "v1.0"
    } else if has(ApiKey::CreateTopics as i16) {
        "v0.10+"
    } else {
        "old"
    };
    s.to_string()
}

pub fn topic_err(md: &MetadataResponse, topic: &str) -> Result<()> {
    let t = md
        .topics
        .iter()
        .find(|t| t.name.as_ref().is_some_and(|n| n.0.as_str() == topic))
        .ok_or_else(|| anyhow!("topic not found"))?;
    if t.error_code == 3 {
        bail!("topic {topic} not found");
    }
    code_err(t.error_code, None)
}

impl Conn {
    pub fn overview(&self) -> Result<Overview> {
        let md = self.client.metadata(None)?;
        let mut o = Overview {
            cluster_id: md
                .cluster_id
                .as_ref()
                .map(|s| s.as_str().to_string())
                .unwrap_or_default(),
            controller: md.controller_id.0,
            ..Default::default()
        };
        for b in &md.brokers {
            o.brokers.push(Broker {
                id: b.node_id.0,
                host: b.host.as_str().to_string(),
                port: b.port,
                rack: b
                    .rack
                    .as_ref()
                    .map(|s| s.as_str().to_string())
                    .unwrap_or_default(),
                controller: b.node_id.0 == md.controller_id.0,
                ..Default::default()
            });
        }
        o.brokers.sort_by_key(|b| b.id);
        let idx: HashMap<i32, usize> = o
            .brokers
            .iter()
            .enumerate()
            .map(|(i, b)| (b.id, i))
            .collect();
        for t in &md.topics {
            if t.is_internal {
                o.internal_topics += 1;
            } else {
                o.topics += 1;
            }
            for p in &t.partitions {
                o.partitions += 1;
                if p.isr_nodes.len() < p.replica_nodes.len() {
                    o.under_replicated += 1;
                }
                if p.leader_id.0 < 0 {
                    o.offline += 1;
                } else if let Some(&i) = idx.get(&p.leader_id.0) {
                    o.brokers[i].leaders += 1;
                }
                for r in &p.replica_nodes {
                    if let Some(&i) = idx.get(&r.0) {
                        o.brokers[i].replicas += 1;
                    }
                }
            }
        }
        for b in o.brokers.iter_mut() {
            if let Ok(g) = self
                .client
                .with_broker(b.id, true, |c| Ok(version_guess(c.all_versions())))
            {
                if o.version.is_empty() {
                    o.version = g.clone();
                }
                b.version = g;
            }
        }
        match self.list_group_names() {
            Ok(g) => o.consumer_groups = Some(g.len()),
            Err(e) => o.consumer_groups_error = format!("{e:#}"),
        }
        Ok(o)
    }

    /// Lists offsets at `ts` (EARLIEST, LATEST or unix millis) for partitions,
    /// asking each partition's leader. Missing entries had errors.
    pub fn list_offsets(
        &self,
        md: &MetadataResponse,
        parts: &[(String, i32)],
        ts: i64,
    ) -> Result<HashMap<(String, i32), i64>> {
        let mut leader: HashMap<(String, i32), i32> = HashMap::new();
        for t in &md.topics {
            let Some(name) = t.name.as_ref() else {
                continue;
            };
            for p in &t.partitions {
                leader.insert(
                    (name.0.as_str().to_string(), p.partition_index),
                    p.leader_id.0,
                );
            }
        }
        let mut by_leader: BTreeMap<i32, BTreeMap<String, Vec<i32>>> = BTreeMap::new();
        for (t, p) in parts {
            if let Some(&l) = leader.get(&(t.clone(), *p))
                && l >= 0
            {
                by_leader
                    .entry(l)
                    .or_default()
                    .entry(t.clone())
                    .or_default()
                    .push(*p);
            }
        }
        let mut out = HashMap::new();
        for (l, topics) in by_leader {
            let req_topics: Vec<ListOffsetsTopic> = topics
                .iter()
                .map(|(t, ps)| {
                    ListOffsetsTopic::default()
                        .with_name(tname(t))
                        .with_partitions(
                            ps.iter()
                                .map(|p| {
                                    ListOffsetsPartition::default()
                                        .with_partition_index(*p)
                                        .with_timestamp(ts)
                                        .with_current_leader_epoch(-1)
                                })
                                .collect(),
                        )
                })
                .collect();
            let req = ListOffsetsRequest::default()
                .with_replica_id((-1).into())
                .with_topics(req_topics);
            let resp = match self.client.send_broker(l, &req, 7) {
                Ok(r) => r,
                Err(_) => continue, // leave these partitions out
            };
            for t in resp.topics {
                for p in t.partitions {
                    if p.error_code == 0 {
                        out.insert((t.name.0.as_str().to_string(), p.partition_index), p.offset);
                    }
                }
            }
        }
        Ok(out)
    }

    /// Per-partition size (largest replica), or None if log dirs cannot be
    /// described (e.g. no permission).
    pub fn topic_sizes(
        &self,
        md: &MetadataResponse,
        topics: Option<&[String]>,
    ) -> Option<HashMap<(String, i32), i64>> {
        let mut out: HashMap<(String, i32), i64> = HashMap::new();
        let req_topics = topics.map(|ts| {
            ts.iter()
                .map(|t| {
                    let parts = md
                        .topics
                        .iter()
                        .find(|x| x.name.as_ref().is_some_and(|n| n.0.as_str() == t))
                        .map(|x| x.partitions.iter().map(|p| p.partition_index).collect())
                        .unwrap_or_default();
                    DescribableLogDirTopic::default()
                        .with_topic(tname(t))
                        .with_partitions(parts)
                })
                .collect::<Vec<_>>()
        });
        let req = DescribeLogDirsRequest::default().with_topics(req_topics);
        let mut any = false;
        for b in &md.brokers {
            let Ok(resp) = self.client.send_broker(b.node_id.0, &req, 4) else {
                continue;
            };
            if resp.error_code != 0 {
                continue;
            }
            any = true;
            for d in resp.results {
                if d.error_code != 0 {
                    continue;
                }
                for t in d.topics {
                    for p in t.partitions {
                        if p.is_future_key {
                            continue;
                        }
                        let e = out
                            .entry((t.name.0.as_str().to_string(), p.partition_index))
                            .or_insert(0);
                        *e = (*e).max(p.partition_size);
                    }
                }
            }
        }
        any.then_some(out)
    }

    pub fn list_topics(&self) -> Result<Vec<TopicSummary>> {
        let md = self.client.metadata(None)?;
        let mut parts = vec![];
        for t in &md.topics {
            let Some(n) = t.name.as_ref() else { continue };
            for p in &t.partitions {
                parts.push((n.0.as_str().to_string(), p.partition_index));
            }
        }
        let starts = self.list_offsets(&md, &parts, EARLIEST).unwrap_or_default();
        let ends = self.list_offsets(&md, &parts, LATEST).unwrap_or_default();
        // Describing log dirs of every partition is the heaviest call here;
        // on big clusters skip it (topic pages still show sizes).
        let sizes = if parts.len() <= 3000 {
            self.topic_sizes(&md, None)
        } else {
            None
        };
        let mut out = vec![];
        for t in &md.topics {
            let Some(n) = t.name.as_ref() else { continue };
            let name = n.0.as_str().to_string();
            let mut s = TopicSummary {
                name: name.clone(),
                internal: t.is_internal,
                partitions: t.partitions.len(),
                error: if t.error_code != 0 {
                    kerr(t.error_code)
                } else {
                    String::new()
                },
                size: sizes.as_ref().map(|_| 0),
                ..Default::default()
            };
            for p in &t.partitions {
                s.replication_factor = s.replication_factor.max(p.replica_nodes.len());
                if p.isr_nodes.len() < p.replica_nodes.len() {
                    s.under_replicated += 1;
                }
                let k = (name.clone(), p.partition_index);
                if let (Some(a), Some(b)) = (starts.get(&k), ends.get(&k))
                    && b > a
                {
                    s.messages += b - a;
                }
                if let (Some(sz), Some(m)) = (s.size.as_mut(), sizes.as_ref()) {
                    *sz += m.get(&k).copied().unwrap_or(0);
                }
            }
            out.push(s);
        }
        out.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(out)
    }

    pub fn topic_metadata(&self, topic: &str) -> Result<MetadataResponse> {
        let md = self.client.metadata(Some(&[topic.to_string()]))?;
        topic_err(&md, topic)?;
        Ok(md)
    }

    pub fn get_topic(&self, topic: &str) -> Result<TopicDetail> {
        let md = self.topic_metadata(topic)?;
        let t = &md.topics[0];
        let parts: Vec<(String, i32)> = t
            .partitions
            .iter()
            .map(|p| (topic.to_string(), p.partition_index))
            .collect();
        let starts = self.list_offsets(&md, &parts, EARLIEST).unwrap_or_default();
        let ends = self.list_offsets(&md, &parts, LATEST).unwrap_or_default();
        let sizes = self.topic_sizes(&md, Some(&[topic.to_string()]));
        let mut d = TopicDetail {
            internal: t.is_internal,
            size: sizes.as_ref().map(|_| 0),
            ..Default::default()
        };
        let mut ps: Vec<_> = t.partitions.iter().collect();
        ps.sort_by_key(|p| p.partition_index);
        for p in ps {
            let k = (topic.to_string(), p.partition_index);
            let mut pi = PartitionInfo {
                partition: p.partition_index,
                leader: p.leader_id.0,
                replicas: p.replica_nodes.iter().map(|b| b.0).collect(),
                isr: p.isr_nodes.iter().map(|b| b.0).collect(),
                offline: p.offline_replicas.iter().map(|b| b.0).collect(),
                start_offset: starts.get(&k).copied().unwrap_or(-1),
                end_offset: ends.get(&k).copied().unwrap_or(-1),
                size: sizes.as_ref().map(|m| m.get(&k).copied().unwrap_or(0)),
                error: if p.error_code != 0 {
                    kerr(p.error_code)
                } else {
                    String::new()
                },
                ..Default::default()
            };
            if pi.start_offset >= 0 && pi.end_offset > pi.start_offset {
                pi.messages = pi.end_offset - pi.start_offset;
            }
            d.replication_factor = d.replication_factor.max(pi.replicas.len());
            d.messages += pi.messages;
            if let (Some(a), Some(b)) = (d.size.as_mut(), pi.size) {
                *a += b;
            }
            d.partitions.push(pi);
        }
        Ok(d)
    }

    pub fn create_topic(&self, r: &CreateTopicReq) -> Result<()> {
        self.check_writable()?;
        let name = r.name.trim();
        if name.is_empty() {
            bail!("topic name is required");
        }
        let topic = CreatableTopic::default()
            .with_name(tname(name))
            .with_num_partitions(if r.partitions <= 0 { -1 } else { r.partitions })
            .with_replication_factor(if r.replication_factor <= 0 {
                -1
            } else {
                r.replication_factor
            })
            .with_configs(
                r.configs
                    .iter()
                    .filter(|(k, _)| !k.trim().is_empty())
                    .map(|(k, v)| {
                        CreatableTopicConfig::default()
                            .with_name(sname(k.trim()))
                            .with_value(Some(sname(v)))
                    })
                    .collect(),
            );
        let req = CreateTopicsRequest::default()
            .with_topics(vec![topic])
            .with_timeout_ms(30_000);
        let ctrl = self.client.controller()?;
        let resp = self.client.with_broker(ctrl, false, |c| c.send(&req, 7))?;
        for t in resp.topics {
            code_err(t.error_code, t.error_message.as_ref().map(|s| s.as_str()))?;
        }
        Ok(())
    }

    pub fn delete_topic(&self, topic: &str) -> Result<()> {
        self.check_writable()?;
        let ctrl = self.client.controller()?;
        let resp = self.client.with_broker(ctrl, false, |c| {
            let v = c.version::<DeleteTopicsRequest>(6)?;
            let mut req = DeleteTopicsRequest::default().with_timeout_ms(30_000);
            if v >= 6 {
                req = req.with_topics(vec![
                    DeleteTopicState::default().with_name(Some(tname(topic))),
                ]);
            } else {
                req = req.with_topic_names(vec![tname(topic)]);
            }
            c.send_version(&req, v)
        })?;
        for r in resp.responses {
            code_err(r.error_code, r.error_message.as_ref().map(|s| s.as_str()))?;
        }
        Ok(())
    }

    /// Increases the partition count to `total`.
    pub fn set_partitions(&self, topic: &str, total: i32) -> Result<()> {
        self.check_writable()?;
        let req = CreatePartitionsRequest::default()
            .with_topics(vec![
                CreatePartitionsTopic::default()
                    .with_name(tname(topic))
                    .with_count(total)
                    .with_assignments(None),
            ])
            .with_timeout_ms(30_000);
        let ctrl = self.client.controller()?;
        let resp = self.client.with_broker(ctrl, false, |c| c.send(&req, 3))?;
        for r in resp.results {
            code_err(r.error_code, r.error_message.as_ref().map(|s| s.as_str()))?;
        }
        Ok(())
    }

    /// Deletes all records currently in the topic (or in some partitions).
    pub fn purge_topic(&self, topic: &str, partitions: &[i32]) -> Result<()> {
        self.check_writable()?;
        let md = self.topic_metadata(topic)?;
        let mut parts: Vec<(String, i32)> = md.topics[0]
            .partitions
            .iter()
            .map(|p| (topic.to_string(), p.partition_index))
            .collect();
        if !partitions.is_empty() {
            parts.retain(|(_, p)| partitions.contains(p));
        }
        let ends = self.list_offsets(&md, &parts, LATEST)?;
        let mut by_leader: BTreeMap<i32, Vec<DeleteRecordsPartition>> = BTreeMap::new();
        for p in &md.topics[0].partitions {
            if !partitions.is_empty() && !partitions.contains(&p.partition_index) {
                continue;
            }
            let end = ends
                .get(&(topic.to_string(), p.partition_index))
                .ok_or_else(|| {
                    anyhow!("partition {}: end offset unavailable", p.partition_index)
                })?;
            by_leader.entry(p.leader_id.0).or_default().push(
                DeleteRecordsPartition::default()
                    .with_partition_index(p.partition_index)
                    .with_offset(*end),
            );
        }
        for (l, ps) in by_leader {
            let req = DeleteRecordsRequest::default()
                .with_topics(vec![
                    DeleteRecordsTopic::default()
                        .with_name(tname(topic))
                        .with_partitions(ps),
                ])
                .with_timeout_ms(30_000);
            let resp = self.client.with_broker(l, false, |c| c.send(&req, 2))?;
            for t in resp.topics {
                for p in t.partitions {
                    if p.error_code == 44 {
                        bail!(
                            "partition {}: {} (compacted topics cannot be purged)",
                            p.partition_index,
                            kerr(p.error_code)
                        );
                    }
                    if p.error_code != 0 {
                        bail!("partition {}: {}", p.partition_index, kerr(p.error_code));
                    }
                }
            }
        }
        Ok(())
    }

    fn describe_configs(
        &self,
        resource_type: i8,
        name: &str,
        broker: Option<i32>,
    ) -> Result<Vec<ConfigEntry>> {
        let req = DescribeConfigsRequest::default()
            .with_resources(vec![
                DescribeConfigsResource::default()
                    .with_resource_type(resource_type)
                    .with_resource_name(sname(name))
                    .with_configuration_keys(None),
            ])
            .with_include_synonyms(true);
        let resp = match broker {
            Some(b) => self.client.send_broker(b, &req, 4)?,
            None => self.client.send_any(&req, 4)?,
        };
        let r = resp
            .results
            .into_iter()
            .next()
            .ok_or_else(|| anyhow!("no configs returned"))?;
        code_err(r.error_code, r.error_message.as_ref().map(|s| s.as_str()))?;
        let mut out: Vec<ConfigEntry> = r
            .configs
            .into_iter()
            .map(|c| {
                let src = config_source(c.config_source);
                let default = c
                    .synonyms
                    .iter()
                    .find(|s| config_source(s.source) != src)
                    .and_then(|s| s.value.as_ref().map(|v| v.as_str().to_string()));
                ConfigEntry {
                    name: c.name.as_str().to_string(),
                    value: c.value.map(|v| v.as_str().to_string()),
                    sensitive: c.is_sensitive,
                    read_only: c.read_only,
                    source: src.to_string(),
                    is_default: if resource_type == 2 {
                        matches!(
                            src,
                            "DEFAULT_CONFIG"
                                | "STATIC_BROKER_CONFIG"
                                | "DYNAMIC_DEFAULT_BROKER_CONFIG"
                        )
                    } else {
                        src == "DEFAULT_CONFIG"
                    },
                    default,
                }
            })
            .collect();
        out.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(out)
    }

    pub fn topic_configs(&self, topic: &str) -> Result<Vec<ConfigEntry>> {
        self.describe_configs(2, topic, None)
    }

    /// Broker configs are read-only in this app: they affect every client.
    pub fn broker_configs(&self, broker: i32) -> Result<Vec<ConfigEntry>> {
        self.describe_configs(4, &broker.to_string(), Some(broker))
    }

    /// Incrementally sets and resets topic configs.
    pub fn alter_topic_configs(
        &self,
        topic: &str,
        set: &[(String, String)],
        reset: &[String],
    ) -> Result<()> {
        self.check_writable()?;
        let mut cfgs: Vec<AlterableConfig> = set
            .iter()
            .map(|(k, v)| {
                AlterableConfig::default()
                    .with_name(sname(k))
                    .with_config_operation(0)
                    .with_value(Some(sname(v)))
            })
            .collect();
        cfgs.extend(reset.iter().map(|k| {
            AlterableConfig::default()
                .with_name(sname(k))
                .with_config_operation(1)
                .with_value(None)
        }));
        if cfgs.is_empty() {
            return Ok(());
        }
        let req = IncrementalAlterConfigsRequest::default().with_resources(vec![
            AlterConfigsResource::default()
                .with_resource_type(2)
                .with_resource_name(sname(topic))
                .with_configs(cfgs),
        ]);
        let resp = self.client.with_any(|c| c.send(&req, 1))?;
        for r in resp.responses {
            code_err(r.error_code, r.error_message.as_ref().map(|s| s.as_str()))?;
        }
        Ok(())
    }

    /// Names of every consumer group (asking every broker).
    pub fn list_group_names(&self) -> Result<Vec<(String, String, String, i32)>> {
        let md = self.client.metadata(Some(&[]))?;
        let mut out = vec![];
        let mut last_err = None;
        let mut ok = false;
        for b in &md.brokers {
            match self
                .client
                .send_broker(b.node_id.0, &ListGroupsRequest::default(), 4)
            {
                Ok(r) if r.error_code == 0 => {
                    ok = true;
                    for g in r.groups {
                        out.push((
                            g.group_id.0.as_str().to_string(),
                            g.protocol_type.as_str().to_string(),
                            g.group_state.as_str().to_string(),
                            b.node_id.0,
                        ));
                    }
                }
                Ok(r) => last_err = Some(anyhow!("{}", kerr(r.error_code))),
                Err(e) => last_err = Some(e),
            }
        }
        if !ok && let Some(e) = last_err {
            return Err(e);
        }
        out.sort();
        out.dedup_by(|a, b| a.0 == b.0);
        Ok(out)
    }
}
