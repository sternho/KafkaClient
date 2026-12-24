//! Consumer groups: list with lag, describe, reset offsets, delete.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use anyhow::{Result, anyhow, bail};
use bytes::Buf;
use kafka_protocol::messages::{
    ConsumerProtocolAssignment, DeleteGroupsRequest, DescribeGroupsRequest, FindCoordinatorRequest,
    GroupId, MetadataResponse, OffsetCommitRequest, OffsetFetchRequest,
    offset_commit_request::{OffsetCommitRequestPartition, OffsetCommitRequestTopic},
    offset_fetch_request::OffsetFetchRequestGroup,
};
use kafka_protocol::protocol::Decodable;

use super::Conn;
use super::admin::{EARLIEST, LATEST};
use super::client::{format_addr, sname, tname};
use super::errors::{code_err, kerr};

#[derive(Clone, Debug, Default)]
pub struct GroupSummary {
    pub name: String,
    pub state: String,
    pub protocol_type: String,
    pub protocol: String,
    pub members: usize,
    pub coordinator: i32,
    pub topics: Vec<String>,
    /// None if lag could not be computed.
    pub total_lag: Option<i64>,
    pub error: String,
}

#[derive(Clone, Debug, Default)]
pub struct GroupMember {
    pub member_id: String,
    pub instance_id: String,
    pub client_id: String,
    pub client_host: String,
    /// "topic-partition"
    pub assigned: Vec<String>,
}

#[derive(Clone, Debug, Default)]
pub struct GroupOffset {
    pub topic: String,
    pub partition: i32,
    /// -1 if none.
    pub committed: i64,
    pub start_offset: i64,
    pub end_offset: i64,
    pub lag: i64,
    pub member_id: String,
    pub client_id: String,
    pub host: String,
}

#[derive(Clone, Debug, Default)]
pub struct GroupDetail {
    pub summary: GroupSummary,
    pub members: Vec<GroupMember>,
    pub offsets: Vec<GroupOffset>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ResetStrategy {
    Earliest,
    Latest,
    Offset,
    Timestamp,
    Shift,
}

#[derive(Clone, Debug)]
pub struct ResetReq {
    /// Empty = every topic the group has offsets for.
    pub topics: Vec<String>,
    /// Restricts the reset when exactly one topic is given.
    pub partitions: Vec<i32>,
    pub strategy: ResetStrategy,
    pub offset: i64,
    pub timestamp: i64,
    pub shift: i64,
    pub dry_run: bool,
}

#[derive(Clone, Debug, Default)]
pub struct ResetRow {
    pub topic: String,
    pub partition: i32,
    pub current: i64,
    pub new: i64,
    pub error: String,
}

struct Described {
    state: String,
    protocol_type: String,
    protocol: String,
    members: Vec<GroupMember>,
    error: String,
}

/// Decodes a consumer member assignment (version prefix + struct).
fn assignment(b: &[u8]) -> Vec<String> {
    if b.len() < 2 {
        return vec![];
    }
    let mut buf = bytes::Bytes::copy_from_slice(b);
    let v = buf.get_i16();
    let v = v.clamp(0, 3);
    match ConsumerProtocolAssignment::decode(&mut buf, v) {
        Ok(a) => a
            .assigned_partitions
            .iter()
            .flat_map(|t| {
                t.partitions
                    .iter()
                    .map(move |p| format!("{}-{p}", t.topic.0.as_str()))
            })
            .collect(),
        Err(_) => vec![],
    }
}

impl Conn {
    /// Coordinators of several groups (batched where the broker allows it).
    fn coordinators(&self, groups: &[String]) -> Result<HashMap<String, i32>> {
        let mut out = HashMap::new();
        let batched = self.client.with_any(|c| {
            Ok(c.version::<FindCoordinatorRequest>(4)
                .map(|v| v >= 4)
                .unwrap_or(false))
        })?;
        if batched {
            for chunk in groups.chunks(100) {
                let req = FindCoordinatorRequest::default()
                    .with_key_type(0)
                    .with_coordinator_keys(chunk.iter().map(|g| sname(g)).collect());
                let resp = self.client.send_any(&req, 4)?;
                for c in resp.coordinators {
                    if c.error_code == 0 {
                        out.insert(c.key.as_str().to_string(), c.node_id.0);
                        let _ = format_addr(c.host.as_str(), c.port);
                    }
                }
            }
        } else {
            for g in groups {
                if let Ok(id) = self.client.coordinator(g) {
                    out.insert(g.clone(), id);
                }
            }
        }
        Ok(out)
    }

    fn describe_groups(&self, coord: i32, groups: &[String]) -> Result<HashMap<String, Described>> {
        let req = DescribeGroupsRequest::default()
            .with_groups(groups.iter().map(|g| GroupId(sname(g))).collect());
        let resp = self.client.send_broker(coord, &req, 5)?;
        let mut out = HashMap::new();
        for g in resp.groups {
            let members = g
                .members
                .iter()
                .map(|m| GroupMember {
                    member_id: m.member_id.as_str().to_string(),
                    instance_id: m
                        .group_instance_id
                        .as_ref()
                        .map(|s| s.as_str().to_string())
                        .unwrap_or_default(),
                    client_id: m.client_id.as_str().to_string(),
                    client_host: m.client_host.as_str().to_string(),
                    assigned: if g.protocol_type.as_str() == "consumer" {
                        assignment(&m.member_assignment)
                    } else {
                        vec![]
                    },
                })
                .collect();
            out.insert(
                g.group_id.0.as_str().to_string(),
                Described {
                    state: g.group_state.as_str().to_string(),
                    protocol_type: g.protocol_type.as_str().to_string(),
                    protocol: g.protocol_data.as_str().to_string(),
                    members,
                    error: if g.error_code != 0 {
                        kerr(g.error_code)
                    } else {
                        String::new()
                    },
                },
            );
        }
        Ok(out)
    }

    /// Committed offsets of groups on one coordinator.
    fn fetch_offsets(
        &self,
        coord: i32,
        groups: &[String],
    ) -> Result<HashMap<String, Result<BTreeMap<(String, i32), i64>, String>>> {
        let batched = self.client.with_broker(coord, true, |c| {
            Ok(c.version::<OffsetFetchRequest>(9)
                .map(|v| v >= 8)
                .unwrap_or(false))
        })?;
        let mut out = HashMap::new();
        if batched {
            for chunk in groups.chunks(50) {
                let req = OffsetFetchRequest::default().with_groups(
                    chunk
                        .iter()
                        .map(|g| {
                            OffsetFetchRequestGroup::default()
                                .with_group_id(GroupId(sname(g)))
                                .with_topics(None)
                        })
                        .collect(),
                );
                let resp = self.client.send_broker(coord, &req, 9)?;
                for g in resp.groups {
                    let name = g.group_id.0.as_str().to_string();
                    if g.error_code != 0 {
                        out.insert(name, Err(kerr(g.error_code)));
                        continue;
                    }
                    let mut m = BTreeMap::new();
                    for t in g.topics {
                        for p in t.partitions {
                            if p.error_code == 0 {
                                m.insert(
                                    (t.name.0.as_str().to_string(), p.partition_index),
                                    p.committed_offset,
                                );
                            }
                        }
                    }
                    out.insert(name, Ok(m));
                }
            }
        } else {
            for g in groups {
                let req = OffsetFetchRequest::default()
                    .with_group_id(GroupId(sname(g)))
                    .with_topics(None);
                match self.client.send_broker(coord, &req, 7) {
                    Ok(resp) if resp.error_code != 0 => {
                        out.insert(g.clone(), Err(kerr(resp.error_code)));
                    }
                    Ok(resp) => {
                        let mut m = BTreeMap::new();
                        for t in resp.topics {
                            for p in t.partitions {
                                if p.error_code == 0 {
                                    m.insert(
                                        (t.name.0.as_str().to_string(), p.partition_index),
                                        p.committed_offset,
                                    );
                                }
                            }
                        }
                        out.insert(g.clone(), Ok(m));
                    }
                    Err(e) => {
                        out.insert(g.clone(), Err(format!("{e:#}")));
                    }
                }
            }
        }
        Ok(out)
    }

    fn metadata_for(&self, topics: &BTreeSet<String>) -> Result<MetadataResponse> {
        let list: Vec<String> = topics.iter().cloned().collect();
        self.client.metadata(Some(&list))
    }

    pub fn list_groups(&self) -> Result<Vec<GroupSummary>> {
        let listed = self.list_group_names()?;
        let names: Vec<String> = listed.iter().map(|g| g.0.clone()).collect();
        let mut out: BTreeMap<String, GroupSummary> = listed
            .iter()
            .map(|(n, pt, st, b)| {
                (
                    n.clone(),
                    GroupSummary {
                        name: n.clone(),
                        protocol_type: pt.clone(),
                        state: st.clone(),
                        coordinator: *b,
                        ..Default::default()
                    },
                )
            })
            .collect();
        if names.is_empty() {
            return Ok(vec![]);
        }
        let coords = self.coordinators(&names)?;
        let mut by_coord: BTreeMap<i32, Vec<String>> = BTreeMap::new();
        for (g, c) in &coords {
            by_coord.entry(*c).or_default().push(g.clone());
        }
        let mut committed_all: HashMap<String, BTreeMap<(String, i32), i64>> = HashMap::new();
        for (coord, groups) in &by_coord {
            for chunk in groups.chunks(100) {
                if let Ok(d) = self.describe_groups(*coord, chunk) {
                    for (g, d) in d {
                        if let Some(s) = out.get_mut(&g) {
                            s.coordinator = *coord;
                            s.state = d.state;
                            s.protocol = d.protocol;
                            s.protocol_type = d.protocol_type;
                            s.members = d.members.len();
                            s.error = d.error;
                        }
                    }
                }
            }
            match self.fetch_offsets(*coord, groups) {
                Ok(m) => {
                    for (g, r) in m {
                        match r {
                            Ok(c) => {
                                committed_all.insert(g, c);
                            }
                            Err(e) => {
                                if let Some(s) = out.get_mut(&g) {
                                    s.error = e;
                                }
                            }
                        }
                    }
                }
                Err(e) => {
                    for g in groups {
                        if let Some(s) = out.get_mut(g) {
                            s.error = format!("{e:#}");
                        }
                    }
                }
            }
        }
        let topics: BTreeSet<String> = committed_all
            .values()
            .flat_map(|m| m.keys().map(|k| k.0.clone()))
            .collect();
        let ends = if topics.is_empty() {
            HashMap::new()
        } else {
            let md = self.metadata_for(&topics)?;
            let parts: Vec<(String, i32)> = committed_all
                .values()
                .flat_map(|m| m.keys().cloned())
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect();
            self.list_offsets(&md, &parts, LATEST).unwrap_or_default()
        };
        for (g, committed) in &committed_all {
            let Some(s) = out.get_mut(g) else { continue };
            s.topics = committed
                .keys()
                .map(|k| k.0.clone())
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect();
            let mut total = 0i64;
            for (k, off) in committed {
                if let Some(e) = ends.get(k)
                    && *off >= 0
                {
                    total += (e - off).max(0);
                }
            }
            s.total_lag = Some(total);
        }
        Ok(out.into_values().collect())
    }

    pub fn get_group(&self, group: &str) -> Result<GroupDetail> {
        let coord = self.client.coordinator(group)?;
        let d = self
            .describe_groups(coord, &[group.to_string()])?
            .remove(group)
            .ok_or_else(|| anyhow!("group {group} not found"))?;
        if !d.error.is_empty() {
            bail!("{}", d.error);
        }
        let committed = match self
            .fetch_offsets(coord, &[group.to_string()])?
            .remove(group)
        {
            Some(Ok(c)) => c,
            Some(Err(e)) => bail!("{e}"),
            None => BTreeMap::new(),
        };
        // Partitions assigned to members but without commits count too.
        let mut keys: BTreeSet<(String, i32)> = committed.keys().cloned().collect();
        let mut owner: HashMap<(String, i32), &GroupMember> = HashMap::new();
        for m in &d.members {
            for a in &m.assigned {
                if let Some((t, p)) = a.rsplit_once('-')
                    && let Ok(p) = p.parse::<i32>()
                {
                    keys.insert((t.to_string(), p));
                    owner.insert((t.to_string(), p), m);
                }
            }
        }
        let topics: BTreeSet<String> = keys.iter().map(|k| k.0.clone()).collect();
        let (starts, ends) = if topics.is_empty() {
            (HashMap::new(), HashMap::new())
        } else {
            let md = self.metadata_for(&topics)?;
            let parts: Vec<(String, i32)> = keys.iter().cloned().collect();
            (
                self.list_offsets(&md, &parts, EARLIEST).unwrap_or_default(),
                self.list_offsets(&md, &parts, LATEST).unwrap_or_default(),
            )
        };
        let mut offsets = vec![];
        let mut total = 0;
        for k in &keys {
            let c = committed.get(k).copied().unwrap_or(-1);
            let e = ends.get(k).copied().unwrap_or(-1);
            let lag = if c >= 0 && e >= 0 {
                (e - c).max(0)
            } else if e >= 0 {
                e - starts.get(k).copied().unwrap_or(0)
            } else {
                0
            };
            total += lag;
            let m = owner.get(k);
            offsets.push(GroupOffset {
                topic: k.0.clone(),
                partition: k.1,
                committed: c,
                start_offset: starts.get(k).copied().unwrap_or(-1),
                end_offset: e,
                lag,
                member_id: m.map(|m| m.member_id.clone()).unwrap_or_default(),
                client_id: m.map(|m| m.client_id.clone()).unwrap_or_default(),
                host: m.map(|m| m.client_host.clone()).unwrap_or_default(),
            });
        }
        Ok(GroupDetail {
            summary: GroupSummary {
                name: group.to_string(),
                state: d.state,
                protocol_type: d.protocol_type,
                protocol: d.protocol,
                members: d.members.len(),
                coordinator: coord,
                topics: topics.into_iter().collect(),
                total_lag: Some(total),
                error: String::new(),
            },
            members: d.members,
            offsets,
        })
    }

    /// Plans and (unless dry_run) commits new offsets for a group.
    pub fn reset_offsets(&self, group: &str, r: &ResetReq) -> Result<Vec<ResetRow>> {
        if !r.dry_run {
            self.check_writable()?;
        }
        let coord = self.client.coordinator(group)?;
        let d = self
            .describe_groups(coord, &[group.to_string()])?
            .remove(group)
            .ok_or_else(|| anyhow!("group {group} not found"))?;
        if !d.members.is_empty() && !r.dry_run {
            bail!(
                "the consumer group has active members; stop all consumers of this group before resetting offsets"
            );
        }
        let committed = match self
            .fetch_offsets(coord, &[group.to_string()])?
            .remove(group)
        {
            Some(Ok(c)) => c,
            Some(Err(e)) => bail!("{e}"),
            None => BTreeMap::new(),
        };
        let mut topics: Vec<String> = r
            .topics
            .iter()
            .filter(|t| !t.trim().is_empty())
            .cloned()
            .collect();
        if topics.is_empty() {
            topics = committed
                .keys()
                .map(|k| k.0.clone())
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect();
        }
        if topics.is_empty() {
            bail!("the group has no committed offsets; choose a topic to reset");
        }
        let md = self.client.metadata(Some(&topics))?;
        for t in &topics {
            super::admin::topic_err(&md, t)?;
        }
        let mut parts: Vec<(String, i32)> = vec![];
        for t in &md.topics {
            let Some(n) = t.name.as_ref() else { continue };
            for p in &t.partitions {
                if topics.len() == 1
                    && !r.partitions.is_empty()
                    && !r.partitions.contains(&p.partition_index)
                {
                    continue;
                }
                parts.push((n.0.as_str().to_string(), p.partition_index));
            }
        }
        parts.sort();
        let starts = self.list_offsets(&md, &parts, EARLIEST)?;
        let ends = self.list_offsets(&md, &parts, LATEST)?;
        let at = if r.strategy == ResetStrategy::Timestamp {
            Some(self.list_offsets(&md, &parts, r.timestamp)?)
        } else {
            None
        };
        let mut rows = vec![];
        let mut commit: BTreeMap<String, Vec<OffsetCommitRequestPartition>> = BTreeMap::new();
        for k in &parts {
            let mut row = ResetRow {
                topic: k.0.clone(),
                partition: k.1,
                current: committed.get(k).copied().unwrap_or(-1),
                ..Default::default()
            };
            let (Some(&st), Some(&en)) = (starts.get(k), ends.get(k)) else {
                row.error = "offsets unavailable".into();
                rows.push(row);
                continue;
            };
            let target = match r.strategy {
                ResetStrategy::Earliest => st,
                ResetStrategy::Latest => en,
                ResetStrategy::Offset => r.offset,
                ResetStrategy::Timestamp => match at.as_ref().and_then(|a| a.get(k)) {
                    Some(&o) if o >= 0 => o,
                    _ => en,
                },
                ResetStrategy::Shift => (if row.current >= 0 { row.current } else { en }) + r.shift,
            };
            row.new = target.clamp(st, en.max(st));
            commit.entry(k.0.clone()).or_default().push(
                OffsetCommitRequestPartition::default()
                    .with_partition_index(k.1)
                    .with_committed_offset(row.new)
                    .with_committed_leader_epoch(-1),
            );
            rows.push(row);
        }
        if r.dry_run || commit.is_empty() {
            return Ok(rows);
        }
        let resp = self.client.with_broker(coord, false, |c| {
            let v = c.version::<OffsetCommitRequest>(9)?;
            let mut req = OffsetCommitRequest::default()
                .with_group_id(GroupId(sname(group)))
                .with_generation_id_or_member_epoch(-1)
                .with_member_id(sname(""))
                .with_topics(
                    commit
                        .iter()
                        .map(|(t, ps)| {
                            OffsetCommitRequestTopic::default()
                                .with_name(tname(t))
                                .with_partitions(ps.clone())
                        })
                        .collect(),
                );
            if (2..=4).contains(&v) {
                req = req.with_retention_time_ms(-1);
            }
            c.send_version(&req, v)
        })?;
        for t in resp.topics {
            for p in t.partitions {
                if p.error_code != 0
                    && let Some(row) = rows
                        .iter_mut()
                        .find(|r| r.topic == t.name.0.as_str() && r.partition == p.partition_index)
                {
                    row.error = kerr(p.error_code);
                }
            }
        }
        Ok(rows)
    }

    pub fn delete_group(&self, group: &str) -> Result<()> {
        self.check_writable()?;
        let coord = self.client.coordinator(group)?;
        let req = DeleteGroupsRequest::default().with_groups_names(vec![GroupId(sname(group))]);
        let resp = self.client.with_broker(coord, false, |c| c.send(&req, 2))?;
        for r in resp.results {
            code_err(r.error_code, None)?;
        }
        self.client.forget_coordinator(group);
        Ok(())
    }
}

/// How one consumer group is doing on one topic.
#[derive(Clone, Debug, Default)]
pub struct TopicConsumer {
    pub group: String,
    pub state: String,
    pub members: usize,
    /// (partition, committed offset or -1, start offset, end offset)
    pub partitions: Vec<(i32, i64, i64, i64)>,
    /// Members assigned partitions of the topic: (client id, host, partitions).
    pub clients: Vec<(String, String, Vec<i32>)>,
}

impl TopicConsumer {
    /// Messages the group has consumed: committed offset minus the log
    /// start (messages already deleted by retention are not counted).
    pub fn consumed(&self) -> i64 {
        self.partitions
            .iter()
            .filter(|p| p.1 >= 0)
            .map(|p| (p.1 - p.2).max(0))
            .sum()
    }
    pub fn lag(&self) -> i64 {
        self.partitions
            .iter()
            .map(|p| {
                if p.1 >= 0 {
                    (p.3 - p.1).max(0)
                } else {
                    (p.3 - p.2).max(0)
                }
            })
            .sum()
    }
}

/// A topic's own offsets plus the consumer groups reading it.
#[derive(Clone, Debug, Default)]
pub struct TopicPositions {
    /// (partition, start offset, end offset) of the topic itself.
    pub partitions: Vec<(i32, i64, i64)>,
    pub groups: Vec<TopicConsumer>,
}

impl TopicPositions {
    /// Sum of the partitions' end offsets.
    pub fn end_total(&self) -> i64 {
        self.partitions.iter().map(|p| p.2).sum()
    }
}

impl Conn {
    /// Every consumer group with committed offsets on a topic.
    pub fn topic_consumers(&self, topic: &str) -> Result<Vec<TopicConsumer>> {
        Ok(self.topic_positions(topic)?.groups)
    }

    /// A topic's start and end offsets per partition, and every consumer
    /// group with committed offsets on it or members assigned to it.
    pub fn topic_positions(&self, topic: &str) -> Result<TopicPositions> {
        let md = self.topic_metadata(topic)?;
        let parts: Vec<(String, i32)> = md.topics[0]
            .partitions
            .iter()
            .map(|p| (topic.to_string(), p.partition_index))
            .collect();
        let starts = self.list_offsets(&md, &parts, EARLIEST).unwrap_or_default();
        let ends = self.list_offsets(&md, &parts, LATEST).unwrap_or_default();
        let mut positions = TopicPositions {
            partitions: parts
                .iter()
                .map(|k| {
                    (
                        k.1,
                        starts.get(k).copied().unwrap_or(0),
                        ends.get(k).copied().unwrap_or(0),
                    )
                })
                .collect(),
            groups: vec![],
        };
        positions.partitions.sort();
        let names: Vec<String> = self.list_group_names()?.into_iter().map(|g| g.0).collect();
        if names.is_empty() {
            return Ok(positions);
        }
        let coords = self.coordinators(&names)?;
        let mut by_coord: BTreeMap<i32, Vec<String>> = BTreeMap::new();
        for (g, c) in coords {
            by_coord.entry(c).or_default().push(g);
        }
        let mut out = vec![];
        for (coord, groups) in by_coord {
            let Ok(committed) = self.fetch_offsets(coord, &groups) else {
                continue;
            };
            let described = self.describe_groups(coord, &groups).unwrap_or_default();
            let prefix = format!("{topic}-");
            let users: Vec<String> = groups
                .iter()
                .filter(|g| {
                    committed
                        .get(*g)
                        .is_some_and(|r| r.as_ref().is_ok_and(|m| m.keys().any(|k| k.0 == topic)))
                        || described.get(*g).is_some_and(|d| {
                            d.members
                                .iter()
                                .any(|m| m.assigned.iter().any(|a| a.starts_with(&prefix)))
                        })
                })
                .cloned()
                .collect();
            let empty = BTreeMap::new();
            for g in users {
                let m = match committed.get(&g) {
                    Some(Ok(m)) => m,
                    _ => &empty,
                };
                let mut tc = TopicConsumer {
                    group: g.clone(),
                    ..Default::default()
                };
                if let Some(d) = described.get(&g) {
                    tc.state = d.state.clone();
                    tc.members = d.members.len();
                    for mem in &d.members {
                        let ps: Vec<i32> = mem
                            .assigned
                            .iter()
                            .filter_map(|a| a.rsplit_once('-'))
                            .filter(|(t, _)| *t == topic)
                            .filter_map(|(_, p)| p.parse().ok())
                            .collect();
                        if !ps.is_empty() {
                            tc.clients
                                .push((mem.client_id.clone(), mem.client_host.clone(), ps));
                        }
                    }
                }
                for (t, p) in &parts {
                    let k = (t.clone(), *p);
                    tc.partitions.push((
                        *p,
                        m.get(&k).copied().unwrap_or(-1),
                        starts.get(&k).copied().unwrap_or(0),
                        ends.get(&k).copied().unwrap_or(0),
                    ));
                }
                tc.partitions.sort();
                out.push(tc);
            }
        }
        out.sort_by(|a, b| a.group.cmp(&b.group));
        positions.groups = out;
        Ok(positions)
    }

    /// The consumer groups reading each topic, for the topic list: groups
    /// with committed offsets on a topic or members assigned to it.
    ///
    /// One OffsetFetch and one DescribeGroups per group coordinator (all
    /// groups batched), and no offset listing, so it stays cheap for the
    /// brokers even with many topics.
    pub fn consumer_groups_by_topic(&self) -> Result<BTreeMap<String, BTreeSet<String>>> {
        let names: Vec<String> = self.list_group_names()?.into_iter().map(|g| g.0).collect();
        let mut out: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        if names.is_empty() {
            return Ok(out);
        }
        let mut by_coord: BTreeMap<i32, Vec<String>> = BTreeMap::new();
        for (g, c) in self.coordinators(&names)? {
            by_coord.entry(c).or_default().push(g);
        }
        for (coord, groups) in by_coord {
            if let Ok(committed) = self.fetch_offsets(coord, &groups) {
                for (g, r) in committed {
                    if let Ok(m) = r {
                        for (t, _) in m.keys() {
                            out.entry(t.clone()).or_default().insert(g.clone());
                        }
                    }
                }
            }
            for (g, d) in self.describe_groups(coord, &groups).unwrap_or_default() {
                for m in d.members {
                    for a in m.assigned {
                        if let Some((t, _)) = a.rsplit_once('-') {
                            out.entry(t.to_string()).or_default().insert(g.clone());
                        }
                    }
                }
            }
        }
        Ok(out)
    }
}
