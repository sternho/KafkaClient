//! Browsing and searching messages, gently: no consumer group (no
//! rebalances, no offset commits), no fetch session (no slot in the broker's
//! fetch session cache), small fetches, and reads throttled to the cluster's
//! read-speed cap.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Result, anyhow, bail};
use bytes::{Buf, Bytes};
use kafka_protocol::messages::FetchRequest;
use kafka_protocol::messages::fetch_request::{FetchPartition, FetchTopic};
use kafka_protocol::records::RecordBatchDecoder;

use super::Conn;
use super::admin::{EARLIEST, LATEST};
use super::client::tname;
use super::codec::Decoded;
use super::conn::BrokerConn;
use super::errors::kerr;
use super::filter::{self, Candidate, FilterSet};
use super::murmur::key_partition;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Start {
    /// From the beginning.
    Earliest,
    /// Only new messages (always live).
    Latest,
    /// The last `limit` messages of each partition.
    LastN,
    /// From `offset` in each partition.
    Offset,
    /// From the first message at or after `timestamp`.
    Timestamp,
}

#[derive(Clone, Debug)]
pub struct ConsumeReq {
    pub start: Start,
    pub offset: i64,
    /// Unix millis, for Start::Timestamp.
    pub timestamp: i64,
    /// Unix millis; 0 = no end.
    pub end_timestamp: i64,
    /// Empty = all.
    pub partitions: Vec<i32>,
    /// Max matching messages returned.
    pub limit: usize,
    /// Stop after scanning this many records; 0 = no limit.
    pub max_scan: u64,
    pub live: bool,
    pub key_format: String,
    pub value_format: String,
    pub filters: FilterSet,
    /// With a case-sensitive "key equals X" filter, only scan the partition
    /// the Java default partitioner maps X to.
    pub key_partition_hint: bool,
}

impl Default for ConsumeReq {
    fn default() -> Self {
        ConsumeReq {
            start: Start::LastN,
            offset: 0,
            timestamp: 0,
            end_timestamp: 0,
            partitions: vec![],
            limit: 100,
            max_scan: 0,
            live: false,
            key_format: "auto".into(),
            value_format: "auto".into(),
            filters: FilterSet::default(),
            key_partition_hint: false,
        }
    }
}

pub const MAX_LIMIT: usize = 100_000;
const IDLE_TIMEOUT: Duration = Duration::from_secs(3);
const PROGRESS_TICK: Duration = Duration::from_millis(400);
/// Any browse/search (including live tail) stops after this long, so a
/// forgotten window cannot keep reading forever.
pub const MAX_SESSION: Duration = Duration::from_secs(30 * 60);

impl ConsumeReq {
    /// A search (any filter) must read a bounded date/time range, so it can
    /// never scan a whole topic. Filtering only new messages needs no range.
    pub fn validate(&self) -> Result<()> {
        filter::compile(&self.filters)?;
        if self.filters.filters.is_empty() || self.start == Start::Latest {
            return Ok(());
        }
        if self.start != Start::Timestamp || self.timestamp <= 0 || self.end_timestamp <= 0 {
            bail!("searching with filters needs a date/time range: set both From and Until");
        }
        if self.end_timestamp <= self.timestamp {
            bail!("the Until time must be after the From time");
        }
        if self.live {
            bail!(
                "a search over a date/time range cannot be live; use \"New messages only\" to filter live messages"
            );
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Default)]
pub struct Message {
    pub partition: i32,
    pub offset: i64,
    pub timestamp: i64,
    pub key: Decoded,
    pub value: Decoded,
    pub headers: Vec<(String, String)>,
    pub size: usize,
}

#[derive(Clone, Debug)]
pub struct PartitionRange {
    pub partition: i32,
    /// First offset to read.
    pub start: i64,
    /// High watermark when the scan began.
    pub end: i64,
}

#[derive(Clone, Debug)]
pub enum Event {
    Meta(Vec<PartitionRange>),
    Message(Box<Message>),
    Progress {
        scanned: u64,
        matched: u64,
        elapsed_ms: u128,
    },
    /// reason: end, limit, maxScan, timeout, stopped
    Done {
        reason: String,
        scanned: u64,
        matched: u64,
        elapsed_ms: u128,
    },
    Error(String),
}

/// Splits a fetch response's records into complete batches (the last batch
/// may be cut off at the fetch size limit).
fn complete_batches(mut b: Bytes) -> Vec<Bytes> {
    let mut out = vec![];
    while b.len() >= 12 {
        let len = i32::from_be_bytes([b[8], b[9], b[10], b[11]]);
        if len < 0 {
            break;
        }
        let total = 12 + len as usize;
        if b.len() < total {
            break;
        }
        out.push(b.split_to(total));
    }
    out
}

struct PartState {
    next: i64,
    /// Offset to stop at (exclusive); None when live.
    end: Option<i64>,
    done: bool,
}

impl Conn {
    fn plan_ranges(
        &self,
        topic: &str,
        r: &ConsumeReq,
        m: &filter::Matcher,
    ) -> Result<(Vec<PartitionRange>, HashMap<i32, i32>)> {
        let md = self.topic_metadata(topic)?;
        let t = &md.topics[0];
        let n = t.partitions.len();
        let leaders: HashMap<i32, i32> = t
            .partitions
            .iter()
            .map(|p| (p.partition_index, p.leader_id.0))
            .collect();
        let mut parts: Vec<i32> = if r.partitions.is_empty() {
            (0..n as i32).collect()
        } else {
            r.partitions.clone()
        };
        if r.key_partition_hint
            && let Some(k) = m.exact_key()
        {
            parts = vec![key_partition(k.as_bytes(), n)];
        }
        for p in &parts {
            if *p < 0 || *p as usize >= n {
                bail!("partition {p} does not exist (topic has {n})");
            }
        }
        let tp: Vec<(String, i32)> = parts.iter().map(|p| (topic.to_string(), *p)).collect();
        let starts = self.list_offsets(&md, &tp, EARLIEST)?;
        let ends = self.list_offsets(&md, &tp, LATEST)?;
        let at = if r.start == Start::Timestamp {
            Some(self.list_offsets(&md, &tp, r.timestamp)?)
        } else {
            None
        };
        let mut out = vec![];
        for p in parts {
            let k = (topic.to_string(), p);
            let (Some(&low), Some(&end)) = (starts.get(&k), ends.get(&k)) else {
                bail!("partition {p}: offsets unavailable (is the leader available?)");
            };
            let start = match r.start {
                Start::Earliest => low,
                Start::Latest => end,
                Start::LastN => low.max(end - r.limit as i64),
                Start::Offset => low.max(r.offset.min(end)),
                Start::Timestamp => match at.as_ref().and_then(|a| a.get(&k)) {
                    Some(&o) if o >= 0 => low.max(o.min(end)),
                    _ => end, // nothing at or after the time
                },
            };
            out.push(PartitionRange {
                partition: p,
                start,
                end,
            });
        }
        out.sort_by_key(|p| p.partition);
        Ok((out, leaders))
    }

    /// Reads messages and calls emit for every event, until the scan
    /// completes, a limit is reached, or `stop` is set.
    pub fn consume(
        self: &Arc<Self>,
        topic: &str,
        mut r: ConsumeReq,
        stop: &AtomicBool,
        emit: &mut dyn FnMut(Event),
    ) {
        if let Err(e) = self.consume_inner(topic, &mut r, stop, emit) {
            emit(Event::Error(format!("{e:#}")));
        }
    }

    fn consume_inner(
        self: &Arc<Self>,
        topic: &str,
        r: &mut ConsumeReq,
        stop: &AtomicBool,
        emit: &mut dyn FnMut(Event),
    ) -> Result<()> {
        let began = Instant::now();
        if r.limit == 0 {
            r.limit = 100;
        }
        r.limit = r.limit.min(MAX_LIMIT);
        if r.start == Start::Latest {
            r.live = true;
        }
        r.validate()?;
        let m = filter::compile(&r.filters)?;
        let _slot = self.acquire_session()?;
        let (ranges, mut leaders) = self.plan_ranges(topic, r, &m)?;
        if r.start == Start::LastN {
            // "Last N per partition": allow N messages from every partition.
            r.limit = (r.limit * ranges.len().max(1)).min(MAX_LIMIT);
        }
        emit(Event::Meta(ranges.clone()));

        let mut state: BTreeMap<i32, PartState> = BTreeMap::new();
        for pr in &ranges {
            let done = !r.live && pr.start >= pr.end;
            state.insert(
                pr.partition,
                PartState {
                    next: pr.start,
                    end: if r.live { None } else { Some(pr.end) },
                    done,
                },
            );
        }
        let (mut scanned, mut matched) = (0u64, 0u64);
        let done = |reason: &str, scanned: u64, matched: u64| Event::Done {
            reason: reason.into(),
            scanned,
            matched,
            elapsed_ms: began.elapsed().as_millis(),
        };
        if !r.live && state.values().all(|s| s.done) {
            emit(done("end", 0, 0));
            return Ok(());
        }

        // Each fetch holds at most half a second of the allowed rate, so even
        // the first fetch is not a large burst.
        let rate = self.cluster.read_bytes_per_sec();
        let fetch_max = (rate / 2.0).clamp(64.0 * 1024.0, 4.0 * 1024.0 * 1024.0) as i32;
        let part_max = fetch_max.min(1 << 20);
        let mut conns: HashMap<i32, BrokerConn> = HashMap::new();
        let mut read_bytes = 0f64;
        let read_start = Instant::now();
        let mut last_progress = Instant::now();
        let mut last_record = Instant::now();

        loop {
            if stop.load(Ordering::Relaxed) {
                emit(done("stopped", scanned, matched));
                return Ok(());
            }
            if began.elapsed() > MAX_SESSION {
                emit(done("timeout", scanned, matched));
                return Ok(());
            }
            // Throttle: wait until the bytes read so far fit the rate.
            let ahead = read_bytes / rate - read_start.elapsed().as_secs_f64();
            if ahead > 0.0 {
                let until = Instant::now() + Duration::from_secs_f64(ahead);
                while Instant::now() < until && !stop.load(Ordering::Relaxed) {
                    std::thread::sleep(
                        Duration::from_millis(50)
                            .min(until.saturating_duration_since(Instant::now())),
                    );
                }
                continue;
            }

            // One fetch per leader that has partitions left.
            let mut by_leader: BTreeMap<i32, Vec<i32>> = BTreeMap::new();
            for (p, s) in &state {
                if !s.done {
                    by_leader
                        .entry(*leaders.get(p).unwrap_or(&-1))
                        .or_default()
                        .push(*p);
                }
            }
            if by_leader.contains_key(&-1) {
                // A partition has no leader right now: refresh and retry.
                std::thread::sleep(Duration::from_millis(500));
                let md = self.topic_metadata(topic)?;
                leaders = md.topics[0]
                    .partitions
                    .iter()
                    .map(|p| (p.partition_index, p.leader_id.0))
                    .collect();
                continue;
            }
            let mut got_any = false;
            let mut stop_reason: Option<&str> = None;
            let mut refresh = false;
            for (leader, parts) in by_leader {
                if stop_reason.is_some() {
                    break;
                }
                let conn = match conns.entry(leader) {
                    std::collections::hash_map::Entry::Occupied(e) => e.into_mut(),
                    std::collections::hash_map::Entry::Vacant(e) => {
                        let c = self.client.dedicated(leader)?;
                        c.set_read_timeout(Duration::from_secs(30));
                        e.insert(c)
                    }
                };
                let fparts: Vec<FetchPartition> = parts
                    .iter()
                    .map(|p| {
                        FetchPartition::default()
                            .with_partition(*p)
                            .with_fetch_offset(state[p].next)
                            .with_partition_max_bytes(part_max)
                            .with_current_leader_epoch(-1)
                            .with_log_start_offset(-1)
                    })
                    .collect();
                let v = conn.version::<FetchRequest>(12)?;
                let mut req = FetchRequest::default()
                    .with_replica_id((-1).into())
                    .with_max_wait_ms(500)
                    .with_min_bytes(1)
                    .with_topics(vec![
                        FetchTopic::default()
                            .with_topic(tname(topic))
                            .with_partitions(fparts),
                    ]);
                if v >= 3 {
                    req = req.with_max_bytes(fetch_max);
                }
                if v >= 4 {
                    req = req.with_isolation_level(0);
                }
                if v >= 7 {
                    // Sessionless full fetch: no fetch session on the broker.
                    req = req.with_session_id(0).with_session_epoch(-1);
                }
                let resp = match conn.send_version(&req, v) {
                    Ok(r) => r,
                    Err(e) => {
                        if conn.broken {
                            conns.remove(&leader);
                            refresh = true;
                            continue;
                        }
                        return Err(e);
                    }
                };
                if resp.error_code != 0 {
                    bail!("fetch: {}", kerr(resp.error_code));
                }
                for t in resp.responses {
                    for pd in t.partitions {
                        let p = pd.partition_index;
                        match pd.error_code {
                            0 => {}
                            1 => {
                                // OFFSET_OUT_OF_RANGE: data was deleted; jump to the log start.
                                let s = state.get_mut(&p).unwrap();
                                if pd.log_start_offset > s.next {
                                    s.next = pd.log_start_offset;
                                } else {
                                    refresh = true;
                                }
                                continue;
                            }
                            6 | 74 | 75 | 5 | 3 => {
                                refresh = true; // leadership moved
                                continue;
                            }
                            code => bail!("partition {p}: {}", kerr(code)),
                        }
                        let Some(records) = pd.records else { continue };
                        read_bytes += records.len() as f64;
                        for batch in complete_batches(records) {
                            if stop_reason.is_some() {
                                break;
                            }
                            let mut b = batch;
                            let set = match RecordBatchDecoder::decode(&mut b) {
                                Ok(s) => s,
                                Err(e) => bail!("partition {p}: cannot decode records: {e}"),
                            };
                            let _ = b.remaining();
                            for rec in set.records {
                                let s = state.get_mut(&p).unwrap();
                                if rec.offset < s.next || s.done {
                                    continue;
                                }
                                s.next = rec.offset + 1;
                                if rec.control {
                                    if let Some(e) = s.end
                                        && s.next >= e
                                    {
                                        s.done = true;
                                    }
                                    continue;
                                }
                                if let Some(e) = s.end
                                    && rec.offset >= e
                                {
                                    s.done = true;
                                    continue;
                                }
                                got_any = true;
                                scanned += 1;
                                if let Some(e) = s.end
                                    && rec.offset >= e - 1
                                {
                                    s.done = true;
                                }
                                if r.end_timestamp > 0 && rec.timestamp > r.end_timestamp {
                                    if s.end.is_some() {
                                        s.done = true;
                                    }
                                    continue;
                                }
                                let msg = self.to_message(p, &rec, &r.key_format, &r.value_format);
                                let mut cand = Candidate::new(&msg.key, &msg.value, &msg.headers);
                                if m.matches(&mut cand) {
                                    matched += 1;
                                    emit(Event::Message(Box::new(msg)));
                                    if matched >= r.limit as u64 {
                                        stop_reason = Some("limit");
                                        break;
                                    }
                                }
                                if r.max_scan > 0 && scanned >= r.max_scan {
                                    stop_reason = Some("maxScan");
                                    break;
                                }
                            }
                        }
                        // Reached the end snapshot without more records (e.g.
                        // compacted offsets or transaction markers).
                        let s = state.get_mut(&p).unwrap();
                        if let Some(e) = s.end
                            && (s.next >= e
                                || pd.high_watermark >= 0
                                    && s.next >= pd.high_watermark
                                    && s.next >= e)
                        {
                            s.done = true;
                        }
                    }
                }
            }
            if let Some(reason) = stop_reason {
                emit(done(reason, scanned, matched));
                return Ok(());
            }
            if got_any {
                last_record = Instant::now();
            }
            if refresh {
                std::thread::sleep(Duration::from_millis(300));
                let md = self.topic_metadata(topic)?;
                leaders = md.topics[0]
                    .partitions
                    .iter()
                    .map(|p| (p.partition_index, p.leader_id.0))
                    .collect();
                conns.retain(|id, _| leaders.values().any(|l| l == id));
            }
            if !r.live && state.values().all(|s| s.done) {
                emit(done("end", scanned, matched));
                return Ok(());
            }
            if !r.live && last_record.elapsed() > IDLE_TIMEOUT {
                // Remaining offsets are transaction markers or were compacted.
                emit(done("end", scanned, matched));
                return Ok(());
            }
            if last_progress.elapsed() > PROGRESS_TICK {
                last_progress = Instant::now();
                emit(Event::Progress {
                    scanned,
                    matched,
                    elapsed_ms: began.elapsed().as_millis(),
                });
            }
        }
    }

    fn to_message(
        &self,
        partition: i32,
        rec: &kafka_protocol::records::Record,
        kf: &str,
        vf: &str,
    ) -> Message {
        let mut m = Message {
            partition,
            offset: rec.offset,
            timestamp: rec.timestamp,
            key: self.decode(rec.key.as_deref(), kf),
            value: self.decode(rec.value.as_deref(), vf),
            size: rec.key.as_ref().map_or(0, |b| b.len())
                + rec.value.as_ref().map_or(0, |b| b.len()),
            headers: Vec::with_capacity(rec.headers.len()),
        };
        for (k, v) in &rec.headers {
            let d = super::codec::decode(v.as_deref(), "auto");
            m.size += k.len() + v.as_ref().map_or(0, |b| b.len());
            m.headers.push((
                k.as_str().to_string(),
                if d.null { String::new() } else { d.text },
            ));
        }
        m
    }
}

/// Collects a whole (non-live) consume into memory, for tests and exports.
#[allow(dead_code)]
pub fn collect(conn: &Arc<Conn>, topic: &str, r: ConsumeReq) -> Result<(Vec<Message>, String)> {
    let stop = AtomicBool::new(false);
    let mut msgs = vec![];
    let mut reason = String::new();
    let mut err = None;
    conn.consume(topic, r, &stop, &mut |e| match e {
        Event::Message(m) => msgs.push(*m),
        Event::Done { reason: r, .. } => reason = r,
        Event::Error(e) => err = Some(e),
        _ => {}
    });
    match err {
        Some(e) => Err(anyhow!(e)),
        None => Ok((msgs, reason)),
    }
}
