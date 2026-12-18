//! Producing messages, with acks=all and no idempotence or transactions.

use std::collections::BTreeMap;
use std::time::Instant;

use anyhow::{Result, anyhow, bail};
use bytes::{Bytes, BytesMut};
use indexmap::IndexMap;
use kafka_protocol::messages::ProduceRequest;
use kafka_protocol::messages::produce_request::{PartitionProduceData, TopicProduceData};
use kafka_protocol::protocol::StrBytes;
use kafka_protocol::records::{
    Compression, Record, RecordBatchEncoder, RecordEncodeOptions, TimestampType,
};

use super::Conn;
use super::client::tname;
use super::codec::{self, FMT_SCHEMA};
use super::errors::kerr;
use super::murmur::key_partition;
use crate::config::SchemaRef;

pub const MAX_PRODUCE_COUNT: usize = 10_000;

#[derive(Clone, Debug, Default)]
pub struct ProduceReq {
    /// None = null key.
    pub key: Option<String>,
    pub key_format: String,
    pub key_schema: Option<SchemaRef>,
    /// None = null value (tombstone).
    pub value: Option<String>,
    pub value_format: String,
    pub value_schema: Option<SchemaRef>,
    pub headers: Vec<(String, String)>,
    /// -1 = let the partitioner choose.
    pub partition: i32,
    pub count: usize,
    /// Replace {{i}}, {{uuid}}, {{now}} and {{random}} in every copy.
    pub interpolate: bool,
}

#[derive(Clone, Debug, Default)]
pub struct ProduceResult {
    pub count: usize,
    /// (partition, offset) of the first 100 records.
    pub records: Vec<(i32, i64)>,
    pub elapsed_ms: u128,
}

pub fn uuid4() -> String {
    let mut b: [u8; 16] = rand::random();
    b[6] = (b[6] & 0x0f) | 0x40;
    b[8] = (b[8] & 0x3f) | 0x80;
    let h = hex::encode(b);
    format!(
        "{}-{}-{}-{}-{}",
        &h[0..8],
        &h[8..12],
        &h[12..16],
        &h[16..20],
        &h[20..32]
    )
}

pub fn interpolate(s: &str, i: usize) -> String {
    if !s.contains("{{") {
        return s.to_string();
    }
    let mut out = s.replace("{{i}}", &i.to_string());
    while out.contains("{{uuid}}") {
        out = out.replacen("{{uuid}}", &uuid4(), 1);
    }
    out = out.replace(
        "{{now}}",
        &chrono::Utc::now().timestamp_millis().to_string(),
    );
    while out.contains("{{random}}") {
        out = out.replacen(
            "{{random}}",
            &rand::random_range(0..1_000_000u32).to_string(),
            1,
        );
    }
    out
}

type EncodeFn<'a> = Box<dyn Fn(Option<&str>) -> Result<Option<Vec<u8>>> + 'a>;

impl Conn {
    /// The function that turns user text into bytes. For the schema format
    /// the subject version is resolved once; the registry is never written to.
    fn encoder(&self, format: &str, sref: Option<&SchemaRef>) -> Result<EncodeFn<'_>> {
        if format != FMT_SCHEMA {
            let f = format.to_string();
            return Ok(Box::new(move |s| codec::encode(s, &f)));
        }
        let reg = self.registry()?;
        let sref = sref
            .filter(|r| !r.subject.is_empty())
            .ok_or_else(|| anyhow!("choose a Schema Registry subject"))?;
        let sv = reg.subject_version(
            &sref.subject,
            if sref.version.is_empty() {
                "latest"
            } else {
                &sref.version
            },
        )?;
        let subject = sref.subject.clone();
        let message = sref.message.clone();
        Ok(Box::new(move |s| match s {
            None => Ok(None),
            Some(s) => Ok(Some(reg.encode_with(&subject, &sv, s, &message)?)),
        }))
    }

    pub fn produce(&self, topic: &str, r: &ProduceReq) -> Result<ProduceResult> {
        self.check_writable()?;
        let count = r.count.max(1);
        if count > MAX_PRODUCE_COUNT {
            bail!("count must be at most {MAX_PRODUCE_COUNT}");
        }
        // Always check the topic exists: this client never auto-creates topics.
        let md = self.topic_metadata(topic)?;
        let parts = &md.topics[0].partitions;
        let n = parts.len();
        if n == 0 {
            bail!("topic {topic} has no partitions");
        }
        if r.partition >= 0 && r.partition as usize >= n {
            bail!("partition {} does not exist (topic has {n})", r.partition);
        }
        let leaders: BTreeMap<i32, i32> = parts
            .iter()
            .map(|p| (p.partition_index, p.leader_id.0))
            .collect();
        let key_enc = self
            .encoder(&r.key_format, r.key_schema.as_ref())
            .map_err(|e| anyhow!("key: {e:#}"))?;
        let val_enc = self
            .encoder(&r.value_format, r.value_schema.as_ref())
            .map_err(|e| anyhow!("value: {e:#}"))?;

        let mut by_part: BTreeMap<i32, Vec<Record>> = BTreeMap::new();
        let mut order: Vec<(i32, usize)> = vec![];
        let rr_start: usize = rand::random_range(0..n);
        for i in 0..count {
            let sub = |s: &Option<String>| -> Option<String> {
                s.as_ref().map(|v| {
                    if r.interpolate {
                        interpolate(v, i)
                    } else {
                        v.clone()
                    }
                })
            };
            let key = key_enc(sub(&r.key).as_deref()).map_err(|e| anyhow!("key: {e:#}"))?;
            let value = val_enc(sub(&r.value).as_deref()).map_err(|e| anyhow!("value: {e:#}"))?;
            let p = if r.partition >= 0 {
                r.partition
            } else if let Some(k) = &key {
                key_partition(k, n)
            } else {
                ((rr_start + i) % n) as i32
            };
            let mut headers: IndexMap<StrBytes, Option<Bytes>> = IndexMap::new();
            for (k, v) in &r.headers {
                if k.is_empty() {
                    continue;
                }
                let v = if r.interpolate {
                    interpolate(v, i)
                } else {
                    v.clone()
                };
                headers.insert(
                    StrBytes::from_string(k.clone()),
                    Some(Bytes::from(v.into_bytes())),
                );
            }
            let list = by_part.entry(p).or_default();
            order.push((p, list.len()));
            list.push(Record {
                transactional: false,
                control: false,
                delete_horizon: false,
                partition_leader_epoch: -1,
                producer_id: -1,
                producer_epoch: -1,
                timestamp_type: TimestampType::Creation,
                offset: list.len() as i64,
                sequence: -1,
                timestamp: chrono::Utc::now().timestamp_millis(),
                key: key.map(Bytes::from),
                value: value.map(Bytes::from),
                headers,
            });
        }

        let start = Instant::now();
        let mut base: BTreeMap<i32, Vec<i64>> = BTreeMap::new(); // per partition: base offset of each chunk
        const CHUNK: usize = 500;
        for (p, recs) in &by_part {
            let leader = *leaders
                .get(p)
                .ok_or_else(|| anyhow!("partition {p}: no leader"))?;
            if leader < 0 {
                bail!("partition {p} has no leader right now");
            }
            for chunk in recs.chunks(CHUNK) {
                let mut recs = chunk.to_vec();
                // One batch per partition: the encoder starts a new batch when
                // offset - sequence changes, so keep it constant; the batch's
                // base sequence is then -1 (no idempotence).
                for (j, rec) in recs.iter_mut().enumerate() {
                    rec.offset = j as i64;
                    rec.sequence = j as i32 - 1;
                }
                let mut buf = BytesMut::new();
                RecordBatchEncoder::encode(
                    &mut buf,
                    recs.iter(),
                    &RecordEncodeOptions {
                        version: 2,
                        compression: Compression::None,
                    },
                )?;
                let req = ProduceRequest::default()
                    .with_acks(-1)
                    .with_timeout_ms(30_000)
                    .with_topic_data(vec![
                        TopicProduceData::default()
                            .with_name(tname(topic))
                            .with_partition_data(vec![
                                PartitionProduceData::default()
                                    .with_index(*p)
                                    .with_records(Some(buf.freeze())),
                            ]),
                    ]);
                let resp = self
                    .client
                    .with_broker(leader, false, |c| c.send(&req, 12))?;
                for t in resp.responses {
                    for pr in t.partition_responses {
                        if pr.error_code != 0 {
                            let msg = pr
                                .error_message
                                .as_ref()
                                .map(|s| format!(": {}", s.as_str()))
                                .unwrap_or_default();
                            bail!("partition {}: {}{msg}", pr.index, kerr(pr.error_code));
                        }
                        base.entry(pr.index).or_default().push(pr.base_offset);
                    }
                }
            }
        }
        let mut res = ProduceResult {
            count,
            elapsed_ms: start.elapsed().as_millis(),
            records: vec![],
        };
        for (p, idx) in order.into_iter().take(100) {
            let b = base
                .get(&p)
                .and_then(|v| v.get(idx / CHUNK))
                .copied()
                .unwrap_or(-1);
            res.records
                .push((p, if b >= 0 { b + (idx % CHUNK) as i64 } else { -1 }));
        }
        Ok(res)
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn interpolation() {
        let s = super::interpolate("n={{i}} id={{uuid}}", 7);
        assert!(s.starts_with("n=7 id="));
        assert_eq!(s.len(), "n=7 id=".len() + 36);
        assert_eq!(super::interpolate("plain", 1), "plain");
    }
}
