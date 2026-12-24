//! Tests against a real broker. Run with
//! KAFKA_TEST_BOOTSTRAP=localhost:9092 cargo test live -- --ignored --nocapture

use std::sync::Arc;

use super::consume::{ConsumeReq, Start, collect};
use super::filter::{Filter, FilterSet};
use super::produce::ProduceReq;
use super::*;
use crate::config::Cluster;

fn conn() -> Option<Arc<Conn>> {
    let bs = std::env::var("KAFKA_TEST_BOOTSTRAP").ok()?;
    let c = Cluster {
        id: "t".into(),
        name: "t".into(),
        bootstrap_servers: vec![bs],
        security: "PLAINTEXT".into(),
        ..Default::default()
    };
    let env = Env {
        client_id: crate::config::new_client_id(),
        config_dir: std::env::temp_dir(),
    };
    Some(Conn::open(&c, &env).unwrap())
}

#[test]
#[ignore]
fn live_end_to_end() {
    let Some(c) = conn() else { return };
    let t = test(
        &c.cluster,
        &Env {
            client_id: crate::config::new_client_id(),
            config_dir: std::env::temp_dir(),
        },
    );
    println!("test: {t:?}");
    assert!(t.ok, "{}", t.error);
    c.client
        .with_any(|b| {
            let mut v: Vec<_> = b.all_versions().iter().map(|(k, r)| (*k, *r)).collect();
            v.sort();
            println!("api versions: {v:?}");
            Ok(())
        })
        .unwrap();
    let o = c.overview().unwrap();
    println!("overview: {o:?}");
    println!("groups: {:?}", c.list_group_names());

    let topic = format!("kc-test-{}", crate::config::new_id());
    c.create_topic(&admin::CreateTopicReq {
        name: topic.clone(),
        partitions: 3,
        replication_factor: 1,
        configs: vec![("retention.ms".into(), "3600000".into())],
    })
    .unwrap();
    std::thread::sleep(std::time::Duration::from_secs(1));
    let before = chrono::Utc::now().timestamp_millis() - 1;
    let r = c
        .produce(
            &topic,
            &ProduceReq {
                key: Some("k{{i}}".into()),
                key_format: "string".into(),
                value: Some(r#"{"n":{{i}},"user":{"id":"u{{i}}"}}"#.into()),
                value_format: "json".into(),
                headers: vec![("trace".into(), "t{{i}}".into())],
                partition: -1,
                count: 1200,
                interpolate: true,
                ..Default::default()
            },
        )
        .unwrap();
    println!(
        "produced {} in {}ms, first {:?}",
        r.count,
        r.elapsed_ms,
        &r.records[..3]
    );
    assert_eq!(r.count, 1200);
    let after = chrono::Utc::now().timestamp_millis() + 1;

    let d = c.get_topic(&topic).unwrap();
    println!("topic: messages={} size={:?}", d.messages, d.size);
    assert_eq!(d.messages, 1200);
    assert_eq!(d.partitions.len(), 3);

    // Last 5 per partition.
    let (msgs, reason) = collect(
        &c,
        &topic,
        ConsumeReq {
            start: Start::LastN,
            limit: 5,
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(msgs.len(), 15, "{reason}");
    // Whole topic.
    let (msgs, reason) = collect(
        &c,
        &topic,
        ConsumeReq {
            start: Start::Earliest,
            limit: 5000,
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!((msgs.len(), reason.as_str()), (1200, "end"));
    assert_eq!(msgs[0].headers[0].0, "trace");
    // A search needs a range.
    let fs = FilterSet {
        or: false,
        filters: vec![Filter {
            field: "value".into(),
            op: "jsonEquals".into(),
            path: "user.id".into(),
            value: "u42".into(),
            ..Default::default()
        }],
    };
    assert!(
        collect(
            &c,
            &topic,
            ConsumeReq {
                start: Start::Earliest,
                filters: fs.clone(),
                ..Default::default()
            }
        )
        .is_err()
    );
    let (msgs, _) = collect(
        &c,
        &topic,
        ConsumeReq {
            start: Start::Timestamp,
            timestamp: before,
            end_timestamp: after,
            filters: fs,
            limit: 100,
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(msgs.len(), 1);
    assert_eq!(msgs[0].key.text, "k42");
    // Key partition hint scans only one partition.
    let fs = FilterSet {
        or: false,
        filters: vec![Filter {
            field: "key".into(),
            op: "equals".into(),
            value: "k7".into(),
            case_sensitive: true,
            ..Default::default()
        }],
    };
    let (msgs, _) = collect(
        &c,
        &topic,
        ConsumeReq {
            start: Start::Timestamp,
            timestamp: before,
            end_timestamp: after,
            filters: fs,
            key_partition_hint: true,
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(msgs.len(), 1);
    // Max scan.
    let (msgs, reason) = collect(
        &c,
        &topic,
        ConsumeReq {
            start: Start::Earliest,
            max_scan: 100,
            limit: 5000,
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!((msgs.len(), reason.as_str()), (100, "maxScan"));

    let cfgs = c.topic_configs(&topic).unwrap();
    assert!(cfgs.iter().any(|e| e.name == "retention.ms"
        && e.value.as_deref() == Some("3600000")
        && !e.is_default));
    c.alter_topic_configs(&topic, &[("retention.ms".into(), "7200000".into())], &[])
        .unwrap();
    c.alter_topic_configs(&topic, &[], &["retention.ms".into()])
        .unwrap();
    let cfgs = c.topic_configs(&topic).unwrap();
    assert!(
        cfgs.iter()
            .any(|e| e.name == "retention.ms" && e.is_default)
    );
    c.set_partitions(&topic, 4).unwrap();

    // Groups: commit offsets through a reset, then read them back.
    let group = format!("kc-test-group-{}", crate::config::new_id());
    let rows = c
        .reset_offsets(
            &group,
            &groups::ResetReq {
                topics: vec![topic.clone()],
                partitions: vec![],
                strategy: groups::ResetStrategy::Earliest,
                offset: 0,
                timestamp: 0,
                shift: 0,
                dry_run: false,
            },
        )
        .unwrap();
    println!("reset rows: {rows:?}");
    std::thread::sleep(std::time::Duration::from_millis(500));
    let g = c.get_group(&group).unwrap();
    println!("group: {:?} lag={:?}", g.summary.state, g.summary.total_lag);
    assert_eq!(g.summary.total_lag, Some(1200));
    let list = c.list_groups().unwrap();
    assert!(
        list.iter()
            .any(|x| x.name == group && x.total_lag == Some(1200))
    );
    let rows = c
        .reset_offsets(
            &group,
            &groups::ResetReq {
                topics: vec![topic.clone()],
                partitions: vec![0],
                strategy: groups::ResetStrategy::Shift,
                offset: 0,
                timestamp: 0,
                shift: 10,
                dry_run: true,
            },
        )
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].new, 10);
    c.delete_group(&group).unwrap();

    println!("acls: {:?}", c.list_acls().map(|a| a.len()));
    let bc = c.broker_configs(o.brokers[0].id).unwrap();
    assert!(!bc.is_empty());

    c.purge_topic(&topic, &[]).unwrap();
    assert_eq!(c.get_topic(&topic).unwrap().messages, 0);
    c.delete_topic(&topic).unwrap();
}

/// Seeds a demo topic for trying the UI:
/// KAFKA_TEST_BOOTSTRAP=localhost:9092 cargo test live_seed -- --ignored
#[test]
#[ignore]
fn live_seed_demo() {
    let Some(mut c) = conn() else { return };
    Arc::get_mut(&mut c).unwrap().cluster.read_only = false;
    let r = c
        .produce("kc-demo", &ProduceReq {
            key: Some("order-{{i}}".into()),
            key_format: "string".into(),
            value: Some(r#"{"orderId":"{{uuid}}","n":{{i}},"customer":{"id":"c{{random}}","name":"陳大文"},"items":[{"sku":"A-1","qty":2}],"note":"測試訊息 テスト"}"#.into()),
            value_format: "json".into(),
            headers: vec![("source".into(), "kafkaclient-demo".into())],
            partition: -1,
            count: 300,
            interpolate: true,
            ..Default::default()
        })
        .unwrap();
    assert_eq!(r.count, 300);
}

/// The Consumers column (consumer_groups_by_topic) and the expanded rows
/// (topic_consumers) must agree on which groups read each topic.
#[test]
#[ignore]
fn live_consumer_groups_by_topic() {
    let Some(c) = conn() else { return };
    let by_topic = c.consumer_groups_by_topic().unwrap();
    assert!(!by_topic.is_empty(), "no consumer groups found");
    for (topic, groups) in &by_topic {
        let positions = c.topic_positions(topic).unwrap();
        assert!(!positions.partitions.is_empty(), "{topic}: no partitions");
        let detail = positions.groups;
        for d in &detail {
            for (p, _, start, end) in &d.partitions {
                let own = positions.partitions.iter().find(|x| x.0 == *p).unwrap();
                assert_eq!(
                    (own.1, own.2),
                    (*start, *end),
                    "{topic}/{p}: offsets differ"
                );
            }
        }
        let names: std::collections::BTreeSet<String> =
            detail.iter().map(|d| d.group.clone()).collect();
        assert_eq!(&names, groups, "groups of {topic}");
        for d in &detail {
            let committed: Vec<i64> = d.partitions.iter().map(|p| p.1).collect();
            println!(
                "{topic}: {} [{}] members={} lag={} committed={committed:?} clients={:?}",
                d.group,
                d.state,
                d.members,
                d.lag(),
                d.clients
            );
            for (p, off, start, end) in &d.partitions {
                assert!(*off <= *end, "{topic}/{p}: committed {off} past end {end}");
                assert!(*start <= *end);
            }
        }
    }
}
