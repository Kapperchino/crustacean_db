mod bench;

use std::{cell::Cell, rc::Rc};

use bytes::Bytes;
use crustacean_backup::{
    actor::Actor,
    database::Transaction,
    layers::{
        merging::{Horizon, absorb, cleaned, members_of},
        publishing::{Publisher, Reports, Rhythm},
    },
};
use crustacean_encryption::json::{Json, Member, Spelling};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use futures::FutureExt;

use bench::{Bench, Dice, store::Store};

fn members(document: &str) -> Vec<Member> {
    members_of(document.as_bytes()).expect("an object")
}

fn written(members: Vec<Member>) -> String {
    String::from_utf8(Json::Object(members).spelled(Spelling::Bytes)).expect("readable text")
}

fn merged(documents: &[&str], horizon: Horizon) -> String {
    let mut target = Vec::new();
    documents
        .iter()
        .for_each(|document| absorb(&mut target, &members(document), horizon));
    written(cleaned(target, horizon))
}

#[test]
fn operators_combine_their_values() {
    let first = r#"{"a":{"$sum":1},"b":{"$max":2.5},"c":{"$min":"x"},"d":{"$or":false}}"#;
    let second = r#"{"a":{"$sum":2},"b":{"$max":3},"c":{"$min":"w"},"d":{"$or":true}}"#;
    let expected = r#"{"a":3,"b":3.0,"c":"w","d":true}"#;
    assert_eq!(merged(&[first, second], Horizon::NEVER), expected);
}

#[test]
fn the_latest_value_wins() {
    let newer = r#"{"tags":{"$latest":{"new":1},"timestamp":20}}"#;
    let older = r#"{"tags":{"$latest":{"old":1},"timestamp":10}}"#;
    let expected = r#"{"tags":{"new":1}}"#;
    assert_eq!(merged(&[newer, older], Horizon::NEVER), expected);
    assert_eq!(merged(&[older, newer], Horizon::NEVER), expected);
}

#[test]
fn expired_values_disappear() {
    let dead = r#"{"backup":{"$expires":{"instances_running":{"$sum":1}},"version":5}}"#;
    let alive = r#"{"backup":{"$expires":{"instances_running":{"$sum":1}},"version":50}}"#;
    assert_eq!(merged(&[dead], Horizon(10)), "{}");
    let expected = r#"{"backup":{"instances_running":1}}"#;
    assert_eq!(merged(&[dead, alive], Horizon(10)), expected);
    let both = r#"{"backup":{"instances_running":2}}"#;
    assert_eq!(merged(&[alive, alive], Horizon(10)), both);
}

#[test]
fn keys_are_counted_once() {
    let first = r#"{"n":{"$count_keys":{"a":1,"b":2}}}"#;
    let second = r#"{"n":{"$count_keys":{"b":3,"c":4}}}"#;
    assert_eq!(merged(&[first, second], Horizon::NEVER), r#"{"n":3}"#);
}

#[test]
fn conflicts_are_reported_in_place() {
    let mismatch = merged(&[r#"{"a":1}"#, r#"{"a":"x"}"#], Horizon::NEVER);
    assert_eq!(
        mismatch,
        r#"{"a":{"ERROR":"Incompatible types.","a":1,"b":"x"}}"#
    );
    let unsupported = merged(
        &[r#"{"a":{"$sum":[1]}}"#, r#"{"a":{"$sum":[2]}}"#],
        Horizon::NEVER,
    );
    assert!(unsupported.contains(r#""operator":"$sum","type":1"#));
}

const ROOT: &[u8] = b"\xff\x02/backupstatus/backup/json";

struct Fixed;

impl<T: Transaction> Reports<T> for Fixed {
    fn report(&self, _: &T) -> Operation<Bytes> {
        async { Ok(Bytes::from(document("me", i64::MAX))) }.boxed_local()
    }
}

fn document(id: &str, version: i64) -> String {
    let instances = format!(r#""instances":{{"{id}":{{}}}}"#);
    let layer =
        format!(r#"{{"last_updated":{{"$max":1}},"instances_running":{{"$sum":1}},{instances}}}"#);
    format!(r#"{{"backup":{{"$expires":{layer},"version":{version}}}}}"#)
}

fn key(id: &str) -> Bytes {
    [ROOT, b"/agent-", id.as_bytes()].concat().into()
}

fn published(documents: &[(&str, i64)]) -> (Vec<Bytes>, f64) {
    let bench = Bench::new(&Dice::seeded(1));
    let store = Store::new(&bench).calm();
    let rows = documents
        .iter()
        .map(|(id, version)| (key(id), Bytes::from(document(id, *version))));
    store.fill(&rows.collect());
    let pace = Rc::new(Cell::new(0.0));
    let (host, database, shared) = (bench.clone(), store.clone(), pace.clone());
    let publishing = Actor::launch(async move {
        let rhythm = Rhythm {
            seconds: 40.0,
            jitter: 0.05,
            polls_per_second: 2.0,
            review_seconds: 60.0,
        };
        let publisher = Publisher {
            host: &host,
            database: &database,
            reports: &Fixed,
            layer: "backup",
            id: "me",
            rhythm,
            pace: &shared,
        };
        let watch = async {
            host.pause(100.0, Priority::DEFAULT_DELAY).await?;
            Err::<(), _>(Fault::CANCELLED)
        };
        futures::try_join!(publisher.run(), watch).map(|_| ())
    });
    let _ = bench.finish(&publishing);
    let keys = store.rows().into_keys().filter(|key| key.starts_with(ROOT));
    (keys.collect(), pace.get())
}

#[test]
fn agents_publish_and_remove_the_dead() {
    let (keys, pace) = published(&[("a", 1), ("b", i64::MAX)]);
    assert!(keys.contains(&key("me")));
    assert!(keys.contains(&key("b")));
    assert!(!keys.contains(&key("a")));
    assert_eq!(pace, 1.0);
}

#[test]
fn members_are_sorted_and_the_last_duplicate_wins() {
    let sorted = written(members(r#"{"b":1,"a":{"d":1,"c":2},"b":3}"#));
    assert_eq!(sorted, r#"{"a":{"c":2,"d":1},"b":3}"#);
}
