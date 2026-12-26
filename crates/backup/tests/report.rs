mod bench;

use std::collections::BTreeMap;

use bytes::Bytes;
use crustacean_backup::{
    actor::Actor,
    database::{Database, Dialect, Transaction},
    file::{
        depot::ACCESS,
        records::{BACKUP_AGENT, BackupRecords, Claim, Standing, claims_of},
        schema::Stored,
        status::BackupState,
    },
    layers::{
        merging::{Horizon, cleaned, members_of},
        report::{Files, Replicas, Reporter, Traffic, Vitals},
    },
    packed::{Element, Packed},
    replica::records::{APPLIED_BEGIN, ReplicaRecords, STATUS, agent_space},
    uid::Uid,
};
use crustacean_encryption::json::{Json, Member};

use bench::{Bench, Dice, store::Store};

const JOB: Uid = Uid([3, 4]);

fn vitals() -> Vitals {
    Vitals {
        build: "7.3.63".into(),
        memory: 10,
        resident: 9,
        main_thread_seconds: 1.5,
        process_seconds: 2.5,
        tasks: 10,
        process: 77,
        locality: Json::Object(Vec::new()),
        address: "1.2.3.4".into(),
    }
}

fn find<'a>(root: &'a Json, path: &str) -> Option<&'a Json> {
    path.split('.')
        .try_fold(root, |value, name| value.member(name))
}

fn evaluated(report: &[u8]) -> Json {
    let members = members_of(report).expect("a document");
    Json::Object(cleaned(members, Horizon(0)))
}

fn text(words: &str) -> Option<Json> {
    Some(Json::Text(words.as_bytes().to_vec()))
}

fn opened(store: &Store) -> <Store as Database>::Transaction {
    let transaction = store.begin(Dialect::ReadsItsWrites);
    ACCESS
        .iter()
        .for_each(|privilege| transaction.claim(*privilege).expect("a claim"));
    transaction
}

fn tell<F>(rows: BTreeMap<Bytes, Bytes>, kind: F) -> Json
where
    F: AsyncFnOnce(Store, Reporter<'_, Bench>) -> Bytes + 'static,
{
    let bench = Bench::new(&Dice::seeded(2));
    let store = Store::new(&bench).calm();
    store.fill(&rows);
    let host = bench.clone();
    let telling = Actor::launch(async move {
        let reporter = Reporter {
            host: &host,
            layer: "backup",
            id: "me",
            vitals: vitals(),
            versions_per_second: 1_000_000,
        };
        Ok(kind(store, reporter).await)
    });
    evaluated(&bench.finish(&telling).expect("a report"))
}

#[test]
fn the_file_agent_reports_each_tag() {
    let tag = Bytes::from("nightly");
    let claim = Claim {
        job: JOB,
        standing: Standing::Active,
    };
    let records = BackupRecords::of(JOB);
    let container = Packed(vec![Element::Text("file:///b".into())]);
    let rows = BTreeMap::from([
        (claims_of(BACKUP_AGENT).key(&tag), claim.packed()),
        (records.state().key, BackupState::Differential.packed()),
        (records.container(), Bytes::from(&container)),
    ]);
    let report = tell(rows, async |store, reporter| {
        let traffic = Traffic {
            total: Json::Object(Vec::new()),
            recent: vec![Member {
                name: b"bytes_sent".to_vec(),
                value: Json::Integer(5),
            }],
        };
        let pause_key = &Bytes::from_static(b"\xff\x02/pause");
        let transaction = opened(&store);
        let files = Files { traffic, pause_key };
        reporter.files(&transaction, files).await.expect("a report")
    });
    let at = |path: &str| find(&report, path).cloned();
    assert_eq!(at("backup.instances_running"), Some(Json::Integer(1)));
    assert_eq!(at("backup.total_workers"), Some(Json::Integer(10)));
    assert_eq!(at("backup.paused"), Some(Json::Boolean(false)));
    assert_eq!(
        at("backup.blob_recent_io.bytes_sent"),
        Some(Json::Integer(5))
    );
    assert_eq!(
        at("backup.tags.nightly.current_container"),
        text("file:///b")
    );
    assert_eq!(
        at("backup.tags.nightly.current_status"),
        text("is differential")
    );
    let restorable = at("backup.tags.nightly.running_backup_is_restorable");
    assert_eq!(restorable, Some(Json::Boolean(true)));
    let job = at("backup.tags.nightly.mutation_stream_id");
    assert_eq!(job, text(&JOB.to_string()));
    assert_eq!(at("backup.instances.me.processID"), Some(Json::Integer(77)));
}

#[test]
fn the_replica_agent_reports_each_tag() {
    let records = ReplicaRecords::of(JOB);
    let rows = BTreeMap::from([
        (agent_space("tagname").pack(&b"mirror"[..]), JOB.bytes()),
        (records.state(STATUS), Bytes::from("has been started")),
        (Bytes::from_static(b"\xff\x02/pause"), Bytes::new()),
        (
            [APPLIED_BEGIN, &JOB.bytes()].concat().into(),
            Bytes::copy_from_slice(&0i64.to_le_bytes()),
        ),
    ]);
    let report = tell(rows, async |store, reporter| {
        let pause_key = &Bytes::from_static(b"\xff\x02/pause");
        let transaction = opened(&store);
        let replicas = Replicas {
            destination: &store,
            pause_key,
        };
        let report = reporter.replicas(&transaction, replicas).await;
        report.expect("a report")
    });
    let at = |path: &str| find(&report, path).cloned();
    assert_eq!(at("backup.total_workers"), Some(Json::Integer(0)));
    assert_eq!(at("backup.paused"), Some(Json::Boolean(true)));
    assert_eq!(
        at("backup.tags.mirror.backup_state"),
        text("has been started")
    );
    let running = at("backup.tags.mirror.running_backup");
    assert_eq!(running, Some(Json::Boolean(true)));
    let behind = at("backup.tags.mirror.seconds_behind");
    assert!(matches!(behind, Some(Json::Real(_))));
}
