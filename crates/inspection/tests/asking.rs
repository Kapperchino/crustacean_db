#[path = "../../management/tests/town/mod.rs"]
mod town;

use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use crustacean_inspection::{
    activity::{Overlay, Overview, Paced, Proxies, page_cache, workload},
    cluster::{Expectation, Ledger, Milestones, Protocols, data, protocols, recovery},
    correspondence::{Correspondent, Office, Subject, dossiers, latest_from_all},
    granules::{Archivist, Granules, LogSpan, Restoration, granules, restoration},
    keeper::{Health, health},
    notebook::Notebook,
    rounds::{Motion, Motions, Scope, Span, rounds},
    settings::Urgency,
};
use crustacean_runtime::{
    fault::Fault,
    host::{Hosted, Operation},
};
use crustacean_status::{
    data::Urgencies,
    json::Object,
    reading::{Field, Fields},
};
use futures::{
    FutureExt,
    executor::block_on,
    future::{pending, ready},
};
use town::Town;

type Person = &'static str;

#[derive(Clone, Default)]
struct Post {
    town: Town,
    answers: Rc<BTreeMap<(Person, &'static str), Fields>>,
    asked: Rc<RefCell<Vec<String>>>,
    lacking: Rc<RefCell<Vec<String>>>,
    figure: Rc<Cell<i32>>,
    overlaid: Rc<RefCell<Vec<Overlay>>>,
}

fn fields<const N: usize>(pairs: [(&'static str, &'static str); N]) -> Fields {
    let field = |(name, value): (&'static str, &'static str)| Field {
        name: Bytes::from_static(name.as_bytes()),
        value: Bytes::from_static(value.as_bytes()),
    };
    pairs.into_iter().map(field).collect()
}

fn answered<T: 'static>(value: T) -> Operation<T> {
    ready(Ok(value)).boxed_local()
}

impl Post {
    fn knowing<const N: usize>(answers: [((Person, &'static str), Fields); N]) -> Self {
        Self {
            answers: Rc::new(answers.into()),
            ..Self::default()
        }
    }

    fn lacking(&self) -> Vec<String> {
        self.lacking.borrow().clone()
    }
}

impl Hosted for Post {
    type Host = Town;

    fn host(&self) -> &Town {
        &self.town
    }
}

impl Notebook for Post {
    fn note(&self, name: &str, _description: &str) {
        self.lacking.borrow_mut().push(name.to_owned());
    }
    fn lacks(&self, reason: &str) {
        self.lacking.borrow_mut().push(reason.to_owned());
    }
    fn explain(&self, fault: &Fault) -> String {
        fault.code.0.to_string()
    }
}

impl Correspondent for Post {
    type Worker = Person;

    fn ask(&self, worker: &Person, event: &[u8]) -> Operation<Fields> {
        let event = String::from_utf8(event.to_vec()).unwrap();
        self.asked.borrow_mut().push(format!("{worker} {event}"));
        let known = self
            .answers
            .iter()
            .find(|((person, name), _)| person == worker && *name == event);
        known.map_or_else(
            || pending().boxed_local(),
            |(_, fields)| answered(fields.clone()),
        )
    }
}

impl Ledger for Post {
    fn record(&self, figure: i32) {
        self.figure.set(figure);
    }
}

impl Overview for Post {
    fn overlay(&self, overlay: Overlay, _section: &Object) {
        self.overlaid.borrow_mut().push(overlay);
    }
}

impl Archivist for Post {
    fn find_mutation_log(&self) -> Operation<Bytes> {
        answered(Bytes::from_static(b"file://logs"))
    }
    fn span_of_log(&self, _url: &Bytes) -> Operation<LogSpan> {
        answered(LogSpan {
            begin: Some(3),
            end: None,
        })
    }
}

#[test]
fn a_silent_worker_has_no_latest_event() {
    let event = fields([("Elapsed", "5")]);
    let post = Post::knowing([(("ann", "ProcessMetrics"), event.clone())]);
    let found = latest_from_all(post, vec!["ann", "bob"], "ProcessMetrics".to_owned());
    assert_eq!(block_on(found).unwrap(), [Some(event), None]);
}

#[test]
fn a_dossier_has_a_chapter_for_each_event_of_the_office() {
    let post = Post::knowing([(("ann", "7/GRVLatencyBands"), fields([("Bands", "1")]))]);
    let subject = Subject {
        worker: "ann",
        id: "7".to_owned(),
    };
    let found = dossiers(post.clone(), vec![subject], Office::GrvProxy);
    let found = block_on(found).unwrap();
    let names: Vec<_> = found[0].iter().map(|chapter| &chapter.name[..]).collect();
    assert_eq!(
        names,
        [
            &b"GRVLatencyMetrics"[..],
            b"GRVLatencyBands",
            b"GRVBatchLatencyMetrics"
        ]
    );
    assert!(found[0][0].fields.is_empty());
    assert_eq!(found[0][1].fields, fields([("Bands", "1")]));
    assert_eq!(post.asked.borrow()[0], "ann 7/GRVLatencyMetrics");
}

#[test]
fn protocol_versions_are_read_as_hexadecimal() {
    let told = fields([
        ("NewestProtocolVersion", "fdb00b073000000"),
        ("LowestCompatibleProtocolVersion", "0x10"),
    ]);
    let post = Post::knowing([(("ann", "SWVersionCompatibilityChecked"), told)]);
    assert_eq!(
        block_on(protocols(post, "ann")).unwrap(),
        Some(Protocols {
            newest: 0x0FDB_00B0_7300_0000,
            lowest_compatible: 16
        })
    );
    let post = Post::default();
    assert_eq!(block_on(protocols(post.clone(), "ann")).unwrap(), None);
    assert!(
        post.town
            .events()
            .iter()
            .any(|event| event.contains("SWVersionStatusFailed"))
    );
}

#[test]
fn an_unanswered_recovery_question_is_lacking() {
    let post = Post::default();
    let milestones = Milestones {
        generations: Bytes::from_static(b"G"),
        state: Bytes::from_static(b"S"),
        available: Bytes::from_static(b"A"),
        versions_per_second: 1_000_000,
    };
    let found = recovery(post.clone(), post.town.clone(), "ann", milestones);
    assert!(block_on(found).unwrap().is_empty());
    assert_eq!(*post.asked.borrow(), ["ann G", "ann S", "ann A"]);
    assert_eq!(post.lacking(), ["Recovery Status unavailable."]);
}

#[test]
fn unanswered_data_questions_leave_the_section_empty() {
    let post = Post::default();
    post.figure.set(-1);
    let expectation = Expectation {
        team: 3,
        urgencies: Urgencies {
            no_copies_left: 950,
            one_copy_left: 800,
            two_copies_left: 709,
            unhealthy: 700,
            populating_region: 600,
            merging_shards: 340,
            redundant_team: 200,
            undesired_server: 150,
            healthy: 140,
            wiggling: 139,
            recovered_move: 110,
        },
        copies_remaining: -1,
    };
    let found = block_on(data(post.clone(), "ann", expectation)).unwrap();
    assert!(found.is_empty());
    assert_eq!(post.asked.borrow().len(), 5);
    assert_eq!(post.figure.get(), -1);
}

#[test]
fn a_missing_proxy_ends_the_asking_of_proxies() {
    let post = Post::default();
    let proxies = Proxies {
        commit: vec![Some("ann"), None, Some("bob")],
        grv: vec![Some("cat")],
    };
    let paced = Paced {
        ratekeeper: "dan",
        versions_per_second: 1_000_000,
    };
    let lost = || ready(Err(Fault::genuine(ErrorCode::TIMED_OUT))).boxed_local();
    let found = block_on(workload(post.clone(), proxies, paced, lost)).unwrap();
    assert_eq!(
        found.to_text(),
        br#"{"operations":{},"keys":{},"bytes":{}}"#
    );
    assert_eq!(
        *post.asked.borrow(),
        ["ann ProxyMetrics", "dan RkUpdate", "dan RkUpdateBatch"]
    );
    assert_eq!(
        post.lacking(),
        [
            "Unknown mutations, conflicts, and transactions state.",
            "Unknown performance state.",
            "Unknown read state."
        ]
    );
    assert!(post.overlaid.borrow().is_empty());
}

#[test]
fn page_cache_rates_need_storage_and_logs() {
    let process = |hits, misses| {
        let told = [
            ("CacheHits", hits),
            ("CacheMisses", misses),
            ("Elapsed", "1"),
        ];
        move || answered(vec![fields(told)])
    };
    let post = Post::default();
    let found = page_cache(post.clone(), process("3", "1"), process("0", "0"));
    assert_eq!(
        block_on(found).unwrap().to_text(),
        br#"{"page_cache":{"storage_hit_rate":0.75,"log_hit_rate":1}}"#
    );
    let unreadable = || answered(vec![Fields::default()]);
    let found = page_cache(post.clone(), process("3", "1"), unreadable);
    assert!(block_on(found).unwrap().is_empty());
    assert_eq!(post.lacking(), ["Unknown cache statistics."]);
}

#[test]
fn silent_blob_workers_are_only_counted() {
    let post = Post::default();
    let staff = Granules {
        manager: Some("ann"),
        workers: vec!["bob"],
    };
    let found = block_on(granules(post.clone(), staff)).unwrap();
    let text = String::from_utf8(found.to_text()).unwrap();
    assert!(text.starts_with(r#"{"number_of_blob_workers":1"#));
    assert_eq!(post.asked.borrow()[0], "ann BlobManagerMetrics");
}

#[test]
fn a_restoration_is_told_with_its_times() {
    let state = Restoration {
        phase: 4,
        progress: 50,
        phase_started: 20,
        started: 10,
        error: Bytes::new(),
    };
    let found = restoration(Post::default(), answered(Some(state)));
    let text = String::from_utf8(block_on(found).unwrap().to_text()).unwrap();
    assert!(
        text.contains(r#""blob_full_restore_phase_start_ts":20,"blob_full_restore_start_ts":10"#)
    );
    let post = Post::default();
    let found = restoration(post.clone(), pending().boxed_local());
    assert!(block_on(found).unwrap().is_empty());
    assert_eq!(post.lacking(), ["Unable to query blob restore status"]);
}

#[test]
fn a_silent_key_keeper_is_unreachable_but_a_broken_one_is_a_failure() {
    let unreachable = |health: Health| !health.reaches_service && !health.reaches_proxy;
    let town = Town::default();
    assert!(unreachable(
        block_on(health(town.clone(), 10.0, None)).unwrap()
    ));
    let silent = Some(pending().boxed_local());
    assert!(unreachable(
        block_on(health(town.clone(), 10.0, silent)).unwrap()
    ));
    let broken = Some(ready(Err(Fault::ABANDONED)).boxed_local());
    assert_eq!(
        block_on(health(town, 10.0, broken)).unwrap_err(),
        Fault::ABANDONED
    );
}

#[test]
fn a_single_region_has_no_remote_wiggle() {
    let motion = Motion {
        state: 1,
        since: 2.0,
    };
    let motions = Motions {
        primary: motion,
        remote: motion,
    };
    let told = |span, ask| {
        let post = Post {
            town: Town::with(&[(b"here", b"1"), (b"there", b"2")]),
            ..Post::default()
        };
        let scope = Scope {
            keys: [Bytes::from_static(b"here"), Bytes::from_static(b"there")],
            urgency: Urgency::First,
            span,
        };
        block_on(rounds(post.clone(), post.town.clone(), scope, ask)).unwrap()
    };
    let ask = Some(move || answered(motions));
    let found = told(Span::OneRegion, ask).unwrap();
    assert_eq!(found.wiggles.primary, Some(Bytes::from_static(b"1")));
    assert_eq!(found.wiggles.remote, None);
    let found = told(Span::Regions, ask).unwrap();
    assert_eq!(found.wiggles.remote, Some(Bytes::from_static(b"2")));
    assert!(told(Span::Regions, None).is_none());
}
