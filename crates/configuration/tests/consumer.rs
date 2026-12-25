mod council;

use std::{
    rc::Rc,
    sync::atomic::{AtomicUsize, Ordering},
};

use bytes::Bytes;
use council::{
    Chronicle, Council, contents, employ,
    post::{
        COORDINATORS, Premises, knob, mutation,
        town::{BROKEN, Mood, Town, for_each_seed},
    },
};
use crustacean_configuration::{
    census::{Census, Horizon, ZeroPolicy},
    followers::{Listener, News, Origin, Reading},
    key::ConfigKey,
    mutation::Change,
    paxos::{Pace, PaxosConsumer},
    transactions::Session,
};
use crustacean_core::version::Version;
use crustacean_runtime::{host::Host, promise::Promised, tasks::TaskId};

const UNREST: f64 = 120.0;
const PACE: Pace = Pace {
    polling: 0.5,
    compaction: Some(5.0),
};

struct Reporter(Rc<Chronicle>);

impl Listener for Reporter {
    fn adopt(&self, reading: Reading) {
        assert_eq!(reading.origin, Origin::CurrentCoordinators);
        self.0
            .note(&reading.contents.changes.mutations, reading.committed);
        self.0.repeats.set(self.0.repeats.get() + 1);
    }

    fn extend(&self, news: News<'_>, readers: Vec<Bytes>) {
        assert!(!readers.is_empty());
        self.0.note(news.mutations, news.committed);
    }

    fn confirm(&self, readers: Vec<Bytes>) {
        assert!(!readers.is_empty());
    }

    fn compact(&self, version: Version) {
        assert!(version <= self.0.reached.get(), "compacted unseen history");
        self.0.compacted.set(version);
    }
}

fn consume(council: &Council, chronicle: &Rc<Chronicle>) -> TaskId {
    let consumer = PaxosConsumer::new(
        council.clone(),
        Reporter(chronicle.clone()),
        PACE,
        Origin::CurrentCoordinators,
    );
    TaskId::detach(Box::pin(async move {
        consumer
            .consume()
            .await
            .expect("a consumer outlives every node");
    }))
}

fn check_council(seed: u64, members: usize) -> (usize, i64) {
    let town = Town::founded(seed, Mood::Mischievous);
    let council = Council::seated(&town, members);
    let chronicle = Rc::new(Chronicle::default());
    let consuming = consume(&council, &chronicle);
    let returning = council.clone();
    council.disturb(UNREST, move |member| returning.admit(member));
    employ(&council, &chronicle, 3, UNREST);
    town.live_until(UNREST + 60.0);
    employ(&council, &chronicle, 1, town.now() + 1.0);
    town.live_until(town.now() + 60.0);
    let reported = chronicle.reported.borrow().clone();
    let acknowledged = chronicle.acknowledged.borrow().clone();
    acknowledged.iter().for_each(|(version, text)| {
        let known = reported.get(version);
        assert_eq!(
            known,
            Some(&vec![text.clone()]),
            "seed {seed} loses version {version:?}"
        );
    });
    (0..members).for_each(|member| {
        let (committed, _) = contents(&council, member);
        assert_eq!(committed, chronicle.reached.get(), "seed {seed}");
    });
    consuming.cancel();
    (acknowledged.len(), chronicle.compacted.get().0)
}

#[test]
fn acknowledged_commits_survive_crashes_reordering_and_compaction() {
    let (commits, compactions) = (AtomicUsize::new(0), AtomicUsize::new(0));
    for_each_seed(1..=150, |seed| {
        let (committed, compacted) = check_council(seed, [3, 5][seed as usize % 2]);
        commits.fetch_add(committed, Ordering::Relaxed);
        compactions.fetch_add(usize::from(compacted > 0), Ordering::Relaxed);
    });
    let (commits, compactions) = (commits.into_inner(), compactions.into_inner());
    assert!(commits > 1500, "only {commits} commits");
    assert!(compactions > 100, "only {compactions} compactions");
}

#[test]
fn a_disconnected_council_is_reported_again_after_it_returns() {
    let town = Town::founded(9, Mood::Calm);
    let council = Council::seated(&town, 3);
    let chronicle = Rc::new(Chronicle::default());
    employ(&council, &chronicle, 1, 20.0);
    town.live_until(40.0);
    council.nodes.iter().for_each(Premises::close);
    let consuming = consume(&council, &chronicle);
    let refused = council.nodes[0].begin(COORDINATORS, None);
    assert_eq!(refused.outcome(), Some(Err(BROKEN)));
    town.live_until(60.0);
    assert_eq!(chronicle.repeats.get(), 0);
    council.nodes.iter().for_each(Premises::open);
    council.admit_all();
    town.live_until(80.0);
    assert!(chronicle.repeats.get() > 0);
    let reported = chronicle.reported.borrow().len();
    assert_eq!(reported, chronicle.acknowledged.borrow().len());
    consuming.cancel();
}

fn settled<A: Clone + 'static>(town: &Town, answer: Promised<A>) -> A {
    town.live_until(town.now() + 5.0);
    answer
        .outcome()
        .expect("a node answers")
        .expect("a node agrees")
}

fn accept(council: &Council, members: &[usize], live: i64) {
    let text = live.to_string();
    members.iter().for_each(|member| {
        let node = &council.nodes[*member];
        let hint = Some(Version(live - 1));
        let generation = settled(&council.town, node.begin(COORDINATORS, hint));
        assert_eq!(generation.live, Version(live));
        let key = ConfigKey {
            class: None,
            knob: Bytes::from(format!("knob-{live}")),
        };
        let session = Session {
            coordinators: COORDINATORS,
            generation,
        };
        let change = mutation(key, Change::Set(knob(text.clone())));
        settled(&council.town, node.commit(session, vec![change]));
    });
}

fn count_ballots(council: &Council, seen: i64, compacted: i64) -> Version {
    let horizon = Horizon {
        seen: Version(seen),
        compacted: Version(compacted),
    };
    let census = Census::taken(Rc::new(council.clone()), horizon, ZeroPolicy::Trusted);
    council.town.live_until(council.town.now() + 10.0);
    census
        .verdict()
        .outcome()
        .expect("every node votes")
        .expect("the nodes agree")
        .committed
}

fn knobs(council: &Council, member: usize) -> Vec<Bytes> {
    let (_, snapshot) = contents(council, member);
    snapshot.0.into_values().map(|knob| knob.text).collect()
}

fn texts(versions: &[i64]) -> Vec<Bytes> {
    versions
        .iter()
        .map(|version| Bytes::from(version.to_string()))
        .collect()
}

#[test]
fn a_commit_that_only_a_minority_accepted_is_undone() {
    let council = Council::seated(&Town::founded(4, Mood::Calm), 3);
    accept(&council, &[0, 1, 2], 1);
    accept(&council, &[2], 2);
    accept(&council, &[0, 1], 3);
    assert_eq!(count_ballots(&council, 1, 0), Version(3));
    (0..3).for_each(|member| assert_eq!(knobs(&council, member), texts(&[1, 3])));
}

#[test]
fn a_node_that_missed_the_last_seen_version_stays_incomplete_as_upstream() {
    let council = Council::seated(&Town::founded(4, Mood::Calm), 3);
    accept(&council, &[0, 1, 2], 1);
    accept(&council, &[0, 1], 2);
    accept(&council, &[2], 3);
    accept(&council, &[0, 1], 4);
    assert_eq!(count_ballots(&council, 2, 0), Version(4));
    assert_eq!(knobs(&council, 0), texts(&[1, 2, 4]));
    assert_eq!(knobs(&council, 2), texts(&[1, 4]));
}

#[test]
fn a_compacted_minority_commit_is_never_undone_as_upstream() {
    let council = Council::seated(&Town::founded(4, Mood::Calm), 3);
    accept(&council, &[0, 1, 2], 1);
    accept(&council, &[2], 2);
    accept(&council, &[0, 1], 3);
    settled(&council.town, council.nodes[2].compact(Version(2)));
    assert_eq!(count_ballots(&council, 3, 2), Version(3));
    assert_eq!(knobs(&council, 0), texts(&[1, 3]));
    assert_eq!(knobs(&council, 2), texts(&[1, 2, 3]));
}
