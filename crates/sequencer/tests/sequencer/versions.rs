use std::collections::BTreeMap;

use bytes::Bytes;
use crustacean_bench::{
    bench::Bench,
    dice::Dice,
    mailbox::{Mailbox, Reply, post},
};
use crustacean_core::{key::KeyRange, version::Version};
use crustacean_resolver::split::{Split, SplitRequest};
use crustacean_runtime::{
    call::{Answer, Arrival},
    host::{Host, Operation},
    tasks::TaskId,
};
use crustacean_sequencer::{
    assignment::{Assignment, AssignmentRequest, ProxyId, RequestNumber},
    balancer::{Balance, Resolver},
    committed::{Lock, Report, Snapshot},
    pace::{Drift, Pace},
    sequencer::{Meter, Metric, Recovery, ReportAnswer, Sequencer, Settings},
};
use futures::channel::mpsc::{UnboundedSender, unbounded};

const RECOVERED: Version = Version(1_000);
const EPOCH_END: Version = Version(900);

#[derive(Clone, Default)]
struct Reporter(Mailbox<()>);

impl Answer<()> for Reporter {
    fn send(self, (): ()) {
        self.0.send(());
    }

    fn withhold(self) {
        self.0.withhold();
    }
}

impl ReportAnswer for Reporter {
    fn supersede(&self, _version: Version) {}
}

struct Uncounted;

impl Meter for Uncounted {
    fn count(&self, _metric: Metric) {}
}

struct NoResolver;

impl Resolver for NoResolver {
    fn load(&self) -> Operation<i64> {
        unreachable!("a lone resolver is never balanced")
    }

    fn split(&self, _request: &SplitRequest) -> Operation<Split> {
        unreachable!("a lone resolver is never split")
    }
}

struct Inboxes {
    versions: UnboundedSender<Arrival<AssignmentRequest, Mailbox<Assignment>>>,
    reads: UnboundedSender<Arrival<(), Mailbox<Snapshot>>>,
    reports: UnboundedSender<Arrival<Report, Reporter>>,
    recoveries: UnboundedSender<Arrival<Recovery<NoResolver>, Mailbox<()>>>,
}

fn start(bench: &Bench) -> Inboxes {
    let settings = Settings {
        pace: Pace {
            per_second: 1_000_000,
            longest_step: 5_000_000,
            drift: Drift {
                fraction: 0.1,
                limit: 1_000_000,
            },
        },
        balance: Balance {
            interval: 0.2,
            tolerance: 1_000_000,
            keys: KeyRange::everything(),
        },
    };
    let sequencer = Sequencer::new(bench.clone(), Uncounted, settings);
    let (versions, version_calls) = unbounded();
    let (reads, read_calls) = unbounded();
    let (reports, report_calls) = unbounded();
    let (recoveries, recovery_calls) = unbounded();
    let (assigning, tracking, recovering) =
        (sequencer.clone(), sequencer.clone(), sequencer.clone());
    TaskId::detach(Box::pin(async move {
        assigning
            .assign_versions(version_calls)
            .await
            .expect("assignment ends with its inbox");
    }));
    TaskId::detach(Box::pin(async move {
        tracking
            .track_committed(read_calls, report_calls)
            .await
            .expect("tracking ends with its inbox");
    }));
    TaskId::detach(Box::pin(async move {
        recovering
            .recover(recovery_calls)
            .await
            .expect("recovery ends with its inbox");
    }));
    Inboxes {
        versions,
        reads,
        reports,
        recoveries,
    }
}

fn recover(inboxes: &Inboxes, proxies: &[ProxyId], epoch: Option<Version>) {
    let done = Mailbox::default();
    let recovery = Recovery {
        first_version: RECOVERED,
        last_epoch_end: EPOCH_END,
        epoch,
        primary_locality: 0,
        proxies: proxies.to_vec(),
        resolvers: vec![NoResolver],
    };
    post(&inboxes.recoveries, recovery, &done);
    assert_eq!(done.replies(), [Reply::Sent(())]);
}

fn request(proxy: ProxyId, number: u64, processed: u64) -> AssignmentRequest {
    AssignmentRequest {
        proxy,
        number: RequestNumber(number),
        processed: RequestNumber(processed),
    }
}

fn report(version: i64, known: i64) -> Report {
    Report {
        version: Version(version),
        lock: Lock::Unlocked,
        metadata_version: Some(Bytes::copy_from_slice(&version.to_be_bytes())),
        known_committed: Version(known),
        after: None,
    }
}

fn read(inboxes: &Inboxes) -> Snapshot {
    let snapshot = Mailbox::default();
    post(&inboxes.reads, (), &snapshot);
    match snapshot.replies().as_slice() {
        [Reply::Sent(snapshot)] => snapshot.clone(),
        replies => panic!("expected one snapshot, found {replies:?}"),
    }
}

#[test]
fn versions_form_one_increasing_chain() {
    for seed in 1..=300 {
        let dice = Dice::seeded(seed);
        let bench = Bench::new(dice.clone());
        let inboxes = start(&bench);
        let proxies: Vec<_> = (0..1 + dice.below(4))
            .map(|index| ProxyId([seed, index]))
            .collect();
        let epoch = dice
            .one_in(2)
            .then(|| Version(-(dice.below(1_000_000) as i64)));
        recover(&inboxes, &proxies, epoch);
        let mailboxes: Vec<_> = (0..proxies.len() * 40)
            .map(|_| Mailbox::default())
            .collect();
        let mut waiting: Vec<_> = proxies
            .iter()
            .enumerate()
            .flat_map(|(owner, proxy)| {
                (1..=40).map(move |number| (owner * 40 + number as usize - 1, *proxy, number))
            })
            .collect();
        while !waiting.is_empty() {
            let near = dice.below(waiting.len().min(6) as u64) as usize;
            let owner = dice.below(proxies.len() as u64) as usize;
            let chosen = waiting
                .iter()
                .enumerate()
                .filter(|(_, (_, proxy, _))| *proxy == proxies[owner])
                .map(|(place, _)| place)
                .nth(near);
            if let Some(place) = chosen {
                let (slot, proxy, number) = match dice.one_in(5) {
                    true => waiting[place],
                    false => waiting.remove(place),
                };
                post(
                    &inboxes.versions,
                    request(proxy, number, 0),
                    &mailboxes[slot],
                );
            }
            bench.run_for(bench.uniform() * 0.01);
        }
        let mut assignments: Vec<Assignment> = Vec::new();
        for mailbox in &mailboxes {
            let replies = mailbox.replies();
            assert!(!replies.is_empty(), "every request is answered");
            assert!(replies.iter().all(|reply| *reply == replies[0]));
            match &replies[0] {
                Reply::Sent(assignment) => assignments.push(assignment.clone()),
                Reply::Withheld => panic!("no request was acknowledged"),
            }
        }
        for chain in assignments.chunks(40) {
            assert!(chain.is_sorted_by(|left, right| left.version < right.version));
        }
        let links: BTreeMap<_, _> = assignments
            .iter()
            .map(|assignment| (assignment.previous, assignment.version))
            .collect();
        assert_eq!(links.len(), assignments.len());
        let last = (0..links.len()).fold(EPOCH_END, |version, _| links[&version]);
        assert_eq!(Some(&last), links.values().max());
        assert_eq!(links[&EPOCH_END], RECOVERED);
    }
}

#[test]
fn acknowledged_requests_are_never_answered_again() {
    let bench = Bench::new(Dice::seeded(3));
    let inboxes = start(&bench);
    let proxy = ProxyId([1, 1]);
    recover(&inboxes, &[proxy], None);
    for number in 1..=3 {
        post(
            &inboxes.versions,
            request(proxy, number, number - 1),
            &Mailbox::default(),
        );
    }
    let stale = Mailbox::default();
    post(&inboxes.versions, request(proxy, 1, 0), &stale);
    assert_eq!(stale.replies(), [Reply::Withheld]);
    let stranger = Mailbox::default();
    post(&inboxes.versions, request(ProxyId([2, 2]), 1, 0), &stranger);
    assert_eq!(stranger.replies(), [Reply::Withheld]);
}

#[test]
fn reads_never_trail_acknowledged_reports() {
    for seed in 1..=200 {
        let dice = Dice::seeded(seed);
        let bench = Bench::new(dice.clone());
        let inboxes = start(&bench);
        recover(&inboxes, &[ProxyId([1, 1])], None);
        let mut newest = RECOVERED.0;
        let mut known = -1;
        for _ in 0..60 {
            let version = RECOVERED.0 + dice.below(500) as i64;
            let reported = version - dice.below(50) as i64;
            let acknowledged = Reporter::default();
            assert!(read(&inboxes).version.0 >= newest);
            post(&inboxes.reports, report(version, reported), &acknowledged);
            assert_eq!(acknowledged.0.replies(), [Reply::Sent(())]);
            newest = newest.max(version);
            known = known.max(reported);
            let snapshot = read(&inboxes);
            assert_eq!(snapshot.version, Version(newest));
            assert_eq!(snapshot.known_committed, Version(known));
            assert!(
                snapshot
                    .metadata_version
                    .is_none_or(|metadata| metadata == newest.to_be_bytes().as_slice())
            );
        }
    }
}

#[test]
fn ordered_reports_wait_for_their_predecessor() {
    let bench = Bench::new(Dice::seeded(5));
    let inboxes = start(&bench);
    recover(&inboxes, &[ProxyId([1, 1])], None);
    assert_eq!(read(&inboxes).version, RECOVERED);
    let follows = |version, previous| Report {
        after: Some(Version(previous)),
        ..report(version, 0)
    };
    let (second, third) = (Reporter::default(), Reporter::default());
    post(&inboxes.reports, follows(1_300, 1_200), &third);
    post(&inboxes.reports, follows(1_200, 1_100), &second);
    assert_eq!(read(&inboxes).version, RECOVERED);
    assert!(second.0.replies().is_empty() && third.0.replies().is_empty());
    let first = Reporter::default();
    post(&inboxes.reports, follows(1_100, 1_000), &first);
    [first, second, third]
        .iter()
        .for_each(|done| assert_eq!(done.0.replies(), [Reply::Sent(())]));
    assert_eq!(read(&inboxes).version, Version(1_300));
}
