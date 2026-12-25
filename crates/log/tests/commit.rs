mod bench;

use std::{collections::BTreeMap, rc::Rc};

use bench::{Bench, ENTRY_BYTES, ID, Ledger, Payer, Receipt, Rig, RouterPop, Setup, frame, packet};
use crustacean_core::{
    error::ErrorCode,
    tag::{Locality, Tag},
    version::Version,
};
use crustacean_log::{
    commit::{Commit, Moment, Novelty, Submission},
    entry::Entry,
    generation::Generation,
    identity::LogId,
    queue_commit::Committing,
};
use crustacean_runtime::{fault::Fault, host::Host, tasks::TaskId};
use futures::FutureExt;

const STOPPED: Fault = Fault::genuine(ErrorCode::TLOG_STOPPED);
const STEPS: usize = 400;
const TAG: Tag = Tag {
    locality: Locality(0),
    id: 0,
};

struct Dice(u32);

impl Dice {
    fn roll(&mut self, sides: usize) -> usize {
        self.0 = self.0.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
        (self.0 >> 12) as usize % sides
    }
}

fn prepare(hard_limit: i64) -> Rig {
    let rig = Rig::new(Setup {
        hard_limit,
        ..Setup::default()
    });
    rig.era.marks.locality.set(Locality(0));
    rig.era.shared.registry.enroll(rig.era.clone());
    rig
}

fn succeed(rig: &Rig) -> Rc<Generation<Bench>> {
    let successor = rig.succeed(LogId([8, 1]));
    successor.marks.locality.set(Locality(0));
    rig.era.shared.registry.enroll(successor.clone());
    successor
}

fn commit_queue(rig: &Rig) {
    TaskId::detach(
        Committing::new(rig.era.shared.clone())
            .run()
            .map(|finished| panic!("the commit loop ended with {finished:?}"))
            .boxed_local(),
    );
}

fn open(hard_limit: i64) -> Rig {
    let rig = prepare(hard_limit);
    commit_queue(&rig);
    rig
}

fn submit<H: Host>(era: &Rc<Generation<H>>, previous: i64, version: i64) -> Rc<Ledger> {
    let ledger = Rc::new(Ledger::default());
    let commit = Commit {
        generation: era.clone(),
        submission: Submission {
            previous: Version(previous),
            version: Version(version),
            known_committed: Version(previous),
            least_known_committed: Version(previous),
        },
        committer: Box::new(Payer {
            ledger: ledger.clone(),
            messages: packet(&[frame(&[TAG], &version.to_le_bytes())])
                .bytes()
                .clone(),
        }),
    };
    TaskId::detach(
        commit
            .run()
            .map(|finished| finished.expect("commits never fail"))
            .boxed_local(),
    );
    ledger
}

fn receipt(known: i64, novelty: Novelty) -> Option<Result<Receipt, Fault>> {
    Some(Ok(Receipt {
        known_committed: Version(known),
        novelty,
    }))
}

fn stop<H: Host>(era: &Generation<H>) {
    era.stopped.settle(Ok(()));
    era.interruptions.interrupt();
}

#[test]
fn a_commit_is_answered_once_its_queue_commit_is_durable() {
    let rig = open(1 << 30);
    let ledger = submit(&rig.era, 0, 5);
    assert_eq!(ledger.outcome.get(), None);
    assert_eq!(rig.era.version.get(), Version(5));
    assert_eq!(rig.era.queue_committed.get(), Version(0));
    rig.dock.finish(0);
    assert_eq!(ledger.outcome.get(), receipt(0, Novelty::New));
    assert_eq!(rig.era.queue_committed.get(), Version(5));
    assert_eq!(
        *ledger.moments.borrow(),
        [
            Moment::Dequeued,
            Moment::Applying,
            Moment::Applied,
            Moment::Durable
        ]
    );
    assert_eq!(rig.era.interruptions.waiting(), 0);
    assert_eq!(
        *rig.desk.router_pops.borrow(),
        [RouterPop {
            version: Version(5),
            known_committed: Version(0)
        }]
    );
}

#[test]
fn commits_apply_in_version_order_and_repeats_only_wait() {
    let rig = open(1 << 30);
    let (third, second) = (submit(&rig.era, 7, 9), submit(&rig.era, 5, 7));
    assert_eq!(rig.era.version.get(), Version(0));
    let first = submit(&rig.era, 0, 5);
    assert_eq!(rig.era.version.get(), Version(9));
    let repeated = submit(&rig.era, 5, 7);
    let held = rig.era.bytes.input.get();
    rig.dock.finish(0);
    rig.dock.finish(0);
    assert_eq!(first.outcome.get(), receipt(0, Novelty::New));
    let outcomes = [&second, &third, &repeated].map(|ledger| ledger.outcome.get());
    assert_eq!(
        outcomes,
        [
            receipt(7, Novelty::New),
            receipt(7, Novelty::New),
            receipt(7, Novelty::Repeated)
        ]
    );
    assert_eq!(rig.era.bytes.input.get(), held);
    assert!(!repeated.moments.borrow().contains(&Moment::Applying));
}

#[test]
fn stopping_refuses_waiting_and_later_commits() {
    let rig = open(1 << 30);
    let waiting = submit(&rig.era, 0, 5);
    stop(&rig.era);
    let late = submit(&rig.era, 5, 7);
    let outcomes = [&waiting, &late].map(|ledger| ledger.outcome.get());
    assert_eq!(outcomes, [Some(Err(STOPPED)); 2]);
    assert_eq!(rig.era.version.get(), Version(5));
    assert_eq!(rig.era.interruptions.waiting(), 0);
    rig.dock.finish(0);
    assert_eq!(rig.era.queue_committed.get(), Version(5));
}

#[test]
fn slow_commits_are_witnessed_again_at_every_interval() {
    let rig = open(1 << 30);
    let ledger = submit(&rig.era, 0, 5);
    [0.05, 0.11, 0.22]
        .into_iter()
        .for_each(|now| rig.era.host.advance(now));
    rig.dock.finish(0);
    let slow = |ledger: &Ledger| {
        let moments = ledger.moments.borrow();
        moments.iter().filter(|at| **at == Moment::Slow).count()
    };
    assert_eq!(slow(&ledger), 2);
    assert_eq!(ledger.outcome.get(), receipt(0, Novelty::New));
    rig.era.host.advance(1.0);
    assert_eq!(slow(&ledger), 2);
}

#[test]
fn commits_wait_for_room_and_resume_when_bytes_are_spilled() {
    let rig = open(100);
    let shared = rig.era.shared.clone();
    shared.bytes.receive(100);
    let ledger = submit(&rig.era, 0, 5);
    rig.era.host.advance(0.006);
    assert_eq!(rig.era.version.get(), Version(0));
    shared.bytes.settle(1);
    rig.era.host.advance(0.012);
    assert_eq!(rig.era.version.get(), Version(5));
    rig.dock.finish(0);
    assert_eq!(ledger.outcome.get(), receipt(0, Novelty::New));
    let refused = submit(&rig.era, 5, 7);
    assert!(shared.bytes.outstanding() > 100 + ENTRY_BYTES);
    stop(&rig.era);
    rig.era.host.advance(0.018);
    assert_eq!(refused.outcome.get(), Some(Err(STOPPED)));
}

#[test]
fn a_heavy_backlog_starts_an_overlapping_queue_commit() {
    let rig = open(1 << 30);
    submit(&rig.era, 0, 1);
    assert_eq!(rig.dock.flushes.borrow().len(), 1);
    submit(&rig.era, 1, 2);
    assert_eq!(rig.dock.flushes.borrow().len(), 1);
    let filling = rig.era.shared.backlog.next_change();
    rig.era.shared.backlog.grow(1000);
    assert!(filling.now_or_never().is_some());
    assert_eq!(rig.dock.flushes.borrow().len(), 2);
    rig.dock.finish(1);
    assert_eq!(rig.era.queue_committed.get(), Version(0));
    rig.dock.finish(0);
    assert_eq!(rig.era.queue_committed.get(), Version(2));
}

#[test]
fn a_stopped_generation_finishes_before_its_successor_starts() {
    let rig = open(1 << 30);
    let old = rig.era.clone();
    submit(&old, 0, 5);
    submit(&old, 5, 6);
    stop(&old);
    rig.dock.finish(0);
    assert_eq!(old.queue_committed.get(), Version(5));
    rig.dock.finish(0);
    assert_eq!(old.queue_committed.get(), Version(6));
    let new = succeed(&rig);
    assert!(!new.committing.is_settled());
    old.shared.enrolled.fire();
    assert!(new.committing.is_settled());
    submit(&new, 0, 9);
    rig.dock.finish(0);
    assert_eq!(new.queue_committed.get(), Version(9));
}

#[test]
fn a_successor_commits_what_its_predecessor_never_could() {
    let rig = prepare(1 << 30);
    let waiting = submit(&rig.era, 0, 5);
    stop(&rig.era);
    let new = succeed(&rig);
    commit_queue(&rig);
    assert_eq!(rig.dock.flushes.borrow().len(), 0);
    submit(&new, 0, 9);
    assert_eq!(rig.era.queue_committed.get(), Version(0));
    rig.dock.finish(0);
    assert_eq!(new.queue_committed.get(), Version(9));
    assert_eq!(rig.era.queue_committed.get(), Version(5));
    assert_eq!(waiting.outcome.get(), Some(Err(STOPPED)));
}

#[test]
fn entries_framed_in_pieces_decode_to_what_was_written() {
    let rig = open(1 << 30);
    submit(&rig.era, 0, 5);
    let place = rig.era.entry(Version(5)).expect("the entry is noted");
    let contents = rig.tape.contents.borrow();
    assert_eq!((place.start.0, place.end.0), (0, contents.len() as i64));
    let entry = Entry::try_from(bytes::Bytes::from(contents.clone())).expect("the entry decodes");
    assert_eq!(
        entry,
        Entry {
            version: Version(5),
            messages: packet(&[frame(&[TAG], &5i64.to_le_bytes())])
                .bytes()
                .clone(),
            known_committed: Version(0),
            id: ID,
        }
    );
}

fn explore(seed: u32) {
    let (rig, mut dice) = (open(1 << 30), Dice(seed));
    let mut ledgers = BTreeMap::new();
    let (mut latest, mut now) = (0, 0.0);
    (0..STEPS).for_each(|_| {
        let flushes = rig.dock.flushes.borrow().len();
        match (dice.roll(6), flushes) {
            (0, _) => {
                now += 0.05;
                rig.era.host.advance(now);
            }
            (1, _) => rig.era.shared.backlog.grow(dice.roll(900) as i64),
            (2 | 3, 1..) => rig.dock.finish(dice.roll(flushes)),
            _ => {
                let version = latest + 1 + dice.roll(4) as i64;
                ledgers.insert(version, submit(&rig.era, latest, version));
                latest = version;
            }
        }
        let durable = rig.era.queue_committed.get();
        assert_eq!(rig.era.version.get(), Version(latest));
        assert!(rig.era.marks.queue_committing.get() >= durable);
        ledgers.iter().for_each(|(version, ledger)| {
            assert_eq!(
                ledger.outcome.get().is_some(),
                Version(*version) <= durable,
                "commit {version}, durable {durable:?}"
            );
        });
        let unanswered = ledgers.range(durable.0 + 1..).count();
        assert_eq!(rig.era.interruptions.waiting(), unanswered);
    });
    while !rig.dock.flushes.borrow().is_empty() {
        rig.dock.finish(0);
    }
    assert_eq!(rig.era.queue_committed.get(), Version(latest));
}

#[test]
fn commits_are_answered_exactly_when_durable_in_random_histories() {
    (1..=20).for_each(explore);
}

#[test]
fn a_locked_generation_reports_its_last_version_once_it_is_durable() {
    let rig = open(1 << 30);
    let answered = submit(&rig.era, 0, 5);
    let refused = submit(&rig.era, 8, 9);
    let mut lock = rig.era.clone().lock().boxed_local();
    assert!((&mut lock).now_or_never().is_none());
    assert!(rig.era.stopped.is_settled() && rig.era.recovery.complete.is_settled());
    rig.dock.finish(0);
    assert_eq!(lock.now_or_never(), Some(Ok(Version(5))));
    let printed = |kind| rig.era.host.last(kind).map(|event| event.details);
    let id = format!("LogId={:016x}", ID.0[0]);
    assert_eq!(
        printed(c"TLogStop"),
        Some(
            ["Ver=5", "IsStopped=0", "QueueCommitted=0"]
                .map(str::to_owned)
                .to_vec()
        )
    );
    assert_eq!(
        printed(c"TLogStop2"),
        Some(
            [
                id.as_str(),
                "Ver=5",
                "IsStopped=1",
                "QueueCommitted=5",
                "KnownCommitted=0"
            ]
            .map(str::to_owned)
            .to_vec()
        )
    );
    assert_eq!(answered.outcome.get(), receipt(0, Novelty::New));
    assert_eq!(refused.outcome.get(), None);
}
