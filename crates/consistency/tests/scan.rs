mod bench;

use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use bench::{Clock, LOST, MAYBE_DELIVERED, Node, Occasion, Town, rows};
use crustacean_consistency::{
    cluster::ServerId,
    record::{ScanRecord, Switch},
    scan::{Dismissal, Post, Scan},
};
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    fault::Fault,
    host::Operation,
    promise::{Promise, Promised},
    tasks::TaskId,
};
use futures::{FutureExt, TryFutureExt};

const CONTENTS: [(&str, &str); 3] = [("a", "1"), ("b", "2"), ("n", "4")];

struct Letter(Rc<Cell<usize>>);

impl Dismissal for Letter {
    fn requester(&self) -> ServerId {
        ServerId([1, 2])
    }

    fn acknowledge(self) {
        self.0.set(self.0.get() + 1);
    }
}

#[derive(Clone, Default)]
struct Mail {
    companions: Rc<Promise<()>>,
    dismissal: Rc<RefCell<Promise<()>>>,
    acknowledged: Rc<Cell<usize>>,
}

impl Mail {
    fn dismiss(&self) {
        let dismissal = self.dismissal.borrow().clone();
        dismissal.settle(Ok(()));
    }
}

impl Post for Mail {
    type Dismissal = Letter;

    fn companions(&self) -> Operation<()> {
        self.companions.promised().boxed_local()
    }

    fn next_dismissal(&self) -> Operation<Letter> {
        let letter = Letter(self.acknowledged.clone());
        let dismissed: Promised<()> = self.dismissal.borrow().promised();
        let slot = self.dismissal.clone();
        let taken = dismissed.map_ok(move |()| {
            slot.take();
            letter
        });
        taken.boxed_local()
    }
}

struct Role {
    clock: Clock,
    town: Town,
    mail: Mail,
    ended: Rc<Cell<Option<Result<(), Fault>>>>,
}

impl Role {
    fn start(uniform: f64, nodes: Vec<Node>) -> Self {
        let clock = Clock::default();
        clock.0.uniform.set(uniform);
        let shards = rows(&[("", "12"), ("m", "12"), ("~", "")]);
        let town = Town::new(&clock, nodes, shards);
        let (mail, ended) = (Mail::default(), Rc::new(Cell::new(None)));
        let scan = Scan::new(clock.clone(), town.clone(), mail.clone());
        let end = ended.clone();
        TaskId::detach(Box::pin(async move { end.set(Some(scan.serve().await)) }));
        Self {
            clock,
            town,
            mail,
            ended,
        }
    }

    fn paced() -> Self {
        let slow = Self::start(0.9, unanswered());
        slow.heal();
        slow.town.store(ScanRecord {
            ceiling: 1,
            ..slow.stored()
        });
        slow
    }

    fn heal(&self) {
        let mut nodes = self.town.0.nodes.borrow_mut();
        nodes.values_mut().for_each(|node| node.health = Ok(()));
    }

    fn stored(&self) -> ScanRecord {
        self.town
            .0
            .record
            .borrow()
            .clone()
            .expect("a record is stored")
    }
}

fn pair() -> Vec<Node> {
    vec![Node::new(1, &CONTENTS), Node::new(2, &CONTENTS)]
}

fn unanswered() -> Vec<Node> {
    let lost = Node::new(2, &CONTENTS).failing(MAYBE_DELIVERED);
    vec![Node::new(1, &CONTENTS), lost]
}

#[test]
fn an_enabled_scan_records_its_round_and_retires() {
    let role = Role::start(0.9, pair());
    role.clock.advance(1.0);
    assert_eq!(role.ended.get(), Some(Ok(())));
    let record = role.stored();
    assert_eq!(record.switch, Switch::On);
    assert_eq!(record.finished_rounds, 1);
    assert_eq!(record.previous_bytes, 12);
    assert_eq!(record.ceiling, 50_000_000);
}

#[test]
fn servers_are_held_as_long_as_upstream_does() {
    let role = Role::start(0.9, pair());
    role.clock.advance(1.0);
    let ties = role.town.0.ties.take();
    let (saving, reading): (Vec<_>, Vec<_>) = ties
        .into_iter()
        .partition(|(occasion, _)| *occasion == Occasion::Saving);
    assert_eq!(
        reading,
        [
            (Occasion::Assignment, 1),
            (Occasion::Gathering, 1),
            (Occasion::Assignment, 2),
            (Occasion::Gathering, 1),
            (Occasion::Assignment, 2),
            (Occasion::Gathering, 1),
        ]
    );
    assert_eq!(saving.last(), Some(&(Occasion::Saving, 1)));
}

#[test]
fn a_disabled_scan_waits_until_it_is_enabled() {
    let role = Role::start(0.1, pair());
    role.clock.advance(100.0);
    assert_eq!(role.ended.get(), None);
    assert_eq!(
        role.clock.count("ConsistencyScan_WaitingForConfigChange"),
        1
    );
    assert_eq!(role.stored().target_interval, 60);
    role.town.store(ScanRecord {
        switch: Switch::On,
        ..role.stored()
    });
    assert_eq!(role.ended.get(), Some(Ok(())));
}

#[test]
fn a_flawed_round_is_repeated_after_a_second() {
    let role = Role::start(0.9, unanswered());
    assert_eq!(role.clock.count("ConsistencyScan_Failed"), 1);
    role.heal();
    role.clock.advance(0.9);
    assert_eq!(role.ended.get(), None);
    role.clock.advance(0.2);
    assert_eq!(role.ended.get(), Some(Ok(())));
    assert_eq!(role.stored().finished_rounds, 2);
}

#[test]
fn a_passing_fault_still_finishes_the_round() {
    let clock = Clock::default();
    let town = Town::new(&clock, pair(), Vec::new());
    let version_lost = Fault::genuine(ErrorCode::TRANSACTION_TOO_OLD);
    town.0.faults.replace(vec![version_lost]);
    let ended = Rc::new(Cell::new(None));
    let (end, scan) = (
        ended.clone(),
        Scan::new(clock.clone(), town.clone(), Mail::default()),
    );
    TaskId::detach(Box::pin(async move { end.set(Some(scan.serve().await)) }));
    assert_eq!(ended.get(), Some(Ok(())));
    assert_eq!(clock.count("ConsistencyScan_Retry"), 1);
}

#[test]
fn a_journal_that_refuses_at_once_is_tried_again() {
    let clock = Clock::default();
    let shards = rows(&[("", "12"), ("m", "12"), ("~", "")]);
    let town = Town::new(&clock, pair(), shards);
    town.0.unopened.replace(vec![LOST]);
    town.0.unwritten.replace(vec![LOST; 3]);
    let ended = Rc::new(Cell::new(None));
    let (end, scan) = (
        ended.clone(),
        Scan::new(clock.clone(), town.clone(), Mail::default()),
    );
    TaskId::detach(Box::pin(async move { end.set(Some(scan.serve().await)) }));
    clock.advance(1.0);
    assert_eq!(ended.get(), Some(Ok(())));
    assert_eq!(town.0.recovered.take(), [LOST; 4]);
    assert_eq!(clock.count("ConsistencyScan_Died"), 0);
}

#[test]
fn a_failed_assertion_in_a_round_does_not_end_the_role() {
    let clock = Clock::default();
    let shards = rows(&[("", "12"), ("m", "12"), ("~", "")]);
    let town = Town::new(&clock, pair(), shards);
    town.0.broken.set(true);
    let ended = Rc::new(Cell::new(None));
    let (end, scan) = (
        ended.clone(),
        Scan::new(clock.clone(), town.clone(), Mail::default()),
    );
    TaskId::detach(Box::pin(async move { end.set(Some(scan.serve().await)) }));
    clock.advance(1.0);
    assert_eq!(ended.get(), Some(Ok(())));
    assert_eq!(clock.count("ConsistencyScan_Died"), 1);
    assert_eq!(clock.count("ConsistencyScan_FinishedCheck"), 1);
    assert_eq!(
        town.0
            .record
            .borrow()
            .clone()
            .map(|record| record.finished_rounds),
        Some(1)
    );
}

#[test]
fn a_dismissal_during_a_round_is_acknowledged_after_it_is_abandoned() {
    let slow = Role::paced();
    slow.clock.advance(1.5);
    assert_eq!(slow.ended.get(), None);
    slow.mail.dismiss();
    assert_eq!(slow.mail.acknowledged.get(), 1);
    assert_eq!(
        slow.clock.latest("ConsistencyScan_", 2),
        ["ConsistencyScan_FinishedCheck", "ConsistencyScan_Halted"]
    );
    assert_eq!(slow.stored().finished_rounds, 1);
    slow.clock.advance(100.0);
    assert_eq!(slow.ended.get(), Some(Ok(())));
}

#[test]
fn a_dismissal_waiting_before_a_round_is_acknowledged_before_it_is_abandoned() {
    let role = Role::start(0.1, pair());
    role.mail.dismiss();
    assert_eq!(role.mail.acknowledged.get(), 0);
    role.town.store(ScanRecord {
        switch: Switch::On,
        ceiling: 1,
        ..role.stored()
    });
    assert_eq!(role.mail.acknowledged.get(), 1);
    assert_eq!(
        role.clock.latest("ConsistencyScan_", 2),
        ["ConsistencyScan_Halted", "ConsistencyScan_FinishedCheck"]
    );
    role.clock.advance(100.0);
    assert_eq!(role.ended.get(), Some(Ok(())));
}

#[test]
fn a_repeated_round_halted_at_its_start_is_abandoned_once_the_next_one_waits() {
    let role = Role::paced();
    role.mail.dismiss();
    role.clock.advance(1.0);
    assert_eq!(role.mail.acknowledged.get(), 1);
    let told = role.clock.latest("Consistency", 100);
    let place = |kind: &str| told.iter().rposition(|told| told == kind);
    let halted = place("ConsistencyScan_Halted");
    let started = place("ConsistencyCheck_RateLimitForThisRound");
    let finished = place("ConsistencyScan_FinishedCheck");
    assert!(halted < started && started < finished, "{told:?}");
    assert_eq!(finished, Some(told.len() - 1));
}

#[test]
fn a_cancelled_role_says_so_only_while_it_scans() {
    let (clock, mail) = (Clock::default(), Mail::default());
    clock.0.uniform.set(0.1);
    let shards = rows(&[("", "12"), ("m", "12"), ("~", "")]);
    let town = Town::new(&clock, pair(), shards);
    let serve = || {
        let scan = Scan::new(clock.clone(), town.clone(), mail.clone());
        let mut serving = Box::pin(scan.serve());
        assert_eq!((&mut serving).now_or_never(), None);
        serving
    };
    drop(serve());
    let cancelled = "ConsistencyScan_ActorCanceled";
    assert_eq!(clock.count(cancelled), 0);
    let mut serving = serve();
    town.store(ScanRecord {
        switch: Switch::On,
        ceiling: 1,
        ..ScanRecord::default()
    });
    assert_eq!((&mut serving).now_or_never(), None);
    drop(serving);
    assert_eq!(
        clock.latest("ConsistencyScan_", 2),
        ["ConsistencyScan_FinishedCheck", cancelled]
    );
}

#[test]
fn a_failed_companion_ends_a_scanning_role() {
    let role = Role::paced();
    role.clock.advance(1.5);
    role.mail.companions.settle(Err(LOST));
    assert_eq!(role.ended.get(), Some(Err(LOST)));
    assert_eq!(role.clock.count("ConsistencyScan_Died"), 1);
}

#[test]
fn a_failed_companion_goes_unnoticed_while_the_scan_is_disabled() {
    let role = Role::start(0.1, pair());
    role.mail.companions.settle(Err(LOST));
    role.clock.advance(100.0);
    assert_eq!(role.ended.get(), None);
    assert_eq!(role.clock.count("ConsistencyScan_Died"), 0);
}
