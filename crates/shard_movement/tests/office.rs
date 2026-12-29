use std::{cell::RefCell, rc::Rc};

use crustacean_core::error::ErrorCode;
use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_shard_movement::office::{
    Call, DistributorOffice, ExclusionDesk, Extent, MetricsDesk, Progress, Safety, answer_metrics,
    check_exclusion, hold_office, middle,
};
use futures::{
    FutureExt,
    future::{pending, ready},
};

type Journal = Rc<RefCell<Vec<String>>>;

struct Office {
    calls: RefCell<Vec<Call>>,
    failure: Option<Fault>,
    journal: Journal,
}

impl Office {
    fn note(&self, note: impl Into<String>) {
        self.journal.borrow_mut().push(note.into());
    }
}

impl Drop for Office {
    fn drop(&mut self) {
        self.note("released");
    }
}

impl DistributorOffice for Office {
    fn open(&self) -> Result<(), Fault> {
        self.note("open");
        Ok(())
    }
    fn listen(&self, call: Call) -> Operation<()> {
        let next = self.calls.borrow().first().copied();
        match (next, self.failure) {
            (Some(next), _) if next == call => {
                self.calls.borrow_mut().remove(0);
                ready(Ok(())).boxed_local()
            }
            (None, Some(fault)) if call == Call::Failure => ready(Err(fault)).boxed_local(),
            _ => pending().boxed_local(),
        }
    }
    fn halt(&self) {
        self.note("halt");
    }
    fn answer(&self, call: Call) -> Result<(), Fault> {
        self.note(format!("answer {call:?}"));
        Ok(())
    }
    fn report_death(&self, fault: &Fault) {
        self.note(format!("died {}", fault.code.0));
    }
    fn report_error(&self, fault: &Fault) {
        self.note(format!("error {}", fault.code.0));
    }
}

struct Held {
    outcome: Option<Result<(), Fault>>,
    journal: Vec<String>,
}

fn hold(calls: &[Call], failure: Option<ErrorCode>) -> Held {
    let journal = Journal::default();
    let office = Office {
        calls: RefCell::new(calls.to_vec()),
        failure: failure.map(Fault::genuine),
        journal: journal.clone(),
    };
    let outcome = hold_office(office).now_or_never();
    Held {
        outcome,
        journal: journal.take(),
    }
}

#[test]
fn a_distributor_works_until_it_is_halted() {
    let held = hold(&[Call::Metrics, Call::Audit, Call::Halt, Call::Audit], None);
    assert_eq!(held.outcome, Some(Ok(())));
    assert_eq!(
        held.journal,
        ["open", "answer Metrics", "answer Audit", "halt", "released"]
    );
}

#[test]
fn an_expected_end_is_a_quiet_death() {
    let conflict = hold(&[], Some(ErrorCode::MOVE_KEYS_CONFLICT));
    assert_eq!(conflict.outcome, Some(Ok(())));
    assert_eq!(conflict.journal, ["open", "died 1010", "released"]);
    let broken = hold(&[], Some(ErrorCode::IO_ERROR));
    let fault = Fault::genuine(ErrorCode::IO_ERROR);
    assert_eq!(broken.outcome, Some(Err(fault)));
    assert_eq!(broken.journal, ["open", "error 1510", "released"]);
    let cancelled = hold(&[], None);
    assert_eq!(cancelled.outcome, None);
    assert_eq!(cancelled.journal, ["open", "died 1101", "released"]);
}

struct Exclusion(Option<usize>, Journal);

impl ExclusionDesk for Exclusion {
    fn report(&self, progress: Progress) {
        self.1.borrow_mut().push(format!("{progress:?}"));
    }
    fn find_servers(&self) -> Operation<()> {
        ready(Ok(())).boxed_local()
    }
    fn teams(&self) -> Option<usize> {
        self.0
    }
    fn weigh(&self) -> Result<Safety, Fault> {
        Ok(Safety::Safe)
    }
    fn answer(&self, safety: Safety) {
        self.1.borrow_mut().push(format!("{safety:?}"));
    }
}

#[test]
fn an_exclusion_needs_teams_to_be_weighed() {
    let weighed = |teams| {
        let journal = Journal::default();
        let outcome = check_exclusion(Exclusion(teams, journal.clone())).now_or_never();
        assert_eq!(outcome, Some(Ok(())));
        journal.take()
    };
    assert_eq!(weighed(None), ["Begun", "WithoutTeams", "Unsafe"]);
    assert_eq!(weighed(Some(1)), ["Begun", "TooFewTeams", "Unsafe"]);
    assert_eq!(weighed(Some(2)), ["Begun", "Finished", "Safe"]);
}

struct Metrics(Result<(), Fault>, Extent, Journal);

impl MetricsDesk for Metrics {
    fn ask(&self) -> Operation<()> {
        ready(self.0).boxed_local()
    }
    fn extent(&self) -> Extent {
        self.1
    }
    fn sizes(&self) -> Vec<i64> {
        vec![7, 1, 5]
    }
    fn answer(&self) {
        self.2.borrow_mut().push("all".into());
    }
    fn answer_middle(&self, size: i64) {
        self.2.borrow_mut().push(format!("middle {size}"));
    }
    fn refuse(&self, fault: &Fault) {
        self.2
            .borrow_mut()
            .push(format!("refused {}", fault.code.0));
    }
}

#[test]
fn metrics_are_answered_in_full_or_by_their_middle() {
    let answered = |outcome, extent| {
        let journal = Journal::default();
        let desk = Metrics(outcome, extent, journal.clone());
        assert_eq!(answer_metrics(desk).now_or_never(), Some(Ok(())));
        journal.take()
    };
    assert_eq!(answered(Ok(()), Extent::Everything), ["all"]);
    assert_eq!(answered(Ok(()), Extent::MiddleOnly), ["middle 5"]);
    assert_eq!(
        answered(Err(Fault::IO), Extent::Everything),
        ["refused 1510"]
    );
}

#[test]
fn the_middle_is_the_upper_of_two() {
    assert_eq!(middle(Vec::new()), 0);
    assert_eq!(middle(vec![4]), 4);
    assert_eq!(middle(vec![9, 3]), 9);
    assert_eq!(middle(vec![8, 2, 6, 4]), 6);
}
