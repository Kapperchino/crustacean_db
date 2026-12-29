use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    rc::Rc,
};

use crustacean_bench::{bench::Bench, dice::Dice};
use crustacean_cluster_controller::candidacy::{
    Candidate, Connection, Elections, Letterbox, Mail, Persistence, ReplacementPace, Throne,
    await_replacement, keep_seeking, seek_office,
};
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{fault::Fault, host::Operation};
use futures::{
    FutureExt,
    future::{pending, ready},
};

const CHANGED: Fault = Fault::genuine(ErrorCode::COORDINATORS_CHANGED);

struct Race {
    thrones: RefCell<VecDeque<Throne>>,
    replacements: Cell<u32>,
    persistence: Cell<Persistence>,
    reign: Option<Result<(), Fault>>,
    journal: RefCell<Vec<String>>,
}

struct Runner(Rc<Race>);

impl Runner {
    fn note(&self, note: impl Into<String>) {
        self.0.journal.borrow_mut().push(note.into());
    }
}

impl Candidate for Runner {
    fn stand(&self, connection: Connection) {
        self.0.persistence.set(Persistence::Standing);
        self.note(format!("stand {connection:?}"));
    }
    fn throne(&self) -> Throne {
        self.0.thrones.borrow_mut().pop_front().unwrap()
    }
    fn throne_change(&self) -> Operation<()> {
        match self.0.thrones.borrow().is_empty() || self.0.replacements.get() > 0 {
            true => pending().boxed_local(),
            false => ready(Ok(())).boxed_local(),
        }
    }
    fn defeat(&self) -> Operation<()> {
        pending().boxed_local()
    }
    fn replacement(&self) -> Operation<()> {
        match self.0.replacements.get() {
            0 => pending().boxed_local(),
            left => {
                self.0.replacements.set(left - 1);
                self.0.persistence.set(Persistence::Replaced);
                ready(Ok(())).boxed_local()
            }
        }
    }
    fn persistence(&self) -> Persistence {
        self.0.persistence.get()
    }
    fn take_office(&self) {
        self.note("take office");
    }
    fn rule(&self) -> Operation<()> {
        self.0
            .reign
            .map_or(pending().boxed_local(), |reign| ready(reign).boxed_local())
    }
    fn report_reign_end(&self, fault: &Fault) {
        self.note(format!("reign ended {}", fault.code.0));
    }
    fn report_candidacy_end(&self, fault: &Fault) {
        self.note(format!("candidacy ended {}", fault.code.0));
    }
}

fn race(
    thrones: impl IntoIterator<Item = Throne>,
    replacements: u32,
    reign: Option<Result<(), Fault>>,
) -> (Option<Result<(), Fault>>, Vec<String>) {
    let race = Rc::new(Race {
        thrones: RefCell::new(thrones.into_iter().collect()),
        replacements: Cell::new(replacements),
        persistence: Cell::new(Persistence::Standing),
        reign,
        journal: RefCell::default(),
    });
    let mut life = seek_office(Runner(race.clone())).boxed_local();
    let ended = (&mut life).now_or_never();
    drop(life);
    (ended, race.journal.take())
}

#[test]
fn a_replaced_candidate_stands_again() {
    let (ended, journal) = race([Throne::Another, Throne::Ours], 1, None);
    assert_eq!(ended, None);
    let expected = [
        "stand Untried",
        "stand Untried",
        "take office",
        "reign ended 1101",
    ];
    assert_eq!(journal, expected);
}

#[test]
fn a_failed_reign_ends_the_search_for_office() {
    let (ended, journal) = race([Throne::Another, Throne::Ours], 0, Some(Err(CHANGED)));
    assert_eq!(ended, Some(Err(CHANGED)));
    assert_eq!(
        journal,
        ["stand Untried", "take office", "reign ended 1027"]
    );
}

#[test]
fn a_cancelled_candidacy_is_reported_as_such() {
    let (ended, journal) = race([Throne::Another], 0, None);
    assert_eq!(ended, None);
    assert_eq!(journal, ["stand Untried", "candidacy ended 1101"]);
}

struct Series(RefCell<VecDeque<Result<Result<(), Fault>, Fault>>>);

impl Elections for Series {
    fn hold(&self) -> Result<Operation<()>, Fault> {
        let held = self.0.borrow_mut().pop_front().unwrap();
        held.map(|outcome| ready(outcome).boxed_local())
    }
}

#[test]
fn changed_coordinators_call_for_another_election() {
    let fault = Fault::genuine(ErrorCode::IO_ERROR);
    let elections = [Ok(Err(CHANGED)), Err(CHANGED), Ok(Err(fault))];
    let series = Series(RefCell::new(elections.into()));
    assert_eq!(keep_seeking(series).now_or_never(), Some(Err(fault)));
}

struct Postbox(Bench, Cell<u32>);

impl Letterbox for Postbox {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.0
    }
    fn mail(&self) -> Mail {
        match self.1.get() {
            0 => Mail::Waiting,
            left => {
                self.1.set(left - 1);
                Mail::Empty
            }
        }
    }
    fn pace(&self) -> ReplacementPace {
        ReplacementPace {
            check: 2.0,
            grace: 3.0,
        }
    }
}

#[test]
fn an_interface_is_replaced_some_time_after_its_first_message() {
    let bench = Bench::new(Dice::seeded(1));
    let mut waiting = await_replacement(Postbox(bench.clone(), Cell::new(2))).boxed_local();
    assert!((&mut waiting).now_or_never().is_none());
    bench.run_for(2.0);
    assert!((&mut waiting).now_or_never().is_none());
    bench.run_for(2.0);
    assert!((&mut waiting).now_or_never().is_none());
    bench.run_for(2.9);
    assert!((&mut waiting).now_or_never().is_none());
    bench.run_for(0.2);
    assert_eq!(waiting.now_or_never(), Some(Ok(())));
}
