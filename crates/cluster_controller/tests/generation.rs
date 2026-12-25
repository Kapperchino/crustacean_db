mod bench;

use std::{cell::RefCell, rc::Rc};

use bench::Bench;
use crustacean_cluster_controller::{
    generation::{Agreement, Archive, Chronicle, Completion, Sentry, stand_guard},
    log_recovery::Finality,
    refusal::Refusal,
};
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    fault::Fault,
    host::{Operation, Setting},
};
use futures::{
    FutureExt,
    future::{pending, ready},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Deed {
    Load,
    Enlist,
    Restore,
    Close,
    Store,
    Adopt,
    Reopen,
    Reread,
    Reenlist,
    Complete,
}

struct Shelf {
    latest: Finality,
    stored: Result<(), Fault>,
    enlisted: Result<(), Fault>,
    restored: Result<(), Fault>,
    agreement: Agreement,
    deeds: Vec<Deed>,
}

#[derive(Clone)]
struct Library(Rc<RefCell<Shelf>>, Bench);

impl Library {
    fn new(agreement: Agreement) -> Self {
        let shelf = Shelf {
            latest: Finality::Interim,
            stored: Ok(()),
            enlisted: Ok(()),
            restored: Ok(()),
            agreement,
            deeds: Vec::new(),
        };
        let bench = Bench::seeded(1, Setting::Simulated);
        Self(Rc::new(RefCell::new(shelf)), bench)
    }

    fn write(&self, finality: Finality) -> Option<Result<(), Fault>> {
        let archive = self.clone();
        Chronicle { archive }.write(finality).now_or_never()
    }

    fn read(&self) -> Option<Result<(), Fault>> {
        let archive = self.clone();
        Chronicle { archive }.read().now_or_never()
    }

    fn note(&self, deed: Deed) {
        self.0.borrow_mut().deeds.push(deed);
    }

    fn deeds(&self) -> Vec<Deed> {
        self.0.borrow().deeds.clone()
    }
}

impl Archive for Library {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.1
    }

    fn load(&self) -> Operation<()> {
        self.note(Deed::Load);
        ready(Ok(())).boxed_local()
    }

    fn enlist(&self) -> Result<(), Fault> {
        self.note(Deed::Enlist);
        self.0.borrow().enlisted
    }

    fn restore(&self) -> Result<(), Fault> {
        self.note(Deed::Restore);
        self.0.borrow().restored
    }

    fn latest(&self) -> Finality {
        self.0.borrow().latest
    }

    fn close(&self) {
        self.0.borrow_mut().latest = Finality::Final;
        self.note(Deed::Close);
    }

    fn store(&self) -> Operation<()> {
        self.note(Deed::Store);
        ready(self.0.borrow().stored).boxed_local()
    }

    fn adopt(&self) {
        self.note(Deed::Adopt);
    }

    fn reopen(&self) {
        self.note(Deed::Reopen);
    }

    fn reread(&self) -> Operation<Agreement> {
        self.note(Deed::Reread);
        ready(Ok(self.0.borrow().agreement)).boxed_local()
    }

    fn reenlist(&self) {
        self.note(Deed::Reenlist);
    }

    fn complete(&self) {
        self.note(Deed::Complete);
    }
}

fn displaced() -> Fault {
    Refusal::Displaced.into()
}

#[test]
fn an_interim_write_is_confirmed_before_the_next_step() {
    let library = Library::new(Agreement::Unchanged);
    assert_eq!(library.write(Finality::Interim), Some(Ok(())));
    let expected = [
        Deed::Store,
        Deed::Adopt,
        Deed::Reopen,
        Deed::Reread,
        Deed::Reenlist,
    ];
    assert_eq!(library.deeds(), expected);
}

#[test]
fn a_state_changed_by_another_generation_ends_this_one() {
    let library = Library::new(Agreement::Changed);
    assert_eq!(library.write(Finality::Interim), Some(Err(displaced())));
    assert_eq!(library.deeds().last(), Some(&Deed::Reread));
}

#[test]
fn nothing_is_adopted_when_the_write_loses_to_another_generation() {
    let library = Library::new(Agreement::Unchanged);
    library.0.borrow_mut().stored = Err(displaced());
    assert_eq!(library.write(Finality::Interim), Some(Err(displaced())));
    assert_eq!(library.deeds(), [Deed::Store]);
    assert_eq!(library.write(Finality::Final), Some(Err(displaced())));
    assert_eq!(library.deeds(), [Deed::Store, Deed::Close, Deed::Store]);
}

#[test]
fn no_write_follows_the_final_one() {
    let library = Library::new(Agreement::Unchanged);
    assert_eq!(library.write(Finality::Final), Some(Ok(())));
    let expected = [Deed::Close, Deed::Store, Deed::Adopt, Deed::Complete];
    assert_eq!(library.deeds(), expected);
    assert_eq!(library.write(Finality::Interim), None);
    assert_eq!(library.write(Finality::Final), None);
    assert_eq!(library.deeds(), expected);
}

#[test]
fn a_state_is_only_restored_once_conflicts_are_watched() {
    let library = Library::new(Agreement::Unchanged);
    assert_eq!(library.read(), Some(Ok(())));
    assert_eq!(library.deeds(), [Deed::Load, Deed::Enlist, Deed::Restore]);
    let contested = Library::new(Agreement::Unchanged);
    contested.0.borrow_mut().enlisted = Err(displaced());
    assert_eq!(contested.read(), Some(Err(displaced())));
    assert_eq!(contested.deeds(), [Deed::Load, Deed::Enlist]);
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Signal {
    Conflict,
    Switched,
}

struct Guard {
    host: Bench,
    signal: Signal,
    completion: Completion,
}

impl Guard {
    fn sees(&self, signal: Signal) -> Operation<()> {
        match self.signal == signal {
            true => ready(Ok(())).boxed_local(),
            false => pending().boxed_local(),
        }
    }
}

impl Sentry for Guard {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.host
    }

    fn conflict(&self) -> Operation<()> {
        self.sees(Signal::Conflict)
    }

    fn switched(&self) -> Operation<()> {
        self.sees(Signal::Switched)
    }

    fn completion(&self) -> Completion {
        self.completion
    }
}

#[test]
fn only_a_conflict_before_completion_displaces_a_recovery() {
    let outcome = |signal, completion| {
        let guard = Guard {
            host: Bench::seeded(1, Setting::Simulated),
            signal,
            completion,
        };
        stand_guard(guard).now_or_never()
    };
    let conflict = outcome(Signal::Conflict, Completion::Pending);
    assert_eq!(conflict, Some(Err(displaced())));
    let harmless = outcome(Signal::Conflict, Completion::Reached);
    assert_eq!(harmless, Some(Ok(())));
    let switched = outcome(Signal::Switched, Completion::Pending);
    assert_eq!(switched, Some(Ok(())));
}

#[test]
fn a_state_that_cannot_be_decoded_fails_the_read() {
    let library = Library::new(Agreement::Unchanged);
    let incompatible = Fault::genuine(ErrorCode(2100));
    library.0.borrow_mut().restored = Err(incompatible);
    assert_eq!(library.read(), Some(Err(incompatible)));
}
