mod bench;

use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    rc::Rc,
};

use bench::Bench;
use crustacean_cluster_controller::{
    degradation::Warden,
    refusal::Refusal,
    reign::{Acquaintance, Dynasty, Palace, Suspicion, Tenure, Vigilance},
};
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation, Setting},
};
use futures::{
    FutureExt,
    future::{pending, ready},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fate {
    Failed(Fault),
    Overthrown,
    Dispatched,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Deed {
    Recruit,
    Enthrone,
    Acknowledge,
    NoteLoss,
    NoteFailure(Fault),
    Abandon,
    CleanUp,
    DismissRequests,
}

#[derive(Clone)]
struct Castle {
    host: Bench,
    fates: Rc<RefCell<VecDeque<Fate>>>,
    fate: Rc<Cell<Option<Fate>>>,
    tenure: Tenure,
    deeds: Rc<RefCell<Vec<Deed>>>,
    warden: Rc<RefCell<Warden>>,
}

impl Castle {
    fn facing(fates: &[Fate], naps: usize) -> Self {
        Self {
            host: Bench::seeded(2, Setting::Simulated).resting(naps),
            fates: Rc::new(RefCell::new(fates.iter().copied().collect())),
            fate: Rc::default(),
            tenure: Tenure::Continuing,
            deeds: Rc::default(),
            warden: Rc::default(),
        }
    }

    fn note(&self, deed: Deed) {
        self.deeds.borrow_mut().push(deed);
    }

    fn when(&self, fate: Fate) -> Operation<()> {
        match self.fate.get() == Some(fate) {
            true => ready(Ok(())).boxed_local(),
            false => pending().boxed_local(),
        }
    }

    fn endure(&self) -> Option<Result<(), Fault>> {
        let dynasty = Dynasty {
            palace: self.clone(),
            vigilance: VIGILANCE,
            interlude: 0.035,
        };
        dynasty.endure().now_or_never()
    }
}

const VIGILANCE: Vigilance = Vigilance {
    reaction: 0.4,
    slope_during_recovery: 0.1,
    seconds_until_certain: 28_800.0,
};

impl Palace for Castle {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.host
    }

    fn recruit(&self) -> Operation<()> {
        self.note(Deed::Recruit);
        ready(Ok(())).boxed_local()
    }

    fn enthrone(&self) -> Result<(), Fault> {
        self.note(Deed::Enthrone);
        Ok(())
    }

    fn note_recovery(&self) {
        self.warden.borrow_mut().note_recovery(self.host.now());
    }

    fn recovery(&self) -> Operation<()> {
        self.fate.set(self.fates.borrow_mut().pop_front());
        match self.fate.get() {
            Some(Fate::Failed(fault)) => ready(Err(fault)).boxed_local(),
            _ => pending().boxed_local(),
        }
    }

    fn acquaintance(&self) -> Acquaintance {
        Acquaintance::Unregistered
    }

    fn downfall(&self, _suspicion: Suspicion) -> Operation<()> {
        self.when(Fate::Overthrown)
    }

    fn news(&self) -> Operation<()> {
        pending().boxed_local()
    }

    fn dispatch(&self) -> Operation<()> {
        self.when(Fate::Dispatched)
    }

    fn acknowledge(&self) -> Result<(), Fault> {
        self.note(Deed::Acknowledge);
        Ok(())
    }

    fn desertion(&self) -> Operation<()> {
        pending().boxed_local()
    }

    fn tenure(&self) -> Tenure {
        self.tenure
    }

    fn note_loss(&self) {
        self.note(Deed::NoteLoss);
    }

    fn note_failure(&self, fault: Fault) {
        self.note(Deed::NoteFailure(fault));
    }

    fn abandon(&self) {
        self.note(Deed::Abandon);
    }

    fn clear_actors(&self) {}

    fn settle_actors(&self) -> Operation<()> {
        self.note(Deed::CleanUp);
        ready(Ok(())).boxed_local()
    }

    fn rest(&self) -> Operation<()> {
        ready(Ok(())).boxed_local()
    }

    fn dismiss_requests(&self) {
        self.note(Deed::DismissRequests);
    }
}

#[test]
fn a_reign_is_cleaned_up_before_the_next_one_begins() {
    let castle = Castle::facing(&[Fate::Dispatched, Fate::Overthrown], 0);
    assert_eq!(castle.endure(), None);
    let expected = [
        Deed::Recruit,
        Deed::Enthrone,
        Deed::Acknowledge,
        Deed::Abandon,
        Deed::CleanUp,
        Deed::NoteLoss,
        Deed::Recruit,
        Deed::Enthrone,
        Deed::NoteFailure(Fault::CANCELLED),
        Deed::Abandon,
        Deed::CleanUp,
    ];
    assert_eq!(*castle.deeds.borrow(), expected);
}

#[test]
fn an_ordinary_failure_is_retried_and_an_unknown_one_is_fatal() {
    let survivable = Fault::from(Refusal::Displaced);
    let unknown = Fault::genuine(ErrorCode::INTERNAL_ERROR);
    let castle = Castle::facing(&[Fate::Failed(survivable), Fate::Failed(unknown)], 3);
    assert_eq!(castle.endure(), Some(Err(unknown)));
    let deeds = castle.deeds.borrow();
    let count = |deed| deeds.iter().filter(|done| **done == deed).count();
    let expected = [
        Deed::Recruit,
        Deed::NoteFailure(survivable),
        Deed::DismissRequests,
    ];
    assert_eq!(expected.map(count), [2, 1, 2]);
    assert_eq!(castle.host.errors(), 1);
}

#[test]
fn the_controller_restarts_when_it_resigns_or_its_coordinators_change() {
    let restart = Some(Err(Fault::from(Refusal::Restart)));
    let moved = Fault::genuine(ErrorCode(1027));
    assert_eq!(Castle::facing(&[Fate::Failed(moved)], 1).endure(), restart);
    let resigning = Castle {
        tenure: Tenure::Resigning,
        ..Castle::facing(&[Fate::Overthrown], 1)
    };
    assert_eq!(resigning.endure(), restart);
}

#[test]
fn a_longer_recovery_earns_the_master_more_time() {
    let suspicion = |reigned| VIGILANCE.suspicion(Acquaintance::Unregistered, reigned);
    assert_eq!([0.0, 20.0].map(|age| suspicion(age).reaction), [0.0, 2.0]);
    let registered = VIGILANCE.suspicion(Acquaintance::Registered, 20.0);
    assert_eq!(registered.reaction, 0.4);
    assert!(registered.slope < 0.0);
}

#[test]
fn a_reign_cut_short_is_still_cleaned_up() {
    let castle = Castle::facing(&[], 0);
    assert_eq!(castle.endure(), None);
    let interrupted = [
        Deed::Recruit,
        Deed::Enthrone,
        Deed::NoteFailure(Fault::CANCELLED),
        Deed::Abandon,
        Deed::CleanUp,
    ];
    assert_eq!(*castle.deeds.borrow(), interrupted);
}

#[test]
fn every_reign_counts_toward_the_limit_on_health_recoveries() {
    let recoveries = |overthrown: usize| {
        let castle = Castle::facing(&vec![Fate::Overthrown; overthrown], 0);
        assert_eq!(castle.endure(), None);
        castle.warden.borrow_mut().recent_recoveries(0.0, 3600.0)
    };
    assert_eq!([0, 1, 4].map(recoveries), [1, 2, 5]);
}
