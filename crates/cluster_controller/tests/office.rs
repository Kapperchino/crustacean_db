mod bench;

use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    rc::Rc,
};

use bench::Bench;
use crustacean_cluster_controller::{
    incumbents::Stage,
    office::{
        Government, Holder, License, Mandate, Master, Milestone, Office, Opening, Patterns, Reply,
        Rhythm, Stewardship,
    },
    pacing::Interlude,
    refusal::Refusal,
};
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
    Nominate,
    Appoint,
    Accept,
    Dismiss,
    Proclaim,
    Reconsider,
    Adjourn,
    Bury,
    Disband,
    AwaitLicense,
}

struct Ledger {
    government: VecDeque<Government>,
    holder: Holder,
    mandate: Mandate,
    license: License,
    charter: Option<License>,
    groundwork: Option<Government>,
    nominations: VecDeque<Result<(), Fault>>,
    replies: VecDeque<Reply>,
    failures: usize,
    revocations: usize,
    deeds: Vec<Deed>,
    milestones: Vec<Milestone>,
}

#[derive(Clone)]
struct Bureau {
    host: Bench,
    ledger: Rc<RefCell<Ledger>>,
    arrival: Rc<Cell<Option<Holder>>>,
}

const SETTLED: Government = Government {
    master: Master::Registered,
    stage: Stage::AcceptingCommits,
};
const UNSETTLED: Government = Government {
    master: Master::Unknown,
    stage: Stage::AcceptingCommits,
};

fn soon<T: 'static>(remaining: &mut usize, value: T) -> Operation<T> {
    let left = remaining.checked_sub(1);
    *remaining = left.unwrap_or(0);
    match left {
        None => pending().boxed_local(),
        Some(_) => ready(Ok(value)).boxed_local(),
    }
}

impl Bureau {
    fn new(holder: Holder, naps: usize) -> Self {
        Self {
            host: Bench::seeded(5, Setting::Simulated).resting(naps),
            ledger: Rc::new(RefCell::new(Ledger {
                government: [SETTLED].into(),
                holder,
                mandate: Mandate::Keep,
                license: License::Granted,
                charter: None,
                groundwork: None,
                nominations: VecDeque::new(),
                replies: [Reply::Accepted].into(),
                failures: 0,
                revocations: 0,
                deeds: Vec::new(),
                milestones: Vec::new(),
            })),
            arrival: Rc::default(),
        }
    }

    fn with(self, change: impl FnOnce(&mut Ledger)) -> Self {
        change(&mut self.ledger.borrow_mut());
        self
    }

    fn keep(&self) -> Option<Result<(), Fault>> {
        Stewardship {
            office: self.clone(),
            patterns: Patterns {
                required: Stage::AcceptingCommits,
                settling: 1.0,
                interlude: Interlude {
                    seconds: 0.5,
                    laps: 2,
                },
            },
            rhythm: Rhythm::Immediate,
        }
        .keep()
        .now_or_never()
    }

    fn note(&self, deed: Deed) {
        self.ledger.borrow_mut().deeds.push(deed);
    }

    fn deeds(&self) -> Vec<Deed> {
        self.ledger.borrow().deeds.clone()
    }
}

impl Office for Bureau {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.host
    }

    fn note(&self, milestone: Milestone) {
        self.ledger.borrow_mut().milestones.push(milestone);
    }

    fn opening(&self) -> Opening {
        let charter = self.ledger.borrow().charter;
        charter.map_or(Opening::AfterRecovery, |license| {
            Opening::Chartered(ready(Ok(license)).boxed_local())
        })
    }

    fn government(&self) -> Government {
        self.ledger.borrow().government[0]
    }

    fn government_change(&self) -> Operation<()> {
        let mut ledger = self.ledger.borrow_mut();
        ledger.government.pop_front();
        self.arrival
            .take()
            .into_iter()
            .for_each(|holder| ledger.holder = holder);
        ready(Ok(())).boxed_local()
    }

    fn holder(&self) -> Holder {
        self.ledger.borrow().holder
    }

    fn mandate(&self) -> Mandate {
        self.ledger.borrow().mandate
    }

    fn mandate_change(&self) -> Operation<()> {
        pending().boxed_local()
    }

    fn license(&self) -> License {
        self.ledger.borrow().license
    }

    fn license_change(&self) -> Operation<()> {
        self.note(Deed::AwaitLicense);
        pending().boxed_local()
    }

    fn revocation(&self) -> Operation<()> {
        soon(&mut self.ledger.borrow_mut().revocations, ())
    }

    fn nominate(&self) -> Result<(), Fault> {
        self.note(Deed::Nominate);
        let nomination = self.ledger.borrow_mut().nominations.pop_front();
        nomination.unwrap_or(Ok(()))
    }

    fn groundwork(&self) -> Option<Operation<()>> {
        let mut ledger = self.ledger.borrow_mut();
        let next = ledger.groundwork.take();
        next.map(|government| {
            ledger.government.push_front(government);
            ready(Ok(())).boxed_local()
        })
    }

    fn appoint(&self) -> Operation<Reply> {
        self.note(Deed::Appoint);
        let reply = self.ledger.borrow_mut().replies.pop_front();
        ready(reply.ok_or(Fault::INTERNAL)).boxed_local()
    }

    fn accept(&self) -> Result<(), Fault> {
        self.ledger.borrow_mut().mandate = Mandate::Keep;
        self.note(Deed::Accept);
        Ok(())
    }

    fn dismiss(&self) -> Result<(), Fault> {
        self.note(Deed::Dismiss);
        Ok(())
    }

    fn proclaim(&self) -> Result<(), Fault> {
        self.ledger.borrow_mut().holder = Holder::Appointee;
        self.note(Deed::Proclaim);
        Ok(())
    }

    fn reconsider(&self) {
        self.note(Deed::Reconsider);
    }

    fn adjourn(&self) {
        self.note(Deed::Adjourn);
    }

    fn failure(&self) -> Operation<()> {
        soon(&mut self.ledger.borrow_mut().failures, ())
    }

    fn bury(&self) -> Result<(), Fault> {
        self.ledger.borrow_mut().holder = Holder::Nobody;
        self.note(Deed::Bury);
        Ok(())
    }

    fn disband(&self) -> Result<(), Fault> {
        self.ledger.borrow_mut().holder = Holder::Nobody;
        self.note(Deed::Disband);
        Ok(())
    }
}

const ENTHRONED: [Deed; 6] = [
    Deed::Nominate,
    Deed::Appoint,
    Deed::Accept,
    Deed::Proclaim,
    Deed::Reconsider,
    Deed::Adjourn,
];

#[test]
fn a_vacant_office_is_filled_once() {
    let bureau = Bureau::new(Holder::Nobody, 1);
    assert_eq!(bureau.keep(), None);
    assert_eq!(bureau.deeds(), ENTHRONED);
}

#[test]
fn a_replaced_incumbent_is_dismissed_before_its_successor_is_proclaimed() {
    let bureau = Bureau::new(Holder::Another, 1).with(|ledger| ledger.mandate = Mandate::Replace);
    assert_eq!(bureau.keep(), None);
    assert_eq!(
        bureau.deeds(),
        [
            Deed::Nominate,
            Deed::Appoint,
            Deed::Accept,
            Deed::Dismiss,
            Deed::Proclaim,
            Deed::Reconsider,
            Deed::Adjourn,
        ]
    );
}

#[test]
fn a_lost_incumbent_is_buried_and_succeeded() {
    let bureau = Bureau::new(Holder::Another, 1).with(|ledger| ledger.failures = 1);
    assert_eq!(bureau.keep(), None);
    let mut expected = vec![Deed::Bury];
    expected.extend(ENTHRONED);
    assert_eq!(bureau.deeds(), expected);
}

#[test]
fn shortages_and_refusals_are_retried_and_other_faults_are_not() {
    let bureau = Bureau::new(Holder::Nobody, 5).with(|ledger| {
        ledger.nominations = [Err(Refusal::NoMoreServers.into())].into();
        ledger.replies = [Reply::Declined, Reply::Accepted].into();
    });
    assert_eq!(bureau.keep(), None);
    let mut expected = vec![Deed::Nominate, Deed::Nominate, Deed::Appoint];
    expected.extend(ENTHRONED);
    assert_eq!(bureau.deeds(), expected);
    let broken = Bureau::new(Holder::Nobody, 5)
        .with(|ledger| ledger.nominations = [Err(Fault::INTERNAL)].into());
    assert_eq!(broken.keep(), Some(Err(Fault::INTERNAL)));
}

#[test]
fn an_incumbent_that_registers_meanwhile_is_left_in_place() {
    let bureau = Bureau::new(Holder::Nobody, 2)
        .with(|ledger| ledger.government = [UNSETTLED, SETTLED].into());
    bureau.arrival.set(Some(Holder::Another));
    assert_eq!(bureau.keep(), None);
    assert_eq!(bureau.deeds(), [Deed::Adjourn]);
}

#[test]
fn a_government_lost_during_the_groundwork_restarts_the_search() {
    let bureau = Bureau::new(Holder::Nobody, 2).with(|ledger| ledger.groundwork = Some(UNSETTLED));
    assert_eq!(bureau.keep(), None);
    let mut expected = vec![Deed::Nominate];
    expected.extend(ENTHRONED);
    assert_eq!(bureau.deeds(), expected);
}

#[test]
fn a_revoked_license_disbands_the_office() {
    let bureau = Bureau::new(Holder::Another, 0).with(|ledger| {
        ledger.revocations = 1;
        ledger.license = License::Withheld;
    });
    assert_eq!(bureau.keep(), None);
    assert_eq!(bureau.deeds(), [Deed::Disband, Deed::AwaitLicense]);
    let renewed = Bureau::new(Holder::Another, 0).with(|ledger| ledger.revocations = 3);
    assert_eq!(renewed.keep(), None);
    assert!(renewed.deeds().is_empty());
}

#[test]
fn an_office_without_a_charter_never_opens() {
    let bureau =
        Bureau::new(Holder::Nobody, 1).with(|ledger| ledger.charter = Some(License::Withheld));
    assert_eq!(bureau.keep(), Some(Ok(())));
    assert!(bureau.deeds().is_empty());
}

#[test]
fn recruitments_are_spaced_from_the_start_of_the_previous_one() {
    let mut rhythm = Rhythm::throttled(5.0);
    let waits = [10.0, 11.0, 30.0].map(|now| rhythm.wait_at(now));
    assert_eq!(waits, [0.0, 4.0, 0.0]);
    assert_eq!(Rhythm::Immediate.wait_at(3.0), 0.0);
}
