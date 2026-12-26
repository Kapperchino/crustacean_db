mod town;

use std::cell::{Cell, RefCell};

use crustacean_backup::uid::Uid;
use crustacean_core::{error::ErrorCode, key::KeyRange};
use crustacean_management::{
    compatibility::{Encryption, Tenancy},
    steward::{Audit, Presence, Steward, force_recovery},
};
use crustacean_runtime::{fault::Fault, host::Operation};
use futures::{
    FutureExt,
    executor::block_on,
    future::{pending, ready},
};
use town::Town;

const AUDIT: Uid = Uid([1, 2]);

struct Office {
    town: Town,
    presence: Cell<Presence>,
    arrivals: Cell<u32>,
    answers: RefCell<Vec<Result<Uid, Fault>>>,
}

impl Office {
    fn answering(presence: Presence, answers: &[Result<Uid, Fault>]) -> Self {
        Self {
            town: Town::with(&[]),
            presence: Cell::new(presence),
            arrivals: Cell::new(0),
            answers: RefCell::new(answers.to_vec()),
        }
    }
}

impl Steward for Office {
    type Host = Town;

    fn host(&self) -> &Town {
        &self.town
    }
    fn presence(&self) -> Presence {
        self.presence.get()
    }
    fn changed(&self) -> Operation<()> {
        match self.presence.replace(Presence::Known) {
            Presence::Known => pending().boxed_local(),
            Presence::Unknown => {
                self.arrivals.set(self.arrivals.get() + 1);
                ready(Ok(())).boxed_local()
            }
        }
    }
    fn recover(&self) -> Operation<()> {
        ready(Ok(())).boxed_local()
    }
    fn audit(&self) -> Operation<Uid> {
        ready(self.answers.borrow_mut().remove(0)).boxed_local()
    }
}

#[test]
fn a_recovery_is_forced_once_a_leader_is_known() {
    let office = Office::answering(Presence::Unknown, &[]);
    assert_eq!(block_on(force_recovery(&office)), Ok(()));
    assert_eq!(office.arrivals.get(), 1);
}

#[test]
fn audits_are_requested_and_cancelled() {
    let failed = Err(Fault::genuine(ErrorCode::TIMED_OUT));
    let other = Ok(Uid([3, 4]));
    let office = Office::answering(Presence::Unknown, &[Ok(AUDIT), failed, Ok(AUDIT), other]);
    let trigger = Audit::Trigger {
        kind: 1,
        range: KeyRange::everything(),
    };
    let cancel = Audit::Cancel { kind: 1, id: AUDIT };
    assert_eq!(block_on(trigger.request(&office)), Ok(AUDIT));
    assert_eq!(block_on(trigger.request(&office)), failed);
    assert_eq!(block_on(cancel.request(&office)), Ok(AUDIT));
    assert_eq!(block_on(cancel.request(&office)), Err(Fault::INTERNAL));
    assert_eq!(office.arrivals.get(), 1);
}

#[test]
fn modes_that_exclude_each_other_are_refused() {
    let town = Town::with(&[]);
    let host = &town;
    assert!(Tenancy::Required.may_become(host, Tenancy::Disabled));
    assert!(Tenancy::Disabled.may_become(host, Tenancy::Optional));
    assert!(!Tenancy::Optional.may_become(host, Tenancy::Required));
    assert!(Encryption::DomainAware.suits(host, Tenancy::Required));
    assert!(!Encryption::DomainAware.suits(host, Tenancy::Optional));
    assert!(Encryption::ClusterAware.suits(host, Tenancy::Disabled));
}
