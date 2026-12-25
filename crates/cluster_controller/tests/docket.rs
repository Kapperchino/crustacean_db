mod bench;

use std::cell::RefCell;

use bench::Bench;
use crustacean_cluster_controller::{
    docket::{Case, Docket, Kind, clear},
    refusal::Refusal,
};
use crustacean_runtime::{fault::Fault, host::Setting};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Request {
    Expired(u32),
    Premature(u32),
    Grantable(u32),
    Refused(u32, Refusal),
}

struct Pile {
    host: Bench,
    kind: Kind,
    requests: RefCell<Vec<Request>>,
    expired: RefCell<Vec<Request>>,
    granted: RefCell<Vec<Request>>,
    postponed: RefCell<Vec<Fault>>,
}

impl Pile {
    fn of(kind: Kind, requests: &[Request]) -> Self {
        Self {
            host: Bench::seeded(4, Setting::Simulated),
            kind,
            requests: RefCell::new(requests.to_vec()),
            expired: RefCell::default(),
            granted: RefCell::default(),
            postponed: RefCell::default(),
        }
    }
}

impl Docket for Pile {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.host
    }

    fn kind(&self) -> Kind {
        self.kind
    }

    fn pending(&self) -> usize {
        self.requests.borrow().len()
    }

    fn case(&self, index: usize) -> Case {
        match self.requests.borrow()[index] {
            Request::Expired(_) => Case::Expired,
            Request::Premature(_) => Case::Premature,
            Request::Grantable(_) | Request::Refused(..) => Case::Open,
        }
    }

    fn expire(&self, index: usize) {
        let request = self.requests.borrow()[index];
        self.expired.borrow_mut().push(request);
    }

    fn grant(&self, index: usize) -> Result<(), Fault> {
        let request = self.requests.borrow()[index];
        match request {
            Request::Refused(_, refusal) => Err(refusal.into()),
            _ => {
                self.granted.borrow_mut().push(request);
                Ok(())
            }
        }
    }

    fn postpone(&self, _index: usize, fault: Fault) {
        self.postponed.borrow_mut().push(fault);
    }

    fn strike(&self, index: usize) {
        self.requests.borrow_mut().swap_remove(index);
    }
}

#[test]
fn settled_requests_leave_and_the_last_one_takes_their_turn() {
    let waiting = Request::Refused(2, Refusal::NoMoreServers);
    let pile = Pile::of(
        Kind::Storage,
        &[
            Request::Expired(1),
            waiting,
            Request::Grantable(3),
            Request::Premature(4),
            Request::Grantable(5),
        ],
    );
    assert_eq!(clear(&pile), Ok(()));
    let granted = [Request::Grantable(5), Request::Grantable(3)];
    assert_eq!(*pile.granted.borrow(), granted);
    assert_eq!(*pile.expired.borrow(), [Request::Expired(1)]);
    let shortage = Fault::from(Refusal::NoMoreServers);
    assert_eq!(*pile.postponed.borrow(), [shortage; 2]);
    assert_eq!(*pile.requests.borrow(), [Request::Premature(4), waiting]);
}

#[test]
fn a_mismatch_is_excused_for_logs_but_not_for_storage() {
    let refused = [Request::Refused(1, Refusal::OperationFailed)];
    let outcome = |kind| {
        let pile = Pile::of(kind, &refused);
        (clear(&pile), pile.host.errors())
    };
    assert_eq!(outcome(Kind::Primary), (Ok(()), 0));
    let fault = Fault::from(Refusal::OperationFailed);
    assert_eq!(outcome(Kind::Storage), (Err(fault), 1));
}
