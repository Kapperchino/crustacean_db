mod bench;

use std::{cell::RefCell, collections::VecDeque, rc::Rc};

use bench::Bench;
use crustacean_cluster_controller::registrar::{Proxies, Registry, Standing, keep_registered};
use crustacean_runtime::{
    fault::Fault,
    host::{Operation, Setting},
};
use futures::{FutureExt, future::ready};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Deed {
    Listen,
    Announce,
    PublishLogs,
    Register(Proxies),
}

#[derive(Clone)]
struct Office {
    host: Bench,
    standings: Rc<RefCell<VecDeque<Standing>>>,
    deeds: Rc<RefCell<Vec<Deed>>>,
}

impl Office {
    fn note(&self, deed: Deed) {
        self.deeds.borrow_mut().push(deed);
    }
}

impl Registry for Office {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.host
    }

    fn listen(&self) {
        self.note(Deed::Listen);
    }

    fn announce(&self) -> Result<(), Fault> {
        self.note(Deed::Announce);
        Ok(())
    }

    fn summons(&self) -> Operation<()> {
        ready(Ok(())).boxed_local()
    }

    fn standing(&self) -> Standing {
        let next = self.standings.borrow_mut().pop_front();
        next.expect("each summons was foreseen")
    }

    fn publish_logs(&self) {
        self.note(Deed::PublishLogs);
    }

    fn register(&self, proxies: Proxies) -> Operation<()> {
        self.note(Deed::Register(proxies));
        ready(Ok(())).boxed_local()
    }
}

#[test]
fn proxies_are_provisional_until_the_recovery_is_recorded_and_serving() {
    let office = Office {
        host: Bench::seeded(5, Setting::Simulated).resting(3),
        standings: Rc::new(RefCell::new(
            [Standing::Unrecorded, Standing::Recorded, Standing::Serving].into(),
        )),
        deeds: Rc::default(),
    };
    let outcome = keep_registered(office.clone()).now_or_never();
    assert_eq!(outcome, Some(Err(Fault::CANCELLED)));
    let expected = [
        Deed::Listen,
        Deed::Listen,
        Deed::Announce,
        Deed::Register(Proxies::Provisional),
        Deed::Listen,
        Deed::Announce,
        Deed::Listen,
        Deed::Announce,
        Deed::PublishLogs,
        Deed::Register(Proxies::Permanent),
    ];
    assert_eq!(*office.deeds.borrow(), expected);
}
