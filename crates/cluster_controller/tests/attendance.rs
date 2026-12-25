mod bench;

use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    rc::Rc,
};

use bench::Bench;
use crustacean_cluster_controller::attendance::{
    Post, Presence, Reboots, Register, attend, track_reboot,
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
    Enter,
    WelcomeBack,
    StrikeOff,
}

#[derive(Clone)]
struct Gate {
    host: Bench,
    presences: Rc<RefCell<VecDeque<Presence>>>,
    failed: Rc<Cell<usize>>,
    deeds: Rc<RefCell<Vec<Deed>>>,
}

impl Gate {
    fn note(&self, deed: Deed) {
        self.deeds.borrow_mut().push(deed);
    }
}

impl Post for Gate {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.host
    }

    fn failure(&self) -> Operation<()> {
        let failed = self.failed.clone();
        std::future::poll_fn(move |_| match failed.get() {
            0 => std::task::Poll::Ready(Ok(())),
            _ => std::task::Poll::Pending,
        })
        .boxed_local()
    }

    fn enter(&self) {
        self.note(Deed::Enter);
    }

    fn presence(&self) -> Presence {
        let presence = self.presences.borrow_mut().pop_front();
        presence.unwrap_or(Presence::Unavailable)
    }

    fn presence_change(&self) -> Operation<()> {
        match self.presences.borrow().len() {
            0 => {
                self.failed.set(0);
                pending().boxed_local()
            }
            _ => ready(Ok(())).boxed_local(),
        }
    }

    fn welcome_back(&self) {
        self.note(Deed::WelcomeBack);
    }

    fn strike_off(&self) {
        self.note(Deed::StrikeOff);
    }
}

#[test]
fn a_worker_is_welcomed_each_time_it_returns_and_struck_off_once() {
    let gate = Gate {
        host: Bench::seeded(8, Setting::Simulated).resting(1),
        presences: Rc::new(RefCell::new(
            [
                Presence::Unavailable,
                Presence::Available,
                Presence::Unavailable,
                Presence::Available,
            ]
            .into(),
        )),
        failed: Rc::new(Cell::new(1)),
        deeds: Rc::default(),
    };
    assert_eq!(attend(gate.clone()).now_or_never(), Some(Ok(())));
    let expected = [
        Deed::Enter,
        Deed::WelcomeBack,
        Deed::WelcomeBack,
        Deed::StrikeOff,
    ];
    assert_eq!(*gate.deeds.borrow(), expected);
}

#[derive(Clone)]
struct Desk {
    host: Bench,
    reboots: Rc<Cell<Option<i32>>>,
    reconsidered: Rc<Cell<usize>>,
}

impl Register for Desk {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.host
    }

    fn note_reboot(&self) -> Result<(), Fault> {
        self.reboots.set(self.reboots.get().map(|count| count + 1));
        Ok(())
    }

    fn forget_reboot(&self) -> Option<Reboots> {
        self.reboots.set(self.reboots.get().map(|count| count - 1));
        self.reboots.get().map(Reboots)
    }

    fn reconsider(&self) {
        self.reconsidered.set(self.reconsidered.get() + 1);
    }
}

#[test]
fn only_a_calm_known_worker_is_reconsidered_after_a_reboot() {
    let reconsidered = |reboots| {
        let desk = Desk {
            host: Bench::seeded(8, Setting::Simulated).resting(1),
            reboots: Rc::new(Cell::new(reboots)),
            reconsidered: Rc::default(),
        };
        assert_eq!(
            track_reboot(desk.clone(), 10.0).now_or_never(),
            Some(Ok(()))
        );
        assert_eq!(desk.reboots.get(), reboots);
        desk.reconsidered.get()
    };
    assert_eq!(
        [Some(-1), Some(0), Some(1), Some(2), None].map(reconsidered),
        [1, 1, 1, 0, 0]
    );
}
