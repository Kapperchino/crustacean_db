use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use crustacean_core::version::Version;
use crustacean_runtime::priority::Priority;

use crate::{
    cursor::{Cursor, Shared},
    launched::Launched,
    message::Message,
    network::Identity,
    position::{LogVersion, Position},
    reader::{Known, Protocol},
};

pub struct Epoch<P> {
    pub cursor: Shared<P>,
    pub end: LogVersion,
}

pub struct EpochCursor<P> {
    earlier: RefCell<Vec<Epoch<P>>>,
    latest: Shared<P>,
    popped: Cell<Version>,
}

impl<P> EpochCursor<P> {
    pub fn new(latest: Shared<P>, earlier: Vec<Epoch<P>>, prefetched: usize) -> Rc<Self> {
        earlier
            .iter()
            .rev()
            .map(|epoch| &epoch.cursor)
            .chain([&latest])
            .take(prefetched)
            .for_each(|cursor| {
                let _prefetching = cursor.more(Priority::TLOG_PEEK_REPLY);
            });
        Rc::new(Self {
            earlier: RefCell::new(earlier),
            latest,
            popped: Cell::new(Version(0)),
        })
    }

    fn current(&self) -> Shared<P> {
        self.earlier
            .borrow()
            .last()
            .map_or_else(|| self.latest.clone(), |epoch| epoch.cursor.clone())
    }

    fn leave_epochs_before(&self, reached: impl Fn(&Epoch<P>) -> LogVersion) {
        let finished = || {
            self.earlier
                .borrow_mut()
                .pop_if(|epoch| reached(epoch) >= epoch.end)
        };
        std::iter::from_fn(finished).for_each(|epoch| {
            self.popped
                .set(self.popped.get().max(epoch.cursor.popped()))
        });
    }
}

impl<P> Drop for EpochCursor<P> {
    fn drop(&mut self) {
        while self.earlier.get_mut().pop().is_some() {}
    }
}

impl<P> Cursor<P> for EpochCursor<P> {
    fn position(&self) -> Position {
        self.current().position()
    }

    fn message(&self) -> Option<Message<P>> {
        self.current().message()
    }

    fn protocol(&self) -> Protocol {
        self.current().protocol()
    }

    fn set_protocol(&self, protocol: Protocol) {
        self.current().set_protocol(protocol);
    }

    fn advance(&self) {
        self.current().advance();
    }

    fn advance_to(&self, target: LogVersion) {
        self.leave_epochs_before(|_| target);
        self.current().advance_to(target);
    }

    fn more(&self, priority: Priority) -> Launched<()> {
        let start = self.position().version();
        self.leave_epochs_before(|epoch| epoch.cursor.position().version());
        match self.position().version() > start {
            true => Launched::settled(Ok(())),
            false => self.current().more(priority),
        }
    }

    fn failure(&self) -> Launched<()> {
        self.current().failure()
    }

    fn is_active(&self) -> bool {
        self.current().is_active()
    }

    fn is_exhausted(&self) -> bool {
        self.current().is_exhausted()
    }

    fn popped(&self) -> Version {
        self.popped.get().max(self.current().popped())
    }

    fn known(&self) -> Known {
        Known {
            latest: Version(0),
            committed: self.current().known().committed,
        }
    }

    fn preferred_server(&self) -> Option<Identity> {
        self.current().preferred_server()
    }

    fn current_server(&self) -> Option<Identity> {
        self.current().current_server()
    }

    fn snapshot(&self) -> Shared<P> {
        self.current().snapshot()
    }
}
