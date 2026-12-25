use std::{cell::RefCell, rc::Rc};

use crustacean_core::version::Version;
use crustacean_runtime::priority::Priority;

use crate::{
    cursor::{Cursor, Shared},
    launched::Launched,
    message::Message,
    network::{Identity, LogNetwork},
    position::{LogVersion, Position},
    reader::{Known, Protocol, Reader},
};

pub struct StillCursor<N: LogNetwork> {
    network: N,
    reader: RefCell<Reader<N::Page>>,
}

impl<N: LogNetwork> StillCursor<N> {
    pub fn new(network: N, reader: Reader<N::Page>) -> Rc<Self> {
        let _identity = network.random_identity();
        Rc::new(Self {
            network,
            reader: RefCell::new(reader),
        })
    }
}

impl<N: LogNetwork> Cursor<N::Page> for StillCursor<N> {
    fn position(&self) -> Position {
        self.reader.borrow().position()
    }

    fn message(&self) -> Option<Message<N::Page>> {
        self.reader.borrow().message()
    }

    fn protocol(&self) -> Protocol {
        self.reader.borrow().protocol()
    }

    fn set_protocol(&self, protocol: Protocol) {
        self.reader.borrow_mut().set_protocol(protocol);
    }

    fn advance(&self) {
        self.reader.borrow_mut().advance();
    }

    fn advance_to(&self, target: LogVersion) {
        self.reader.borrow_mut().advance_to(target);
    }

    fn more(&self, _priority: Priority) -> Launched<()> {
        match self.position() {
            Position::Message(_) => Launched::settled(Ok(())),
            Position::Clear(_) => Launched::never(),
        }
    }

    fn failure(&self) -> Launched<()> {
        Launched::never()
    }

    fn is_active(&self) -> bool {
        false
    }

    fn is_exhausted(&self) -> bool {
        self.reader.borrow().is_exhausted()
    }

    fn popped(&self) -> Version {
        self.reader.borrow().popped()
    }

    fn known(&self) -> Known {
        self.reader.borrow().known()
    }

    fn preferred_server(&self) -> Option<Identity> {
        None
    }

    fn current_server(&self) -> Option<Identity> {
        None
    }

    fn snapshot(&self) -> Shared<N::Page> {
        Self::new(self.network.clone(), self.reader.borrow().snapshot())
    }
}
