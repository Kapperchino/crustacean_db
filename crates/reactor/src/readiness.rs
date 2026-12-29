use std::{cell::Cell, io, rc::Rc};

use crustacean_runtime::{fault::Fault, host::Operation, promise::Promised, trigger::Trigger};
use futures::FutureExt;
use mio::event::Event;

#[derive(Default)]
struct Side {
    is_ready: Cell<bool>,
    became_ready: Trigger,
}

impl Side {
    fn notice(&self) {
        self.is_ready.set(true);
        self.became_ready.fire();
    }

    fn wait(&self) -> Operation<()> {
        match self.is_ready.get() {
            true => Promised::settled(Ok(())).boxed_local(),
            false => self.became_ready.next().boxed_local(),
        }
    }

    fn attempt<T>(&self, outcome: io::Result<T>) -> io::Result<Option<T>> {
        match outcome {
            Ok(value) => Ok(Some(value)),
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                self.is_ready.set(false);
                Ok(None)
            }
            Err(error) => Err(error),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Direction {
    Inward,
    Outward,
}

#[derive(Clone, Default)]
pub struct Readiness(Rc<Sides>);

#[derive(Default)]
struct Sides {
    inward: Side,
    outward: Side,
}

impl Readiness {
    fn side(&self, direction: Direction) -> &Side {
        match direction {
            Direction::Inward => &self.0.inward,
            Direction::Outward => &self.0.outward,
        }
    }

    pub fn notice(&self, event: &Event) {
        let is_over = event.is_error();
        if event.is_readable() || event.is_read_closed() || is_over {
            self.0.inward.notice();
        }
        if event.is_writable() || event.is_write_closed() || is_over {
            self.0.outward.notice();
        }
    }

    pub fn wait(&self, direction: Direction) -> Operation<()> {
        self.side(direction).wait()
    }

    pub fn attempt<T>(
        &self,
        direction: Direction,
        outcome: io::Result<T>,
    ) -> io::Result<Option<T>> {
        self.side(direction).attempt(outcome)
    }

    pub fn abandon(&self, fault: Fault) {
        self.0.inward.became_ready.abandon(fault);
        self.0.outward.became_ready.abandon(fault);
    }
}
