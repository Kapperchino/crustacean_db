use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    rc::Rc,
};

use bytes::{Bytes, BytesMut};
use crustacean_core::version::Version;
use crustacean_runtime::{
    fault::Fault,
    host::Operation,
    promise::{Promise, Promised},
};
use crustacean_storage::{location::Location, log::Log};
use futures::FutureExt;

use crate::controller::recital::StateReader;

const BLOCK: usize = 100_000;
const FIRST_COMMIT: i64 = 1;

pub struct StateCommit {
    pub messages: Vec<Bytes>,
    pub popped: Version,
    pub acknowledged: Promise<()>,
}

pub struct StateLog {
    past: Option<Rc<StateReader>>,
    pushed: RefCell<Vec<BytesMut>>,
    next_commit: Cell<i64>,
    popped: Cell<i64>,
    expected: RefCell<VecDeque<Promise<Rc<StateCommit>>>>,
}

impl Default for StateLog {
    fn default() -> Self {
        Self {
            past: None,
            pushed: RefCell::default(),
            next_commit: Cell::new(FIRST_COMMIT),
            popped: Cell::default(),
            expected: RefCell::default(),
        }
    }
}

impl StateLog {
    pub fn recovering(past: Rc<StateReader>) -> Self {
        Self {
            past: Some(past),
            ..Self::default()
        }
    }

    pub fn next_message(&self) -> Promised<Rc<StateCommit>> {
        let promise = Promise::default();
        let promised = promise.promised();
        self.expected.borrow_mut().push_back(promise);
        promised
    }

    pub fn set_next_version(&self, version: Version) {
        self.next_commit.set(version.0);
    }
}

impl Log for StateLog {
    fn read_next(self: Rc<Self>, bytes: usize) -> Operation<Vec<u8>> {
        match self.past.clone() {
            Some(past) => past.read_next(bytes).boxed_local(),
            None => async { Ok(Vec::new()) }.boxed_local(),
        }
    }

    fn next_read(&self) -> Location {
        let past = self.past.as_ref();
        Location(past.map_or(FIRST_COMMIT, |past| past.next_read().0))
    }

    fn push(&self, contents: &[u8]) -> Location {
        let mut pushed = self.pushed.borrow_mut();
        let mut rest = contents;
        while !rest.is_empty() {
            let room = pushed.last().map_or(0, |block| BLOCK - block.len());
            match room {
                0 => pushed.push(BytesMut::with_capacity(BLOCK)),
                room => {
                    let (fitting, further) = rest.split_at(room.min(rest.len()));
                    pushed
                        .last_mut()
                        .into_iter()
                        .for_each(|block| block.extend_from_slice(fitting));
                    rest = further;
                }
            }
        }
        Location(self.next_commit.get())
    }

    fn pop(&self, Location(to): Location) {
        self.popped.set(to.max(self.popped.get()));
    }

    fn commit(self: Rc<Self>) -> Promised<()> {
        let blocks = self.pushed.take().into_iter();
        let commit = StateCommit {
            messages: blocks.map(BytesMut::freeze).collect(),
            popped: Version(self.popped.get()),
            acknowledged: Promise::default(),
        };
        let acknowledged = commit.acknowledged.promised();
        let expected = self.expected.borrow_mut().pop_front();
        match expected {
            Some(expected) => {
                expected.settle(Ok(Rc::new(commit)));
                acknowledged
            }
            None => Promised::settled(Err(Fault::violated("a commit of the state is expected"))),
        }
    }

    fn commit_overhead(&self) -> usize {
        0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_commit_takes_everything_pushed_and_waits_for_its_acknowledgement() {
        let log = Rc::new(StateLog::default());
        log.set_next_version(Version(70));
        assert_eq!(log.push(&vec![1; BLOCK - 1]), Location(70));
        log.push(&[2, 3]);
        log.pop(Location(60));
        log.pop(Location(50));
        let message = log.next_message();
        let durable = log.clone().commit();
        let commit = message.outcome().unwrap().unwrap();
        let lengths: Vec<usize> = commit.messages.iter().map(Bytes::len).collect();
        assert_eq!(lengths, [BLOCK, 1]);
        assert_eq!(commit.messages[1], [3][..]);
        assert_eq!(commit.popped, Version(60));
        assert!(durable.outcome().is_none());
        commit.acknowledged.settle(Ok(()));
        assert!(durable.outcome().unwrap().is_ok());
        assert!(log.commit().outcome().unwrap().is_err());
    }
}
