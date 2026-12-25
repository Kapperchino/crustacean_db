use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    rc::Rc,
};

use crustacean_core::version::Version;
use crustacean_runtime::{notified::Notified, promise::Promised};

use crate::layout::Move;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ProxyId(pub [u64; 2]);

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RequestNumber(pub u64);

impl RequestNumber {
    fn preceding(self) -> Self {
        Self(self.0.saturating_sub(1))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AssignmentRequest {
    pub proxy: ProxyId,
    pub number: RequestNumber,
    pub processed: RequestNumber,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Changes {
    pub moves: Rc<[Move]>,
    pub since: Version,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Assignment {
    pub number: RequestNumber,
    pub previous: Version,
    pub version: Version,
    pub changes: Changes,
}

pub enum Standing {
    Due,
    Answered(Assignment),
    Forgotten,
}

pub struct Sequence {
    latest: Notified<RequestNumber>,
    replies: RefCell<BTreeMap<RequestNumber, Assignment>>,
}

impl Default for Sequence {
    fn default() -> Self {
        Self {
            latest: Notified::new(RequestNumber(0)),
            replies: RefCell::default(),
        }
    }
}

impl Sequence {
    pub fn turn(&self, number: RequestNumber) -> Promised<()> {
        self.latest.at_least(number.preceding())
    }

    pub fn standing(&self, number: RequestNumber) -> Standing {
        match self.replies.borrow().get(&number) {
            Some(reply) => Standing::Answered(reply.clone()),
            None if number <= self.latest.get() => {
                assert!(
                    number < self.latest.get(),
                    "the latest request is never acknowledged"
                );
                Standing::Forgotten
            }
            None => Standing::Due,
        }
    }

    pub fn remember(&self, request: &AssignmentRequest, assignment: Assignment) {
        let mut replies = self.replies.borrow_mut();
        while let Some(acknowledged) = replies
            .first_entry()
            .filter(|reply| *reply.key() <= request.processed)
        {
            acknowledged.remove();
        }
        replies.insert(request.number, assignment);
    }

    pub fn complete(&self, number: RequestNumber) {
        assert_eq!(
            self.latest.get(),
            number.preceding(),
            "requests complete in order"
        );
        self.latest.set(number);
    }
}

#[derive(Default)]
pub struct Sequences(RefCell<BTreeMap<ProxyId, Rc<Sequence>>>);

impl Sequences {
    pub fn of(&self, proxy: ProxyId) -> Option<Rc<Sequence>> {
        self.0.borrow().get(&proxy).cloned()
    }

    pub fn restart(&self, proxies: &[ProxyId]) {
        let fresh = proxies
            .iter()
            .map(|proxy| (*proxy, Rc::default()))
            .collect();
        drop(self.0.replace(fresh));
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Issued {
    pub version: Version,
    pub at: f64,
}

#[derive(Default)]
pub struct Frontier(Cell<Option<Issued>>);

impl Frontier {
    const NOTHING: Version = Version(-1);

    pub fn last(&self) -> Option<Issued> {
        self.0.get()
    }

    pub fn next_version(&self) -> Version {
        let last = self.last().map_or(Self::NOTHING, |issued| issued.version);
        Version(last.0 + 1)
    }

    pub fn advance(&self, issued: Issued) {
        self.0.set(Some(issued));
    }
}
