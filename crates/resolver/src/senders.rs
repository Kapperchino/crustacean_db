use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    rc::Rc,
};

use crustacean_core::version::Version;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Address {
    pub host: [u8; 16],
    pub port: u16,
    pub flags: u16,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum SenderId {
    Recovery,
    Proxy(Address),
}

pub struct Sender<R> {
    last: Cell<Version>,
    replies: RefCell<BTreeMap<Version, Rc<R>>>,
}

impl<R> Default for Sender<R> {
    fn default() -> Self {
        Self {
            last: Cell::new(Version(-1)),
            replies: RefCell::default(),
        }
    }
}

impl<R> Sender<R> {
    pub fn last(&self) -> Version {
        self.last.get()
    }

    pub fn acknowledge(&self, received: Version) {
        if self.last.get() > Version(0) {
            let mut replies = self.replies.borrow_mut();
            while let Some(reply) = replies
                .first_entry()
                .filter(|reply| *reply.key() <= received)
            {
                reply.remove();
            }
        }
    }

    pub fn advance(&self, version: Version) -> Version {
        Version(self.last.replace(version).0 + 1)
    }

    pub fn remember(&self, version: Version, reply: R) {
        self.replies.borrow_mut().insert(version, Rc::new(reply));
    }

    pub fn reply(&self, version: Version) -> Option<Rc<R>> {
        self.replies.borrow().get(&version).cloned()
    }
}

pub struct Senders<R>(RefCell<BTreeMap<SenderId, Rc<Sender<R>>>>);

impl<R> Default for Senders<R> {
    fn default() -> Self {
        Self(RefCell::default())
    }
}

impl<R> Senders<R> {
    pub fn known(&self, id: SenderId) -> Rc<Sender<R>> {
        self.0.borrow_mut().entry(id).or_default().clone()
    }

    pub fn count(&self) -> usize {
        self.0.borrow().len()
    }

    pub fn recovery(&self) -> Option<Rc<Sender<R>>> {
        self.0.borrow().get(&SenderId::Recovery).cloned()
    }

    pub fn oldest_of_proxies(&self) -> Option<Version> {
        self.0
            .borrow()
            .iter()
            .filter(|(id, _)| **id != SenderId::Recovery)
            .map(|(_, sender)| sender.last())
            .min()
    }
}
