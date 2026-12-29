use std::{
    cell::RefCell,
    collections::HashMap,
    rc::{Rc, Weak},
};

use bytes::Bytes;
use crustacean_core::{key::KeyRange, version::Version};
use crustacean_native_client::feed::{follow::follow, progress::reach};
use crustacean_native_network::service::Interface;
use crustacean_runtime::{host::Operation, shared::Shared};
use crustacean_wire::{interface::feeds::VersionedMutations, uid::Uid};
use futures::FutureExt;

use crate::{
    database::NativeDatabase,
    feeds::{course::Course, pursuit::Pursuer, server::Server, vigil::Vigil},
    knobs::RETRY_DELAY,
};

mod course;
mod gathering;
mod part;
mod popping;
mod pursuit;
mod registry;
mod relay;
mod server;
mod vigil;

pub use popping::popped;

const MOST_RANGES: usize = 100_000;

#[derive(Default)]
pub struct FeedBook {
    ranges: RefCell<HashMap<Bytes, KeyRange>>,
    servers: RefCell<HashMap<Uid, Weak<Server>>>,
}

impl FeedBook {
    pub fn range(&self, id: &[u8]) -> Option<KeyRange> {
        self.ranges.borrow().get(id).cloned()
    }

    pub fn keep(&self, id: &Bytes, range: KeyRange) {
        let mut ranges = self.ranges.borrow_mut();
        if ranges.len() > MOST_RANGES {
            ranges.clear();
        }
        ranges.insert(id.clone(), range);
    }

    pub fn forget(&self, id: &[u8]) {
        self.ranges.borrow_mut().remove(id);
    }

    fn server(&self, interface: &Rc<Interface>) -> Rc<Server> {
        let token = interface.place().token;
        let mut servers = self.servers.borrow_mut();
        let known = servers.get(&token).and_then(Weak::upgrade);
        known.unwrap_or_else(|| {
            let server = Rc::new(Server::open(interface));
            servers.retain(|_, held| held.strong_count() > 0);
            servers.insert(token, Rc::downgrade(&server));
            server
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Subject {
    pub id: Bytes,
    pub begin: Version,
    pub end: Version,
    pub range: KeyRange,
}

#[derive(Clone)]
pub struct Following {
    vigil: Vigil,
    _pursuit: Shared<()>,
}

impl Following {
    pub fn start(database: &NativeDatabase, subject: Subject) -> Self {
        let course = Rc::new(Course::until(subject.end));
        let pursuer = Pursuer::new(database, &course, subject);
        Self {
            vigil: Vigil::over(database.host(), &course),
            _pursuit: Shared::launch(follow(pursuer, RETRY_DELAY)),
        }
    }

    pub fn next(&self) -> Operation<Vec<VersionedMutations>> {
        let course = self.vigil.course().clone();
        async move { course.batches.next().await }.boxed_local()
    }

    pub fn reaches(&self, version: Version) -> Operation<()> {
        reach(self.vigil.clone(), version).boxed_local()
    }
}
