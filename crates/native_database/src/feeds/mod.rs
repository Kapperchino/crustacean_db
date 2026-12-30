use std::{
    cell::RefCell,
    collections::HashMap,
    rc::{Rc, Weak},
};

use bytes::Bytes;
use crustacean_core::{key::KeyRange, version::Version};
use crustacean_native_client::feed::{
    follow::follow,
    progress::reach,
    route::{ReplyBuffer, lowest_version},
};
use crustacean_native_network::service::Interface;
use crustacean_runtime::{
    host::{Host, Operation},
    shared::Shared,
};
use crustacean_wire::{domain::Flag, interface::feeds::VersionedMutations, uid::Uid};
use futures::FutureExt;

use crate::{
    database::NativeDatabase,
    feeds::{course::Course, pursuit::Pursuer, server::Server, vigil::Vigil},
    tuning::Tuning,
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

pub struct FeedBook {
    tuning: Tuning,
    ranges: RefCell<HashMap<Bytes, KeyRange>>,
    servers: RefCell<HashMap<Uid, Weak<Server>>>,
    courses: RefCell<Vec<Weak<Course>>>,
}

impl FeedBook {
    pub fn new(tuning: Tuning) -> Self {
        Self {
            tuning,
            ranges: RefCell::default(),
            servers: RefCell::default(),
            courses: RefCell::default(),
        }
    }

    pub fn range(&self, id: &[u8]) -> Option<KeyRange> {
        self.ranges.borrow().get(id).cloned()
    }

    pub fn keep(&self, id: &Bytes, range: KeyRange) {
        let mut ranges = self.ranges.borrow_mut();
        if ranges.len() > self.tuning.feeds.most_ranges {
            ranges.clear();
        }
        ranges.insert(id.clone(), range);
    }

    pub fn forget(&self, id: &[u8]) {
        self.ranges.borrow_mut().remove(id);
    }

    fn join(&self, course: &Rc<Course>) {
        let mut courses = self.courses.borrow_mut();
        courses.retain(|held| held.strong_count() > 0);
        courses.push(Rc::downgrade(course));
    }

    pub fn late_courses(&self) -> usize {
        let courses = self.courses.borrow();
        let courses = courses.iter().filter_map(Weak::upgrade);
        courses.filter_map(|course| course.follower()).count()
    }

    pub fn wish(&self, version: Version) {
        let servers = self.servers.borrow();
        let servers = servers.values().filter_map(Weak::upgrade);
        let late = servers.filter(|server| server.version() < version);
        late.for_each(|server| server.wish(version));
    }

    pub fn minimum_version(&self, now: f64) -> Version {
        let servers = self.servers.borrow();
        let servers = servers.values().filter_map(Weak::upgrade);
        let serving = servers.map(|server| server.follower());
        let courses = self.courses.borrow();
        let courses = courses.iter().filter_map(Weak::upgrade);
        let reading = courses.filter_map(|course| course.follower());
        lowest_version(serving.chain(reading), now, self.tuning.feeds.start_grace)
    }

    fn server(&self, interface: &Rc<Interface>) -> Rc<Server> {
        let token = interface.place().token;
        let mut servers = self.servers.borrow_mut();
        let known = servers.get(&token).and_then(Weak::upgrade);
        known.unwrap_or_else(|| {
            let server = Rc::new(Server::open(interface, &self.tuning));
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
    pub buffer: ReplyBuffer,
    pub popped_data: Flag,
}

#[derive(Clone)]
pub struct Current {
    database: NativeDatabase,
    vigil: Vigil,
}

impl PartialEq for Current {
    fn eq(&self, other: &Self) -> bool {
        Rc::ptr_eq(self.vigil.course(), other.vigil.course())
    }
}

impl Current {
    pub fn new(database: &NativeDatabase) -> Self {
        let course = Rc::new(Course::until(Version::LAST));
        Self {
            vigil: Vigil::over(database.host(), &course),
            database: database.clone(),
        }
    }

    pub fn follow(&self, subject: Subject) -> Shared<()> {
        let course = self.vigil.course();
        course.begin(self.database.host().now(), subject.end);
        self.database.feeds().join(course);
        let pursuer = Pursuer::new(&self.database, course, subject);
        let rest = self.database.tuning().retry_delay;
        Shared::launch(follow(pursuer, rest))
    }

    pub fn next(&self) -> Operation<Vec<VersionedMutations>> {
        let course = self.vigil.course().clone();
        async move { course.batches.next().await }.boxed_local()
    }

    pub fn reaches(&self, version: Version) -> Operation<()> {
        reach(self.vigil.clone(), version).boxed_local()
    }

    pub fn version(&self) -> Version {
        self.vigil.course().returned.get()
    }

    pub fn popped(&self) -> Version {
        self.vigil.course().popped()
    }
}

#[derive(Clone)]
pub struct Following {
    current: Current,
    _pursuit: Shared<()>,
}

impl Following {
    pub fn start(database: &NativeDatabase, subject: Subject) -> Self {
        let current = Current::new(database);
        let pursuit = current.follow(subject);
        Self {
            current,
            _pursuit: pursuit,
        }
    }

    pub fn next(&self) -> Operation<Vec<VersionedMutations>> {
        self.current.next()
    }

    pub fn reaches(&self, version: Version) -> Operation<()> {
        self.current.reaches(version)
    }
}
