use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use crustacean_core::version::Version;
use crustacean_native_client::feed::route::Follower;
use crustacean_native_network::streaming::Streaming;
use crustacean_runtime::{
    conveyor::Conveyor,
    fault::Fault,
    notified::Notified,
    promise::{Promise, Promised},
    trigger::Watched,
};
use crustacean_wire::interface::feeds::{ChangeFeedStreamReply, VersionedMutations};

use crate::feeds::server::Server;

pub type Source = Rc<Streaming<ChangeFeedStreamReply>>;

#[derive(Default)]
struct Supply {
    sources: Vec<Source>,
    servers: Vec<Rc<Server>>,
}

pub struct Course {
    end: Cell<Version>,
    created: Cell<f64>,
    pub batches: Conveyor<Vec<VersionedMutations>>,
    pub returned: Notified<Version>,
    pub behind: Watched<usize>,
    pub most_seen: Cell<Version>,
    popped: Cell<Version>,
    supply: RefCell<Supply>,
    replaced: RefCell<Promise<()>>,
}

impl Course {
    pub fn until(end: Version) -> Self {
        Self {
            end: Cell::new(end),
            created: Cell::default(),
            batches: Conveyor::default(),
            returned: Notified::new(Version(0)),
            behind: Watched::new(1),
            most_seen: Cell::new(Version::NONE),
            popped: Cell::new(Version::NONE),
            supply: RefCell::default(),
            replaced: RefCell::default(),
        }
    }

    pub fn end(&self) -> Version {
        self.end.get()
    }

    pub fn begin(&self, now: f64, end: Version) {
        self.created.set(now);
        self.end.set(end);
    }

    pub fn popped(&self) -> Version {
        self.popped.get()
    }

    pub fn follower(&self) -> Option<Follower> {
        (self.behind.get() > 0).then(|| Follower {
            created: self.created.get(),
            version: self.returned.get(),
        })
    }

    pub fn begin_round(&self, sources: Vec<Source>, servers: Vec<Rc<Server>>) -> Promise<()> {
        let round = Promise::default();
        let parts = servers.len();
        self.most_seen.set(Version::NONE);
        let earlier = self.supply.replace(Supply { sources, servers });
        let replaced = self.replaced.replace(round.clone());
        self.behind.set(parts);
        replaced.settle(Ok(()));
        drop(earlier);
        round
    }

    pub fn let_go(&self) {
        let earlier = self.supply.take();
        drop(earlier);
    }

    pub fn end_progress(&self, fault: Fault) {
        let replaced = self.replaced.borrow().clone();
        replaced.settle(Err(fault));
    }

    pub fn restarted(&self) -> Promised<()> {
        self.replaced.borrow().promised()
    }

    pub fn sources(&self) -> Vec<Source> {
        self.supply.borrow().sources.clone()
    }

    pub fn servers(&self) -> Vec<Rc<Server>> {
        self.supply.borrow().servers.clone()
    }

    pub fn note_popped(&self, version: Version) {
        self.popped.set(self.popped.get().max(version));
    }

    pub fn note_seen(&self, version: Version) {
        self.most_seen.set(self.most_seen.get().max(version));
    }
}
