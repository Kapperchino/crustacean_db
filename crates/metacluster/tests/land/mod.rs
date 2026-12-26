#![allow(dead_code)]

#[path = "../../../tenancy/tests/shelf/mod.rs"]
pub mod shelf;

use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use bytes::Bytes;
use crustacean_metacluster::{
    cluster::{ClusterEntry, ClusterState, ClusterUsage},
    metadata::{cluster_connection, cluster_entry},
    office::{Link, Neighbor, Office, Side, Standing, Territory},
};
use crustacean_runtime::{
    fault::Fault,
    host::{Hosted, Operation},
};
use crustacean_tenancy::{deed::Candour, registration::Registration, stored::storable};
use crustacean_wire::uid::Uid;
pub use shelf::{Draft, Fate, Shelf, done, id, text};

pub const METACLUSTER: Uid = id(7);
pub const EAST: Uid = id(8);

#[derive(Default)]
struct State {
    management: Shelf,
    data: Shelf,
    standing: RefCell<Standing>,
    opened: Cell<u32>,
    fate: Fate,
}

#[derive(Clone, Default)]
pub struct Land(Rc<State>);

impl Land {
    pub fn founded() -> Self {
        let land = Self::default();
        let metacluster = Registration::of_management(text("meta"), METACLUSTER);
        land.management().register(metacluster.clone());
        land.management()
            .put(&cluster_connection(b"east"), text("east:id@1.1.1.1:1"));
        land.store_cluster(EAST, ClusterState::Ready);
        land.data()
            .register(metacluster.into_data_cluster(text("east"), EAST).unwrap());
        land
    }

    pub fn fate(&self) -> &Fate {
        &self.0.fate
    }

    pub fn depart(&self) {
        self.0.standing.take();
    }

    pub fn management(&self) -> &Shelf {
        &self.0.management
    }

    pub fn data(&self) -> &Shelf {
        &self.0.data
    }

    pub fn store_cluster(&self, id: Uid, state: ClusterState) {
        let entry = ClusterEntry {
            id,
            capacity: ClusterUsage { tenant_groups: 5 },
            allocated: ClusterUsage { tenant_groups: 1 },
            state: state as i32,
        };
        self.management()
            .put(&cluster_entry(b"east"), storable(&entry));
    }

    pub fn aim(&self, name: &'static str) {
        self.0.standing.borrow_mut().cluster_name = Some(text(name));
    }

    pub fn tolerate(&self, state: ClusterState) {
        self.0.standing.borrow_mut().tolerated.push(state);
    }

    pub fn refuse_commits(&self, count: u32) {
        self.0.fate.refuse_commits(count);
    }

    pub fn misbehave(&self, times: u32) {
        self.0.fate.misbehave(times);
    }

    pub fn opened(&self) -> u32 {
        self.0.opened.get()
    }

    pub fn candour(&self) -> Vec<Candour> {
        self.0.fate.candour()
    }
}

impl Office for Land {
    type Transaction = Draft;

    fn begin(&self, side: Side) -> Draft {
        let shelf = match side {
            Side::Management => self.management(),
            Side::Data => self.data(),
        };
        shelf.draft(&self.0.fate)
    }

    fn standing(&self) -> Result<Standing, Fault> {
        Ok(self.0.standing.borrow().clone())
    }

    fn keep(&self, standing: &Standing) {
        self.0.standing.replace(standing.clone());
    }

    fn open(&self) -> Operation<()> {
        self.0.opened.set(self.0.opened.get() + 1);
        self.0.standing.borrow_mut().link = Link::Open;
        done(Ok(()))
    }
}

#[derive(Clone)]
pub struct Beside {
    shelf: Shelf,
    fate: Fate,
}

impl Neighbor for Beside {
    type Transaction = Draft;

    fn open(&self) -> Operation<()> {
        done(Ok(()))
    }

    fn begin(&self) -> Draft {
        self.shelf.draft(&self.fate)
    }
}

impl Territory for Land {
    type Neighbor = Beside;

    fn neighbor(&self, _connection: &Bytes) -> Beside {
        Beside {
            shelf: self.data().clone(),
            fate: self.0.fate.clone(),
        }
    }
}

impl Hosted for Land {
    type Host = Fate;

    fn host(&self) -> &Fate {
        &self.0.fate
    }
}
