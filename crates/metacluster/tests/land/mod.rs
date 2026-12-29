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

#[derive(Clone, Default)]
pub struct Land {
    management: Shelf,
    data: Shelf,
    standing: Rc<RefCell<Standing>>,
    opened: Rc<Cell<u32>>,
    ids: Rc<Cell<u64>>,
    fate: Fate,
}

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
        &self.fate
    }

    pub fn depart(&self) {
        self.standing.take();
    }

    pub fn reversed(&self) -> Self {
        Self {
            management: self.data.clone(),
            data: self.management.clone(),
            ..self.clone()
        }
    }

    pub fn management(&self) -> &Shelf {
        &self.management
    }

    pub fn data(&self) -> &Shelf {
        &self.data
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
        self.standing.borrow_mut().cluster_name = Some(text(name));
    }

    pub fn tolerate(&self, state: ClusterState) {
        self.standing.borrow_mut().tolerated.push(state);
    }

    pub fn refuse_commits(&self, count: u32) {
        self.fate.refuse_commits(count);
    }

    pub fn misbehave(&self, times: u32) {
        self.fate.misbehave(times);
    }

    pub fn opened(&self) -> u32 {
        self.opened.get()
    }

    pub fn candour(&self) -> Vec<Candour> {
        self.fate.candour()
    }
}

impl Office for Land {
    type Transaction = Draft;

    fn begin(&self, side: Side) -> Draft {
        let shelf = match side {
            Side::Management => self.management(),
            Side::Data => self.data(),
        };
        shelf.draft(&self.fate)
    }

    fn standing(&self) -> Result<Standing, Fault> {
        Ok(self.standing.borrow().clone())
    }

    fn keep(&self, standing: &Standing) {
        self.standing.replace(standing.clone());
    }

    fn open(&self) -> Operation<()> {
        self.opened.set(self.opened.get() + 1);
        self.standing.borrow_mut().link = Link::Open;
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
            fate: self.fate.clone(),
        }
    }

    fn adopt(&self, _neighbor: Beside) {
        self.standing.borrow_mut().link = Link::Open;
    }

    fn apart(&self) -> Self {
        Self {
            standing: Rc::default(),
            ..self.clone()
        }
    }

    fn unique_id(&self) -> Uid {
        self.ids.set(self.ids.get() + 1);
        id(100 + self.ids.get())
    }
}

impl Hosted for Land {
    type Host = Fate;

    fn host(&self) -> &Fate {
        &self.fate
    }
}
