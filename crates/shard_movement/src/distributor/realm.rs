use bytes::Bytes;
use crustacean_core::key::KeyRange;
use crustacean_runtime::{
    fault::Fault,
    host::{Hosted, Operation},
};
use futures::future::LocalBoxFuture;

use crate::{
    database::Database,
    identity::Id,
    inventory::{Home, Split},
    lease::Lease,
    mover::Mover,
    team::Team,
    territory::Wish,
    tuning::Switch,
};

pub type Work = LocalBoxFuture<'static, Result<(), Fault>>;
pub type DatabaseOf<R> = <<R as Realm>::Mover as Mover>::Database;
pub type TransactionOf<R> = <DatabaseOf<R> as Database>::Transaction;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct RealmRules {
    pub encoded_locations: Switch,
    pub physical_shards: Switch,
    pub large_teams: Switch,
    pub tenants: Switch,
    pub shards_on_large_teams: i32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct Scale {
    pub regions: i32,
    pub team_size: i32,
}

impl Scale {
    pub fn is_remote(self) -> bool {
        self.regions > 1
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Layout {
    Logical,
    Physical,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Blueprint {
    pub scale: Scale,
    pub layout: Layout,
    pub datacenters: Vec<Bytes>,
    pub description: String,
}

impl Blueprint {
    fn datacenter(&self, index: usize) -> Vec<Option<Bytes>> {
        self.datacenters
            .get(index)
            .cloned()
            .map(Some)
            .into_iter()
            .collect()
    }

    pub fn primary(&self) -> Vec<Option<Bytes>> {
        self.datacenter(0)
    }

    pub fn remote(&self) -> Vec<Option<Bytes>> {
        self.datacenter(1)
    }

    pub fn surveyed_remote(&self) -> Vec<Option<Bytes>> {
        match self.scale.is_remote() {
            true => self.remote(),
            false => Vec::new(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Custom {
    pub keys: KeyRange,
    pub replicas: i32,
    pub description: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Survey {
    pub mode: i32,
    pub homes: usize,
    pub moves: usize,
    pub customs: Vec<Custom>,
    pub tombstones: Vec<Id>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Condition {
    Vacant,
    Underway,
    Cancelled,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Relic {
    pub keys: KeyRange,
    pub covered: Option<KeyRange>,
    pub condition: Condition,
    pub destinations: Split,
    pub description: String,
}

pub trait Realm: Hosted {
    type Mover: Mover;

    fn rules(&self) -> &RealmRules;
    fn mover(&self) -> Self::Mover;
    fn open_database(&self) -> DatabaseOf<Self>;
    fn enlist(&self, work: Work);

    fn hold(&self, lease: Lease);
    fn resume_audits(&self);
    fn watch_configuration(&self) -> Operation<()>;
    fn blueprint(&self) -> Operation<Blueprint>;
    fn survey(&self, remote: &[Option<Bytes>]) -> Operation<Survey>;
    fn home(&self, index: usize) -> Home;
    fn relic(&self, index: usize) -> Relic;

    fn renew(&self);
    fn load_tenants(&self) -> Operation<()>;
    fn found(&self);
    fn found_physical(&self, keys: &KeyRange, teams: &[Team], shard: u64);
    fn define(&self, keys: &KeyRange);
    fn assign(&self, keys: &KeyRange, teams: &[Team]);
    fn track_again(&self, keys: &KeyRange);
    fn relocate(&self, wish: Wish);
    fn abandon(&self, index: usize);
    fn restore(&self, index: usize);

    fn govern(&self) -> Operation<()>;
    fn release_government(&self);
    fn withdraw_tracker(&self);
    fn failed_server(&self) -> Option<Id>;
    fn heirs(&self, failed: Id) -> Vec<Id>;
    fn dissolve_teams(&self);
    fn clear_shards(&self);
    fn clear_shards_slowly(&self) -> Operation<()>;
}
