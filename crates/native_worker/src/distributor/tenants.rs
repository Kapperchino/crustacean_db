use bytes::Bytes;
use crustacean_backup::database::{
    Database, Dialect, Isolation, Privilege, Rows, Selection, Transaction,
};
use crustacean_core::{key::KeyRange, selector::KeySelector, version::Version};
use crustacean_knobs::{book::Knobs, table};
use crustacean_management::idempotency::Estimating;
use crustacean_native_database::{
    database::NativeDatabase, surveying::estimated_bytes, tenant::Domain,
    transaction::NativeTransaction,
};
use crustacean_runtime::{
    crew::Crew,
    fault::Fault,
    host::{Hosted, Operation},
};
use crustacean_tenancy::cache::registrar::{Precinct, Registrar, Rhythm};
use crustacean_wire::uid::Uid;
use futures::FutureExt;

use super::resident::{pair, server_id};
use crate::voice::Voice;

pub fn rhythm(knobs: &Knobs) -> Rhythm {
    let seconds = |knob| knobs.get(knob) as i32;
    Rhythm {
        listing: seconds(&table::TENANT_CACHE_LIST_REFRESH_INTERVAL),
        measuring: seconds(&table::TENANT_CACHE_STORAGE_USAGE_REFRESH_INTERVAL),
        allotting: seconds(&table::TENANT_CACHE_STORAGE_QUOTA_REFRESH_INTERVAL),
        reporting: seconds(&table::TENANT_CACHE_STORAGE_USAGE_TRACE_INTERVAL),
        most_tenants: 1_000_000,
    }
}

#[derive(Clone)]
struct District {
    voice: Voice,
    database: NativeDatabase,
    rhythm: Rhythm,
}

impl Hosted for District {
    type Host = Voice;

    fn host(&self) -> &Voice {
        &self.voice
    }
}

impl Precinct for District {
    type Transaction = Quarter;

    fn id(&self) -> [u64; 2] {
        pair(server_id(self.voice.id))
    }

    fn rhythm(&self) -> Rhythm {
        self.rhythm
    }

    fn begin(&self, dialect: Dialect) -> Quarter {
        Quarter {
            transaction: self.database.begin(dialect),
            domain: Domain::Cluster,
        }
    }

    fn discard_unbound(&self, _: Dialect) {}

    fn begin_in(&self, tenant: i64) -> Quarter {
        Quarter {
            transaction: self.database.begin(Dialect::ReadsItsWrites),
            domain: tenant.into(),
        }
    }

    fn welcome(&self, _: &Bytes) {}
}

pub struct Tenancy(Registrar<District>);

impl Tenancy {
    pub fn new(voice: &Voice, database: &NativeDatabase, rhythm: Rhythm) -> Self {
        let district = District {
            voice: voice.clone(),
            database: database.clone(),
            rhythm,
        };
        Self(Registrar::new(district, Uid::random().first >> 32))
    }

    pub fn build(&self) -> Operation<()> {
        self.0.clone().build().boxed_local()
    }

    pub fn watch(&self, crew: &Crew) {
        crew.add(self.0.clone().watch_tenants());
        crew.add(self.0.clone().watch_quotas());
        crew.add(self.0.clone().watch_usage());
    }

    pub fn over_quota(&self) -> Vec<i64> {
        self.0.roll().over_quota()
    }
}

#[derive(Clone)]
struct Quarter {
    transaction: NativeTransaction,
    domain: Domain,
}

impl Estimating for Quarter {
    fn estimated_bytes(&self, range: &KeyRange) -> Operation<i64> {
        let database = self.transaction.database().clone();
        estimated_bytes(database, range.clone(), self.domain.clone()).boxed_local()
    }
}

impl Transaction for Quarter {
    fn claim(&self, privilege: Privilege) -> Result<(), Fault> {
        self.transaction.claim(privilege)
    }

    fn get(&self, key: &[u8]) -> Operation<Option<Bytes>> {
        self.transaction.get(key)
    }

    fn property(&self, key: &[u8]) -> Operation<Option<Bytes>> {
        self.transaction.property(key)
    }

    fn glance(&self, key: &[u8]) -> Operation<Option<Bytes>> {
        self.transaction.glance(key)
    }

    fn scan(&self, range: &KeyRange, rows: usize) -> Operation<Rows> {
        self.transaction.scan(range, rows)
    }

    fn select(&self, selection: &Selection) -> Operation<Rows> {
        self.transaction.select(selection)
    }

    fn resolve(&self, selector: &KeySelector, isolation: Isolation) -> Operation<Bytes> {
        self.transaction.resolve(selector, isolation)
    }

    fn read_version(&self) -> Operation<Version> {
        self.transaction.read_version()
    }

    fn watch(&self, key: &[u8]) -> Operation<()> {
        self.transaction.watch(key)
    }

    fn set(&self, key: &[u8], value: &[u8]) -> Result<(), Fault> {
        self.transaction.set(key, value)
    }

    fn add(&self, key: &[u8], amount: i64) -> Result<(), Fault> {
        self.transaction.add(key, amount)
    }

    fn stamp(&self, key: &[u8], value: &[u8]) -> Result<(), Fault> {
        self.transaction.stamp(key, value)
    }

    fn clear(&self, range: &KeyRange) -> Result<(), Fault> {
        self.transaction.clear(range)
    }

    fn guard_reads(&self, range: &KeyRange) -> Result<(), Fault> {
        self.transaction.guard_reads(range)
    }

    fn guard_writes(&self, range: &KeyRange) -> Result<(), Fault> {
        self.transaction.guard_writes(range)
    }

    fn commit(&self) -> Operation<()> {
        self.transaction.commit()
    }

    fn committed_version(&self) -> Version {
        self.transaction.committed_version()
    }

    fn recover(&self, fault: Fault) -> Operation<()> {
        self.transaction.recover(fault)
    }

    fn reset(&self) -> Result<(), Fault> {
        self.transaction.reset()
    }

    fn renew(&self) -> Result<(), Fault> {
        self.transaction.renew()
    }
}
