use std::{ffi::c_void, rc::Rc};

use bytes::Bytes;
use crustacean_ratekeeper::{
    cluster::{Cluster, Imposition, Row, Section, Transaction},
    ledger::Cause,
    tag::Tag,
};
use crustacean_runtime::{fault::Fault, host::Operation};
use futures::{FutureExt, TryFutureExt};

use super::tag::RawTag;
use crate::{
    flow::{Outcome, RawOperation, Text, finished, started},
    memory::Items,
};

#[repr(C)]
pub struct RawDatabase {
    opaque: [u8; 0],
}

#[repr(C)]
struct RawTransaction {
    opaque: [u8; 0],
}

#[repr(C)]
struct RowVisitor {
    context: *mut c_void,
    visit: extern "C-unwind" fn(*mut c_void, Items<u8>, Items<u8>),
}

#[repr(C)]
struct RawImposition {
    tag: RawTag,
    rate: f64,
    duration: f64,
    expiration: f64,
    cause: Cause,
}

unsafe extern "C-unwind" {
    fn crustacean_rate_database_drop(database: *mut RawDatabase);
    fn crustacean_rate_ledger_open() -> *mut RawTransaction;
    fn crustacean_rate_ledger_close(transaction: *mut RawTransaction);
    fn crustacean_rate_ledger_restart(transaction: *mut RawTransaction, database: *mut RawDatabase);
    fn crustacean_rate_ledger_prepare(transaction: *mut RawTransaction);
    fn crustacean_rate_ledger_get(
        transaction: *mut RawTransaction,
        key: Items<u8>,
    ) -> *mut RawOperation;
    fn crustacean_rate_ledger_scan(
        transaction: *mut RawTransaction,
        begin: Items<u8>,
        end: Items<u8>,
    ) -> *mut RawOperation;
    fn crustacean_rate_ledger_set(
        transaction: *mut RawTransaction,
        key: Items<u8>,
        value: Items<u8>,
    ) -> Outcome;
    fn crustacean_rate_ledger_watch(
        transaction: *mut RawTransaction,
        key: Items<u8>,
    ) -> *mut RawOperation;
    fn crustacean_rate_ledger_commit(transaction: *mut RawTransaction) -> *mut RawOperation;
    fn crustacean_rate_ledger_recover(
        transaction: *mut RawTransaction,
        fault: Outcome,
    ) -> *mut RawOperation;
    fn crustacean_rate_rows_take(rows: *mut c_void, visitor: RowVisitor);
    fn crustacean_rate_tag_hash(tag: Items<u8>) -> u64;
    fn crustacean_rate_throttle_impose(
        database: *mut RawDatabase,
        imposition: *const RawImposition,
    ) -> Outcome;
    fn crustacean_rate_throttles_expire(database: *mut RawDatabase);
}

struct OwnedDatabase(*mut RawDatabase);

impl Drop for OwnedDatabase {
    fn drop(&mut self) {
        unsafe { crustacean_rate_database_drop(self.0) };
    }
}

#[derive(Clone)]
pub struct FlowCluster(Rc<OwnedDatabase>);

impl FlowCluster {
    pub fn owning(database: *mut RawDatabase) -> Self {
        Self(Rc::new(OwnedDatabase(database)))
    }

    fn database(&self) -> *mut RawDatabase {
        self.0.0
    }
}

impl Cluster for FlowCluster {
    type Transaction = FlowTransaction;

    fn transaction(&self) -> FlowTransaction {
        FlowTransaction {
            raw: unsafe { crustacean_rate_ledger_open() },
            cluster: self.clone(),
        }
    }

    fn tag(&self, text: Bytes) -> Tag {
        let hash = unsafe { crustacean_rate_tag_hash(Items::from(text.as_ref())) };
        Tag::new(text, hash)
    }

    fn impose(&self, imposition: Imposition<'_>) -> Result<Operation<()>, Fault> {
        let raw = RawImposition {
            tag: RawTag::from(imposition.tag),
            rate: imposition.rate,
            duration: imposition.duration,
            expiration: imposition.expiration,
            cause: imposition.cause,
        };
        unsafe { crustacean_rate_throttle_impose(self.database(), &raw) }
            .result()
            .map(|operation| finished(operation as *mut RawOperation))
    }

    fn expire_throttles(&self) {
        unsafe { crustacean_rate_throttles_expire(self.database()) };
    }
}

pub struct FlowTransaction {
    raw: *mut RawTransaction,
    cluster: FlowCluster,
}

impl Drop for FlowTransaction {
    fn drop(&mut self) {
        unsafe { crustacean_rate_ledger_close(self.raw) };
    }
}

impl Transaction for FlowTransaction {
    fn restart(&self) {
        unsafe { crustacean_rate_ledger_restart(self.raw, self.cluster.database()) };
    }

    fn prepare(&self) {
        unsafe { crustacean_rate_ledger_prepare(self.raw) };
    }

    fn get(&self, key: &[u8]) -> Operation<Option<Bytes>> {
        started(unsafe { crustacean_rate_ledger_get(self.raw, Items::from(key)) })
            .map_ok(|value| match value {
                0 => None,
                text => Some(Text::received(text as *mut c_void).to_vec().into()),
            })
            .boxed_local()
    }

    fn scan(&self, section: Section) -> Operation<Vec<Row>> {
        let (begin, end) = (Items::from(section.begin), Items::from(section.end));
        started(unsafe { crustacean_rate_ledger_scan(self.raw, begin, end) })
            .map_ok(|rows| taken(rows as *mut c_void))
            .boxed_local()
    }

    fn set(&self, key: &[u8], value: &[u8]) -> Result<(), Fault> {
        unsafe { crustacean_rate_ledger_set(self.raw, Items::from(key), Items::from(value)) }
            .finished()
    }

    fn watch(&self, key: &[u8]) -> Operation<()> {
        finished(unsafe { crustacean_rate_ledger_watch(self.raw, Items::from(key)) })
    }

    fn commit(&self) -> Operation<()> {
        finished(unsafe { crustacean_rate_ledger_commit(self.raw) })
    }

    fn recover(&self, fault: Fault) -> Operation<()> {
        finished(unsafe { crustacean_rate_ledger_recover(self.raw, Outcome::from(fault)) })
    }
}

extern "C-unwind" fn collect(rows: *mut c_void, key: Items<u8>, value: Items<u8>) {
    let rows = unsafe { &mut *rows.cast::<Vec<Row>>() };
    rows.push(Row {
        key: unsafe { key.to_bytes() },
        value: unsafe { value.to_bytes() },
    });
}

fn taken(range: *mut c_void) -> Vec<Row> {
    let mut rows = Vec::new();
    let visitor = RowVisitor {
        context: (&raw mut rows).cast(),
        visit: collect,
    };
    unsafe { crustacean_rate_rows_take(range, visitor) };
    rows
}
