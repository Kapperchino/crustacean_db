use std::{ffi::c_void, ptr::NonNull, rc::Rc};

use bytes::Bytes;
use crustacean_backup::{
    file::depot::{Keeper, Shop},
    replica::mirror::{Crowding, Mirror, ReplicaKnobs},
    task_bucket::{
        milestone::Milestones,
        workshop::{Tally, Workshop},
    },
    uid::Uid,
};
use crustacean_core::key::KeyRange;
use crustacean_runtime::{fault::Fault, host::Operation};

use crate::{
    database::{FlowDatabase, FlowTransaction, RawDatabase, RawTransaction},
    file_backup::{database_of, dated, explained, lossy, read_limit, standard_ranges},
    flow::{Outcome, RawOperation, finished},
    host::FlowHost,
    memory::{Items, flagged},
    task_bucket::{FlowCraft, FlowTask, FlowWorkshop, RawWorkshop},
};

type RawAgent = c_void;

unsafe extern "C-unwind" {
    fn crustacean_replica_knobs() -> ReplicaKnobs;
    fn crustacean_replica_row_bytes() -> i64;
    fn crustacean_replica_source(workshop: *mut RawWorkshop) -> *mut RawDatabase;
    fn crustacean_replica_heeds_crowding() -> i32;
    fn crustacean_replica_agent(source: *mut RawDatabase) -> *mut RawAgent;
    fn crustacean_replica_agent_drop(agent: *mut RawAgent);
    fn crustacean_replica_name(outcome: Outcome) -> *mut c_void;
    fn crustacean_replica_widen(transaction: *mut RawTransaction);
    fn crustacean_replica_note_error(
        transaction: *mut RawTransaction,
        key: Items<u8>,
        message: Items<u8>,
    ) -> Outcome;
    fn crustacean_replica_compare_sites(
        source: *mut RawDatabase,
        copy: *mut RawDatabase,
        tag: Items<u8>,
    ) -> *mut RawOperation;
}

pub struct FlowAgent(*mut RawAgent);

impl Drop for FlowAgent {
    fn drop(&mut self) {
        unsafe { crustacean_replica_agent_drop(self.0) };
    }
}

#[derive(Clone)]
pub struct FlowMirror {
    workshop: FlowWorkshop,
    knobs: ReplicaKnobs,
    milestones: Rc<Milestones>,
    source: Option<FlowDatabase>,
}

impl FlowMirror {
    pub fn open(workshop: FlowWorkshop) -> Shop<Self> {
        let source = NonNull::new(unsafe { crustacean_replica_source(workshop.raw()) });
        Shop {
            bucket: Rc::new(workshop.bucket()),
            depot: Self {
                knobs: unsafe { crustacean_replica_knobs() },
                milestones: Rc::new(workshop.milestones()),
                source: source.map(|source| unsafe { FlowDatabase::retained(source) }),
                workshop,
            },
        }
    }
}

impl Workshop for FlowMirror {
    type Host = FlowHost;
    type Database = FlowDatabase;
    type Task = FlowTask;
    type Craft = FlowCraft;

    fn host(&self) -> &FlowHost {
        self.workshop.host()
    }

    fn unique_id(&self) -> Uid {
        self.workshop.unique_id()
    }

    fn row_limit(&self) -> usize {
        self.workshop.row_limit()
    }

    fn blank_task(&self) -> FlowTask {
        self.workshop.blank_task()
    }

    fn craft(&self, kind: Option<&Bytes>) -> Result<Option<FlowCraft>, Fault> {
        self.workshop.craft(kind)
    }

    fn count(&self, tally: Tally) {
        self.workshop.count(tally);
    }

    fn publish_tallies(&self) {
        self.workshop.publish_tallies();
    }
}

impl Keeper for FlowMirror {
    fn read_limit(&self) -> i32 {
        read_limit()
    }

    fn row_bytes(&self) -> i64 {
        unsafe { crustacean_replica_row_bytes() }
    }

    fn milestones(&self) -> &Milestones {
        &self.milestones
    }

    fn explain(&self, fault: Fault) -> String {
        explained(fault)
    }

    fn dated(&self, epochs: i64) -> String {
        dated(epochs)
    }

    fn database_of(&self, transaction: &FlowTransaction) -> FlowDatabase {
        database_of(transaction)
    }
}

impl Mirror for FlowMirror {
    type Agent = FlowAgent;

    fn knobs(&self) -> &ReplicaKnobs {
        &self.knobs
    }

    fn source(&self) -> FlowDatabase {
        self.source
            .clone()
            .expect("a replica agent knows its source")
    }

    fn standard_ranges(&self) -> Vec<KeyRange> {
        standard_ranges()
    }

    fn crowding(&self) -> Crowding {
        let heeds = unsafe { crustacean_replica_heeds_crowding() };
        flagged(heeds, Crowding::Heeded, Crowding::Ignored)
    }

    fn meet_agent(&self) -> FlowAgent {
        FlowAgent(unsafe { crustacean_replica_agent(self.source().raw()) })
    }

    fn name(&self, fault: Fault) -> String {
        lossy(unsafe { crustacean_replica_name(fault.into()) })
    }

    fn widen(&self, transaction: &FlowTransaction) {
        unsafe { crustacean_replica_widen(transaction.raw()) };
    }

    fn note_error(
        &self,
        transaction: &FlowTransaction,
        key: &Bytes,
        message: &str,
    ) -> Result<(), Fault> {
        let (key, message) = (key.as_ref().into(), message.as_bytes().into());
        unsafe { crustacean_replica_note_error(transaction.raw(), key, message) }.finished()
    }

    fn compare_sites(&self, copy: &FlowDatabase, tag: &Bytes) -> Operation<()> {
        let source = self.source();
        let tag = tag.as_ref().into();
        finished(unsafe { crustacean_replica_compare_sites(source.raw(), copy.raw(), tag) })
    }
}
