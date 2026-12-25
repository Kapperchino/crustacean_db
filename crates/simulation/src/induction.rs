use std::ffi::c_void;

use bytes::Bytes;
use crustacean_cluster_controller::induction::{
    Bandwidth, Envoy, Induction, Milestone, Passage, Position,
};
use crustacean_core::version::Version;
use crustacean_exported::exported;
use crustacean_runtime::{fault::Fault, host::Operation};

use crate::{
    flow::{Outcome, RawCompletion, RawOperation, finished},
    host::FlowHost,
    memory::Items,
};

type RawEnvoy = c_void;
type RawPassage = c_void;

#[repr(C)]
pub struct RawInduction {
    envoy: *mut RawEnvoy,
    rows: usize,
    outstanding: i64,
}

unsafe extern "C-unwind" {
    fn crustacean_envoy_drop(envoy: *mut RawEnvoy);
    fn crustacean_envoy_version(envoy: *mut RawEnvoy) -> i64;
    fn crustacean_envoy_read(envoy: *mut RawEnvoy, after: Items<u8>, rows: usize) -> Outcome;
    fn crustacean_envoy_send(
        envoy: *mut RawEnvoy,
        passage: *const RawPassage,
        sequence: i64,
        last: i32,
    ) -> *mut RawOperation;
    fn crustacean_envoy_mark(envoy: *mut RawEnvoy, milestone: Milestone);
    fn crustacean_envoy_resolvers(envoy: *mut RawEnvoy) -> usize;
    fn crustacean_envoy_prime(envoy: *mut RawEnvoy, resolver: usize) -> *mut RawOperation;
    fn crustacean_passage_last_key(passage: *const RawPassage) -> Items<u8>;
    fn crustacean_passage_weight(passage: *const RawPassage) -> i64;
    fn crustacean_passage_drop(passage: *mut RawPassage);
}

struct FlowPassage(*mut RawPassage);

impl Drop for FlowPassage {
    fn drop(&mut self) {
        unsafe { crustacean_passage_drop(self.0) };
    }
}

impl Passage for FlowPassage {
    fn last_key(&self) -> Option<Bytes> {
        let key = unsafe { crustacean_passage_last_key(self.0) };
        unsafe { key.as_label() }.map(Bytes::copy_from_slice)
    }

    fn weight(&self) -> i64 {
        unsafe { crustacean_passage_weight(self.0) }
    }
}

struct FlowEnvoy {
    host: FlowHost,
    raw: *mut RawEnvoy,
}

impl Drop for FlowEnvoy {
    fn drop(&mut self) {
        unsafe { crustacean_envoy_drop(self.raw) };
    }
}

impl Envoy for FlowEnvoy {
    type Host = FlowHost;
    type Passage = FlowPassage;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn version(&self) -> Version {
        Version(unsafe { crustacean_envoy_version(self.raw) })
    }

    fn read(&self, after: Option<Bytes>, rows: usize) -> Result<FlowPassage, Fault> {
        let after = Items::from(after.as_deref());
        let passage = unsafe { crustacean_envoy_read(self.raw, after, rows) };
        passage
            .result()
            .map(|passage| FlowPassage(passage as *mut RawPassage))
    }

    fn send(&self, passage: &FlowPassage, sequence: i64, position: Position) -> Operation<()> {
        let last = match position {
            Position::Middle => 0,
            Position::Last => 1,
        };
        finished(unsafe { crustacean_envoy_send(self.raw, passage.0, sequence, last) })
    }

    fn mark(&self, milestone: Milestone) {
        unsafe { crustacean_envoy_mark(self.raw, milestone) };
    }

    fn resolvers(&self) -> usize {
        unsafe { crustacean_envoy_resolvers(self.raw) }
    }

    fn prime(&self, resolver: usize) -> Operation<()> {
        finished(unsafe { crustacean_envoy_prime(self.raw, resolver) })
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_induct(raw: RawInduction, completion: RawCompletion) -> u64 {
    let induction = Induction {
        envoy: FlowEnvoy {
            host: FlowHost { id: [0, 0] },
            raw: raw.envoy,
        },
        bandwidth: Bandwidth {
            rows: raw.rows,
            outstanding: raw.outstanding,
        },
    };
    completion.run(induction.run())
}
