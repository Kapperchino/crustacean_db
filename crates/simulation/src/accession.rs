use std::ffi::c_void;

use crustacean_cluster_controller::{
    accession::{Chancery, Claim, Durability, Field, Proposal, Tenure, register},
    incumbents::Stage,
    worker::WorkerId,
};
use crustacean_exported::exported;

use crate::{flow::Outcome, memory::flagged};

type Act = extern "C-unwind" fn(*mut c_void);

#[repr(C)]
pub struct RawTenure {
    master: [u64; 2],
    registrations: i64,
}

impl From<RawTenure> for Tenure {
    fn from(raw: RawTenure) -> Self {
        Self {
            master: WorkerId(raw.master),
            registrations: raw.registrations,
        }
    }
}

#[repr(C)]
pub struct RawClaim {
    tenure: RawTenure,
    stage: i32,
    old_generations: usize,
    configured: i32,
}

impl From<RawClaim> for Claim {
    fn from(raw: RawClaim) -> Self {
        Self {
            tenure: Tenure::from(raw.tenure),
            stage: Stage::from(raw.stage),
            old_generations: raw.old_generations,
            proposal: flagged(raw.configured, Proposal::Present, Proposal::Absent),
        }
    }
}

#[repr(C)]
pub struct RawChancery {
    context: *mut c_void,
    acknowledge: Act,
    known: extern "C-unwind" fn(*mut c_void) -> RawTenure,
    turn_away: Act,
    count_generations: Act,
    record: Act,
    configure: extern "C-unwind" fn(*mut c_void, i32),
    draft: Act,
    differs: extern "C-unwind" fn(*mut c_void, Field) -> i32,
    amend: extern "C-unwind" fn(*mut c_void, Field),
    publish: Act,
    reconsider: Act,
}

impl Chancery for RawChancery {
    fn acknowledge(&self) {
        (self.acknowledge)(self.context);
    }

    fn known(&self) -> Tenure {
        Tenure::from((self.known)(self.context))
    }

    fn turn_away(&self) {
        (self.turn_away)(self.context);
    }

    fn count_generations(&self) {
        (self.count_generations)(self.context);
    }

    fn record(&self) {
        (self.record)(self.context);
    }

    fn configure(&self, durability: Durability) {
        let committed = match durability {
            Durability::Tentative => 0,
            Durability::Committed => 1,
        };
        (self.configure)(self.context, committed);
    }

    fn draft(&self) {
        (self.draft)(self.context);
    }

    fn differs(&self, field: Field) -> bool {
        (self.differs)(self.context, field) != 0
    }

    fn amend(&self, field: Field) {
        (self.amend)(self.context, field);
    }

    fn publish(&self) {
        (self.publish)(self.context);
    }

    fn reconsider(&self) {
        (self.reconsider)(self.context);
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_register_master(
    chancery: RawChancery,
    claim: RawClaim,
) -> Outcome {
    Outcome::from(register(&chancery, Claim::from(claim)))
}
