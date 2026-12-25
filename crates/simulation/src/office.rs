use std::ffi::c_void;

use crustacean_cluster_controller::{
    incumbents::Stage,
    office::{
        Government, Holder, License, Mandate, Master, Milestone, Office, Opening, Patterns, Reply,
        Rhythm, Stewardship,
    },
    pacing::Interlude,
};
use crustacean_exported::exported;
use crustacean_runtime::{fault::Fault, host::Operation};
use futures::{FutureExt, TryFutureExt};

use crate::{
    flow::{RawCompletion, RawOperation, finished, started},
    host::FlowHost,
    memory::{completed, flagged},
};

type Act = extern "C-unwind" fn(*mut c_void);
type Ask = extern "C-unwind" fn(*mut c_void) -> i32;
type Begin = extern "C-unwind" fn(*mut c_void) -> *mut RawOperation;

#[repr(C)]
pub struct RawGovernment {
    registered: i32,
    stage: i32,
}

#[repr(C)]
pub struct RawPatterns {
    required: i32,
    laps: i32,
    settling: f64,
    interlude: f64,
    throttle: f64,
}

#[repr(C)]
pub struct RawOffice {
    context: *mut c_void,
    note: extern "C-unwind" fn(*mut c_void, i32, i32),
    charter: Begin,
    government: extern "C-unwind" fn(*mut c_void) -> RawGovernment,
    government_change: Begin,
    holder: Ask,
    replaceable: Ask,
    mandate_change: Begin,
    licensed: Ask,
    license_change: Begin,
    revocation: Begin,
    nominate: Ask,
    groundwork: Begin,
    appoint: Begin,
    accept: Ask,
    dismiss: Ask,
    proclaim: Ask,
    reconsider: Act,
    adjourn: Act,
    failure: Begin,
    bury: Ask,
    disband: Ask,
    release: Act,
    patterns: RawPatterns,
}

impl From<&RawPatterns> for Patterns {
    fn from(raw: &RawPatterns) -> Self {
        Self {
            required: Stage::from(raw.required),
            settling: raw.settling,
            interlude: Interlude {
                seconds: raw.interlude,
                laps: u32::try_from(raw.laps).unwrap_or(0),
            },
        }
    }
}

impl From<&RawPatterns> for Rhythm {
    fn from(raw: &RawPatterns) -> Self {
        match raw.throttle < 0.0 {
            true => Self::Immediate,
            false => Self::throttled(raw.throttle),
        }
    }
}

struct FlowOffice {
    host: FlowHost,
    raw: RawOffice,
}

impl FlowOffice {
    fn begin(&self, begin: Begin) -> Operation<()> {
        finished(begin(self.raw.context))
    }

    fn optional(&self, begin: Begin) -> Option<*mut RawOperation> {
        let operation = begin(self.raw.context);
        (!operation.is_null()).then_some(operation)
    }
}

impl Office for FlowOffice {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn note(&self, milestone: Milestone) {
        let (milestone, code) = match milestone {
            Milestone::Waiting => (0, 0),
            Milestone::Opened => (1, 0),
            Milestone::Vacant => (2, 0),
            Milestone::Searching => (3, 0),
            Milestone::Declined => (4, 0),
            Milestone::Failed(fault) => (5, fault.code.0),
        };
        (self.raw.note)(self.raw.context, milestone, code);
    }

    fn opening(&self) -> Opening {
        let charter = self.optional(self.raw.charter);
        charter.map_or(Opening::AfterRecovery, |charter| {
            let license = started(charter).map_ok(|granted| match granted {
                0 => License::Withheld,
                _ => License::Granted,
            });
            Opening::Chartered(license.boxed_local())
        })
    }

    fn government(&self) -> Government {
        let raw = (self.raw.government)(self.raw.context);
        Government {
            master: flagged(raw.registered, Master::Registered, Master::Unknown),
            stage: Stage::from(raw.stage),
        }
    }

    fn government_change(&self) -> Operation<()> {
        self.begin(self.raw.government_change)
    }

    fn holder(&self) -> Holder {
        match (self.raw.holder)(self.raw.context) {
            0 => Holder::Nobody,
            1 => Holder::Appointee,
            _ => Holder::Another,
        }
    }

    fn mandate(&self) -> Mandate {
        let replaceable = (self.raw.replaceable)(self.raw.context);
        flagged(replaceable, Mandate::Replace, Mandate::Keep)
    }

    fn mandate_change(&self) -> Operation<()> {
        self.begin(self.raw.mandate_change)
    }

    fn license(&self) -> License {
        let licensed = (self.raw.licensed)(self.raw.context);
        flagged(licensed, License::Granted, License::Withheld)
    }

    fn license_change(&self) -> Operation<()> {
        self.begin(self.raw.license_change)
    }

    fn revocation(&self) -> Operation<()> {
        self.begin(self.raw.revocation)
    }

    fn nominate(&self) -> Result<(), Fault> {
        completed((self.raw.nominate)(self.raw.context))
    }

    fn groundwork(&self) -> Option<Operation<()>> {
        self.optional(self.raw.groundwork).map(finished)
    }

    fn appoint(&self) -> Operation<Reply> {
        started((self.raw.appoint)(self.raw.context))
            .map_ok(|accepted| match accepted {
                0 => Reply::Declined,
                _ => Reply::Accepted,
            })
            .boxed_local()
    }

    fn accept(&self) -> Result<(), Fault> {
        completed((self.raw.accept)(self.raw.context))
    }

    fn dismiss(&self) -> Result<(), Fault> {
        completed((self.raw.dismiss)(self.raw.context))
    }

    fn proclaim(&self) -> Result<(), Fault> {
        completed((self.raw.proclaim)(self.raw.context))
    }

    fn reconsider(&self) {
        (self.raw.reconsider)(self.raw.context);
    }

    fn adjourn(&self) {
        (self.raw.adjourn)(self.raw.context);
    }

    fn failure(&self) -> Operation<()> {
        self.begin(self.raw.failure)
    }

    fn bury(&self) -> Result<(), Fault> {
        completed((self.raw.bury)(self.raw.context))
    }

    fn disband(&self) -> Result<(), Fault> {
        completed((self.raw.disband)(self.raw.context))
    }
}

impl Drop for FlowOffice {
    fn drop(&mut self) {
        (self.raw.release)(self.raw.context);
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_keep_office(raw: RawOffice, completion: RawCompletion) -> u64 {
    let stewardship = Stewardship {
        patterns: Patterns::from(&raw.patterns),
        rhythm: Rhythm::from(&raw.patterns),
        office: FlowOffice {
            host: FlowHost { id: [0, 0] },
            raw,
        },
    };
    completion.run(stewardship.keep())
}
