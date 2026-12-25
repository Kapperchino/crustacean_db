use std::ffi::c_void;

use crustacean_cluster_controller::{
    class::Fitness,
    mastership::{Mastership, Nominee, Protocol, Residence, Throne},
    office::Reply,
    scene::Patience,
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
type Begin = extern "C-unwind" fn(*mut c_void) -> *mut RawOperation;

#[repr(C)]
pub struct RawNominee {
    code: i32,
    fitness: i32,
    beside_controller: i32,
}

#[repr(C)]
pub struct RawThrone {
    context: *mut c_void,
    id: [u64; 2],
    patient: extern "C-unwind" fn(*mut c_void) -> i32,
    nominate: extern "C-unwind" fn(*mut c_void) -> RawNominee,
    summon: Begin,
    forced_failure: Begin,
    crown: Act,
    release: Act,
    expected: i32,
    retry: f64,
    spin: f64,
}

struct FlowThrone {
    host: FlowHost,
    raw: RawThrone,
}

impl Throne for FlowThrone {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn patience(&self) -> Patience {
        let patient = (self.raw.patient)(self.raw.context);
        flagged(patient, Patience::Waiting, Patience::Exhausted)
    }

    fn nominate(&self) -> Result<Nominee, Fault> {
        let raw = (self.raw.nominate)(self.raw.context);
        completed(raw.code).map(|()| Nominee {
            fitness: Fitness::from(raw.fitness),
            residence: flagged(
                raw.beside_controller,
                Residence::Controller,
                Residence::Elsewhere,
            ),
        })
    }

    fn summon(&self) -> Operation<Reply> {
        started((self.raw.summon)(self.raw.context))
            .map_ok(|accepted| match accepted {
                0 => Reply::Declined,
                _ => Reply::Accepted,
            })
            .boxed_local()
    }

    fn forced_failure(&self) -> Operation<()> {
        finished((self.raw.forced_failure)(self.raw.context))
    }

    fn crown(&self) {
        (self.raw.crown)(self.raw.context);
    }
}

impl Drop for FlowThrone {
    fn drop(&mut self) {
        (self.raw.release)(self.raw.context);
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_settle_mastership(
    raw: RawThrone,
    completion: RawCompletion,
) -> u64 {
    let mastership = Mastership {
        protocol: Protocol {
            expected: Fitness::from(raw.expected),
            retry: raw.retry,
            spin: raw.spin,
        },
        throne: FlowThrone {
            host: FlowHost { id: raw.id },
            raw,
        },
    };
    completion.run(mastership.settle())
}
