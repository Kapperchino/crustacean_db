use crustacean_core::version::Version;
use crustacean_exported::exported;
use crustacean_log_system::unicast::{Bounds, Place, Unconfirmed, Witness, recoverable};
use crustacean_runtime::host::Host;

use crate::{host::FlowHost, memory::Items};

#[repr(C)]
pub struct RawUnconfirmed {
    version: i64,
    previous: i64,
    sent_to: Items<u16>,
}

impl RawUnconfirmed {
    unsafe fn copied(&self) -> Unconfirmed {
        let sent_to = unsafe { self.sent_to.as_slice() };
        Unconfirmed {
            version: Version(self.version),
            previous: Version(self.previous),
            sent_to: sent_to.iter().copied().map(Place).collect(),
        }
    }
}

#[repr(C)]
pub struct RawWitness {
    place: u16,
    unconfirmed: Items<RawUnconfirmed>,
}

impl RawWitness {
    unsafe fn copied(&self) -> Witness {
        let unconfirmed = unsafe { self.unconfirmed.as_slice() }.iter();
        Witness {
            place: Place(self.place),
            unconfirmed: unconfirmed.map(|raw| unsafe { raw.copied() }).collect(),
        }
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_recoverable(
    groups: Items<Items<RawWitness>>,
    known_committed: i64,
    durable: i64,
    last_place: u16,
) -> i64 {
    let groups: Vec<Vec<Witness>> = unsafe { groups.as_slice() }
        .iter()
        .map(|group| {
            let witnesses = unsafe { group.as_slice() }.iter();
            witnesses.map(|raw| unsafe { raw.copied() }).collect()
        })
        .collect();
    let bounds = Bounds {
        known_committed: Version(known_committed),
        durable: Version(durable),
        last_place: Place(last_place),
    };
    recoverable(&groups, bounds, FlowHost { id: [0; 2] }.setting()).0
}
