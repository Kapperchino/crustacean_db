use crustacean_cluster_controller::{
    class::ProcessClass,
    registration::{Arrival, ClassDirectory, ClassSource, Generation, Record, Residence, Seat},
    worker::WorkerId,
};

use crate::{
    memory::{Items, flagged},
    precedence::{RawProposal, data_center},
};
use crustacean_exported::exported;

#[derive(Clone, Copy)]
#[repr(C)]
pub struct RawRecord {
    id: [u64; 2],
    generation: i64,
}

#[repr(C)]
pub struct RawApplication {
    record: RawRecord,
    known: RawRecord,
    acquainted: i32,
    directory: i32,
    initial_class: i32,
}

#[repr(C)]
pub struct RawArrival {
    newcomer: [u64; 2],
    recruit: [u64; 2],
    incumbent: [u64; 2],
    abroad: i32,
    recruiting: i32,
    occupied: i32,
}

impl From<RawRecord> for Record {
    fn from(raw: RawRecord) -> Self {
        Self {
            worker: WorkerId(raw.id),
            generation: Generation(raw.generation),
        }
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_class_choice(raw: &RawApplication) -> i32 {
    let known = flagged(raw.acquainted, Some(raw.known.into()), None);
    let directory = match raw.directory {
        0 => ClassDirectory::Unread,
        1 => ClassDirectory::Unlisted,
        2 => ClassDirectory::Listed(ClassSource::Process),
        _ => ClassDirectory::Listed(ClassSource::Database),
    };
    let acquaintance = Record::from(raw.record).acquaintance(known);
    directory.choice(acquaintance, ProcessClass::from(raw.initial_class)) as i32
}

#[exported]
pub extern "C-unwind" fn crustacean_reception(raw: &RawArrival) -> i32 {
    let arrival = Arrival {
        newcomer: WorkerId(raw.newcomer),
        residence: flagged(raw.abroad, Residence::Abroad, Residence::Home),
        recruit: flagged(raw.recruiting, Some(WorkerId(raw.recruit)), None),
        incumbent: flagged(raw.occupied, Some(WorkerId(raw.incumbent)), None),
    };
    arrival.reception() as i32
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_proximity(
    controller: i32,
    home: Items<u8>,
    proposed: &RawProposal,
    adopted: &RawProposal,
) -> i32 {
    let (proposed, adopted) = unsafe { (proposed.proposal(), adopted.proposal()) };
    let home = unsafe { data_center(&home) };
    flagged(controller, Seat::Controller, Seat::Other)
        .preference(&proposed, &adopted)
        .map_or(-1, |preference| preference.proximity(&home) as i32)
}
