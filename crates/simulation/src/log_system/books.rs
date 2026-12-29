use std::{collections::BTreeSet, ffi::c_void};

use crustacean_core::{tag::Tag, version::Version};
use crustacean_exported::exported;
use crustacean_log_system::{
    bookkeeping::{
        Epoch, Era, Milestones, Popper, Recruit, muster_backup_workers, oldest_backed_up,
    },
    history::Uid,
};

use crate::{flow::Outcome, host::FlowHost, log_system::placement::RawTag, memory::Items};

#[repr(C)]
pub struct RawEra {
    epoch: u64,
    begin: i64,
    end: i64,
    recover_at: i64,
    backup_workers: usize,
}

impl From<&RawEra> for Era {
    fn from(raw: &RawEra) -> Self {
        Self {
            epoch: Epoch(raw.epoch),
            begin: Version(raw.begin),
            end: Version(raw.end),
            recover_at: Version(raw.recover_at),
            backup_workers: raw.backup_workers,
        }
    }
}

unsafe fn eras(raw: &Items<RawEra>) -> Vec<Era> {
    unsafe { raw.as_slice() }.iter().map(Era::from).collect()
}

#[repr(C)]
pub struct RawMilestones {
    recovered: i64,
    remote_recovered: i64,
    oldest_backup: u64,
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_logbook_needed(
    raw: RawMilestones,
    generations: Items<RawEra>,
) -> Outcome {
    let milestones = Milestones {
        recovered: Version(raw.recovered),
        remote_recovered: Version(raw.remote_recovered),
        oldest_backup: Epoch(raw.oldest_backup),
    };
    let host = FlowHost { id: [0; 2] };
    let needed = milestones.needed(&host, &unsafe { eras(&generations) });
    Outcome::from(needed.map(|needed| needed as u64))
}

#[derive(Clone, Copy)]
#[repr(C)]
pub struct RawRecruit {
    worker: Uid,
    epoch: u64,
}

#[repr(C)]
pub struct RawPlaces {
    context: *mut c_void,
    place: extern "C-unwind" fn(*mut c_void, usize, u64),
    dismiss: extern "C-unwind" fn(*mut c_void, Uid),
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_logbook_muster(
    system: Uid,
    current: u64,
    recruits: Items<RawRecruit>,
    dismissed: Items<Uid>,
    places: RawPlaces,
) -> u64 {
    let recruits: Vec<Recruit> = unsafe { recruits.as_slice() }
        .iter()
        .map(|recruit| Recruit {
            worker: recruit.worker,
            epoch: Epoch(recruit.epoch),
        })
        .collect();
    let dismissed: BTreeSet<Uid> = unsafe { dismissed.as_slice() }.iter().copied().collect();
    let host = FlowHost { id: system.0 };
    let muster = muster_backup_workers(&host, Epoch(current), &recruits, dismissed);
    let placed = muster.places.iter().zip(&recruits).enumerate();
    placed.for_each(|(index, (place, recruit))| match place {
        Some(Epoch(epoch)) => (places.place)(places.context, index, *epoch),
        None => (places.dismiss)(places.context, recruit.worker),
    });
    muster.oldest.0
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_logbook_oldest(
    current: u64,
    generations: Items<RawEra>,
) -> u64 {
    oldest_backed_up(Epoch(current), &unsafe { eras(&generations) }).0
}

#[exported]
pub extern "C-unwind" fn crustacean_logbook_shared_tag(tag: RawTag, popper: i32) -> RawTag {
    let popper = match popper {
        0 => Popper::LogRouter,
        1 => Popper::BackupWorker,
        _ => Popper::Other,
    };
    popper.shared_tag(Tag::from(tag)).into()
}
