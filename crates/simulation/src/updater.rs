use crustacean_blob::{
    amplification::Tuning,
    selection::Placed,
    updater::{
        Ancestry, Arrival, Cargo, Compaction, Feed, Finished, FirstSnapshot, Flush, Handoff, Kind,
        Origin, Permission, Progress, Rewind, SnapshotFate, Tenure, Trigger, Updater,
    },
};
use crustacean_core::version::Version;
use crustacean_exported::exported;

use crate::{
    granule::{Sink, answer},
    memory::Items,
};

#[repr(C)]
pub struct RawOrigin {
    reached: Version,
    durable_snapshot: Version,
    pending_snapshot: Version,
    own_feed_since: Version,
    landed: Items<Placed>,
    snapshot_bytes: i64,
    split: i32,
    inherited: i32,
    snapshotting: i32,
}

impl RawOrigin {
    unsafe fn to_origin(&self) -> Origin {
        Origin {
            first_snapshot: match self.snapshotting {
                0 => FirstSnapshot::Durable,
                _ => FirstSnapshot::InFlight,
            },
            reached: self.reached,
            durable_snapshot: self.durable_snapshot,
            pending_snapshot: self.pending_snapshot,
            own_feed_since: self.own_feed_since,
            ancestry: match self.split {
                0 => Ancestry::Fresh,
                _ => Ancestry::Split,
            },
            tenure: match self.inherited {
                0 => Tenure::New,
                _ => Tenure::Inherited,
            },
            landed: unsafe { self.landed.as_slice() }.to_vec(),
            snapshot_bytes: (self.snapshot_bytes >= 0).then_some(self.snapshot_bytes as i32),
        }
    }
}

#[derive(Clone, Copy)]
#[repr(u32)]
#[allow(dead_code)]
pub enum RawCargo {
    Nothing,
    Changes,
    Rollback,
}

#[repr(C)]
pub struct RawArrival {
    version: Version,
    amount: i64,
    cargo: RawCargo,
}

impl From<&RawArrival> for Arrival {
    fn from(raw: &RawArrival) -> Self {
        Self {
            version: raw.version,
            cargo: match raw.cargo {
                RawCargo::Nothing => Cargo::Nothing,
                RawCargo::Changes => Cargo::Changes(raw.amount as u64),
                RawCargo::Rollback => Cargo::Rollback(Version(raw.amount)),
            },
        }
    }
}

#[repr(C)]
pub struct RawRewind {
    present: i32,
    feed: Feed,
    reread_after: Version,
    cancelled: usize,
    buffered: usize,
    snapshot: SnapshotFate,
}

impl From<Rewind> for RawRewind {
    fn from(rewind: Rewind) -> Self {
        Self {
            present: 1,
            feed: rewind.feed,
            reread_after: rewind.reread_after,
            cancelled: rewind.cancelled,
            buffered: rewind.buffered,
            snapshot: rewind.snapshot,
        }
    }
}

#[repr(C)]
pub struct RawFlush {
    present: i32,
    kind: Kind,
    handoff: Handoff,
    gathered: Version,
    since: Version,
    until: Version,
    bytes: u64,
}

impl From<Flush> for RawFlush {
    fn from(flush: Flush) -> Self {
        Self {
            present: 1,
            kind: flush.kind,
            handoff: flush.handoff,
            gathered: flush.gathered.unwrap_or(Version::NONE),
            since: flush.since,
            until: flush.until,
            bytes: flush.bytes,
        }
    }
}

#[repr(C)]
pub struct RawCompaction {
    present: i32,
    permission: Permission,
    versions: i64,
    bytes: u64,
    blocking: usize,
}

impl From<Compaction> for RawCompaction {
    fn from(compaction: Compaction) -> Self {
        Self {
            present: 1,
            permission: compaction.permission,
            versions: compaction.versions,
            bytes: compaction.bytes,
            blocking: compaction.blocking,
        }
    }
}

fn trigger(read_driven: i32) -> Trigger {
    match read_driven {
        0 => Trigger::Idle,
        _ => Trigger::ReadDriven,
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_updater_inherit(
    progress: &mut Progress,
    snapshot: Version,
    deltas: Items<Placed>,
) {
    progress.inherit(snapshot, unsafe { deltas.as_slice() });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_updater_new(
    origin: &RawOrigin,
    tuning: &Tuning,
    progress: &mut Progress,
) -> *mut Updater {
    let origin = unsafe { origin.to_origin() };
    Box::into_raw(Box::new(Updater::new(origin, *tuning, progress)))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_updater_drop(updater: *mut Updater) {
    drop(unsafe { Box::from_raw(updater) });
}

#[exported]
pub extern "C-unwind" fn crustacean_updater_feed(updater: &Updater) -> Feed {
    updater.feed()
}

#[exported]
pub extern "C-unwind" fn crustacean_updater_finish(
    updater: &mut Updater,
    file: &Placed,
    stored_bytes: i32,
    finished: &mut Finished,
) -> i32 {
    answer(updater.finish(*file, stored_bytes), |kind| *finished = kind)
}

#[exported]
pub extern "C-unwind" fn crustacean_updater_demand(updater: &mut Updater, version: i64) -> i64 {
    updater.demand(Version(version)).0
}

#[exported]
pub extern "C-unwind" fn crustacean_updater_leave_parent(
    updater: &mut Updater,
    progress: &mut Progress,
    reached: i64,
) -> i32 {
    answer(updater.leave_parent(progress, Version(reached)), |()| ())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_updater_receive(
    updater: &mut Updater,
    progress: &mut Progress,
    arrivals: Items<RawArrival>,
    accepted: Sink<usize>,
    rewind: &mut RawRewind,
) -> i32 {
    let arrivals: Vec<Arrival> = unsafe { arrivals.as_slice() }
        .iter()
        .map(Arrival::from)
        .collect();
    answer(updater.receive(progress, &arrivals), |receipt| {
        accepted.give(&receipt.accepted);
        receipt
            .rewind
            .into_iter()
            .for_each(|needed| *rewind = needed.into());
    })
}

#[exported]
pub extern "C-unwind" fn crustacean_updater_flush(
    updater: &mut Updater,
    progress: &mut Progress,
    read_driven: i32,
    flush: &mut RawFlush,
) -> i32 {
    answer(updater.flush(progress, trigger(read_driven)), |needed| {
        needed.into_iter().for_each(|needed| *flush = needed.into());
    })
}

#[exported]
pub extern "C-unwind" fn crustacean_updater_compact(
    updater: &mut Updater,
    progress: &mut Progress,
    read_driven: i32,
    rollback_horizon: i64,
    compaction: &mut RawCompaction,
) -> i32 {
    answer(
        updater.compact(progress, trigger(read_driven), rollback_horizon),
        |needed| {
            needed
                .into_iter()
                .for_each(|needed| *compaction = needed.into());
        },
    )
}
