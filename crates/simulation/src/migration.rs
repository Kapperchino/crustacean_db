use crustacean_blob::{
    manifest::{Catalogue, Fill, Gap, Place, Restorable, Segments, Stored, Tally},
    migration::{Granule, Logs, Migration, Phase, Progress, Readiness, Remainder, Replay},
};
use crustacean_core::{error::ErrorCode, key::KeyRange, version::Version};
use crustacean_exported::exported;
use crustacean_runtime::fault::Fault;

use crate::{
    granule::Sink,
    memory::{Items, Span},
};

#[exported]
pub unsafe extern "C-unwind" fn crustacean_manifests_latest(
    files: Items<Place>,
    gaps: Sink<Gap>,
    latest: Sink<usize>,
) -> i32 {
    let search = Catalogue::new(unsafe { files.as_slice() }).latest();
    gaps.give(&search.gaps);
    latest.give(search.complete.as_deref().unwrap_or_default());
    i32::from(search.complete.is_some())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_manifests_surplus(
    files: Items<Place>,
    retained: usize,
    surplus: Sink<usize>,
) {
    surplus.give(Catalogue::new(unsafe { files.as_slice() }).surplus(retained));
}

#[exported]
pub extern "C-unwind" fn crustacean_segments_new(largest: i64) -> *mut Segments {
    Box::into_raw(Box::new(Segments::new(largest)))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_segments_drop(segments: *mut Segments) {
    drop(unsafe { Box::from_raw(segments) });
}

#[exported]
pub extern "C-unwind" fn crustacean_segments_append(segments: &mut Segments, bytes: i64) -> Fill {
    segments.append(bytes)
}

#[exported]
pub extern "C-unwind" fn crustacean_segments_flushed(segments: &mut Segments, bytes: i64) {
    segments.flushed(bytes);
}

#[exported]
pub extern "C-unwind" fn crustacean_segments_restart(segments: &mut Segments) {
    segments.restart();
}

#[exported]
pub extern "C-unwind" fn crustacean_segments_written(
    segments: &Segments,
    written: &mut Tally,
    next: &mut i64,
) {
    *written = segments.written();
    *next = segments.next();
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_restorable(
    since: i64,
    files: Items<Stored>,
    restorable: &mut Restorable,
) {
    *restorable = Restorable::new(Version(since), unsafe { files.as_slice() });
}

#[exported]
pub extern "C-unwind" fn crustacean_restore_readiness(phase: u32) -> Readiness {
    Phase::new(phase).map_or(Readiness::Waiting, Phase::readiness)
}

#[repr(C)]
pub struct RawGranule {
    range: Span,
    contents: Restorable,
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_migration_new(
    granules: Items<RawGranule>,
) -> *mut Migration {
    let granules = unsafe { granules.as_slice() }
        .iter()
        .map(|granule| Granule {
            range: unsafe { granule.range.to_range() },
            contents: granule.contents,
        })
        .collect();
    Box::into_raw(Box::new(Migration::new(granules)))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_migration_drop(migration: *mut Migration) {
    drop(unsafe { Box::from_raw(migration) });
}

#[exported]
pub extern "C-unwind" fn crustacean_migration_latest(migration: &Migration) -> i64 {
    migration.latest().0
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_migration_bytes(
    migration: &Migration,
    range: Span,
) -> i64 {
    migration.bytes(&unsafe { range.to_range() })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_migration_progress(
    migration: &Migration,
    whole: Span,
    unfinished: Items<Span>,
    progress: &mut Progress,
) -> i32 {
    let unfinished: Vec<KeyRange> = unsafe { unfinished.as_slice() }
        .iter()
        .map(|range| unsafe { range.to_range() })
        .collect();
    migration
        .progress(&unsafe { whole.to_range() }, &unfinished)
        .map(|made| *progress = made)
        .map_or_else(
            || Fault::violated("a restored database has contents").code.0,
            |()| ErrorCode::SUCCESS.0,
        )
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_migration_splits(
    migration: &Migration,
    range: Span,
    least: i64,
    most: usize,
    keys: Sink<Items<u8>>,
) -> Remainder {
    let splits = migration.splits(&unsafe { range.to_range() }, least, most);
    let raw: Vec<Items<u8>> = splits
        .keys
        .iter()
        .map(|key| Items::from(key.as_ref()))
        .collect();
    keys.give(&raw);
    splits.remainder
}

#[derive(Clone, Copy)]
#[repr(u32)]
pub enum RawReplay {
    Unneeded,
    Missing,
    Uncovered,
    Needed,
}

#[exported]
pub extern "C-unwind" fn crustacean_migration_replay(
    migration: &Migration,
    target: i64,
    logs: &Logs,
    granules: Sink<usize>,
) -> RawReplay {
    match migration.replay(Version(target), *logs) {
        Replay::Unneeded => RawReplay::Unneeded,
        Replay::Missing => RawReplay::Missing,
        Replay::Uncovered { granule, before } => {
            granules.give(&[before, vec![granule]].concat());
            RawReplay::Uncovered
        }
        Replay::Needed(behind) => {
            granules.give(&behind);
            RawReplay::Needed
        }
    }
}
