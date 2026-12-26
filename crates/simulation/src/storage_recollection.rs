use std::{ffi::c_void, ptr::NonNull};

use crustacean_core::{key::KeyRange, version::Version};
use crustacean_exported::exported;
use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_storage_server::{
    recollection::{Archive, Identity, Layout, Recollection, Share, Table, recollect},
    sample_recovery::{
        Loaded, Page, SampleStore, SampleVigil, Tuning, recover_sample, watch_recovery,
    },
    shard_assignment::Availability,
    visit::Rows,
};
use futures::{FutureExt, TryFutureExt};

use crate::{
    flow::{Outcome, RawCompletion, RawOperation, finished, started},
    host::FlowHost,
    memory::{Items, Span},
    storage_reads::{FlowRows, RawRow, RawRows},
};

#[repr(C)]
pub struct RawSampleStore {
    _opaque: [u8; 0],
}

#[repr(C)]
struct RawTuning {
    page_bytes: i64,
    pieces: u64,
    page_pause: f64,
    start_pause: f64,
}

unsafe extern "C-unwind" {
    fn crustacean_storage_sample_drop(store: *mut RawSampleStore);
    fn crustacean_storage_sample_tuning(store: *mut RawSampleStore) -> RawTuning;
    fn crustacean_storage_sample_read(store: *mut RawSampleStore, range: Span)
    -> *mut RawOperation;
    fn crustacean_storage_sample_page_bytes(page: *const RawRows) -> i64;
    fn crustacean_storage_sample_count(store: *mut RawSampleStore, page: *const RawRows);
    fn crustacean_storage_sample_is_settled(store: *mut RawSampleStore, key: Items<u8>) -> u32;
    fn crustacean_storage_sample_restore(store: *mut RawSampleStore, key: Items<u8>, amount: i64);
    fn crustacean_storage_sample_settle(store: *mut RawSampleStore, range: Span);
    fn crustacean_storage_sample_report_range(
        store: *mut RawSampleStore,
        range: Span,
        pages: i32,
        rows: i32,
        bytes: i32,
    );
    fn crustacean_storage_sample_announce_outline(store: *mut RawSampleStore);
    fn crustacean_storage_sample_admitted(store: *mut RawSampleStore) -> *mut RawOperation;
    fn crustacean_storage_sample_report_pieces(store: *mut RawSampleStore, pieces: usize);
}

struct FlowSampleStore {
    store: NonNull<RawSampleStore>,
    host: FlowHost,
}

impl FlowSampleStore {
    fn raw(&self) -> *mut RawSampleStore {
        self.store.as_ptr()
    }
}

impl Drop for FlowSampleStore {
    fn drop(&mut self) {
        unsafe { crustacean_storage_sample_drop(self.raw()) };
    }
}

struct FlowPage(FlowRows);

impl Page for FlowPage {
    type Row = RawRow;

    fn rows(&self) -> &[RawRow] {
        self.0.rows()
    }

    fn bytes(&self) -> i64 {
        unsafe { crustacean_storage_sample_page_bytes(self.0.raw()) }
    }
}

impl SampleStore for FlowSampleStore {
    type Host = FlowHost;
    type Page = FlowPage;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn tuning(&self) -> Tuning {
        let raw = unsafe { crustacean_storage_sample_tuning(self.raw()) };
        Tuning {
            page_bytes: raw.page_bytes,
            pieces: raw.pieces,
            page_pause: raw.page_pause,
            start_pause: raw.start_pause,
        }
    }

    fn read(&self, range: &KeyRange) -> Operation<FlowPage> {
        started(unsafe { crustacean_storage_sample_read(self.raw(), range.into()) })
            .map_ok(|rows| FlowPage(FlowRows::received(rows as *mut RawRows)))
            .boxed_local()
    }

    fn count(&self, page: &FlowPage) {
        unsafe { crustacean_storage_sample_count(self.raw(), page.0.raw()) };
    }

    fn is_settled(&self, key: &[u8]) -> bool {
        unsafe { crustacean_storage_sample_is_settled(self.raw(), key.into()) != 0 }
    }

    fn restore(&self, key: &[u8], amount: i64) {
        unsafe { crustacean_storage_sample_restore(self.raw(), key.into(), amount) };
    }

    fn settle(&self, range: &KeyRange) {
        unsafe { crustacean_storage_sample_settle(self.raw(), range.into()) };
    }

    fn report_range(&self, range: &KeyRange, loaded: Loaded) {
        unsafe {
            crustacean_storage_sample_report_range(
                self.raw(),
                range.into(),
                loaded.pages,
                loaded.rows,
                loaded.bytes,
            );
        }
    }

    fn announce_outline(&self) {
        unsafe { crustacean_storage_sample_announce_outline(self.raw()) };
    }

    fn admitted(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_sample_admitted(self.raw()) })
    }

    fn report_pieces(&self, pieces: usize) {
        unsafe { crustacean_storage_sample_report_pieces(self.raw(), pieces) };
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_storage_sample_run(
    store: NonNull<RawSampleStore>,
    server: *const [u64; 2],
    completion: RawCompletion,
) -> u64 {
    let host = FlowHost {
        id: unsafe { *server },
    };
    completion.run(recover_sample(FlowSampleStore { store, host }))
}

#[repr(C)]
pub struct RawSampleVigil {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_storage_sample_vigil_drop(vigil: *mut RawSampleVigil);
    fn crustacean_storage_sample_vigil_recovered(vigil: *mut RawSampleVigil) -> *mut RawOperation;
    fn crustacean_storage_sample_vigil_patience(vigil: *mut RawSampleVigil) -> f64;
    fn crustacean_storage_sample_vigil_report_slowness(vigil: *mut RawSampleVigil);
}

struct FlowSampleVigil {
    vigil: NonNull<RawSampleVigil>,
    host: FlowHost,
}

impl Drop for FlowSampleVigil {
    fn drop(&mut self) {
        unsafe { crustacean_storage_sample_vigil_drop(self.vigil.as_ptr()) };
    }
}

impl SampleVigil for FlowSampleVigil {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn recovered(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_sample_vigil_recovered(self.vigil.as_ptr()) })
    }

    fn patience(&self) -> f64 {
        unsafe { crustacean_storage_sample_vigil_patience(self.vigil.as_ptr()) }
    }

    fn report_slowness(&self) {
        unsafe { crustacean_storage_sample_vigil_report_slowness(self.vigil.as_ptr()) };
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_storage_sample_vigil_run(
    vigil: NonNull<RawSampleVigil>,
    server: *const [u64; 2],
    completion: RawCompletion,
) -> u64 {
    let host = FlowHost {
        id: unsafe { *server },
    };
    completion.run(watch_recovery(FlowSampleVigil { vigil, host }))
}

#[repr(C)]
pub struct RawArchive {
    _opaque: [u8; 0],
}

#[repr(C)]
#[derive(Default)]
struct RawIdentity {
    version: i64,
    has_physical_shards: u32,
}

unsafe extern "C-unwind" {
    fn crustacean_storage_archive_drop(archive: *mut RawArchive);
    fn crustacean_storage_archive_open(archive: *mut RawArchive);
    fn crustacean_storage_archive_facts_read(archive: *mut RawArchive) -> *mut RawOperation;
    fn crustacean_storage_archive_tables_read(archive: *mut RawArchive) -> *mut RawOperation;
    fn crustacean_storage_archive_sample_outlined(archive: *mut RawArchive) -> *mut RawOperation;
    fn crustacean_storage_archive_begin(archive: *mut RawArchive) -> u32;
    fn crustacean_storage_archive_abandon(archive: *mut RawArchive);
    fn crustacean_storage_archive_identify(
        archive: *mut RawArchive,
        identity: *mut RawIdentity,
    ) -> Outcome;
    fn crustacean_storage_archive_rows(archive: *mut RawArchive, table: u32) -> Items<RawRow>;
    fn crustacean_storage_archive_count(archive: *mut RawArchive, table: u32);
    fn crustacean_storage_archive_restore(
        archive: *mut RawArchive,
        table: u32,
        row: usize,
    ) -> Outcome;
    fn crustacean_storage_archive_merge_feeds(archive: *mut RawArchive);
    fn crustacean_storage_archive_mark(archive: *mut RawArchive, range: Span, newest: i64);
    fn crustacean_storage_archive_is_marked(
        archive: *mut RawArchive,
        range: Span,
        newest: i64,
    ) -> u32;
    fn crustacean_storage_archive_assign(
        archive: *mut RawArchive,
        range: Span,
        is_assigned: u32,
    ) -> Outcome;
    fn crustacean_storage_archive_marked(
        archive: *mut RawArchive,
        newest: i64,
        found: *mut c_void,
        receive: unsafe extern "C-unwind" fn(*mut c_void, Span),
    );
    fn crustacean_storage_archive_erase(archive: *mut RawArchive, range: Span) -> Outcome;
    fn crustacean_storage_archive_validate(archive: *mut RawArchive) -> Outcome;
    fn crustacean_storage_archive_admit_sample(archive: *mut RawArchive);
    fn crustacean_storage_archive_begin_shards(archive: *mut RawArchive);
    fn crustacean_storage_archive_share(
        archive: *mut RawArchive,
        row: usize,
        range: Span,
        share: *mut u32,
    ) -> Outcome;
    fn crustacean_storage_archive_place_share(archive: *mut RawArchive) -> Outcome;
    fn crustacean_storage_archive_check_readable(archive: *mut RawArchive, range: Span) -> Outcome;
    fn crustacean_storage_archive_renew(archive: *mut RawArchive, range: Span) -> Outcome;
    fn crustacean_storage_archive_check_available(
        archive: *mut RawArchive,
        range: Span,
        is_available: u32,
    ) -> Outcome;
    fn crustacean_storage_archive_check_assigned(
        archive: *mut RawArchive,
        range: Span,
        is_assigned: u32,
    ) -> Outcome;
    fn crustacean_storage_archive_finish_shards(archive: *mut RawArchive) -> Outcome;
}

unsafe extern "C-unwind" fn receive_range(found: *mut c_void, span: Span) {
    let found = unsafe { &mut *found.cast::<Vec<KeyRange>>() };
    found.push(unsafe { span.to_range() });
}

fn flag(availability: Availability) -> u32 {
    u32::from(availability == Availability::Present)
}

struct FlowArchive {
    archive: NonNull<RawArchive>,
    host: FlowHost,
}

impl FlowArchive {
    fn raw(&self) -> *mut RawArchive {
        self.archive.as_ptr()
    }
}

impl Drop for FlowArchive {
    fn drop(&mut self) {
        unsafe { crustacean_storage_archive_drop(self.raw()) };
    }
}

impl Archive for FlowArchive {
    type Host = FlowHost;
    type Row = RawRow;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn open(&self) {
        unsafe { crustacean_storage_archive_open(self.raw()) };
    }

    fn facts_read(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_archive_facts_read(self.raw()) })
    }

    fn tables_read(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_archive_tables_read(self.raw()) })
    }

    fn sample_outlined(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_archive_sample_outlined(self.raw()) })
    }

    fn begin(&self) -> Recollection {
        match unsafe { crustacean_storage_archive_begin(self.raw()) } {
            0 => Recollection::Nothing,
            _ => Recollection::Server,
        }
    }

    fn abandon(&self) {
        unsafe { crustacean_storage_archive_abandon(self.raw()) };
    }

    fn identify(&self) -> Result<Identity, Fault> {
        let mut raw = RawIdentity::default();
        unsafe { crustacean_storage_archive_identify(self.raw(), &raw mut raw) }.finished()?;
        Ok(Identity {
            version: Version(raw.version),
            layout: match raw.has_physical_shards {
                0 => Layout::Ranges,
                _ => Layout::PhysicalShards,
            },
        })
    }

    fn rows(&self, table: Table) -> &[RawRow] {
        unsafe { crustacean_storage_archive_rows(self.raw(), table as u32).detached() }
    }

    fn count(&self, table: Table) {
        unsafe { crustacean_storage_archive_count(self.raw(), table as u32) };
    }

    fn restore(&self, table: Table, row: usize) -> Result<(), Fault> {
        unsafe { crustacean_storage_archive_restore(self.raw(), table as u32, row) }.finished()
    }

    fn merge_feeds(&self) {
        unsafe { crustacean_storage_archive_merge_feeds(self.raw()) };
    }

    fn mark(&self, range: &KeyRange, newest: Version) {
        unsafe { crustacean_storage_archive_mark(self.raw(), range.into(), newest.0) };
    }

    fn is_marked(&self, range: &KeyRange, newest: Version) -> bool {
        unsafe { crustacean_storage_archive_is_marked(self.raw(), range.into(), newest.0) != 0 }
    }

    fn assign(&self, range: &KeyRange, availability: Availability) -> Result<(), Fault> {
        unsafe { crustacean_storage_archive_assign(self.raw(), range.into(), flag(availability)) }
            .finished()
    }

    fn marked(&self, newest: Version) -> Vec<KeyRange> {
        let mut found: Vec<KeyRange> = Vec::new();
        unsafe {
            crustacean_storage_archive_marked(
                self.raw(),
                newest.0,
                (&raw mut found).cast(),
                receive_range,
            );
        }
        found
    }

    fn erase(&self, range: &KeyRange) -> Result<(), Fault> {
        unsafe { crustacean_storage_archive_erase(self.raw(), range.into()) }.finished()
    }

    fn validate(&self) -> Result<(), Fault> {
        unsafe { crustacean_storage_archive_validate(self.raw()) }.finished()
    }

    fn admit_sample(&self) {
        unsafe { crustacean_storage_archive_admit_sample(self.raw()) };
    }

    fn begin_shards(&self) {
        unsafe { crustacean_storage_archive_begin_shards(self.raw()) };
    }

    fn share(&self, row: usize, range: &KeyRange) -> Result<Share, Fault> {
        let mut raw = 0;
        unsafe { crustacean_storage_archive_share(self.raw(), row, range.into(), &raw mut raw) }
            .finished()?;
        Ok(match raw {
            0 => Share::None,
            1 => Share::Arriving,
            2 => Share::Partial,
            _ => Share::Whole,
        })
    }

    fn place_share(&self) -> Result<(), Fault> {
        unsafe { crustacean_storage_archive_place_share(self.raw()) }.finished()
    }

    fn check_readable(&self, range: &KeyRange) -> Result<(), Fault> {
        unsafe { crustacean_storage_archive_check_readable(self.raw(), range.into()) }.finished()
    }

    fn renew(&self, range: &KeyRange) -> Result<(), Fault> {
        unsafe { crustacean_storage_archive_renew(self.raw(), range.into()) }.finished()
    }

    fn check_available(&self, range: &KeyRange, availability: Availability) -> Result<(), Fault> {
        let flag = flag(availability);
        unsafe { crustacean_storage_archive_check_available(self.raw(), range.into(), flag) }
            .finished()
    }

    fn check_assigned(&self, range: &KeyRange, availability: Availability) -> Result<(), Fault> {
        let flag = flag(availability);
        unsafe { crustacean_storage_archive_check_assigned(self.raw(), range.into(), flag) }
            .finished()
    }

    fn finish_shards(&self) -> Result<(), Fault> {
        unsafe { crustacean_storage_archive_finish_shards(self.raw()) }.finished()
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_storage_archive_run(
    archive: NonNull<RawArchive>,
    server: *const [u64; 2],
    completion: RawCompletion,
) -> u64 {
    let host = FlowHost {
        id: unsafe { *server },
    };
    let recollection = recollect(FlowArchive { archive, host });
    completion.run(recollection.map_ok(|recollection| match recollection {
        Recollection::Nothing => 0,
        Recollection::Server => 1u64,
    }))
}
