use std::{ffi::c_void, ptr::NonNull};

use crustacean_exported::exported;
use crustacean_runtime::host::Operation;
use crustacean_wire::uid::Uid;
use crustacean_worker::registration::{
    ClusterFile, DatabaseInfo, Desk, DiskFiles, Mismatch, Particulars, Registration,
};
use futures::{FutureExt, TryFutureExt};

use crate::{
    flow::{RawCompletion, RawOperation, Text, finished, started},
    host::FlowHost,
    memory::{Collector, collected, flagged},
    worker::{RawText, RawUid, owned},
};

const HOST: FlowHost = FlowHost { id: [0; 2] };

unsafe extern "C-unwind" {
    fn crustacean_worker_desk_matches(desk: *mut c_void) -> *mut RawOperation;
    fn crustacean_worker_desk_compare(desk: *const c_void, mismatches: Collector<RawMismatch>);
    fn crustacean_worker_desk_prepare(desk: *mut c_void, generation: i64, wrong_cluster_file: i32);
    fn crustacean_worker_desk_controller(desk: *const c_void, id: *mut RawUid) -> i32;
    fn crustacean_worker_desk_particulars(desk: *const c_void, particulars: *mut RawParticulars);
    fn crustacean_worker_desk_enroll(
        desk: *mut c_void,
        wants_database_info: i32,
    ) -> *mut RawOperation;
    fn crustacean_worker_desk_accept(desk: *mut c_void) -> *mut c_void;
    fn crustacean_worker_desk_changed(desk: *const c_void) -> *mut RawOperation;
    fn crustacean_worker_desk_destroy(desk: *mut c_void);
}

#[repr(C)]
struct RawMismatch {
    file: RawText,
    stored: RawText,
    current: RawText,
}

impl From<RawMismatch> for Mismatch {
    fn from(raw: RawMismatch) -> Self {
        Self {
            file: owned(&raw.file),
            stored: owned(&raw.stored),
            current: owned(&raw.current),
        }
    }
}

#[repr(C)]
struct RawParticulars {
    informed_by: RawUid,
    cluster: RawUid,
    recovered: i32,
    has_cluster: i32,
}

impl From<RawParticulars> for Particulars {
    fn from(raw: RawParticulars) -> Self {
        Self {
            informed_by: raw.informed_by.into(),
            disk_files: flagged(raw.recovered, DiskFiles::Recovered, DiskFiles::Recovering),
            cluster: flagged(raw.has_cluster, Some(raw.cluster.into()), None),
        }
    }
}

struct FlowDesk(NonNull<c_void>);

impl FlowDesk {
    fn mismatch(desk: NonNull<c_void>) -> ClusterFile {
        let mismatches: Vec<Mismatch> =
            collected(|found| unsafe { crustacean_worker_desk_compare(desk.as_ptr(), found) });
        mismatches
            .into_iter()
            .next()
            .map_or(ClusterFile::Matches, ClusterFile::Differs)
    }
}

impl Drop for FlowDesk {
    fn drop(&mut self) {
        unsafe { crustacean_worker_desk_destroy(self.0.as_ptr()) };
    }
}

impl Desk for FlowDesk {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &HOST
    }

    fn cluster_file(&self) -> Operation<ClusterFile> {
        let desk = self.0;
        started(unsafe { crustacean_worker_desk_matches(desk.as_ptr()) })
            .map_ok(move |matches| match matches {
                0 => Self::mismatch(desk),
                _ => ClusterFile::Matches,
            })
            .boxed_local()
    }

    fn prepare(&self, generation: i64, file: &ClusterFile) {
        let wrong = i32::from(*file != ClusterFile::Matches);
        unsafe { crustacean_worker_desk_prepare(self.0.as_ptr(), generation, wrong) };
    }

    fn controller(&self) -> Option<Uid> {
        let mut id = RawUid::NONE;
        let known = unsafe { crustacean_worker_desk_controller(self.0.as_ptr(), &mut id) };
        flagged(known, Some(id.into()), None)
    }

    fn particulars(&self) -> Particulars {
        let mut raw = RawParticulars {
            informed_by: RawUid::NONE,
            cluster: RawUid::NONE,
            recovered: 0,
            has_cluster: 0,
        };
        unsafe { crustacean_worker_desk_particulars(self.0.as_ptr(), &mut raw) };
        raw.into()
    }

    fn register(&self, database_info: DatabaseInfo) -> Operation<()> {
        let wanted = i32::from(database_info == DatabaseInfo::Wanted);
        finished(unsafe { crustacean_worker_desk_enroll(self.0.as_ptr(), wanted) })
    }

    fn accept(&self) -> String {
        let class = Text::received(unsafe { crustacean_worker_desk_accept(self.0.as_ptr()) });
        String::from_utf8_lossy(&class.to_vec()).into_owned()
    }

    fn changed(&self) -> Operation<()> {
        finished(unsafe { crustacean_worker_desk_changed(self.0.as_ptr()) })
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_worker_register(
    desk: NonNull<c_void>,
    unknown_controller_timeout: f64,
    completion: RawCompletion,
) -> u64 {
    completion.run(Registration::new(FlowDesk(desk), unknown_controller_timeout).run())
}
