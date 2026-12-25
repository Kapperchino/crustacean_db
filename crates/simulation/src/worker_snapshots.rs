use std::{ffi::c_void, ptr::NonNull, rc::Rc};

use crustacean_exported::exported;
use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_worker::snapshots::{Caller, Copier, Folders, Reception, Snapshot, Snapshots};
use futures::{FutureExt, TryFutureExt};

use crate::{
    flow::{Outcome, RawCompletion, RawOperation, started},
    host::FlowHost,
    worker::{RawText, RawUid, owned, raw, required},
};

const HOST: FlowHost = FlowHost { id: [0; 2] };

unsafe extern "C-unwind" {
    fn crustacean_worker_snapshot_copy(
        id: RawUid,
        role: RawText,
        payload: RawText,
        folder: RawText,
    ) -> *mut RawOperation;
    fn crustacean_worker_snapshot_print_versions();
    fn crustacean_worker_snapshot_reply(caller: *mut c_void, outcome: Outcome);
    fn crustacean_worker_snapshot_forget(caller: *mut c_void);
}

struct FlowCaller(NonNull<c_void>);

impl Drop for FlowCaller {
    fn drop(&mut self) {
        unsafe { crustacean_worker_snapshot_forget(self.0.as_ptr()) };
    }
}

impl Caller for FlowCaller {
    fn reply(self, outcome: Result<(), Fault>) {
        unsafe { crustacean_worker_snapshot_reply(self.0.as_ptr(), outcome.into()) };
    }
}

struct FlowCopier;

impl Copier for FlowCopier {
    fn copy(&self, snapshot: &Snapshot, payload: &str, folder: &str) -> Operation<i64> {
        started(unsafe {
            crustacean_worker_snapshot_copy(
                snapshot.id.into(),
                raw(&snapshot.role),
                raw(payload),
                raw(folder),
            )
        })
        .map_ok(|status| i64::from(status as i32))
        .boxed_local()
    }

    fn print_storage_versions(&self) {
        unsafe { crustacean_worker_snapshot_print_versions() };
    }
}

pub struct WorkerSnapshots(Rc<Snapshots<FlowHost, FlowCopier, FlowCaller>>);

#[repr(C)]
pub struct RawSnapshot {
    id: RawUid,
    role: RawText,
}

impl From<&RawSnapshot> for Snapshot {
    fn from(raw: &RawSnapshot) -> Self {
        Self {
            id: raw.id.into(),
            role: owned(&raw.role),
        }
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_worker_snapshots_new(
    data: RawText,
    coordination: RawText,
    gap: f64,
) -> *mut WorkerSnapshots {
    let folders = Folders {
        data: owned(&data),
        coordination: owned(&coordination),
    };
    let snapshots = Snapshots::new(HOST, FlowCopier, folders, gap);
    Box::into_raw(Box::new(WorkerSnapshots(Rc::new(snapshots))))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_worker_snapshots_drop(snapshots: *mut WorkerSnapshots) {
    drop(unsafe { Box::from_raw(snapshots) });
}

#[exported]
pub extern "C-unwind" fn crustacean_worker_snapshots_receive(
    snapshots: &WorkerSnapshots,
    snapshot: &RawSnapshot,
    payload: RawText,
    caller: NonNull<c_void>,
) -> Reception {
    let caller = FlowCaller(caller);
    required(
        snapshots
            .0
            .receive(&snapshot.into(), owned(&payload), caller),
    )
}

#[exported]
pub extern "C-unwind" fn crustacean_worker_snapshots_take(
    snapshots: &WorkerSnapshots,
    snapshot: &RawSnapshot,
    completion: RawCompletion,
) -> u64 {
    let (snapshots, snapshot) = (snapshots.0.clone(), snapshot.into());
    completion.run(async move { snapshots.take(snapshot).await })
}
