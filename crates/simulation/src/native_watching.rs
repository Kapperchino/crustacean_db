use crustacean_core::version::Version;
use crustacean_exported::exported;
use crustacean_native_client::watching::{Rests, Watching, watch};
use crustacean_runtime::{
    fault::Fault,
    host::{Hosted, Operation},
    priority::Priority,
};
use futures::{FutureExt, TryFutureExt};

use crate::{
    desk::{RawDesk, Seat},
    flow::{Outcome, RawCompletion, RawOperation, finished, started},
    host::FlowHost,
};

unsafe extern "C-unwind" {
    fn crustacean_value_watching_drop(desk: *mut RawDesk);
    fn crustacean_value_watching_locate(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_value_watching_begin(desk: *mut RawDesk);
    fn crustacean_value_watching_ask(desk: *mut RawDesk, version: i64) -> *mut RawOperation;
    fn crustacean_value_watching_cluster_changed(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_value_watching_answered(desk: *mut RawDesk);
    fn crustacean_value_watching_committed(desk: *mut RawDesk, version: i64) -> *mut RawOperation;
    fn crustacean_value_watching_forget(desk: *mut RawDesk);
    fn crustacean_value_watching_explain(desk: *mut RawDesk, fault: Outcome);
    fn crustacean_value_watching_settle(desk: *mut RawDesk, version: i64);
}

#[derive(Clone)]
struct FlowWatching(Seat);

impl Hosted for FlowWatching {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Watching for FlowWatching {
    fn locate(&self) -> Operation<()> {
        finished(unsafe { crustacean_value_watching_locate(self.0.raw()) })
    }

    fn begin(&self) {
        unsafe { crustacean_value_watching_begin(self.0.raw()) };
    }

    fn ask(&self, version: Version) -> Operation<i64> {
        started(unsafe { crustacean_value_watching_ask(self.0.raw(), version.0) })
            .map_ok(|number| number as i64)
            .boxed_local()
    }

    fn cluster_changed(&self) -> Operation<()> {
        finished(unsafe { crustacean_value_watching_cluster_changed(self.0.raw()) })
    }

    fn answered(&self) {
        unsafe { crustacean_value_watching_answered(self.0.raw()) };
    }

    fn committed(&self, version: Version) -> Operation<i64> {
        started(unsafe { crustacean_value_watching_committed(self.0.raw(), version.0) })
            .map_ok(|number| number as i64)
            .boxed_local()
    }

    fn forget(&self) {
        unsafe { crustacean_value_watching_forget(self.0.raw()) };
    }

    fn explain(&self, fault: Fault) {
        unsafe { crustacean_value_watching_explain(self.0.raw(), fault.into()) };
    }

    fn settle(&self, version: Version) {
        unsafe { crustacean_value_watching_settle(self.0.raw(), version.0) };
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_value_watching_run(
    desk: *mut RawDesk,
    version: i64,
    moved: f64,
    overloaded: f64,
    repeated: f64,
    priority: i32,
    completion: RawCompletion,
) -> u64 {
    completion.run(watch(
        FlowWatching(Seat::taken(desk, crustacean_value_watching_drop)),
        Version(version),
        Rests {
            moved,
            overloaded,
            repeated,
            priority: Priority(priority),
        },
    ))
}
