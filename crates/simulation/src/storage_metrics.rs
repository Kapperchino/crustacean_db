use std::ptr::NonNull;

use crustacean_exported::exported;
use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_storage_server::{
    feed_copy::Custody,
    load::Load,
    metrics_desk::{MetricsDesk, Question, serve_metrics},
    metrics_watch::{Application, Bounds, LoadWatch, apply_for_watch, watch_load},
};
use futures::TryFutureExt;

use crate::{
    flow::{Outcome, RawCompletion, RawOperation, finished},
    host::FlowHost,
    storage_feeds::{custody, failed},
};

#[repr(C)]
pub struct RawApplication {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_storage_metrics_application_drop(source: *mut RawApplication);
    fn crustacean_storage_metrics_application_find_tenant(
        source: *mut RawApplication,
    ) -> *mut RawOperation;
    fn crustacean_storage_metrics_application_admit_tenant(source: *mut RawApplication) -> Outcome;
    fn crustacean_storage_metrics_application_reply_error(
        source: *mut RawApplication,
        fault: Outcome,
    ) -> Outcome;
    fn crustacean_storage_metrics_application_custody(source: *mut RawApplication) -> u32;
    fn crustacean_storage_metrics_application_refuse(source: *mut RawApplication);
    fn crustacean_storage_metrics_application_watch(
        source: *mut RawApplication,
    ) -> *mut RawOperation;
}

struct FlowApplication {
    source: NonNull<RawApplication>,
}

impl FlowApplication {
    fn raw(&self) -> *mut RawApplication {
        self.source.as_ptr()
    }
}

impl Drop for FlowApplication {
    fn drop(&mut self) {
        unsafe { crustacean_storage_metrics_application_drop(self.raw()) };
    }
}

impl Application for FlowApplication {
    fn find_tenant(&self) -> Option<Operation<()>> {
        NonNull::new(unsafe { crustacean_storage_metrics_application_find_tenant(self.raw()) })
            .map(|operation| finished(operation.as_ptr()))
    }

    fn admit_tenant(&self) -> Result<(), Fault> {
        unsafe { crustacean_storage_metrics_application_admit_tenant(self.raw()) }.finished()
    }

    fn reply_error(&self, fault: &Fault) -> Result<(), Fault> {
        unsafe { crustacean_storage_metrics_application_reply_error(self.raw(), failed(fault)) }
            .finished()
    }

    fn custody(&self) -> Custody {
        custody(unsafe { crustacean_storage_metrics_application_custody(self.raw()) })
    }

    fn refuse(&self) {
        unsafe { crustacean_storage_metrics_application_refuse(self.raw()) };
    }

    fn watch(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_metrics_application_watch(self.raw()) })
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_storage_metrics_application_run(
    source: NonNull<RawApplication>,
    completion: RawCompletion,
) -> u64 {
    let source = FlowApplication { source };
    completion.run::<()>(apply_for_watch(source))
}

#[repr(C)]
pub struct RawLoadWatch {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_storage_metrics_watch_drop(source: *mut RawLoadWatch);
    fn crustacean_storage_metrics_watch_bounds(source: *mut RawLoadWatch) -> Bounds;
    fn crustacean_storage_metrics_watch_load(source: *mut RawLoadWatch) -> Load;
    fn crustacean_storage_metrics_watch_start(source: *mut RawLoadWatch);
    fn crustacean_storage_metrics_watch_changed(source: *mut RawLoadWatch) -> *mut RawOperation;
    fn crustacean_storage_metrics_watch_change(source: *mut RawLoadWatch) -> Load;
    fn crustacean_storage_metrics_watch_expired(source: *mut RawLoadWatch) -> *mut RawOperation;
    fn crustacean_storage_metrics_watch_denial_chance(source: *mut RawLoadWatch) -> f64;
    fn crustacean_storage_metrics_watch_reply(source: *mut RawLoadWatch, load: Load);
    fn crustacean_storage_metrics_watch_deny(source: *mut RawLoadWatch);
    fn crustacean_storage_metrics_watch_stop(source: *mut RawLoadWatch);
}

struct FlowLoadWatch {
    source: NonNull<RawLoadWatch>,
    host: FlowHost,
}

impl FlowLoadWatch {
    fn raw(&self) -> *mut RawLoadWatch {
        self.source.as_ptr()
    }
}

impl Drop for FlowLoadWatch {
    fn drop(&mut self) {
        unsafe { crustacean_storage_metrics_watch_drop(self.raw()) };
    }
}

impl LoadWatch for FlowLoadWatch {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn bounds(&self) -> Bounds {
        unsafe { crustacean_storage_metrics_watch_bounds(self.raw()) }
    }

    fn load(&self) -> Load {
        unsafe { crustacean_storage_metrics_watch_load(self.raw()) }
    }

    fn start(&self) {
        unsafe { crustacean_storage_metrics_watch_start(self.raw()) };
    }

    fn changed(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_metrics_watch_changed(self.raw()) })
    }

    fn change(&self) -> Load {
        unsafe { crustacean_storage_metrics_watch_change(self.raw()) }
    }

    fn expired(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_metrics_watch_expired(self.raw()) })
    }

    fn denial_chance(&self) -> f64 {
        unsafe { crustacean_storage_metrics_watch_denial_chance(self.raw()) }
    }

    fn reply(&self, load: Load) {
        unsafe { crustacean_storage_metrics_watch_reply(self.raw(), load) };
    }

    fn deny(&self) {
        unsafe { crustacean_storage_metrics_watch_deny(self.raw()) };
    }

    fn stop(&self) {
        unsafe { crustacean_storage_metrics_watch_stop(self.raw()) };
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_storage_metrics_watch_run(
    source: NonNull<RawLoadWatch>,
    server: *const [u64; 2],
    completion: RawCompletion,
) -> u64 {
    let source = FlowLoadWatch {
        source,
        host: FlowHost {
            id: unsafe { *server },
        },
    };
    completion.run::<()>(watch_load(source))
}

#[repr(C)]
pub struct RawMetricsDesk {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_storage_metrics_desk_drop(source: *mut RawMetricsDesk);
    fn crustacean_storage_metrics_desk_prepared(source: *mut RawMetricsDesk) -> *mut RawOperation;
    fn crustacean_storage_metrics_desk_open(source: *mut RawMetricsDesk);
    fn crustacean_storage_metrics_desk_asked(
        source: *mut RawMetricsDesk,
        question: u32,
    ) -> *mut RawOperation;
    fn crustacean_storage_metrics_desk_answer(source: *mut RawMetricsDesk, question: u32);
    fn crustacean_storage_metrics_desk_expire(source: *mut RawMetricsDesk);
    fn crustacean_storage_metrics_desk_next_expiry(
        source: *mut RawMetricsDesk,
    ) -> *mut RawOperation;
}

struct FlowMetricsDesk {
    source: NonNull<RawMetricsDesk>,
}

impl FlowMetricsDesk {
    fn raw(&self) -> *mut RawMetricsDesk {
        self.source.as_ptr()
    }
}

impl Drop for FlowMetricsDesk {
    fn drop(&mut self) {
        unsafe { crustacean_storage_metrics_desk_drop(self.raw()) };
    }
}

impl MetricsDesk for FlowMetricsDesk {
    fn prepared(&self) -> Option<Operation<()>> {
        NonNull::new(unsafe { crustacean_storage_metrics_desk_prepared(self.raw()) })
            .map(|operation| finished(operation.as_ptr()))
    }

    fn open(&self) {
        unsafe { crustacean_storage_metrics_desk_open(self.raw()) };
    }

    fn asked(&self, question: Question) -> Operation<()> {
        finished(unsafe { crustacean_storage_metrics_desk_asked(self.raw(), question as u32) })
    }

    fn answer(&self, question: Question) {
        unsafe { crustacean_storage_metrics_desk_answer(self.raw(), question as u32) };
    }

    fn expire(&self) {
        unsafe { crustacean_storage_metrics_desk_expire(self.raw()) };
    }

    fn next_expiry(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_metrics_desk_next_expiry(self.raw()) })
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_storage_metrics_desk_run(
    source: NonNull<RawMetricsDesk>,
    completion: RawCompletion,
) -> u64 {
    let source = FlowMetricsDesk { source };
    completion.run::<()>(serve_metrics(source).map_ok(|never| match never {}))
}
