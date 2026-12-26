use std::ptr::NonNull;

use crustacean_exported::exported;
use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_storage_server::{
    recollection::Recollection,
    startup::{KnownServer, NewServer, Origin, Server, Step, run_known_server, run_new_server},
};
use futures::{FutureExt, TryFutureExt};

use crate::{
    flow::{Outcome, RawCompletion, RawOperation, finished, started},
    host::FlowHost,
};

#[repr(C)]
pub struct RawLife {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_storage_life_drop(source: *mut RawLife);
    fn crustacean_storage_life_open_storage(source: *mut RawLife) -> *mut RawOperation;
    fn crustacean_storage_life_commit_storage(source: *mut RawLife) -> *mut RawOperation;
    fn crustacean_storage_life_count_commit(source: *mut RawLife);
    fn crustacean_storage_life_learn_encryption(source: *mut RawLife) -> *mut RawOperation;
    fn crustacean_storage_life_register(source: *mut RawLife);
    fn crustacean_storage_life_serve(source: *mut RawLife) -> *mut RawOperation;
    fn crustacean_storage_life_abandon(source: *mut RawLife);
    fn crustacean_storage_life_shut_down(source: *mut RawLife);
    fn crustacean_storage_life_dispose_storage(source: *mut RawLife, fault: Outcome);
    fn crustacean_storage_life_close_storage(source: *mut RawLife);
    fn crustacean_storage_life_report_end(source: *mut RawLife, fault: Outcome);
    fn crustacean_storage_life_stop_serving(source: *mut RawLife);
    fn crustacean_storage_life_release_requests(source: *mut RawLife);
    fn crustacean_storage_life_report(source: *mut RawLife, step: u32);
    fn crustacean_storage_life_create_folders(source: *mut RawLife) -> Outcome;
    fn crustacean_storage_life_is_recruited(source: *mut RawLife) -> u32;
    fn crustacean_storage_life_accept_requests(source: *mut RawLife);
    fn crustacean_storage_life_join(source: *mut RawLife) -> *mut RawOperation;
    fn crustacean_storage_life_adopt_membership(source: *mut RawLife);
    fn crustacean_storage_life_load_tenants(source: *mut RawLife) -> *mut RawOperation;
    fn crustacean_storage_life_adopt_seed(source: *mut RawLife);
    fn crustacean_storage_life_make_durable(source: *mut RawLife);
    fn crustacean_storage_life_answer_recruiter(source: *mut RawLife);
    fn crustacean_storage_life_report_restart(source: *mut RawLife);
    fn crustacean_storage_life_never_belonged(source: *mut RawLife) -> *mut RawOperation;
    fn crustacean_storage_life_report_disposal(source: *mut RawLife);
    fn crustacean_storage_life_recollect(source: *mut RawLife) -> *mut RawOperation;
    fn crustacean_storage_life_announce_recovery(source: *mut RawLife);
    fn crustacean_storage_life_adopt_identity(source: *mut RawLife, elapsed: f64) -> Outcome;
    fn crustacean_storage_life_announce(source: *mut RawLife);
    fn crustacean_storage_life_announced(source: *mut RawLife) -> *mut RawOperation;
    fn crustacean_storage_life_report_serving(source: *mut RawLife, elapsed: f64);
}

struct FlowLife {
    source: NonNull<RawLife>,
    host: FlowHost,
}

impl FlowLife {
    fn raw(&self) -> *mut RawLife {
        self.source.as_ptr()
    }
}

impl Drop for FlowLife {
    fn drop(&mut self) {
        unsafe { crustacean_storage_life_drop(self.raw()) };
    }
}

impl Server for FlowLife {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn open_storage(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_life_open_storage(self.raw()) })
    }

    fn commit_storage(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_life_commit_storage(self.raw()) })
    }

    fn count_commit(&self) {
        unsafe { crustacean_storage_life_count_commit(self.raw()) };
    }

    fn learn_encryption(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_life_learn_encryption(self.raw()) })
    }

    fn register(&self) {
        unsafe { crustacean_storage_life_register(self.raw()) };
    }

    fn serve(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_life_serve(self.raw()) })
    }

    fn abandon(&self) {
        unsafe { crustacean_storage_life_abandon(self.raw()) };
    }

    fn shut_down(&self) {
        unsafe { crustacean_storage_life_shut_down(self.raw()) };
    }

    fn dispose_storage(&self, fault: &Fault) {
        unsafe { crustacean_storage_life_dispose_storage(self.raw(), (*fault).into()) };
    }

    fn close_storage(&self) {
        unsafe { crustacean_storage_life_close_storage(self.raw()) };
    }

    fn report_end(&self, fault: &Fault) {
        unsafe { crustacean_storage_life_report_end(self.raw(), (*fault).into()) };
    }

    fn stop_serving(&self) {
        unsafe { crustacean_storage_life_stop_serving(self.raw()) };
    }

    fn release_requests(&self) {
        unsafe { crustacean_storage_life_release_requests(self.raw()) };
    }
}

impl NewServer for FlowLife {
    fn report(&self, step: Step) {
        unsafe { crustacean_storage_life_report(self.raw(), step as u32) };
    }

    fn create_folders(&self) -> Result<(), Fault> {
        unsafe { crustacean_storage_life_create_folders(self.raw()) }.finished()
    }

    fn origin(&self) -> Origin {
        match unsafe { crustacean_storage_life_is_recruited(self.raw()) } {
            0 => Origin::Seed,
            _ => Origin::Recruit,
        }
    }

    fn accept_requests(&self) {
        unsafe { crustacean_storage_life_accept_requests(self.raw()) };
    }

    fn join(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_life_join(self.raw()) })
    }

    fn adopt_membership(&self) {
        unsafe { crustacean_storage_life_adopt_membership(self.raw()) };
    }

    fn load_tenants(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_life_load_tenants(self.raw()) })
    }

    fn adopt_seed(&self) {
        unsafe { crustacean_storage_life_adopt_seed(self.raw()) };
    }

    fn make_durable(&self) {
        unsafe { crustacean_storage_life_make_durable(self.raw()) };
    }

    fn answer_recruiter(&self) {
        unsafe { crustacean_storage_life_answer_recruiter(self.raw()) };
    }
}

impl KnownServer for FlowLife {
    fn report_restart(&self) {
        unsafe { crustacean_storage_life_report_restart(self.raw()) };
    }

    fn never_belonged(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_life_never_belonged(self.raw()) })
    }

    fn report_disposal(&self) {
        unsafe { crustacean_storage_life_report_disposal(self.raw()) };
    }

    fn recollect(&self) -> Operation<Recollection> {
        started(unsafe { crustacean_storage_life_recollect(self.raw()) })
            .map_ok(|found| match found {
                0 => Recollection::Nothing,
                _ => Recollection::Server,
            })
            .boxed_local()
    }

    fn announce_recovery(&self) {
        unsafe { crustacean_storage_life_announce_recovery(self.raw()) };
    }

    fn adopt_identity(&self, elapsed: f64) -> Result<(), Fault> {
        unsafe { crustacean_storage_life_adopt_identity(self.raw(), elapsed) }.finished()
    }

    fn announce(&self) {
        unsafe { crustacean_storage_life_announce(self.raw()) };
    }

    fn announced(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_life_announced(self.raw()) })
    }

    fn report_serving(&self, elapsed: f64) {
        unsafe { crustacean_storage_life_report_serving(self.raw(), elapsed) };
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_storage_life_run_new(
    source: NonNull<RawLife>,
    server: *const [u64; 2],
    completion: RawCompletion,
) -> u64 {
    completion.run(run_new_server(FlowLife {
        source,
        host: FlowHost {
            id: unsafe { *server },
        },
    }))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_storage_life_run_known(
    source: NonNull<RawLife>,
    server: *const [u64; 2],
    completion: RawCompletion,
) -> u64 {
    completion.run(run_known_server(FlowLife {
        source,
        host: FlowHost {
            id: unsafe { *server },
        },
    }))
}
