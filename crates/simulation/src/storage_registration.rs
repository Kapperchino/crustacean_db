use std::ptr::NonNull;

use crustacean_exported::exported;
use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_storage_server::registration::{
    History, Kind, LogFolder, Membership, Outcast, Registrar, TenantLoader, Transactor,
    await_removal, clean_logs, load_tenants, register,
};
use futures::{FutureExt, TryFutureExt};

use crate::{
    flow::{Outcome, RawCompletion, RawOperation, finished, started},
    host::FlowHost,
};

#[repr(C)]
pub struct RawRegistrar {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_storage_registrar_drop(source: *mut RawRegistrar);
    fn crustacean_storage_registrar_recover(
        source: *mut RawRegistrar,
        fault: Outcome,
    ) -> *mut RawOperation;
    fn crustacean_storage_registrar_admission(source: *mut RawRegistrar) -> *mut RawOperation;
    fn crustacean_storage_registrar_accept_requests(source: *mut RawRegistrar);
    fn crustacean_storage_registrar_refuse_requests(source: *mut RawRegistrar);
    fn crustacean_storage_registrar_prepare(source: *mut RawRegistrar) -> Outcome;
    fn crustacean_storage_registrar_is_testing(source: *mut RawRegistrar) -> u32;
    fn crustacean_storage_registrar_learn_encryption(
        source: *mut RawRegistrar,
    ) -> *mut RawOperation;
    fn crustacean_storage_registrar_open(source: *mut RawRegistrar);
    fn crustacean_storage_registrar_follow_proxies(source: *mut RawRegistrar);
    fn crustacean_storage_registrar_proxies_changed(source: *mut RawRegistrar)
    -> *mut RawOperation;
    fn crustacean_storage_registrar_ask(source: *mut RawRegistrar) -> *mut RawOperation;
    fn crustacean_storage_registrar_check_encryption(source: *mut RawRegistrar) -> Outcome;
    fn crustacean_storage_registrar_propose(source: *mut RawRegistrar) -> Outcome;
    fn crustacean_storage_registrar_commit(source: *mut RawRegistrar) -> *mut RawOperation;
    fn crustacean_storage_registrar_adopt(source: *mut RawRegistrar) -> u32;
    fn crustacean_storage_registrar_report_restart(source: *mut RawRegistrar);
    fn crustacean_storage_registrar_read_pair_tag(source: *mut RawRegistrar) -> *mut RawOperation;
    fn crustacean_storage_registrar_propose_testing(source: *mut RawRegistrar) -> Outcome;
    fn crustacean_storage_registrar_adopt_pair_tag(source: *mut RawRegistrar);
}

struct FlowRegistrar {
    source: NonNull<RawRegistrar>,
    host: FlowHost,
}

impl FlowRegistrar {
    fn raw(&self) -> *mut RawRegistrar {
        self.source.as_ptr()
    }
}

impl Drop for FlowRegistrar {
    fn drop(&mut self) {
        unsafe { crustacean_storage_registrar_drop(self.raw()) };
    }
}

impl Transactor for FlowRegistrar {
    fn recover(&self, fault: Fault) -> Operation<()> {
        finished(unsafe { crustacean_storage_registrar_recover(self.raw(), fault.into()) })
    }
}

impl Registrar for FlowRegistrar {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn admission(&self) -> Option<Operation<()>> {
        let operation = unsafe { crustacean_storage_registrar_admission(self.raw()) };
        (!operation.is_null()).then(|| finished(operation))
    }

    fn accept_requests(&self) {
        unsafe { crustacean_storage_registrar_accept_requests(self.raw()) };
    }

    fn refuse_requests(&self) {
        unsafe { crustacean_storage_registrar_refuse_requests(self.raw()) };
    }

    fn kind(&self) -> Result<Kind, Fault> {
        unsafe { crustacean_storage_registrar_prepare(self.raw()) }.finished()?;
        Ok(
            match unsafe { crustacean_storage_registrar_is_testing(self.raw()) } {
                0 => Kind::Regular,
                _ => Kind::Testing,
            },
        )
    }

    fn learn_encryption(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_registrar_learn_encryption(self.raw()) })
    }

    fn open(&self) {
        unsafe { crustacean_storage_registrar_open(self.raw()) };
    }

    fn follow_proxies(&self) {
        unsafe { crustacean_storage_registrar_follow_proxies(self.raw()) };
    }

    fn proxies_changed(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_registrar_proxies_changed(self.raw()) })
    }

    fn ask(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_registrar_ask(self.raw()) })
    }

    fn check_encryption(&self) -> Result<(), Fault> {
        unsafe { crustacean_storage_registrar_check_encryption(self.raw()) }.finished()
    }

    fn propose(&self) -> Result<(), Fault> {
        unsafe { crustacean_storage_registrar_propose(self.raw()) }.finished()
    }

    fn commit(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_registrar_commit(self.raw()) })
    }

    fn adopt(&self) -> History {
        match unsafe { crustacean_storage_registrar_adopt(self.raw()) } {
            0 => History::Empty,
            _ => History::Moved,
        }
    }

    fn report_restart(&self) {
        unsafe { crustacean_storage_registrar_report_restart(self.raw()) };
    }

    fn read_pair_tag(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_registrar_read_pair_tag(self.raw()) })
    }

    fn propose_testing(&self) -> Result<(), Fault> {
        unsafe { crustacean_storage_registrar_propose_testing(self.raw()) }.finished()
    }

    fn adopt_pair_tag(&self) {
        unsafe { crustacean_storage_registrar_adopt_pair_tag(self.raw()) };
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_storage_registrar_run(
    source: NonNull<RawRegistrar>,
    server: *const [u64; 2],
    completion: RawCompletion,
) -> u64 {
    completion.run(register(FlowRegistrar {
        source,
        host: FlowHost {
            id: unsafe { *server },
        },
    }))
}

#[repr(C)]
pub struct RawTenantLoader {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_storage_tenant_loader_drop(source: *mut RawTenantLoader);
    fn crustacean_storage_tenant_loader_recover(
        source: *mut RawTenantLoader,
        fault: Outcome,
    ) -> *mut RawOperation;
    fn crustacean_storage_tenant_loader_read_version(
        source: *mut RawTenantLoader,
    ) -> *mut RawOperation;
    fn crustacean_storage_tenant_loader_read_tenants(
        source: *mut RawTenantLoader,
    ) -> *mut RawOperation;
    fn crustacean_storage_tenant_loader_adopt(source: *mut RawTenantLoader) -> Outcome;
}

struct FlowTenantLoader {
    source: NonNull<RawTenantLoader>,
}

impl FlowTenantLoader {
    fn raw(&self) -> *mut RawTenantLoader {
        self.source.as_ptr()
    }
}

impl Drop for FlowTenantLoader {
    fn drop(&mut self) {
        unsafe { crustacean_storage_tenant_loader_drop(self.raw()) };
    }
}

impl Transactor for FlowTenantLoader {
    fn recover(&self, fault: Fault) -> Operation<()> {
        finished(unsafe { crustacean_storage_tenant_loader_recover(self.raw(), fault.into()) })
    }
}

impl TenantLoader for FlowTenantLoader {
    fn read_version(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_tenant_loader_read_version(self.raw()) })
    }

    fn read_tenants(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_tenant_loader_read_tenants(self.raw()) })
    }

    fn adopt(&self) -> Result<(), Fault> {
        unsafe { crustacean_storage_tenant_loader_adopt(self.raw()) }.finished()
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_storage_tenant_loader_run(
    source: NonNull<RawTenantLoader>,
    completion: RawCompletion,
) -> u64 {
    completion.run(load_tenants(FlowTenantLoader { source }))
}

#[repr(C)]
pub struct RawOutcast {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_storage_outcast_drop(source: *mut RawOutcast);
    fn crustacean_storage_outcast_recover(
        source: *mut RawOutcast,
        fault: Outcome,
    ) -> *mut RawOperation;
    fn crustacean_storage_outcast_membership(source: *mut RawOutcast) -> *mut RawOperation;
    fn crustacean_storage_outcast_retry_delay(source: *mut RawOutcast) -> f64;
    fn crustacean_storage_outcast_retry(source: *mut RawOutcast, attempt: i32);
    fn crustacean_storage_outcast_report_failure(source: *mut RawOutcast, fault: Outcome);
}

struct FlowOutcast {
    source: NonNull<RawOutcast>,
    host: FlowHost,
}

impl FlowOutcast {
    fn raw(&self) -> *mut RawOutcast {
        self.source.as_ptr()
    }
}

impl Drop for FlowOutcast {
    fn drop(&mut self) {
        unsafe { crustacean_storage_outcast_drop(self.raw()) };
    }
}

impl Transactor for FlowOutcast {
    fn recover(&self, fault: Fault) -> Operation<()> {
        finished(unsafe { crustacean_storage_outcast_recover(self.raw(), fault.into()) })
    }
}

impl Outcast for FlowOutcast {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn membership(&self) -> Operation<Membership> {
        started(unsafe { crustacean_storage_outcast_membership(self.raw()) })
            .map_ok(|gone| match gone {
                0 => Membership::Possible,
                _ => Membership::Gone,
            })
            .boxed_local()
    }

    fn retry_delay(&self) -> f64 {
        unsafe { crustacean_storage_outcast_retry_delay(self.raw()) }
    }

    fn retry(&self, attempt: i32) {
        unsafe { crustacean_storage_outcast_retry(self.raw(), attempt) };
    }

    fn report_failure(&self, fault: &Fault) {
        unsafe { crustacean_storage_outcast_report_failure(self.raw(), (*fault).into()) };
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_storage_outcast_run(
    source: NonNull<RawOutcast>,
    server: *const [u64; 2],
    completion: RawCompletion,
) -> u64 {
    completion.run(await_removal(FlowOutcast {
        source,
        host: FlowHost {
            id: unsafe { *server },
        },
    }))
}

#[repr(C)]
pub struct RawLogFolder {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_storage_log_folder_drop(source: *mut RawLogFolder);
    fn crustacean_storage_log_folder_interval(source: *mut RawLogFolder) -> f64;
    fn crustacean_storage_log_folder_clean(source: *mut RawLogFolder) -> Outcome;
    fn crustacean_storage_log_folder_report_failure(source: *mut RawLogFolder, fault: Outcome);
}

struct FlowLogFolder {
    source: NonNull<RawLogFolder>,
    host: FlowHost,
}

impl FlowLogFolder {
    fn raw(&self) -> *mut RawLogFolder {
        self.source.as_ptr()
    }
}

impl Drop for FlowLogFolder {
    fn drop(&mut self) {
        unsafe { crustacean_storage_log_folder_drop(self.raw()) };
    }
}

impl LogFolder for FlowLogFolder {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn interval(&self) -> f64 {
        unsafe { crustacean_storage_log_folder_interval(self.raw()) }
    }

    fn clean(&self) -> Result<(), Fault> {
        unsafe { crustacean_storage_log_folder_clean(self.raw()) }.finished()
    }

    fn report_failure(&self, fault: &Fault) {
        unsafe { crustacean_storage_log_folder_report_failure(self.raw(), (*fault).into()) };
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_storage_log_folder_run(
    source: NonNull<RawLogFolder>,
    server: *const [u64; 2],
    completion: RawCompletion,
) -> u64 {
    completion.run(clean_logs(FlowLogFolder {
        source,
        host: FlowHost {
            id: unsafe { *server },
        },
    }))
}
