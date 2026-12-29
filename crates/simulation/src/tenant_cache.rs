use std::{ffi::c_void, rc::Rc};

use bytes::Bytes;
use crustacean_backup::database::Dialect;
use crustacean_exported::exported;
use crustacean_runtime::host::Hosted;
use crustacean_tenancy::cache::{
    registrar::{Precinct, Registrar, Rhythm},
    roll::{Entrant, Novelty},
};

use crate::{
    database::{self, FlowTransaction, RawTransaction},
    flow::RawCompletion,
    host::FlowHost,
    memory::Items,
};

type RawPrecinct = c_void;

unsafe extern "C-unwind" {
    fn crustacean_tenant_cache_host_close(precinct: *mut RawPrecinct);
    fn crustacean_tenant_cache_host_rhythm() -> Rhythm;
    fn crustacean_tenant_cache_host_begin(
        precinct: *mut RawPrecinct,
        dialect: Dialect,
    ) -> *mut RawTransaction;
    fn crustacean_tenant_cache_host_begin_in(
        precinct: *mut RawPrecinct,
        tenant: i64,
    ) -> *mut RawTransaction;
    fn crustacean_tenant_cache_host_welcome(precinct: *mut RawPrecinct, prefix: Items<u8>);
}

#[repr(C)]
pub struct RawEntrant {
    id: i64,
    group: Option<&'static Items<u8>>,
}

impl RawEntrant {
    unsafe fn received(&self) -> Entrant {
        Entrant {
            id: self.id,
            group: self.group.map(|group| unsafe { group.to_bytes() }),
        }
    }
}

struct Opened(*mut RawPrecinct);

impl Drop for Opened {
    fn drop(&mut self) {
        unsafe { crustacean_tenant_cache_host_close(self.0) };
    }
}

#[derive(Clone)]
pub struct FlowPrecinct {
    host: FlowHost,
    opened: Rc<Opened>,
}

impl FlowPrecinct {
    fn raw(&self) -> *mut RawPrecinct {
        self.opened.0
    }
}

impl Hosted for FlowPrecinct {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }
}

impl Precinct for FlowPrecinct {
    type Transaction = FlowTransaction;

    fn id(&self) -> [u64; 2] {
        self.host.id
    }

    fn rhythm(&self) -> Rhythm {
        unsafe { crustacean_tenant_cache_host_rhythm() }
    }

    fn begin(&self, dialect: Dialect) -> FlowTransaction {
        FlowTransaction::received(unsafe {
            crustacean_tenant_cache_host_begin(self.raw(), dialect)
        })
    }

    fn begin_untraced(&self, dialect: Dialect) -> FlowTransaction {
        self.begin(dialect).untraced()
    }

    fn discard_unbound(&self, dialect: Dialect) {
        database::discard_unbound(dialect);
    }

    fn begin_in(&self, tenant: i64) -> FlowTransaction {
        FlowTransaction::received(unsafe {
            crustacean_tenant_cache_host_begin_in(self.raw(), tenant)
        })
        .untraced()
    }

    fn welcome(&self, prefix: &Bytes) {
        unsafe { crustacean_tenant_cache_host_welcome(self.raw(), Items::from(prefix.as_ref())) };
    }
}

type FlowRegistrar = Registrar<FlowPrecinct>;

#[exported]
pub unsafe extern "C-unwind" fn crustacean_tenant_cache_open(
    precinct: *mut RawPrecinct,
    first: u64,
    second: u64,
    generation: u64,
) -> *mut FlowRegistrar {
    let precinct = FlowPrecinct {
        host: FlowHost {
            id: [first, second],
        },
        opened: Rc::new(Opened(precinct)),
    };
    Box::into_raw(Box::new(Registrar::new(precinct, generation)))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_tenant_cache_close(registrar: *mut FlowRegistrar) {
    drop(unsafe { Box::from_raw(registrar) });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_tenant_cache_build(
    registrar: &FlowRegistrar,
    completion: RawCompletion,
) -> u64 {
    completion.run(registrar.clone().build())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_tenant_cache_watch_tenants(
    registrar: &FlowRegistrar,
    completion: RawCompletion,
) -> u64 {
    completion.run(registrar.clone().watch_tenants())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_tenant_cache_watch_usage(
    registrar: &FlowRegistrar,
    completion: RawCompletion,
) -> u64 {
    completion.run(registrar.clone().watch_usage())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_tenant_cache_watch_quotas(
    registrar: &FlowRegistrar,
    completion: RawCompletion,
) -> u64 {
    completion.run(registrar.clone().watch_quotas())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_tenant_cache_enter(
    registrar: &FlowRegistrar,
    entrant: RawEntrant,
) {
    let entered = registrar.roll().enter(&unsafe { entrant.received() });
    entered.expect("a tenant enters the cache once");
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_tenant_cache_meet(
    registrar: &FlowRegistrar,
    entrant: RawEntrant,
) -> i32 {
    let met = registrar.roll().meet(&unsafe { entrant.received() });
    i32::from(met.expect("an unknown tenant can enter the cache") == Novelty::New)
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_tenant_cache_start_sweep(registrar: &FlowRegistrar) {
    registrar.roll().start_sweep();
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_tenant_cache_finish_sweep(
    registrar: &FlowRegistrar,
) -> usize {
    registrar.roll().finish_sweep()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_tenant_cache_owner(
    registrar: &FlowRegistrar,
    key: Items<u8>,
    owner: &mut i64,
) -> i32 {
    let found = registrar.roll().owner(unsafe { key.as_slice() });
    found.iter().for_each(|id| *owner = *id);
    i32::from(found.is_some())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_tenant_cache_over_quota(
    registrar: &FlowRegistrar,
    context: *mut c_void,
    visit: extern "C-unwind" fn(*mut c_void, i64),
) {
    let tenants = registrar.roll().over_quota();
    tenants.iter().for_each(|tenant| visit(context, *tenant));
}
