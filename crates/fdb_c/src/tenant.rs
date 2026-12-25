use std::{ffi::c_int, sync::Arc};

use crustacean_client::{database::Database, tenant::Tenant, transaction::Transaction};

use crate::{
    convert::bytes,
    future::{FdbFuture, Value, launch},
};

pub struct FdbTenant {
    database: Database,
    tenant: Arc<Tenant>,
}

pub unsafe extern "C" fn fdb_database_open_tenant(
    database: *mut Database,
    name: *const u8,
    len: c_int,
    out: *mut *mut FdbTenant,
) -> c_int {
    unsafe {
        *out = Box::into_raw(Box::new(FdbTenant {
            database: (*database).clone(),
            tenant: Arc::new(Tenant::new(bytes(name, len))),
        }));
    }
    0
}

pub unsafe extern "C" fn fdb_tenant_destroy(tenant: *mut FdbTenant) {
    match tenant.is_null() {
        true => (),
        false => drop(unsafe { Box::from_raw(tenant) }),
    }
}

pub unsafe extern "C" fn fdb_tenant_create_transaction(
    tenant: *mut FdbTenant,
    out: *mut *mut Transaction,
) -> c_int {
    let tenant = unsafe { &*tenant };
    let transaction = tenant.database.tenant_transaction(tenant.tenant.clone());
    unsafe { *out = Box::into_raw(Box::new(transaction)) };
    0
}

pub unsafe extern "C" fn fdb_tenant_get_id(tenant: *mut FdbTenant) -> *mut FdbFuture {
    let tenant = unsafe { &*tenant };
    let (database, tenant) = (tenant.database.clone(), tenant.tenant.clone());
    launch(async move { tenant.id(&database).await.map(|id| Value::Int64(id.0)) })
}
