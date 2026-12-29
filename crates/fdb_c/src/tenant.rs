use std::{ffi::c_int, rc::Rc};

use bytes::Bytes;
use crustacean_backup::database::Dialect;
use crustacean_core::error::ErrorCode;
use crustacean_native_database::{tenant::NativeTenant, transaction::NativeTransaction};
use crustacean_runtime::{fault::Fault, host::Operation};
use futures::{FutureExt, future::ready};

use crate::{
    convert::bytes,
    database::{FdbDatabase, Hall},
    future::{FdbFuture, Value, launch},
    seats::Remote,
    transaction::{FdbTransaction, Table},
};

pub struct FdbTenant(Remote<Booth>);

pub struct Booth(Result<NativeTenant, Fault>);

impl Booth {
    fn open(hall: Option<Rc<Hall>>, name: Bytes) -> Self {
        let missing = Fault::genuine(ErrorCode::OPERATION_CANCELLED);
        let hall = hall.ok_or(missing);
        let database = hall.and_then(|hall| hall.admitted().cloned());
        Self(database.map(|database| NativeTenant::open(&database, name)))
    }

    fn table(&self) -> Table {
        let Self(tenant) = self;
        Table::from(tenant.as_ref().map_err(|fault| *fault).map(|tenant| {
            let dialect = Dialect::ReadsItsWrites;
            NativeTransaction::begin_in(tenant.database(), dialect, Some(tenant.clone()))
        }))
    }
}

impl FdbTenant {
    pub fn inquire(
        &self,
        question: impl FnOnce(&NativeTenant) -> Operation<Value> + Send + 'static,
    ) -> *mut FdbFuture {
        launch(&self.0, |Booth(tenant)| match tenant {
            Ok(tenant) => question(tenant),
            Err(fault) => ready(Err(*fault)).boxed_local(),
        })
    }
}

pub unsafe extern "C" fn fdb_database_open_tenant(
    database: *mut FdbDatabase,
    name: *const u8,
    len: c_int,
    out: *mut *mut FdbTenant,
) -> c_int {
    unsafe {
        let (FdbDatabase(hall), name) = ((*database).clone(), bytes(name, len));
        let booth = Remote::seat(move || Booth::open(hall.here(), name));
        *out = Box::into_raw(Box::new(FdbTenant(booth)));
    }
    0
}

pub unsafe extern "C" fn fdb_tenant_destroy(tenant: *mut FdbTenant) {
    if !tenant.is_null() {
        drop(unsafe { Box::from_raw(tenant) });
    }
}

pub unsafe extern "C" fn fdb_tenant_create_transaction(
    tenant: *mut FdbTenant,
    out: *mut *mut FdbTransaction,
) -> c_int {
    let FdbTenant(booth) = unsafe { &*tenant };
    let booth = booth.clone();
    let transaction = FdbTransaction::with(move || booth.here().map(|booth| booth.table()));
    unsafe { *out = Box::into_raw(Box::new(transaction)) };
    0
}

pub unsafe extern "C" fn fdb_tenant_get_id(tenant: *mut FdbTenant) -> *mut FdbFuture {
    let FdbTenant(booth) = unsafe { &*tenant };
    launch(booth, |Booth(tenant)| {
        let tenant = tenant.clone();
        async move { tenant?.id().await.map(Value::Int64) }.boxed_local()
    })
}
