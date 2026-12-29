use std::ffi::{c_int, c_void};

use crustacean_core::error::ErrorCode;

use crate::{
    database::FdbDatabase,
    future::{FdbFuture, FdbKeyValue, ready},
    tenant::FdbTenant,
    transaction::FdbTransaction,
};

pub struct FdbResult(ErrorCode);

#[repr(C)]
pub struct GranuleContext {
    user: *mut c_void,
    start_load: *const c_void,
    get_load: *const c_void,
    free_load: *const c_void,
    skip_materialization: c_int,
    parallelism: c_int,
}

fn unsupported() -> *mut FdbFuture {
    ready(Err(ErrorCode::UNSUPPORTED_OPERATION))
}

fn unsupported_result() -> *mut FdbResult {
    Box::into_raw(Box::new(FdbResult(ErrorCode::UNSUPPORTED_OPERATION)))
}

macro_rules! unsupported_range_calls {
    ($($name:ident($handle:ty $(, $extra:ty)*);)*) => {
        $(
            pub unsafe extern "C" fn $name(
                _: *mut $handle,
                _: *const u8,
                _: c_int,
                _: *const u8,
                _: c_int,
                $(_: $extra,)*
            ) -> *mut FdbFuture {
                unsupported()
            }
        )*
    };
}

unsupported_range_calls! {
    fdb_database_purge_blob_granules(FdbDatabase, i64, c_int);
    fdb_database_blobbify_range(FdbDatabase);
    fdb_database_blobbify_range_blocking(FdbDatabase);
    fdb_database_unblobbify_range(FdbDatabase);
    fdb_database_list_blobbified_ranges(FdbDatabase, c_int);
    fdb_database_verify_blob_range(FdbDatabase, i64);
    fdb_database_flush_blob_range(FdbDatabase, c_int, i64);
    fdb_tenant_purge_blob_granules(FdbTenant, i64, c_int);
    fdb_tenant_blobbify_range(FdbTenant);
    fdb_tenant_blobbify_range_blocking(FdbTenant);
    fdb_tenant_unblobbify_range(FdbTenant);
    fdb_tenant_list_blobbified_ranges(FdbTenant, c_int);
    fdb_tenant_verify_blob_range(FdbTenant, i64);
    fdb_tenant_flush_blob_range(FdbTenant, c_int, i64);
    fdb_transaction_get_blob_granule_ranges(FdbTransaction, c_int);
    fdb_transaction_summarize_blob_granules(FdbTransaction, i64, c_int);
    fdb_transaction_read_blob_granules_description(FdbTransaction, i64, i64, *mut i64);
    fdb_transaction_read_blob_granules_start(FdbTransaction, i64, i64, *mut i64);
}

pub unsafe extern "C" fn fdb_database_wait_purge_granules_complete(
    _: *mut FdbDatabase,
    _: *const u8,
    _: c_int,
) -> *mut FdbFuture {
    unsupported()
}

pub unsafe extern "C" fn fdb_tenant_wait_purge_granules_complete(
    _: *mut FdbTenant,
    _: *const u8,
    _: c_int,
) -> *mut FdbFuture {
    unsupported()
}

pub unsafe extern "C" fn fdb_transaction_read_blob_granules(
    _: *mut FdbTransaction,
    _: *const u8,
    _: c_int,
    _: *const u8,
    _: c_int,
    _: i64,
    _: i64,
    _: GranuleContext,
) -> *mut FdbResult {
    unsupported_result()
}

pub unsafe extern "C" fn fdb_transaction_read_blob_granules_finish(
    _: *mut FdbTransaction,
    _: *mut FdbFuture,
    _: *const u8,
    _: c_int,
    _: *const u8,
    _: c_int,
    _: i64,
    _: i64,
    _: *mut GranuleContext,
) -> *mut FdbResult {
    unsupported_result()
}

pub unsafe extern "C" fn fdb_readbg_parse_snapshot_file(
    _: *const u8,
    _: c_int,
    _: *const c_void,
    _: *const c_void,
) -> *mut FdbResult {
    unsupported_result()
}

pub unsafe extern "C" fn fdb_readbg_parse_delta_file(
    _: *const u8,
    _: c_int,
    _: *const c_void,
    _: *const c_void,
) -> *mut FdbResult {
    unsupported_result()
}

pub unsafe extern "C" fn fdb_result_destroy(result: *mut FdbResult) {
    match result.is_null() {
        true => (),
        false => drop(unsafe { Box::from_raw(result) }),
    }
}

pub unsafe extern "C" fn fdb_result_get_keyvalue_array(
    result: *mut FdbResult,
    _: *mut *const FdbKeyValue,
    _: *mut c_int,
    _: *mut c_int,
) -> c_int {
    unsafe { &*result }.0.0
}

pub unsafe extern "C" fn fdb_result_get_bg_mutations_array(
    result: *mut FdbResult,
    _: *mut *const c_void,
    _: *mut c_int,
) -> c_int {
    unsafe { &*result }.0.0
}
