use std::ffi::{c_char, c_int, c_void};

use crustacean_native_client::multi_version::Route;

use crate::{
    clients::{function, route},
    cluster::FdbCluster,
    database::FdbDatabase,
    future::{FdbFuture, FdbKey, FdbKeyValue, FdbMappedKeyValue, Notify},
    granules::{
        FdbEncryptionContext, FdbFileDescription, FdbGranuleMutation, FdbGranuleSummary,
        FdbKeyRange, FdbResult, FdbTenantPrefix, GranuleContext,
    },
    tenant::FdbTenant,
    transaction::FdbTransaction,
    versions::{
        Station,
        gate::{self, Layered},
    },
};

macro_rules! guarded {
    ($name:ident $handle:ident $(, $argument:ident)*) => {
        unsafe { gate::$name($handle $(, $argument)*) }
    };
}

macro_rules! asked {
    ($name:ident $handle:ident $(, $argument:ident)*) => {
        unsafe { $handle.layer() }.ask(|api, handle| {
            let call = api.$name?;
            Some(unsafe { call(handle $(, $argument)*) })
        })
    };
}

macro_rules! seen {
    ($name:ident $handle:ident $(, $argument:ident)*) => {
        unsafe { $handle.layer() }.look(|api, handle| {
            let call = api.$name?;
            Some(unsafe { call(handle $(, $argument)*) })
        })
    };
}

macro_rules! judged {
    ($name:ident $handle:ident $(, $argument:ident)*) => {
        unsafe { $handle.layer() }.judge(|api, handle| {
            let call = api.$name?;
            Some(unsafe { call(handle $(, $argument)*) })
        })
    };
}

macro_rules! noted {
    ($name:ident $handle:ident $(, $argument:ident)*) => {
        unsafe { $handle.layer() }.note(|api, handle| {
            if let Some(call) = api.$name {
                unsafe { call(handle $(, $argument)*) };
            }
        })
    };
}

macro_rules! exports {
    ($($module:ident::$name:ident($first:ident: $handle:ty $(, $argument:ident: $kind:ty)* $(,)?) $(-> $output:ty)? => $manner:ident;)*) => {
        #[derive(Clone, Copy)]
        pub struct Api {
            $(pub $name: Option<unsafe extern "C" fn($handle $(, $kind)*) $(-> $output)?>,)*
        }

        impl Api {
            pub const OWN: Self = Self {
                $($name: Some(crate::$module::$name),)*
            };

            pub fn found(find: impl Fn(&str) -> *mut c_void) -> Self {
                Self {
                    $($name: unsafe { function(find(stringify!($name))) },)*
                }
            }
        }

        $(
            #[unsafe(no_mangle)]
            #[allow(unused_unsafe)]
            pub unsafe extern "C" fn $name($first: $handle $(, $argument: $kind)*) $(-> $output)? {
                match route() {
                    Route::Direct => unsafe { crate::$module::$name($first $(, $argument)*) },
                    Route::ThroughLibraries => $manner!($name $first $(, $argument)*),
                }
            }
        )*
    };
}

macro_rules! removed {
    ($($name:ident)*) => {$(
        #[unsafe(no_mangle)]
        pub extern "C" fn $name() {
            eprintln!("REMOVED FDB API FUNCTION");
            std::process::abort()
        }
    )*};
}

removed!(fdb_future_is_error fdb_transaction_get_range_selector);

exports! {
    admin::fdb_database_reboot_worker(
        database: *mut FdbDatabase,
        address: *const u8,
        len: c_int,
        check: c_int,
        duration: c_int,
    ) -> *mut FdbFuture => guarded;
    admin::fdb_database_force_recovery_with_data_loss(
        database: *mut FdbDatabase,
        datacenter: *const u8,
        len: c_int,
    ) -> *mut FdbFuture => asked;
    admin::fdb_database_create_snapshot(
        database: *mut FdbDatabase,
        uid: *const u8,
        uid_len: c_int,
        command: *const u8,
        command_len: c_int,
    ) -> *mut FdbFuture => asked;
    admin::fdb_database_get_main_thread_busyness(database: *mut FdbDatabase) -> f64 => guarded;
    admin::fdb_database_get_server_protocol(
        database: *mut FdbDatabase,
        expected: u64,
    ) -> *mut FdbFuture => guarded;
    admin::fdb_database_create_shared_state(database: *mut FdbDatabase) -> *mut FdbFuture => asked;
    admin::fdb_database_set_shared_state(database: *mut FdbDatabase, state: *mut c_void) => guarded;
    cluster::fdb_create_cluster(path: *const c_char) -> *mut FdbFuture => guarded;
    cluster::fdb_cluster_destroy(cluster: *mut FdbCluster) => guarded;
    cluster::fdb_cluster_set_option(
        cluster: *mut FdbCluster,
        option: c_int,
        value: *const u8,
        len: c_int,
    ) -> c_int => guarded;
    cluster::fdb_cluster_create_database(
        cluster: *mut FdbCluster,
        name: *const u8,
        len: c_int,
    ) -> *mut FdbFuture => guarded;
    cluster::fdb_future_get_cluster(future: *mut FdbFuture, out: *mut *mut FdbCluster) -> c_int => seen;
    cluster::fdb_future_get_database(future: *mut FdbFuture, out: *mut *mut FdbDatabase) -> c_int => guarded;
    database::fdb_create_database(path: *const c_char, out: *mut *mut FdbDatabase) -> c_int => guarded;
    database::fdb_create_database_from_connection_string(
        connection: *const c_char,
        out: *mut *mut FdbDatabase,
    ) -> c_int => guarded;
    database::fdb_database_destroy(database: *mut FdbDatabase) => guarded;
    database::fdb_database_set_option(
        database: *mut FdbDatabase,
        option: c_int,
        value: *const u8,
        len: c_int,
    ) -> c_int => guarded;
    database::fdb_database_create_transaction(
        database: *mut FdbDatabase,
        out: *mut *mut FdbTransaction,
    ) -> c_int => guarded;
    database::fdb_database_get_client_status(database: *mut FdbDatabase) -> *mut FdbFuture => guarded;
    future::fdb_future_cancel(future: *mut FdbFuture) => guarded;
    future::fdb_future_release_memory(future: *mut FdbFuture) => guarded;
    future::fdb_future_destroy(future: *mut FdbFuture) => guarded;
    future::fdb_future_block_until_ready(future: *mut FdbFuture) -> c_int => guarded;
    future::fdb_future_is_ready(future: *mut FdbFuture) -> c_int => guarded;
    future::fdb_future_set_callback(
        future: *mut FdbFuture,
        notify: Notify,
        parameter: *mut c_void,
    ) -> c_int => guarded;
    future::fdb_future_get_error(future: *mut FdbFuture) -> c_int => guarded;
    future::fdb_future_get_int64(future: *mut FdbFuture, out: *mut i64) -> c_int => seen;
    future::fdb_future_get_bool(future: *mut FdbFuture, out: *mut c_int) -> c_int => seen;
    future::fdb_future_get_keyrange_array(
        future: *mut FdbFuture,
        out_ranges: *mut *const FdbKeyRange,
        out_count: *mut c_int,
    ) -> c_int => seen;
    future::fdb_future_get_granule_summary_array(
        future: *mut FdbFuture,
        out_summaries: *mut *const FdbGranuleSummary,
        out_count: *mut c_int,
    ) -> c_int => seen;
    future::fdb_future_readbg_get_descriptions(
        future: *mut FdbFuture,
        out: *mut *const FdbFileDescription,
        desc_count: *mut c_int,
    ) -> c_int => seen;
    future::fdb_future_get_shared_state(
        future: *mut FdbFuture,
        out_shared_state: *mut *mut c_void,
    ) -> c_int => seen;
    future::fdb_future_get_mappedkeyvalue_array(
        future: *mut FdbFuture,
        out_entries: *mut *const FdbMappedKeyValue,
        out_count: *mut c_int,
        out_more: *mut c_int,
    ) -> c_int => seen;
    future::fdb_future_get_uint64(future: *mut FdbFuture, out: *mut u64) -> c_int => seen;
    future::fdb_future_get_double(future: *mut FdbFuture, out: *mut f64) -> c_int => seen;
    future::fdb_future_get_key(
        future: *mut FdbFuture,
        out_key: *mut *const u8,
        out_length: *mut c_int,
    ) -> c_int => seen;
    future::fdb_future_get_value(
        future: *mut FdbFuture,
        out_present: *mut c_int,
        out_value: *mut *const u8,
        out_length: *mut c_int,
    ) -> c_int => seen;
    future::fdb_future_get_keyvalue_array(
        future: *mut FdbFuture,
        out_entries: *mut *const FdbKeyValue,
        out_count: *mut c_int,
        out_more: *mut c_int,
    ) -> c_int => seen;
    future::fdb_future_get_key_array(
        future: *mut FdbFuture,
        out_entries: *mut *const FdbKey,
        out_count: *mut c_int,
    ) -> c_int => seen;
    future::fdb_future_get_string_array(
        future: *mut FdbFuture,
        out_entries: *mut *const *const c_char,
        out_count: *mut c_int,
    ) -> c_int => seen;
    granules::fdb_database_purge_blob_granules(
        database: *mut FdbDatabase,
        begin_key: *const u8,
        begin_key_length: c_int,
        end_key: *const u8,
        end_key_length: c_int,
        purge_version: i64,
        force: c_int,
    ) -> *mut FdbFuture => asked;
    granules::fdb_database_blobbify_range(
        database: *mut FdbDatabase,
        begin_key: *const u8,
        begin_key_length: c_int,
        end_key: *const u8,
        end_key_length: c_int,
    ) -> *mut FdbFuture => asked;
    granules::fdb_database_blobbify_range_blocking(
        database: *mut FdbDatabase,
        begin_key: *const u8,
        begin_key_length: c_int,
        end_key: *const u8,
        end_key_length: c_int,
    ) -> *mut FdbFuture => asked;
    granules::fdb_database_unblobbify_range(
        database: *mut FdbDatabase,
        begin_key: *const u8,
        begin_key_length: c_int,
        end_key: *const u8,
        end_key_length: c_int,
    ) -> *mut FdbFuture => asked;
    granules::fdb_database_list_blobbified_ranges(
        database: *mut FdbDatabase,
        begin_key: *const u8,
        begin_key_length: c_int,
        end_key: *const u8,
        end_key_length: c_int,
        range_limit: c_int,
    ) -> *mut FdbFuture => asked;
    granules::fdb_database_verify_blob_range(
        database: *mut FdbDatabase,
        begin_key: *const u8,
        begin_key_length: c_int,
        end_key: *const u8,
        end_key_length: c_int,
        version: i64,
    ) -> *mut FdbFuture => asked;
    granules::fdb_database_flush_blob_range(
        database: *mut FdbDatabase,
        begin_key: *const u8,
        begin_key_length: c_int,
        end_key: *const u8,
        end_key_length: c_int,
        compact: c_int,
        version: i64,
    ) -> *mut FdbFuture => asked;
    granules::fdb_tenant_purge_blob_granules(
        tenant: *mut FdbTenant,
        begin_key: *const u8,
        begin_key_length: c_int,
        end_key: *const u8,
        end_key_length: c_int,
        purge_version: i64,
        force: c_int,
    ) -> *mut FdbFuture => asked;
    granules::fdb_tenant_blobbify_range(
        tenant: *mut FdbTenant,
        begin_key: *const u8,
        begin_key_length: c_int,
        end_key: *const u8,
        end_key_length: c_int,
    ) -> *mut FdbFuture => asked;
    granules::fdb_tenant_blobbify_range_blocking(
        tenant: *mut FdbTenant,
        begin_key: *const u8,
        begin_key_length: c_int,
        end_key: *const u8,
        end_key_length: c_int,
    ) -> *mut FdbFuture => asked;
    granules::fdb_tenant_unblobbify_range(
        tenant: *mut FdbTenant,
        begin_key: *const u8,
        begin_key_length: c_int,
        end_key: *const u8,
        end_key_length: c_int,
    ) -> *mut FdbFuture => asked;
    granules::fdb_tenant_list_blobbified_ranges(
        tenant: *mut FdbTenant,
        begin_key: *const u8,
        begin_key_length: c_int,
        end_key: *const u8,
        end_key_length: c_int,
        range_limit: c_int,
    ) -> *mut FdbFuture => asked;
    granules::fdb_tenant_verify_blob_range(
        tenant: *mut FdbTenant,
        begin_key: *const u8,
        begin_key_length: c_int,
        end_key: *const u8,
        end_key_length: c_int,
        version: i64,
    ) -> *mut FdbFuture => asked;
    granules::fdb_tenant_flush_blob_range(
        tenant: *mut FdbTenant,
        begin_key: *const u8,
        begin_key_length: c_int,
        end_key: *const u8,
        end_key_length: c_int,
        compact: c_int,
        version: i64,
    ) -> *mut FdbFuture => asked;
    granules::fdb_transaction_get_blob_granule_ranges(
        transaction: *mut FdbTransaction,
        begin_key: *const u8,
        begin_key_length: c_int,
        end_key: *const u8,
        end_key_length: c_int,
        range_limit: c_int,
    ) -> *mut FdbFuture => asked;
    granules::fdb_transaction_summarize_blob_granules(
        transaction: *mut FdbTransaction,
        begin_key: *const u8,
        begin_key_length: c_int,
        end_key: *const u8,
        end_key_length: c_int,
        summary_version: i64,
        range_limit: c_int,
    ) -> *mut FdbFuture => asked;
    granules::fdb_transaction_read_blob_granules_description(
        transaction: *mut FdbTransaction,
        begin_key: *const u8,
        begin_key_length: c_int,
        end_key: *const u8,
        end_key_length: c_int,
        begin_version: i64,
        read_version: i64,
        out_read_version: *mut i64,
    ) -> *mut FdbFuture => guarded;
    granules::fdb_transaction_read_blob_granules_start(
        transaction: *mut FdbTransaction,
        begin_key: *const u8,
        begin_key_length: c_int,
        end_key: *const u8,
        end_key_length: c_int,
        begin_version: i64,
        read_version: i64,
        out_read_version: *mut i64,
    ) -> *mut FdbFuture => asked;
    granules::fdb_database_wait_purge_granules_complete(
        db: *mut FdbDatabase,
        purge_key_name: *const u8,
        purge_key_name_length: c_int,
    ) -> *mut FdbFuture => asked;
    granules::fdb_tenant_wait_purge_granules_complete(
        db: *mut FdbTenant,
        purge_key_name: *const u8,
        purge_key_name_length: c_int,
    ) -> *mut FdbFuture => asked;
    granules::fdb_transaction_read_blob_granules(
        tr: *mut FdbTransaction,
        begin_key_name: *const u8,
        begin_key_name_length: c_int,
        end_key_name: *const u8,
        end_key_name_length: c_int,
        begin_version: i64,
        read_version: i64,
        granule_context: GranuleContext,
    ) -> *mut FdbResult => guarded;
    granules::fdb_transaction_read_blob_granules_finish(
        transaction: *mut FdbTransaction,
        future: *mut FdbFuture,
        begin_key: *const u8,
        begin_key_length: c_int,
        end_key: *const u8,
        end_key_length: c_int,
        begin_version: i64,
        read_version: i64,
        granule_context: *mut GranuleContext,
    ) -> *mut FdbResult => guarded;
    granules::fdb_readbg_parse_snapshot_file(
        file_data: *const u8,
        file_len: c_int,
        tenant_prefix: *const FdbTenantPrefix,
        encryption_ctx: *const FdbEncryptionContext,
    ) -> *mut FdbResult => guarded;
    granules::fdb_readbg_parse_delta_file(
        file_data: *const u8,
        file_len: c_int,
        tenant_prefix: *const FdbTenantPrefix,
        encryption_ctx: *const FdbEncryptionContext,
    ) -> *mut FdbResult => guarded;
    granules::fdb_result_destroy(result: *mut FdbResult) => guarded;
    granules::fdb_result_get_keyvalue_array(
        result: *mut FdbResult,
        out_kv: *mut *const FdbKeyValue,
        out_count: *mut c_int,
        out_more: *mut c_int,
    ) -> c_int => guarded;
    granules::fdb_result_get_bg_mutations_array(
        result: *mut FdbResult,
        out_mutations: *mut *const FdbGranuleMutation,
        out_count: *mut c_int,
    ) -> c_int => guarded;
    tenant::fdb_database_open_tenant(
        database: *mut FdbDatabase,
        name: *const u8,
        len: c_int,
        out: *mut *mut FdbTenant,
    ) -> c_int => guarded;
    tenant::fdb_tenant_destroy(tenant: *mut FdbTenant) => guarded;
    tenant::fdb_tenant_create_transaction(
        tenant: *mut FdbTenant,
        out: *mut *mut FdbTransaction,
    ) -> c_int => guarded;
    tenant::fdb_tenant_get_id(tenant: *mut FdbTenant) -> *mut FdbFuture => asked;
    transaction::fdb_transaction_destroy(transaction: *mut FdbTransaction) => guarded;
    transaction::fdb_transaction_cancel(transaction: *mut FdbTransaction) => noted;
    transaction::fdb_transaction_reset(transaction: *mut FdbTransaction) => guarded;
    transaction::fdb_transaction_set_option(
        transaction: *mut FdbTransaction,
        option: c_int,
        value: *const u8,
        len: c_int,
    ) -> c_int => guarded;
    transaction::fdb_transaction_set_read_version(transaction: *mut FdbTransaction, version: i64) => noted;
    transaction::fdb_transaction_get_read_version(transaction: *mut FdbTransaction) -> *mut FdbFuture => asked;
    transaction::fdb_transaction_get(
        transaction: *mut FdbTransaction,
        key: *const u8,
        len: c_int,
        snapshot: c_int,
    ) -> *mut FdbFuture => asked;
    transaction::fdb_transaction_get_key(
        transaction: *mut FdbTransaction,
        key: *const u8,
        len: c_int,
        or_equal: c_int,
        offset: c_int,
        snapshot: c_int,
    ) -> *mut FdbFuture => asked;
    transaction::fdb_transaction_get_range(
        transaction: *mut FdbTransaction,
        begin: *const u8,
        begin_len: c_int,
        begin_or_equal: c_int,
        begin_offset: c_int,
        end: *const u8,
        end_len: c_int,
        end_or_equal: c_int,
        end_offset: c_int,
        limit: c_int,
        target_bytes: c_int,
        mode: c_int,
        iteration: c_int,
        snapshot: c_int,
        reverse: c_int,
    ) -> *mut FdbFuture => asked;
    transaction::fdb_transaction_get_mapped_range(
        transaction: *mut FdbTransaction,
        begin: *const u8,
        begin_len: c_int,
        begin_or_equal: c_int,
        begin_offset: c_int,
        end: *const u8,
        end_len: c_int,
        end_or_equal: c_int,
        end_offset: c_int,
        mapper: *const u8,
        mapper_len: c_int,
        limit: c_int,
        target_bytes: c_int,
        mode: c_int,
        iteration: c_int,
        snapshot: c_int,
        reverse: c_int,
    ) -> *mut FdbFuture => asked;
    transaction::fdb_transaction_get_addresses_for_key(
        transaction: *mut FdbTransaction,
        key: *const u8,
        len: c_int,
    ) -> *mut FdbFuture => asked;
    transaction::fdb_transaction_set(
        transaction: *mut FdbTransaction,
        key: *const u8,
        key_len: c_int,
        value: *const u8,
        value_len: c_int,
    ) => noted;
    transaction::fdb_transaction_atomic_op(
        transaction: *mut FdbTransaction,
        key: *const u8,
        key_len: c_int,
        operand: *const u8,
        operand_len: c_int,
        operation: c_int,
    ) => noted;
    transaction::fdb_transaction_clear(transaction: *mut FdbTransaction, key: *const u8, len: c_int) => noted;
    transaction::fdb_transaction_clear_range(
        transaction: *mut FdbTransaction,
        begin: *const u8,
        begin_len: c_int,
        end: *const u8,
        end_len: c_int,
    ) => noted;
    transaction::fdb_transaction_watch(
        transaction: *mut FdbTransaction,
        key: *const u8,
        len: c_int,
    ) -> *mut FdbFuture => asked;
    transaction::fdb_transaction_commit(transaction: *mut FdbTransaction) -> *mut FdbFuture => asked;
    transaction::fdb_transaction_get_committed_version(
        transaction: *mut FdbTransaction,
        out: *mut i64,
    ) -> c_int => guarded;
    transaction::fdb_transaction_get_approximate_size(
        transaction: *mut FdbTransaction,
    ) -> *mut FdbFuture => asked;
    transaction::fdb_transaction_get_total_cost(transaction: *mut FdbTransaction) -> *mut FdbFuture => asked;
    transaction::fdb_transaction_get_tag_throttled_duration(
        transaction: *mut FdbTransaction,
    ) -> *mut FdbFuture => asked;
    transaction::fdb_transaction_get_versionstamp(transaction: *mut FdbTransaction) -> *mut FdbFuture => asked;
    transaction::fdb_transaction_on_error(
        transaction: *mut FdbTransaction,
        error: c_int,
    ) -> *mut FdbFuture => guarded;
    transaction::fdb_transaction_add_conflict_range(
        transaction: *mut FdbTransaction,
        begin: *const u8,
        begin_len: c_int,
        end: *const u8,
        end_len: c_int,
        kind: c_int,
    ) -> c_int => judged;
    transaction::fdb_transaction_get_estimated_range_size_bytes(
        transaction: *mut FdbTransaction,
        begin: *const u8,
        begin_len: c_int,
        end: *const u8,
        end_len: c_int,
    ) -> *mut FdbFuture => asked;
    transaction::fdb_transaction_get_range_split_points(
        transaction: *mut FdbTransaction,
        begin: *const u8,
        begin_len: c_int,
        end: *const u8,
        end_len: c_int,
        chunk: i64,
    ) -> *mut FdbFuture => asked;
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn fdb_future_get_version(future: *mut FdbFuture, out: *mut i64) -> c_int {
    unsafe { fdb_future_get_int64(future, out) }
}
