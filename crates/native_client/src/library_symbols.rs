#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Need {
    Since(i32),
    Before(i32),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Symbol {
    pub name: &'static str,
    need: Need,
}

impl Symbol {
    pub fn is_required(&self, api_version: i32) -> bool {
        match self.need {
            Need::Since(first) => api_version >= first,
            Need::Before(end) => api_version < end,
        }
    }
}

const fn since(first: i32, name: &'static str) -> Symbol {
    Symbol {
        name,
        need: Need::Since(first),
    }
}

const fn before(end: i32, name: &'static str) -> Symbol {
    Symbol {
        name,
        need: Need::Before(end),
    }
}

pub const SYMBOLS: [Symbol; 95] = [
    since(0, "fdb_select_api_version_impl"),
    since(410, "fdb_get_client_version"),
    since(720, "fdb_use_future_protocol_version"),
    since(0, "fdb_network_set_option"),
    since(0, "fdb_setup_network"),
    since(0, "fdb_run_network"),
    since(0, "fdb_stop_network"),
    since(610, "fdb_create_database"),
    since(720, "fdb_create_database_from_connection_string"),
    since(710, "fdb_database_open_tenant"),
    since(0, "fdb_database_create_transaction"),
    since(0, "fdb_database_set_option"),
    since(0, "fdb_database_destroy"),
    since(700, "fdb_database_reboot_worker"),
    since(700, "fdb_database_force_recovery_with_data_loss"),
    since(700, "fdb_database_create_snapshot"),
    since(710, "fdb_database_create_shared_state"),
    since(710, "fdb_database_set_shared_state"),
    since(700, "fdb_database_get_main_thread_busyness"),
    since(700, "fdb_database_get_server_protocol"),
    since(710, "fdb_database_purge_blob_granules"),
    since(710, "fdb_database_wait_purge_granules_complete"),
    since(720, "fdb_database_blobbify_range"),
    since(720, "fdb_database_blobbify_range_blocking"),
    since(720, "fdb_database_unblobbify_range"),
    since(720, "fdb_database_list_blobbified_ranges"),
    since(720, "fdb_database_verify_blob_range"),
    since(720, "fdb_database_flush_blob_range"),
    since(730, "fdb_database_get_client_status"),
    since(710, "fdb_tenant_create_transaction"),
    since(720, "fdb_tenant_purge_blob_granules"),
    since(720, "fdb_tenant_wait_purge_granules_complete"),
    since(720, "fdb_tenant_blobbify_range"),
    since(720, "fdb_tenant_blobbify_range_blocking"),
    since(720, "fdb_tenant_unblobbify_range"),
    since(720, "fdb_tenant_list_blobbified_ranges"),
    since(720, "fdb_tenant_verify_blob_range"),
    since(720, "fdb_tenant_flush_blob_range"),
    since(730, "fdb_tenant_get_id"),
    since(710, "fdb_tenant_destroy"),
    since(0, "fdb_transaction_set_option"),
    since(0, "fdb_transaction_destroy"),
    since(0, "fdb_transaction_set_read_version"),
    since(0, "fdb_transaction_get_read_version"),
    since(0, "fdb_transaction_get"),
    since(0, "fdb_transaction_get_key"),
    since(0, "fdb_transaction_get_addresses_for_key"),
    since(0, "fdb_transaction_get_range"),
    since(710, "fdb_transaction_get_mapped_range"),
    since(410, "fdb_transaction_get_versionstamp"),
    since(0, "fdb_transaction_set"),
    since(0, "fdb_transaction_clear"),
    since(0, "fdb_transaction_clear_range"),
    since(0, "fdb_transaction_atomic_op"),
    since(630, "fdb_transaction_get_estimated_range_size_bytes"),
    since(700, "fdb_transaction_get_range_split_points"),
    since(710, "fdb_transaction_get_blob_granule_ranges"),
    since(710, "fdb_transaction_read_blob_granules"),
    since(720, "fdb_transaction_read_blob_granules_start"),
    since(720, "fdb_transaction_read_blob_granules_finish"),
    since(720, "fdb_transaction_summarize_blob_granules"),
    since(0, "fdb_transaction_commit"),
    since(0, "fdb_transaction_get_committed_version"),
    since(730, "fdb_transaction_get_tag_throttled_duration"),
    since(730, "fdb_transaction_get_total_cost"),
    since(620, "fdb_transaction_get_approximate_size"),
    since(0, "fdb_transaction_watch"),
    since(0, "fdb_transaction_on_error"),
    since(0, "fdb_transaction_reset"),
    since(0, "fdb_transaction_cancel"),
    since(0, "fdb_transaction_add_conflict_range"),
    before(610, "fdb_future_get_database"),
    since(0, "fdb_future_get_int64"),
    since(700, "fdb_future_get_uint64"),
    since(720, "fdb_future_get_bool"),
    since(730, "fdb_future_get_double"),
    since(0, "fdb_future_get_error"),
    since(0, "fdb_future_get_key"),
    since(0, "fdb_future_get_value"),
    since(0, "fdb_future_get_string_array"),
    since(710, "fdb_future_get_keyrange_array"),
    since(700, "fdb_future_get_key_array"),
    since(0, "fdb_future_get_keyvalue_array"),
    since(710, "fdb_future_get_mappedkeyvalue_array"),
    since(720, "fdb_future_get_granule_summary_array"),
    since(710, "fdb_future_get_shared_state"),
    since(0, "fdb_future_set_callback"),
    since(0, "fdb_future_cancel"),
    since(0, "fdb_future_destroy"),
    since(710, "fdb_result_get_keyvalue_array"),
    since(710, "fdb_result_destroy"),
    before(610, "fdb_create_cluster"),
    before(610, "fdb_cluster_create_database"),
    before(610, "fdb_cluster_destroy"),
    before(610, "fdb_future_get_cluster"),
];
