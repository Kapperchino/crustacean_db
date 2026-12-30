use crate::knob::{Knob, Kind, Reading};

pub const ABORT_ON_FAILURE: Knob<bool> = Knob::usual("abort_on_failure", false);
pub const ABSOLUTE_MAX_WATCHES: Knob<i64> = Knob::usual("absolute_max_watches", 1_000_000);
pub const ACCEPT_BATCH_SIZE: Knob<i64> = Knob::usual("accept_batch_size", 10);
pub const AGGREGATE_HEALTH_METRICS_MAX_STALENESS: Knob<f64> = Knob::usual("aggregate_health_metrics_max_staleness", 0.5);
pub const ALL_DATA_REMOVED_DELAY: Knob<f64> = Knob::usual("all_data_removed_delay", 1.0);
pub const ALLOCATION_TRACING_ENABLED: Knob<bool> = Knob::usual("allocation_tracing_enabled", true);
pub const ALLOW_DANGEROUS_KNOBS: Knob<bool> = Knob::usual("allow_dangerous_knobs", false);
pub const ALLOW_LARGE_SHARD: Knob<bool> = Knob::usual("allow_large_shard", false);
pub const ALLOW_TOKENLESS_TENANT_ACCESS: Knob<bool> = Knob::usual("allow_tokenless_tenant_access", false);
pub const ALTERNATIVES_FAILURE_DELAY_RATIO: Knob<f64> = Knob::usual("alternatives_failure_delay_ratio", 0.2);
pub const ALTERNATIVES_FAILURE_MAX_DELAY: Knob<f64> = Knob::usual("alternatives_failure_max_delay", 1.0);
pub const ALTERNATIVES_FAILURE_MIN_DELAY: Knob<f64> = Knob::usual("alternatives_failure_min_delay", 0.05);
pub const ALTERNATIVES_FAILURE_RESET_TIME: Knob<f64> = Knob::usual("alternatives_failure_reset_time", 5.0);
pub const ALTERNATIVES_FAILURE_SKIP_DELAY: Knob<f64> = Knob::usual("alternatives_failure_skip_delay", 1.0);
pub const ALTERNATIVES_FAILURE_SLOW_DELAY_RATIO: Knob<f64> = Knob::usual("alternatives_failure_slow_delay_ratio", 0.04);
pub const ALTERNATIVES_FAILURE_SLOW_MAX_DELAY: Knob<f64> = Knob::usual("alternatives_failure_slow_max_delay", 30.0);
pub const ALWAYS_ACCEPT_DELAY: Knob<f64> = Knob::usual("always_accept_delay", 15.0);
pub const ALWAYS_CAUSAL_READ_RISKY: Knob<bool> = Knob::usual("always_causal_read_risky", false);
pub const ANONYMOUS_PHYSICAL_SHARD_TRANSITION_TIME: Knob<f64> = Knob::usual("anonymous_physical_shard_transition_time", 600.0);
pub const APPLY_BLOCK_SIZE: Knob<i64> = Knob::derived("apply_block_size", 200_000, |k| k.get(&LOG_RANGE_BLOCK_SIZE) / 5);
pub const APPLY_MAX_DECAY_RATE: Knob<f64> = Knob::usual("apply_max_decay_rate", 0.99);
pub const APPLY_MAX_INCREASE_FACTOR: Knob<f64> = Knob::usual("apply_max_increase_factor", 1.1);
pub const APPLY_MAX_LOCK_BYTES: Knob<i64> = Knob::usual("apply_max_lock_bytes", 1_000_000_000);
pub const APPLY_MIN_LOCK_BYTES: Knob<i64> = Knob::usual("apply_min_lock_bytes", 11_000_000);
pub const APPLY_MUTATION_BYTES: Knob<i64> = Knob::usual("apply_mutation_bytes", 1_000_000);
pub const ATTEMPT_RECRUITMENT_DELAY: Knob<f64> = Knob::usual("attempt_recruitment_delay", 0.035);
pub const AUDIT_DATAMOVE_POST_CHECK: Knob<bool> = Knob::usual("audit_datamove_post_check", false);
pub const AUDIT_DATAMOVE_POST_CHECK_RETRY_COUNT_MAX: Knob<i64> = Knob::usual("audit_datamove_post_check_retry_count_max", 50);
pub const AUDIT_DATAMOVE_PRE_CHECK: Knob<bool> = Knob::usual("audit_datamove_pre_check", false);
pub const AUDIT_LOGGING_ENABLED: Knob<bool> = Knob::usual("audit_logging_enabled", true);
pub const AUDIT_RETRY_COUNT_MAX: Knob<i64> = Knob::usual("audit_retry_count_max", 10_000);
pub const AUDIT_STORAGE_RATE_PER_SERVER_MAX: Knob<i64> = Knob::usual("audit_storage_rate_per_server_max", 50_000_000);
pub const AUDIT_TIME_WINDOW: Knob<f64> = Knob::usual("audit_time_window", 5.0);
pub const AUTO_TAG_THROTTLE_DURABILITY_LAG_VERSIONS: Knob<i64> = Knob::usual("auto_tag_throttle_durability_lag_versions", 250_000_000);
pub const AUTO_TAG_THROTTLE_DURATION: Knob<f64> = Knob::usual("auto_tag_throttle_duration", 240.0);
pub const AUTO_TAG_THROTTLE_RAMP_UP_TIME: Knob<f64> = Knob::usual("auto_tag_throttle_ramp_up_time", 120.0);
pub const AUTO_TAG_THROTTLE_SPRING_BYTES_STORAGE_SERVER: Knob<i64> = Knob::usual("auto_tag_throttle_spring_bytes_storage_server", 200_000_000);
pub const AUTO_TAG_THROTTLE_START_AGGREGATION_TIME: Knob<f64> = Knob::usual("auto_tag_throttle_start_aggregation_time", 5.0);
pub const AUTO_TAG_THROTTLE_STORAGE_QUEUE_BYTES: Knob<i64> = Knob::usual("auto_tag_throttle_storage_queue_bytes", 800_000_000);
pub const AUTO_TAG_THROTTLE_UPDATE_FREQUENCY: Knob<f64> = Knob::usual("auto_tag_throttle_update_frequency", 10.0);
pub const AUTO_TAG_THROTTLING_ENABLED: Knob<bool> = Knob::usual("auto_tag_throttling_enabled", true);
pub const AUTO_THROTTLE_TARGET_TAG_BUSYNESS: Knob<f64> = Knob::usual("auto_throttle_target_tag_busyness", 0.1);
pub const AUTOMATIC_TRACE_DUMP: Knob<i64> = Knob::usual("automatic_trace_dump", 1);
pub const AVAILABLE_SPACE_PIVOT_RATIO: Knob<f64> = Knob::usual("available_space_pivot_ratio", 0.5);
pub const AVAILABLE_SPACE_RATIO_CUTOFF: Knob<f64> = Knob::usual("available_space_ratio_cutoff", 0.05);
pub const BACKOFF_GROWTH_RATE: Knob<f64> = Knob::usual("backoff_growth_rate", 2.0);
pub const BACKUP_AGGREGATE_POLL_RATE: Knob<f64> = Knob::usual("backup_aggregate_poll_rate", 2.0);
pub const BACKUP_AGGREGATE_POLL_RATE_UPDATE_INTERVAL: Knob<f64> = Knob::usual("backup_aggregate_poll_rate_update_interval", 60.0);
pub const BACKUP_BLOCK_SIZE: Knob<i64> = Knob::derived("backup_block_size", 100_000, |k| k.get(&LOG_RANGE_BLOCK_SIZE) / 10);
pub const BACKUP_CONCURRENT_DELETES: Knob<i64> = Knob::usual("backup_concurrent_deletes", 100);
pub const BACKUP_CONTAINER_LOCAL_ALLOW_RELATIVE_PATH: Knob<bool> = Knob::usual("backup_container_local_allow_relative_path", false);
pub const BACKUP_COPY_TASKS: Knob<i64> = Knob::usual("backup_copy_tasks", 90);
pub const BACKUP_DEFAULT_SNAPSHOT_INTERVAL_SEC: Knob<i64> = Knob::usual("backup_default_snapshot_interval_sec", 864_000);
pub const BACKUP_DISPATCH_ADDTASK_SIZE: Knob<i64> = Knob::usual("backup_dispatch_addtask_size", 50);
pub const BACKUP_ERROR_DELAY: Knob<f64> = Knob::usual("backup_error_delay", 10.0);
pub const BACKUP_FILE_BLOCK_BYTES: Knob<i64> = Knob::usual("backup_file_block_bytes", 1_048_576);
pub const BACKUP_GET_RANGE_LIMIT_BYTES: Knob<i64> = Knob::usual("backup_get_range_limit_bytes", 1_000_000);
pub const BACKUP_LOCAL_FILE_WRITE_BLOCK: Knob<i64> = Knob::usual("backup_local_file_write_block", 1_048_576);
pub const BACKUP_LOCK_BYTES: Knob<i64> = Knob::usual("backup_lock_bytes", 100_000_000);
pub const SERVER_BACKUP_LOCK_BYTES: Knob<i64> = Knob::usual("backup_lock_bytes", 3_000_000_000).fixed();
pub const BACKUP_LOG_WRITE_BATCH_MAX_SIZE: Knob<i64> = Knob::usual("backup_log_write_batch_max_size", 1_000_000);
pub const BACKUP_LOGFILE_BLOCK_SIZE: Knob<i64> = Knob::usual("backup_logfile_block_size", 1_048_576);
pub const BACKUP_MAP_KEY_LOWER_LIMIT: Knob<i64> = Knob::usual("backup_map_key_lower_limit", 10_000);
pub const BACKUP_MAP_KEY_UPPER_LIMIT: Knob<i64> = Knob::usual("backup_map_key_upper_limit", 100_000);
pub const BACKUP_MAX_LOG_RANGES: Knob<i64> = Knob::usual("backup_max_log_ranges", 21);
pub const BACKUP_NOOP_POP_DELAY: Knob<f64> = Knob::usual("backup_noop_pop_delay", 5.0);
pub const BACKUP_POLL_PROGRESS_SECONDS: Knob<i64> = Knob::usual("backup_poll_progress_seconds", 10);
pub const BACKUP_RANGE_MINWAIT: Knob<f64> = Knob::derived("backup_range_minwait", 15.0, |k| (k.get(&BACKUP_RANGE_TIMEOUT) / 2.0).max(1.0));
pub const BACKUP_RANGE_TIMEOUT: Knob<f64> = Knob::derived("backup_range_timeout", 30.0, |k| (k.get(&TASKBUCKET_TIMEOUT_VERSIONS) / k.get(&CORE_VERSIONSPERSECOND)) as f64 / 2.0);
pub const BACKUP_RANGEFILE_BLOCK_SIZE: Knob<i64> = Knob::usual("backup_rangefile_block_size", 1_048_576);
pub const BACKUP_SHARD_TASK_LIMIT: Knob<i64> = Knob::usual("backup_shard_task_limit", 1000);
pub const BACKUP_SIM_COPY_LOG_RANGES: Knob<i64> = Knob::usual("backup_sim_copy_log_ranges", 100);
pub const BACKUP_SIMULATED_LIMIT_BYTES: Knob<i64> = Knob::usual("backup_simulated_limit_bytes", 1_000_000);
pub const BACKUP_SNAPSHOT_DISPATCH_INTERVAL_SEC: Knob<i64> = Knob::usual("backup_snapshot_dispatch_interval_sec", 600);
pub const BACKUP_STATUS_DELAY: Knob<f64> = Knob::usual("backup_status_delay", 40.0);
pub const BACKUP_STATUS_JITTER: Knob<f64> = Knob::usual("backup_status_jitter", 0.05);
pub const BACKUP_TASKS_PER_AGENT: Knob<i64> = Knob::usual("backup_tasks_per_agent", 10);
pub const BACKUP_TIMEOUT: Knob<f64> = Knob::usual("backup_timeout", 0.4);
pub const BACKUP_UPLOAD_DELAY: Knob<f64> = Knob::usual("backup_upload_delay", 10.0);
pub const BACKUP_VERSION_DELAY: Knob<i64> = Knob::derived("backup_version_delay", 5_000_000, |k| 5 * k.get(&CORE_VERSIONSPERSECOND));
pub const BASE_SECOND_REQUEST_TIME: Knob<f64> = Knob::usual("base_second_request_time", 0.0005);
pub const BASIC_LOAD_BALANCE_BUCKETS: Knob<i64> = Knob::usual("basic_load_balance_buckets", 40);
pub const BASIC_LOAD_BALANCE_COMPUTE_PRECISION: Knob<i64> = Knob::usual("basic_load_balance_compute_precision", 10_000);
pub const BASIC_LOAD_BALANCE_MAX_CHANGE: Knob<f64> = Knob::usual("basic_load_balance_max_change", 0.1);
pub const BASIC_LOAD_BALANCE_MAX_PROB: Knob<f64> = Knob::usual("basic_load_balance_max_prob", 2.0);
pub const BASIC_LOAD_BALANCE_MIN_CPU: Knob<f64> = Knob::usual("basic_load_balance_min_cpu", 0.05);
pub const BASIC_LOAD_BALANCE_MIN_REQUESTS: Knob<f64> = Knob::usual("basic_load_balance_min_requests", 20.0);
pub const BASIC_LOAD_BALANCE_UPDATE_RATE: Knob<f64> = Knob::usual("basic_load_balance_update_rate", 10.0);
pub const BEHIND_CHECK_COUNT: Knob<i64> = Knob::usual("behind_check_count", 2);
pub const BEHIND_CHECK_DELAY: Knob<f64> = Knob::usual("behind_check_delay", 2.0);
pub const BEHIND_CHECK_VERSIONS: Knob<i64> = Knob::derived("behind_check_versions", 5_000_000, |k| 5 * k.get(&SERVER_VERSIONS_PER_SECOND));
pub const BEST_OF_AMT: Knob<i64> = Knob::usual("best_of_amt", 4);
pub const BEST_TEAM_MAX_TEAM_TRIES: Knob<i64> = Knob::usual("best_team_max_team_tries", 10);
pub const BEST_TEAM_OPTION_COUNT: Knob<i64> = Knob::usual("best_team_option_count", 4);
pub const BEST_TEAM_STUCK_DELAY: Knob<f64> = Knob::usual("best_team_stuck_delay", 1.0);
pub const BG_CONSISTENCY_CHECK_ENABLED: Knob<i64> = Knob::usual("bg_consistency_check_enabled", 1);
pub const BG_CONSISTENCY_CHECK_TARGET_SPEED_KB: Knob<i64> = Knob::usual("bg_consistency_check_target_speed_kb", 1000);
pub const BG_DELTA_BYTES_BEFORE_COMPACT: Knob<i64> = Knob::derived("bg_delta_bytes_before_compact", 10_000_000, |k| k.get(&BG_SNAPSHOT_FILE_TARGET_BYTES) / 2);
pub const BG_DELTA_FILE_TARGET_BYTES: Knob<i64> = Knob::derived("bg_delta_file_target_bytes", 1_000_000, |k| k.get(&BG_DELTA_BYTES_BEFORE_COMPACT) / 10);
pub const BG_DELTA_FILE_TARGET_CHUNK_BYTES: Knob<i64> = Knob::usual("bg_delta_file_target_chunk_bytes", 32_768);
pub const BG_DYNAMIC_WRITE_AMP_DECREASE_FACTOR: Knob<f64> = Knob::usual("bg_dynamic_write_amp_decrease_factor", 0.8);
pub const BG_DYNAMIC_WRITE_AMP_MIN_FACTOR: Knob<f64> = Knob::usual("bg_dynamic_write_amp_min_factor", 0.5);
pub const BG_ENABLE_DYNAMIC_WRITE_AMP: Knob<bool> = Knob::usual("bg_enable_dynamic_write_amp", true);
pub const BG_ENABLE_MERGING: Knob<bool> = Knob::usual("bg_enable_merging", true);
pub const BG_ENABLE_READ_DRIVEN_COMPACTION: Knob<bool> = Knob::usual("bg_enable_read_driven_compaction", true);
pub const BG_ENABLE_SPLIT_TRUNCATED: Knob<bool> = Knob::usual("bg_enable_split_truncated", false);
pub const BG_HOT_SNAPSHOT_VERSIONS: Knob<i64> = Knob::usual("bg_hot_snapshot_versions", 5_000_000);
pub const BG_KEY_TUPLE_TRUNCATE_OFFSET: Knob<i64> = Knob::usual("bg_key_tuple_truncate_offset", 0);
pub const BG_MAX_GRANULE_PARALLELISM: Knob<i64> = Knob::usual("bg_max_granule_parallelism", 10);
pub const BG_MAX_MERGE_FANIN: Knob<i64> = Knob::usual("bg_max_merge_fanin", 10);
pub const BG_MAX_SPLIT_FANOUT: Knob<i64> = Knob::usual("bg_max_split_fanout", 10);
pub const BG_MERGE_CANDIDATE_DELAY_SECONDS: Knob<i64> = Knob::derived("bg_merge_candidate_delay_seconds", 180, |k| (k.get(&BG_MERGE_CANDIDATE_THRESHOLD_SECONDS) as f64 / 10.0) as i64);
pub const BG_MERGE_CANDIDATE_THRESHOLD_SECONDS: Knob<i64> = Knob::usual("bg_merge_candidate_threshold_seconds", 1800);
pub const BG_METADATA_SOURCE: Knob<&'static str> = Knob::usual("bg_metadata_source", "knobs");
pub const BG_RDC_BYTES_FACTOR: Knob<i64> = Knob::usual("bg_rdc_bytes_factor", 2);
pub const BG_RDC_READ_FACTOR: Knob<i64> = Knob::usual("bg_rdc_read_factor", 3);
pub const BG_REBALANCE_MAX_POLLING_INTERVAL: Knob<f64> = Knob::usual("bg_rebalance_max_polling_interval", 10.0);
pub const BG_REBALANCE_POLLING_INTERVAL: Knob<f64> = Knob::usual("bg_rebalance_polling_interval", 1.0);
pub const BG_REBALANCE_SWITCH_CHECK_INTERVAL: Knob<f64> = Knob::usual("bg_rebalance_switch_check_interval", 5.0);
pub const BG_SNAPSHOT_FILE_TARGET_BYTES: Knob<i64> = Knob::usual("bg_snapshot_file_target_bytes", 20_000_000);
pub const BG_SNAPSHOT_FILE_TARGET_CHUNK_BYTES: Knob<i64> = Knob::usual("bg_snapshot_file_target_chunk_bytes", 65_536);
pub const BG_TOO_MANY_GRANULES: Knob<i64> = Knob::usual("bg_too_many_granules", 20_000);
pub const BG_URL: Knob<&'static str> = Knob::usual("bg_url", "");
pub const BG_USE_BLOB_RANGE_CHANGE_LOG: Knob<bool> = Knob::usual("bg_use_blob_range_change_log", false);
pub const BG_WRITE_MULTIPART: Knob<bool> = Knob::usual("bg_write_multipart", false);
pub const BGCC_MIN_INTERVAL: Knob<f64> = Knob::usual("bgcc_min_interval", 10.0);
pub const BGCC_TIMEOUT: Knob<f64> = Knob::usual("bgcc_timeout", 120.0);
pub const BLOB_FULL_RESTORE_MODE: Knob<bool> = Knob::usual("blob_full_restore_mode", false);
pub const BLOB_GRANULE_COMPRESSION_FILTER: Knob<&'static str> = Knob::usual("blob_granule_compression_filter", "NONE");
pub const BLOB_GRANULE_LOCATION_MAX_QUEUE_SIZE: Knob<i64> = Knob::usual("blob_granule_location_max_queue_size", 100_000);
pub const BLOB_GRANULE_RESTORE_CHECK_INTERVAL: Knob<i64> = Knob::usual("blob_granule_restore_check_interval", 10);
pub const BLOB_MANAGER_CONCURRENT_MERGE_CHECKS: Knob<i64> = Knob::usual("blob_manager_concurrent_merge_checks", 64);
pub const BLOB_MANAGER_FAILURE_TIME: Knob<f64> = Knob::usual("blob_manager_failure_time", 1.0);
pub const BLOB_MANAGER_STATUS_EXP_BACKOFF_EXPONENT: Knob<f64> = Knob::usual("blob_manager_status_exp_backoff_exponent", 1.5);
pub const BLOB_MANAGER_STATUS_EXP_BACKOFF_MAX: Knob<f64> = Knob::usual("blob_manager_status_exp_backoff_max", 5.0);
pub const BLOB_MANAGER_STATUS_EXP_BACKOFF_MIN: Knob<f64> = Knob::usual("blob_manager_status_exp_backoff_min", 0.1);
pub const BLOB_MANIFEST_BACKUP: Knob<bool> = Knob::usual("blob_manifest_backup", false);
pub const BLOB_MANIFEST_BACKUP_INTERVAL: Knob<f64> = Knob::usual("blob_manifest_backup_interval", 300.0);
pub const BLOB_MANIFEST_RW_ROWS: Knob<i64> = Knob::usual("blob_manifest_rw_rows", 1000);
pub const BLOB_METADATA_CACHE_TTL: Knob<i64> = Knob::usual("blob_metadata_cache_ttl", 86_400);
pub const BLOB_METADATA_REFRESH_INTERVAL: Knob<i64> = Knob::usual("blob_metadata_refresh_interval", 3600);
pub const BLOB_MIGRATOR_CHECK_INTERVAL: Knob<f64> = Knob::usual("blob_migrator_check_interval", 5.0);
pub const BLOB_MIGRATOR_ERROR_RETRIES: Knob<i64> = Knob::usual("blob_migrator_error_retries", 20);
pub const BLOB_MIGRATOR_FAILURE_TIME: Knob<f64> = Knob::usual("blob_migrator_failure_time", 1.0);
pub const BLOB_RESTORE_MANIFEST_FILE_MAX_SIZE: Knob<i64> = Knob::usual("blob_restore_manifest_file_max_size", 10_000_000);
pub const BLOB_RESTORE_MANIFEST_RETENTION_MAX: Knob<i64> = Knob::usual("blob_restore_manifest_retention_max", 10);
pub const BLOB_RESTORE_MANIFEST_URL: Knob<&'static str> = Knob::usual("blob_restore_manifest_url", "");
pub const BLOB_RESTORE_MLOGS_RETENTION_SECS: Knob<i64> = Knob::usual("blob_restore_mlogs_retention_secs", 1_209_600);
pub const BLOB_RESTORE_MLOGS_URL: Knob<&'static str> = Knob::usual("blob_restore_mlogs_url", "");
pub const BLOB_WORKER_BATCH_GRV_INTERVAL: Knob<f64> = Knob::usual("blob_worker_batch_grv_interval", 0.1);
pub const BLOB_WORKER_DELTA_FILE_WRITE_PARALLELISM: Knob<i64> = Knob::usual("blob_worker_delta_file_write_parallelism", 2000);
pub const BLOB_WORKER_DELTA_WRITE_BUDGET_BYTES: Knob<i64> = Knob::usual("blob_worker_delta_write_budget_bytes", 1_073_741_824);
pub const BLOB_WORKER_DISK_ENABLED: Knob<bool> = Knob::usual("blob_worker_disk_enabled", false);
pub const BLOB_WORKER_DO_REJECT_WHEN_FULL: Knob<bool> = Knob::usual("blob_worker_do_reject_when_full", true);
pub const BLOB_WORKER_EMPTY_GRV_INTERVAL: Knob<f64> = Knob::usual("blob_worker_empty_grv_interval", 0.5);
pub const BLOB_WORKER_FORCE_FLUSH_CLEANUP_DELAY: Knob<f64> = Knob::usual("blob_worker_force_flush_cleanup_delay", 30.0);
pub const BLOB_WORKER_GRV_HISTORY_MAX_SIZE: Knob<i64> = Knob::usual("blob_worker_grv_history_max_size", 10_000);
pub const BLOB_WORKER_GRV_HISTORY_MIN_VERSION_GRANULARITY: Knob<i64> = Knob::usual("blob_worker_grv_history_min_version_granularity", 100_000);
pub const BLOB_WORKER_INITIAL_SNAPSHOT_PARALLELISM: Knob<i64> = Knob::usual("blob_worker_initial_snapshot_parallelism", 8);
pub const BLOB_WORKER_PAGE_CACHE: Knob<i64> = Knob::usual("blob_worker_page_cache", 500_000_000);
pub const BLOB_WORKER_RDC_PARALLELISM: Knob<i64> = Knob::usual("blob_worker_rdc_parallelism", 2);
pub const BLOB_WORKER_REJECT_WHEN_FULL_THRESHOLD: Knob<f64> = Knob::usual("blob_worker_reject_when_full_threshold", 0.9);
pub const BLOB_WORKER_REJOIN_TIME: Knob<f64> = Knob::usual("blob_worker_rejoin_time", 10.0);
pub const BLOB_WORKER_REQUEST_TIMEOUT: Knob<f64> = Knob::usual("blob_worker_request_timeout", 10.0);
pub const BLOB_WORKER_RESNAPSHOT_BUDGET_BYTES: Knob<i64> = Knob::usual("blob_worker_resnapshot_budget_bytes", 1_073_741_824);
pub const BLOB_WORKER_RESNAPSHOT_PARALLELISM: Knob<i64> = Knob::usual("blob_worker_resnapshot_parallelism", 40);
pub const BLOB_WORKER_STORE_TYPE: Knob<i64> = Knob::usual("blob_worker_store_type", 3);
pub const BLOB_WORKER_TIMEOUT: Knob<f64> = Knob::usual("blob_worker_timeout", 10.0);
pub const BLOB_WORKERLIST_FETCH_INTERVAL: Knob<f64> = Knob::usual("blob_workerlist_fetch_interval", 1.0);
pub const BLOBSTORE_CONCURRENT_LISTS: Knob<i64> = Knob::usual("blobstore_concurrent_lists", 20);
pub const BLOBSTORE_CONCURRENT_READS_PER_FILE: Knob<i64> = Knob::usual("blobstore_concurrent_reads_per_file", 3);
pub const BLOBSTORE_CONCURRENT_REQUESTS: Knob<i64> = Knob::derived("blobstore_concurrent_requests", 45, |k| k.get(&BLOBSTORE_CONCURRENT_UPLOADS) + k.get(&BLOBSTORE_CONCURRENT_LISTS) + 5);
pub const BLOBSTORE_CONCURRENT_UPLOADS: Knob<i64> = Knob::derived("blobstore_concurrent_uploads", 20, |k| k.get(&BACKUP_TASKS_PER_AGENT) * 2);
pub const BLOBSTORE_CONCURRENT_WRITES_PER_FILE: Knob<i64> = Knob::usual("blobstore_concurrent_writes_per_file", 5);
pub const BLOBSTORE_CONNECT_TIMEOUT: Knob<i64> = Knob::usual("blobstore_connect_timeout", 10);
pub const BLOBSTORE_CONNECT_TRIES: Knob<i64> = Knob::usual("blobstore_connect_tries", 10);
pub const BLOBSTORE_DELETE_REQUESTS_PER_SECOND: Knob<i64> = Knob::usual("blobstore_delete_requests_per_second", 200);
pub const BLOBSTORE_ENABLE_LOGGING: Knob<bool> = Knob::usual("blobstore_enable_logging", true);
pub const BLOBSTORE_ENABLE_READ_CACHE: Knob<i64> = Knob::usual("blobstore_enable_read_cache", 1);
pub const BLOBSTORE_ENCRYPTION_TYPE: Knob<&'static str> = Knob::usual("blobstore_encryption_type", "");
pub const BLOBSTORE_GLOBAL_CONNECTION_POOL: Knob<bool> = Knob::usual("blobstore_global_connection_pool", false);
pub const BLOBSTORE_LATENCY_LOGGING_ACCURACY: Knob<f64> = Knob::usual("blobstore_latency_logging_accuracy", 0.01);
pub const BLOBSTORE_LATENCY_LOGGING_INTERVAL: Knob<f64> = Knob::usual("blobstore_latency_logging_interval", 120.0);
pub const BLOBSTORE_LIST_REQUESTS_PER_SECOND: Knob<i64> = Knob::usual("blobstore_list_requests_per_second", 200);
pub const BLOBSTORE_MAX_CONNECTION_LIFE: Knob<i64> = Knob::usual("blobstore_max_connection_life", 120);
pub const BLOBSTORE_MAX_DELAY_CONNECTION_FAILED: Knob<i64> = Knob::usual("blobstore_max_delay_connection_failed", 10);
pub const BLOBSTORE_MAX_DELAY_RETRYABLE_ERROR: Knob<i64> = Knob::usual("blobstore_max_delay_retryable_error", 60);
pub const BLOBSTORE_MAX_RECV_BYTES_PER_SECOND: Knob<i64> = Knob::usual("blobstore_max_recv_bytes_per_second", 1_000_000_000);
pub const BLOBSTORE_MAX_SEND_BYTES_PER_SECOND: Knob<i64> = Knob::usual("blobstore_max_send_bytes_per_second", 1_000_000_000);
pub const BLOBSTORE_MULTIPART_MAX_PART_SIZE: Knob<i64> = Knob::usual("blobstore_multipart_max_part_size", 20_000_000);
pub const BLOBSTORE_MULTIPART_MIN_PART_SIZE: Knob<i64> = Knob::usual("blobstore_multipart_min_part_size", 5_242_880);
pub const BLOBSTORE_READ_AHEAD_BLOCKS: Knob<i64> = Knob::usual("blobstore_read_ahead_blocks", 0);
pub const BLOBSTORE_READ_BLOCK_SIZE: Knob<i64> = Knob::usual("blobstore_read_block_size", 1_048_576);
pub const BLOBSTORE_READ_CACHE_BLOCKS_PER_FILE: Knob<i64> = Knob::usual("blobstore_read_cache_blocks_per_file", 2);
pub const BLOBSTORE_READ_REQUESTS_PER_SECOND: Knob<i64> = Knob::usual("blobstore_read_requests_per_second", 100);
pub const BLOBSTORE_REQUEST_TIMEOUT_MIN: Knob<i64> = Knob::usual("blobstore_request_timeout_min", 60);
pub const BLOBSTORE_REQUEST_TRIES: Knob<i64> = Knob::usual("blobstore_request_tries", 10);
pub const BLOBSTORE_REQUESTS_PER_SECOND: Knob<i64> = Knob::usual("blobstore_requests_per_second", 200);
pub const BLOBSTORE_STATS_LOGGING_INTERVAL: Knob<f64> = Knob::usual("blobstore_stats_logging_interval", 10.0);
pub const BLOBSTORE_WRITE_REQUESTS_PER_SECOND: Knob<i64> = Knob::usual("blobstore_write_requests_per_second", 50);
pub const BLOBWORKERSTATUSSTREAM_LIMIT_BYTES: Knob<i64> = Knob::usual("blobworkerstatusstream_limit_bytes", 10_000);
pub const BLOCKING_PEEK_TIMEOUT: Knob<f64> = Knob::usual("blocking_peek_timeout", 0.4);
pub const BROADCAST_BATCH_SIZE: Knob<i64> = Knob::usual("broadcast_batch_size", 20);
pub const BROADCASTER_SELF_UPDATE_DELAY: Knob<f64> = Knob::usual("broadcaster_self_update_delay", 1.0);
pub const BUGGIFIED_EVENTUAL_CONSISTENCY: Knob<f64> = Knob::usual("buggified_eventual_consistency", 1.0);
pub const BUGGIFIED_ROW_LIMIT: Knob<i64> = Knob::derived("buggified_row_limit", 1_000_000, |k| k.get(&APPLY_MUTATION_BYTES));
pub const BUGGIFY_ALL_COORDINATION: Knob<bool> = Knob::usual("buggify_all_coordination", false);
pub const BUGGIFY_BLOCK_BYTES: Knob<i64> = Knob::usual("buggify_block_bytes", 10_000);
pub const BUGGIFY_FLOW_LOCK_RELEASE_DELAY: Knob<f64> = Knob::usual("buggify_flow_lock_release_delay", 1.0);
pub const BUGGIFY_LIMIT_BYTES: Knob<i64> = Knob::usual("buggify_limit_bytes", 1000);
pub const BUGGIFY_RECOVER_MEMORY_LIMIT: Knob<f64> = Knob::usual("buggify_recover_memory_limit", 1000000.0);
pub const BUGGIFY_SIM_PAGE_CACHE_4K: Knob<i64> = Knob::usual("buggify_sim_page_cache_4k", 1_000_000);
pub const BUGGIFY_SIM_PAGE_CACHE_64K: Knob<i64> = Knob::usual("buggify_sim_page_cache_64k", 1_000_000);
pub const BUGGIFY_TLOG_STORAGE_MIN_UPDATE_INTERVAL: Knob<f64> = Knob::usual("buggify_tlog_storage_min_update_interval", 30.0);
pub const BUGGIFY_WORKER_REMOVED_MAX_LAG: Knob<f64> = Knob::usual("buggify_worker_removed_max_lag", 30.0);
pub const BURSTINESS_METRICS_ENABLED: Knob<bool> = Knob::usual("burstiness_metrics_enabled", false);
pub const BURSTINESS_METRICS_LOG_INTERVAL: Knob<f64> = Knob::usual("burstiness_metrics_log_interval", 0.1);
pub const BUSY_WAIT_THRESHOLD: Knob<f64> = Knob::usual("busy_wait_threshold", 0.0);
pub const BUSYNESS_SPIKE_SATURATED_THRESHOLD: Knob<f64> = Knob::usual("busyness_spike_saturated_threshold", 0.5);
pub const BUSYNESS_SPIKE_START_THRESHOLD: Knob<f64> = Knob::usual("busyness_spike_start_threshold", 0.1);
pub const BW_ESTIMATION_INTERVAL: Knob<f64> = Knob::usual("bw_estimation_interval", 10.0);
pub const BW_FETCH_WORKERS_INTERVAL: Knob<f64> = Knob::usual("bw_fetch_workers_interval", 5.0);
pub const BW_LAG_DECREASE_AMOUNT: Knob<f64> = Knob::usual("bw_lag_decrease_amount", 0.9);
pub const BW_LAG_INCREASE_AMOUNT: Knob<f64> = Knob::usual("bw_lag_increase_amount", 1.1);
pub const BW_MAX_BLOCKED_INTERVAL: Knob<f64> = Knob::usual("bw_max_blocked_interval", 10.0);
pub const BW_RK_SIM_QUIESCE_DELAY: Knob<f64> = Knob::usual("bw_rk_sim_quiesce_delay", 500.0);
pub const BW_RW_LOGGING_INTERVAL: Knob<f64> = Knob::usual("bw_rw_logging_interval", 5.0);
pub const BW_THROTTLING_ENABLED: Knob<bool> = Knob::usual("bw_throttling_enabled", true);
pub const BYTE_SAMPLE_LOAD_DELAY: Knob<f64> = Knob::usual("byte_sample_load_delay", 0.0);
pub const BYTE_SAMPLE_LOAD_PARALLELISM: Knob<i64> = Knob::usual("byte_sample_load_parallelism", 8);
pub const BYTE_SAMPLE_START_DELAY: Knob<f64> = Knob::usual("byte_sample_start_delay", 1.0);
pub const BYTE_SAMPLING_FACTOR: Knob<i64> = Knob::usual("byte_sampling_factor", 250);
pub const BYTE_SAMPLING_OVERHEAD: Knob<i64> = Knob::usual("byte_sampling_overhead", 100);
pub const BYTES_READ_UNITS_PER_SAMPLE: Knob<i64> = Knob::usual("bytes_read_units_per_sample", 100_000);
pub const BYTES_WRITTEN_UNITS_PER_SAMPLE: Knob<i64> = Knob::derived("bytes_written_units_per_sample", 480_000, |k| (k.get(&SHARD_MIN_BYTES_PER_KSEC) as f64 / k.get(&STORAGE_METRICS_AVERAGE_INTERVAL_PER_KSECONDS) / 25.0) as i64);
pub const CACHE_EVICTION_POLICY: Knob<&'static str> = Knob::usual("cache_eviction_policy", "random");
pub const CACHE_REFRESH_INTERVAL_WHEN_ALL_ALTERNATIVES_FAILED: Knob<f64> = Knob::usual("cache_refresh_interval_when_all_alternatives_failed", 1.0);
pub const CANDIDATE_GROWTH_RATE: Knob<f64> = Knob::usual("candidate_growth_rate", 1.2);
pub const CANDIDATE_MAX_DELAY: Knob<f64> = Knob::usual("candidate_max_delay", 1.0);
pub const CANDIDATE_MIN_DELAY: Knob<f64> = Knob::usual("candidate_min_delay", 0.05);
pub const CC_CHANGE_DELAY: Knob<f64> = Knob::usual("cc_change_delay", 0.1);
pub const CC_CLASS_DELAY: Knob<f64> = Knob::usual("cc_class_delay", 0.01);
pub const CC_DEGRADED_LINK_EXPIRATION_INTERVAL: Knob<f64> = Knob::usual("cc_degraded_link_expiration_interval", 300.0);
pub const CC_DEGRADED_PEER_DEGREE_TO_EXCLUDE: Knob<i64> = Knob::usual("cc_degraded_peer_degree_to_exclude", 3);
pub const CC_DEGRADED_PEER_DEGREE_TO_EXCLUDE_MIN: Knob<i64> = Knob::usual("cc_degraded_peer_degree_to_exclude_min", 1);
pub const CC_ENABLE_ENTIRE_SATELLITE_MONITORING: Knob<bool> = Knob::usual("cc_enable_entire_satellite_monitoring", false);
pub const CC_ENABLE_REMOTE_LOG_ROUTER_MONITORING: Knob<bool> = Knob::usual("cc_enable_remote_log_router_monitoring", true);
pub const CC_ENABLE_WORKER_HEALTH_MONITOR: Knob<bool> = Knob::usual("cc_enable_worker_health_monitor", false);
pub const CC_FAILOVER_DUE_TO_HEALTH_MAX_DEGRADATION: Knob<i64> = Knob::usual("cc_failover_due_to_health_max_degradation", 10);
pub const CC_FAILOVER_DUE_TO_HEALTH_MIN_DEGRADATION: Knob<i64> = Knob::usual("cc_failover_due_to_health_min_degradation", 5);
pub const CC_HEALTH_TRIGGER_FAILOVER: Knob<bool> = Knob::usual("cc_health_trigger_failover", false);
pub const CC_HEALTH_TRIGGER_RECOVERY: Knob<bool> = Knob::usual("cc_health_trigger_recovery", false);
pub const CC_INTERFACE_TIMEOUT: Knob<f64> = Knob::usual("cc_interface_timeout", 10.0);
pub const CC_INVALIDATE_EXCLUDED_PROCESSES: Knob<bool> = Knob::usual("cc_invalidate_excluded_processes", false);
pub const CC_MAX_EXCLUSION_DUE_TO_HEALTH: Knob<i64> = Knob::usual("cc_max_exclusion_due_to_health", 2);
pub const CC_MAX_HEALTH_RECOVERY_COUNT: Knob<i64> = Knob::usual("cc_max_health_recovery_count", 5);
pub const CC_MIN_DEGRADATION_INTERVAL: Knob<f64> = Knob::usual("cc_min_degradation_interval", 120.0);
pub const CC_PRUNE_CLIENTS_INTERVAL: Knob<f64> = Knob::usual("cc_prune_clients_interval", 60.0);
pub const CC_SATELLITE_DEGRADATION_MIN_BAD_SERVER: Knob<i64> = Knob::usual("cc_satellite_degradation_min_bad_server", 3);
pub const CC_SATELLITE_DEGRADATION_MIN_COMPLAINER: Knob<i64> = Knob::usual("cc_satellite_degradation_min_complainer", 3);
pub const CC_THROTTLE_SINGLETON_RERECRUIT_INTERVAL: Knob<f64> = Knob::usual("cc_throttle_singleton_rerecruit_interval", 0.5);
pub const CC_TRACKING_HEALTH_RECOVERY_INTERVAL: Knob<f64> = Knob::usual("cc_tracking_health_recovery_interval", 3600.0);
pub const CC_WORKER_HEALTH_CHECKING_INTERVAL: Knob<f64> = Knob::usual("cc_worker_health_checking_interval", 60.0);
pub const CERT_FILE_MAX_SIZE: Knob<i64> = Knob::usual("cert_file_max_size", 5_242_880);
pub const CHANGE_FEED_CACHE_EXPIRE_TIME: Knob<f64> = Knob::usual("change_feed_cache_expire_time", 60.0);
pub const CHANGE_FEED_CACHE_FLUSH_BYTES: Knob<i64> = Knob::usual("change_feed_cache_flush_bytes", 10_000_000);
pub const CHANGE_FEED_CACHE_LIMIT_BYTES: Knob<i64> = Knob::usual("change_feed_cache_limit_bytes", 500_000);
pub const CHANGE_FEED_CACHE_SIZE: Knob<i64> = Knob::usual("change_feed_cache_size", 100_000);
pub const CHANGE_FEED_COALESCE_LOCATIONS: Knob<bool> = Knob::usual("change_feed_coalesce_locations", false);
pub const CHANGE_FEED_EMPTY_BATCH_TIME: Knob<f64> = Knob::usual("change_feed_empty_batch_time", 0.005);
pub const CHANGE_FEED_LOCATION_LIMIT: Knob<i64> = Knob::usual("change_feed_location_limit", 10_000);
pub const CHANGE_FEED_POP_TIMEOUT: Knob<f64> = Knob::usual("change_feed_pop_timeout", 10.0);
pub const CHANGE_FEED_START_INTERVAL: Knob<f64> = Knob::usual("change_feed_start_interval", 20.0);
pub const CHANGE_FEED_STREAM_MIN_BYTES: Knob<i64> = Knob::usual("change_feed_stream_min_bytes", 10_000);
pub const CHANGE_QUORUM_BAD_STATE_RETRY_DELAY: Knob<f64> = Knob::usual("change_quorum_bad_state_retry_delay", 2.0);
pub const CHANGE_QUORUM_BAD_STATE_RETRY_TIMES: Knob<i64> = Knob::usual("change_quorum_bad_state_retry_times", 3);
pub const CHANGEFEEDSTREAM_LIMIT_BYTES: Knob<i64> = Knob::usual("changefeedstream_limit_bytes", 1_000_000);
pub const CHAOS_LOGGING_INTERVAL: Knob<f64> = Knob::usual("chaos_logging_interval", 5.0);
pub const CHECK_FREE_PAGE_AMOUNT: Knob<i64> = Knob::usual("check_free_page_amount", 100);
pub const CHECK_OUTSTANDING_INTERVAL: Knob<f64> = Knob::usual("check_outstanding_interval", 0.5);
pub const CHECK_REMOTE_HEALTH_INTERVAL: Knob<f64> = Knob::usual("check_remote_health_interval", 60.0);
pub const CHECK_TEAM_DELAY: Knob<f64> = Knob::usual("check_team_delay", 30.0);
pub const CHECKPOINT_TRANSFER_BLOCK_BYTES: Knob<i64> = Knob::usual("checkpoint_transfer_block_bytes", 40_000_000);
pub const CLEAR_BUFFER_SIZE: Knob<i64> = Knob::usual("clear_buffer_size", 20_000);
pub const CLEAR_TIME_ESTIMATE: Knob<f64> = Knob::usual("clear_time_estimate", 5e-05);
pub const CLI_CONNECT_PARALLELISM: Knob<i64> = Knob::usual("cli_connect_parallelism", 400);
pub const CLI_CONNECT_TIMEOUT: Knob<f64> = Knob::usual("cli_connect_timeout", 10.0);
pub const CLIENT_ENABLE_USING_CLUSTER_ID_KEY: Knob<bool> = Knob::usual("client_enable_using_cluster_id_key", false);
pub const CLIENT_EXAMPLE_AMOUNT: Knob<i64> = Knob::usual("client_example_amount", 20);
pub const CLIENT_REGISTER_INTERVAL: Knob<f64> = Knob::usual("client_register_interval", 600.0);
pub const CLIENT_REQUEST_INTERVAL: Knob<f64> = Knob::usual("client_request_interval", 1.0);
pub const CLUSTER_CONTROLLER_LOGGING_DELAY: Knob<f64> = Knob::usual("cluster_controller_logging_delay", 5.0);
pub const CLUSTER_RECOVERY_EVENT_NAME_PREFIX: Knob<&'static str> = Knob::usual("cluster_recovery_event_name_prefix", "Master");
pub const CODE_COV_TRACE_EVENT_SEVERITY: Knob<i64> = Knob::usual("code_cov_trace_event_severity", 10);
pub const COMMIT_BATCHES_MEM_BYTES_HARD_LIMIT: Knob<i64> = Knob::usual("commit_batches_mem_bytes_hard_limit", 8_589_934_592);
pub const COMMIT_BATCHES_MEM_FRACTION_OF_TOTAL: Knob<f64> = Knob::usual("commit_batches_mem_fraction_of_total", 0.5);
pub const COMMIT_BATCHES_MEM_TO_TOTAL_MEM_SCALE_FACTOR: Knob<f64> = Knob::usual("commit_batches_mem_to_total_mem_scale_factor", 5.0);
pub const COMMIT_PROXY_LIVENESS_TIMEOUT: Knob<f64> = Knob::usual("commit_proxy_liveness_timeout", 20.0);
pub const COMMIT_QUORUM_TIMEOUT: Knob<f64> = Knob::usual("commit_quorum_timeout", 3.0);
pub const COMMIT_SAMPLE_COST: Knob<i64> = Knob::usual("commit_sample_cost", 100);
pub const COMMIT_SLEEP_TIME: Knob<f64> = Knob::usual("commit_sleep_time", 0.0001);
pub const COMMIT_TIME_ESTIMATE: Knob<f64> = Knob::usual("commit_time_estimate", 0.005);
pub const COMMIT_TRANSACTION_BATCH_BYTES_MAX: Knob<i64> = Knob::usual("commit_transaction_batch_bytes_max", 100_000);
pub const COMMIT_TRANSACTION_BATCH_BYTES_MIN: Knob<i64> = Knob::usual("commit_transaction_batch_bytes_min", 100_000);
pub const COMMIT_TRANSACTION_BATCH_BYTES_SCALE_BASE: Knob<f64> = Knob::usual("commit_transaction_batch_bytes_scale_base", 100000.0);
pub const COMMIT_TRANSACTION_BATCH_BYTES_SCALE_POWER: Knob<f64> = Knob::usual("commit_transaction_batch_bytes_scale_power", 0.0);
pub const COMMIT_TRANSACTION_BATCH_COUNT_MAX: Knob<i64> = Knob::usual("commit_transaction_batch_count_max", 32_768);
pub const COMMIT_TRANSACTION_BATCH_INTERVAL_FROM_IDLE: Knob<f64> = Knob::usual("commit_transaction_batch_interval_from_idle", 0.0005);
pub const COMMIT_TRANSACTION_BATCH_INTERVAL_LATENCY_FRACTION: Knob<f64> = Knob::usual("commit_transaction_batch_interval_latency_fraction", 0.1);
pub const COMMIT_TRANSACTION_BATCH_INTERVAL_MAX: Knob<f64> = Knob::usual("commit_transaction_batch_interval_max", 0.02);
pub const COMMIT_TRANSACTION_BATCH_INTERVAL_MIN: Knob<f64> = Knob::usual("commit_transaction_batch_interval_min", 0.001);
pub const COMMIT_TRANSACTION_BATCH_INTERVAL_SMOOTHER_ALPHA: Knob<f64> = Knob::usual("commit_transaction_batch_interval_smoother_alpha", 0.1);
pub const COMMIT_TRIGGER_DELAY: Knob<f64> = Knob::usual("commit_trigger_delay", 0.01);
pub const COMPACTION_INTERVAL: Knob<f64> = Knob::usual("compaction_interval", 300.0);
pub const CONCURRENT_AUDIT_TASK_COUNT_MAX: Knob<i64> = Knob::usual("concurrent_audit_task_count_max", 20);
pub const CONCURRENT_LOG_ROUTER_READS: Knob<i64> = Knob::usual("concurrent_log_router_reads", 5);
pub const CONFIGURATION_ROWS_TO_FETCH: Knob<i64> = Knob::usual("configuration_rows_to_fetch", 20_000);
pub const CONN_FILE: Knob<&'static str> = Knob::usual("conn_file", "");
pub const CONNECTION_CLEANUP_DELAY: Knob<f64> = Knob::usual("connection_cleanup_delay", 100.0);
pub const CONNECTION_ID_TIMEOUT: Knob<f64> = Knob::usual("connection_id_timeout", 600.0);
pub const CONNECTION_LOG_DIRECTORY: Knob<&'static str> = Knob::usual("connection_log_directory", "");
pub const CONNECTION_MONITOR_IDLE_TIMEOUT: Knob<f64> = Knob::usual("connection_monitor_idle_timeout", 180.0);
pub const CONNECTION_MONITOR_INCOMING_IDLE_MULTIPLIER: Knob<f64> = Knob::usual("connection_monitor_incoming_idle_multiplier", 1.2);
pub const CONNECTION_MONITOR_LOOP_TIME: Knob<f64> = Knob::usual("connection_monitor_loop_time", 1.0);
pub const CONNECTION_MONITOR_TIMEOUT: Knob<f64> = Knob::usual("connection_monitor_timeout", 2.0);
pub const CONNECTION_MONITOR_UNREFERENCED_CLOSE_DELAY: Knob<f64> = Knob::usual("connection_monitor_unreferenced_close_delay", 2.0);
pub const CONNECTION_REJECTED_MESSAGE_DELAY: Knob<f64> = Knob::usual("connection_rejected_message_delay", 1.0);
pub const CONSISTENCY_CHECK_BACKWARD_READ: Knob<bool> = Knob::usual("consistency_check_backward_read", false);
pub const CONSISTENCY_CHECK_ONE_ROUND_TARGET_COMPLETION_TIME: Knob<i64> = Knob::usual("consistency_check_one_round_target_completion_time", 604_800);
pub const CONSISTENCY_CHECK_RATE_LIMIT_MAX: Knob<i64> = Knob::usual("consistency_check_rate_limit_max", 50_000_000);
pub const CONSISTENCY_CHECK_URGENT_BATCH_SHARD_COUNT: Knob<i64> = Knob::usual("consistency_check_urgent_batch_shard_count", 10);
pub const CONSISTENCY_CHECK_URGENT_NEXT_WAIT_TIME: Knob<i64> = Knob::usual("consistency_check_urgent_next_wait_time", 600);
pub const CONSISTENCY_CHECK_URGENT_RANGE_BEGIN_0: Knob<&'static str> = Knob::usual("consistency_check_urgent_range_begin_0", "");
pub const CONSISTENCY_CHECK_URGENT_RANGE_BEGIN_1: Knob<&'static str> = Knob::usual("consistency_check_urgent_range_begin_1", "");
pub const CONSISTENCY_CHECK_URGENT_RANGE_BEGIN_2: Knob<&'static str> = Knob::usual("consistency_check_urgent_range_begin_2", "");
pub const CONSISTENCY_CHECK_URGENT_RANGE_BEGIN_3: Knob<&'static str> = Knob::usual("consistency_check_urgent_range_begin_3", "");
pub const CONSISTENCY_CHECK_URGENT_RANGE_END_0: Knob<&'static str> = Knob::usual("consistency_check_urgent_range_end_0", "\\xff\\xff");
pub const CONSISTENCY_CHECK_URGENT_RANGE_END_1: Knob<&'static str> = Knob::usual("consistency_check_urgent_range_end_1", "");
pub const CONSISTENCY_CHECK_URGENT_RANGE_END_2: Knob<&'static str> = Knob::usual("consistency_check_urgent_range_end_2", "");
pub const CONSISTENCY_CHECK_URGENT_RANGE_END_3: Knob<&'static str> = Knob::usual("consistency_check_urgent_range_end_3", "");
pub const CONSISTENCY_CHECK_URGENT_RETRY_DEPTH_MAX: Knob<i64> = Knob::usual("consistency_check_urgent_retry_depth_max", 10);
pub const CONSISTENCYSCAN_FAILURE_TIME: Knob<f64> = Knob::usual("consistencyscan_failure_time", 1.0);
pub const COORDINATED_STATE_ONCONFLICT_POLL_INTERVAL: Knob<f64> = Knob::usual("coordinated_state_onconflict_poll_interval", 1.0);
pub const COORDINATOR_LEADER_CONNECTION_TIMEOUT: Knob<f64> = Knob::usual("coordinator_leader_connection_timeout", 20.0);
pub const COORDINATOR_RECONNECTION_DELAY: Knob<f64> = Knob::usual("coordinator_reconnection_delay", 1.0);
pub const COORDINATOR_REGISTER_INTERVAL: Knob<f64> = Knob::usual("coordinator_register_interval", 5.0);
pub const COPY_LOG_BLOCK_SIZE: Knob<i64> = Knob::derived("copy_log_block_size", 1_000_000, |k| k.get(&LOG_RANGE_BLOCK_SIZE));
pub const COPY_LOG_BLOCKS_PER_TASK: Knob<i64> = Knob::usual("copy_log_blocks_per_task", 1000);
pub const COPY_LOG_PREFETCH_BLOCKS: Knob<i64> = Knob::usual("copy_log_prefetch_blocks", 3);
pub const COPY_LOG_READ_AHEAD_BYTES: Knob<i64> = Knob::derived("copy_log_read_ahead_bytes", 33_333_333, |k| k.get(&BACKUP_LOCK_BYTES) / k.get(&COPY_LOG_PREFETCH_BLOCKS));
pub const COPY_LOG_TASK_DURATION_NANOS: Knob<f64> = Knob::usual("copy_log_task_duration_nanos", 10000000000.0);
pub const CORE_VERSIONSPERSECOND: Knob<i64> = Knob::usual("core_versionspersecond", 1_000_000);
pub const CP_FETCH_TENANTS_OVER_STORAGE_QUOTA_INTERVAL: Knob<i64> = Knob::usual("cp_fetch_tenants_over_storage_quota_interval", 5);
pub const CPU_PIVOT_RATIO: Knob<f64> = Knob::usual("cpu_pivot_ratio", 0.9);
pub const CSI_SAMPLING_PROBABILITY: Knob<f64> = Knob::usual("csi_sampling_probability", -1.0);
pub const CSI_SIZE_LIMIT: Knob<i64> = Knob::usual("csi_size_limit", 9_223_372_036_854_775_807);
pub const CSI_STATUS_DELAY: Knob<f64> = Knob::usual("csi_status_delay", 10.0);
pub const DATA_DISTRIBUTION_FAILURE_REACTION_TIME: Knob<f64> = Knob::usual("data_distribution_failure_reaction_time", 60.0);
pub const DATA_DISTRIBUTION_LOGGING_INTERVAL: Knob<f64> = Knob::usual("data_distribution_logging_interval", 5.0);
pub const DBINFO_BATCH_DELAY: Knob<f64> = Knob::usual("dbinfo_batch_delay", 0.1);
pub const DBINFO_FAILED_DELAY: Knob<f64> = Knob::usual("dbinfo_failed_delay", 1.0);
pub const DBINFO_SEND_AMOUNT: Knob<i64> = Knob::usual("dbinfo_send_amount", 5);
pub const DD_BUILD_EXTRA_TEAMS_OVERRIDE: Knob<i64> = Knob::usual("dd_build_extra_teams_override", 10);
pub const DD_CHECK_INVALID_LOCALITY_DELAY: Knob<i64> = Knob::usual("dd_check_invalid_locality_delay", 60);
pub const DD_ENABLE_REBALANCE_STORAGE_QUEUE_WITH_LIGHT_WRITE_SHARD: Knob<bool> = Knob::usual("dd_enable_rebalance_storage_queue_with_light_write_shard", true);
pub const DD_ENABLE_VERBOSE_TRACING: Knob<bool> = Knob::usual("dd_enable_verbose_tracing", true);
pub const DD_ENABLED_CHECK_DELAY: Knob<f64> = Knob::usual("dd_enabled_check_delay", 1.0);
pub const DD_EXCLUDE_MIN_REPLICAS: Knob<i64> = Knob::usual("dd_exclude_min_replicas", 1);
pub const DD_FAILURE_TIME: Knob<f64> = Knob::usual("dd_failure_time", 1.0);
pub const DD_FETCH_SOURCE_PARALLELISM: Knob<i64> = Knob::usual("dd_fetch_source_parallelism", 1000);
pub const DD_FIX_WRONG_REPLICAS_DELAY: Knob<f64> = Knob::usual("dd_fix_wrong_replicas_delay", 60.0);
pub const DD_LARGE_TEAM_DELAY: Knob<f64> = Knob::usual("dd_large_team_delay", 60.0);
pub const DD_LOCATION_CACHE_SIZE: Knob<i64> = Knob::usual("dd_location_cache_size", 2_000_000);
pub const DD_LONG_STORAGE_QUEUE_TEAM_MAJORITY_PERCENTILE: Knob<f64> = Knob::usual("dd_long_storage_queue_team_majority_percentile", 0.5);
pub const DD_LONG_STORAGE_QUEUE_TIMESPAN: Knob<f64> = Knob::usual("dd_long_storage_queue_timespan", 60.0);
pub const DD_LOW_BANDWIDTH_DELAY: Knob<f64> = Knob::usual("dd_low_bandwidth_delay", 240.0);
pub const DD_MAX_SHARDS_ON_LARGE_TEAMS: Knob<i64> = Knob::usual("dd_max_shards_on_large_teams", 100);
pub const DD_MAXIMUM_LARGE_TEAM_CLEANUP: Knob<i64> = Knob::usual("dd_maximum_large_team_cleanup", 10_000);
pub const DD_MERGE_COALESCE_DELAY: Knob<f64> = Knob::usual("dd_merge_coalesce_delay", 300.0);
pub const DD_MERGE_LIMIT: Knob<i64> = Knob::usual("dd_merge_limit", 2000);
pub const DD_METRICS_REPORT_INTERVAL: Knob<f64> = Knob::usual("dd_metrics_report_interval", 30.0);
pub const DD_MOVE_KEYS_PARALLELISM: Knob<i64> = Knob::usual("dd_move_keys_parallelism", 15);
pub const DD_OVERLAP_PENALTY: Knob<i64> = Knob::usual("dd_overlap_penalty", 10_000);
pub const DD_PHYSICAL_SHARD_MOVE_PROBABILITY: Knob<f64> = Knob::usual("dd_physical_shard_move_probability", 0.0);
pub const DD_PREFER_LOW_READ_UTIL_TEAM: Knob<bool> = Knob::usual("dd_prefer_low_read_util_team", true);
pub const DD_QUEUE_COUNTER_MAX_LOG: Knob<f64> = Knob::usual("dd_queue_counter_max_log", 100.0);
pub const DD_QUEUE_COUNTER_REFRESH_INTERVAL: Knob<f64> = Knob::usual("dd_queue_counter_refresh_interval", 60.0);
pub const DD_QUEUE_COUNTER_SUMMARIZE: Knob<bool> = Knob::usual("dd_queue_counter_summarize", true);
pub const DD_QUEUE_LOGGING_INTERVAL: Knob<f64> = Knob::usual("dd_queue_logging_interval", 5.0);
pub const DD_QUEUE_MAX_KEY_SERVERS: Knob<i64> = Knob::usual("dd_queue_max_key_servers", 100);
pub const DD_REBALANCE_PARALLELISM: Knob<i64> = Knob::usual("dd_rebalance_parallelism", 50);
pub const DD_REBALANCE_RESET_AMOUNT: Knob<i64> = Knob::usual("dd_rebalance_reset_amount", 30);
pub const DD_REBALANCE_STORAGE_QUEUE_TIME_INTERVAL: Knob<f64> = Knob::usual("dd_rebalance_storage_queue_time_interval", 30.0);
pub const DD_REMOVE_STORE_ENGINE_DELAY: Knob<f64> = Knob::usual("dd_remove_store_engine_delay", 60.0);
pub const DD_SHARD_COMPARE_LIMIT: Knob<i64> = Knob::usual("dd_shard_compare_limit", 1000);
pub const DD_SHARD_METRICS_TIMEOUT: Knob<f64> = Knob::usual("dd_shard_metrics_timeout", 60.0);
pub const DD_SHARD_SIZE_GRANULARITY: Knob<i64> = Knob::usual("dd_shard_size_granularity", 5_000_000);
pub const DD_SHARD_SIZE_GRANULARITY_SIM: Knob<i64> = Knob::usual("dd_shard_size_granularity_sim", 500_000);
pub const DD_SHARD_TRACKING_LOG_SEVERITY: Knob<i64> = Knob::usual("dd_shard_tracking_log_severity", 1);
pub const DD_SHARD_USABLE_REGION_CHECK_RATE: Knob<i64> = Knob::usual("dd_shard_usable_region_check_rate", 0);
pub const DD_SS_ALLOWED_VERSIONLAG: Knob<i64> = Knob::usual("dd_ss_allowed_versionlag", 200_000_000);
pub const DD_SS_FAILURE_VERSIONLAG: Knob<i64> = Knob::usual("dd_ss_failure_versionlag", 250_000_000);
pub const DD_SS_STUCK_TIME_LIMIT: Knob<f64> = Knob::usual("dd_ss_stuck_time_limit", 300.0);
pub const DD_STALL_CHECK_DELAY: Knob<f64> = Knob::usual("dd_stall_check_delay", 0.4);
pub const DD_STORAGE_WIGGLE_MIN_SS_AGE_SEC: Knob<i64> = Knob::usual("dd_storage_wiggle_min_ss_age_sec", 3_024_000);
pub const DD_STORAGE_WIGGLE_PAUSE_THRESHOLD: Knob<i64> = Knob::usual("dd_storage_wiggle_pause_threshold", 10);
pub const DD_STORAGE_WIGGLE_STUCK_THRESHOLD: Knob<i64> = Knob::usual("dd_storage_wiggle_stuck_threshold", 20);
pub const DD_TEAM_PIVOT_UPDATE_DELAY: Knob<f64> = Knob::usual("dd_team_pivot_update_delay", 5.0);
pub const DD_TEAM_ZERO_SERVER_LEFT_LOG_DELAY: Knob<i64> = Knob::usual("dd_team_zero_server_left_log_delay", 120);
pub const DD_TEAMS_INFO_PRINT_INTERVAL: Knob<i64> = Knob::usual("dd_teams_info_print_interval", 60);
pub const DD_TEAMS_INFO_PRINT_YIELD_COUNT: Knob<i64> = Knob::usual("dd_teams_info_print_yield_count", 100);
pub const DD_TENANT_AWARENESS_ENABLED: Knob<bool> = Knob::usual("dd_tenant_awareness_enabled", false);
pub const DD_TRACE_MOVE_BYTES_AVERAGE_INTERVAL: Knob<f64> = Knob::usual("dd_trace_move_bytes_average_interval", 120.0);
pub const DD_VALIDATE_LOCALITY: Knob<bool> = Knob::usual("dd_validate_locality", true);
pub const DD_VALIDATE_SERVER_TEAM_COUNT_AFTER_BUILD_TEAM: Knob<bool> = Knob::usual("dd_validate_server_team_count_after_build_team", false);
pub const DD_WAIT_TSS_DATA_MOVE_DELAY: Knob<f64> = Knob::usual("dd_wait_tss_data_move_delay", 15.0);
pub const DD_ZERO_HEALTHY_TEAM_DELAY: Knob<f64> = Knob::usual("dd_zero_healthy_team_delay", 1.0);
pub const DEBOUNCE_RECRUITING_DELAY: Knob<f64> = Knob::usual("debounce_recruiting_delay", 5.0);
pub const DEBUG_USE_GRV_CACHE_CHANCE: Knob<f64> = Knob::usual("debug_use_grv_cache_chance", -1.0);
pub const DEFAULT_AUTO_COMMIT_PROXIES: Knob<i64> = Knob::usual("default_auto_commit_proxies", 3);
pub const DEFAULT_AUTO_GRV_PROXIES: Knob<i64> = Knob::usual("default_auto_grv_proxies", 1);
pub const DEFAULT_AUTO_LOGS: Knob<i64> = Knob::usual("default_auto_logs", 3);
pub const DEFAULT_AUTO_RESOLVERS: Knob<i64> = Knob::usual("default_auto_resolvers", 1);
pub const DEFAULT_BACKOFF: Knob<f64> = Knob::usual("default_backoff", 0.01);
pub const DEFAULT_COMMIT_GRV_PROXIES_RATIO: Knob<i64> = Knob::usual("default_commit_grv_proxies_ratio", 3);
pub const DEFAULT_FDB_ROCKSDB_COLUMN_FAMILY: Knob<&'static str> = Knob::usual("default_fdb_rocksdb_column_family", "fdb");
pub const DEFAULT_MAX_BACKOFF: Knob<f64> = Knob::usual("default_max_backoff", 1.0);
pub const DEFAULT_MAX_GRV_PROXIES: Knob<i64> = Knob::usual("default_max_grv_proxies", 4);
pub const DEFAULT_MAX_OUTSTANDING_WATCHES: Knob<i64> = Knob::usual("default_max_outstanding_watches", 10_000);
pub const DEGRADED_RESET_INTERVAL: Knob<f64> = Knob::usual("degraded_reset_interval", 86400.0);
pub const DEGRADED_WARNING_LIMIT: Knob<f64> = Knob::usual("degraded_warning_limit", 1.0);
pub const DEGRADED_WARNING_RESET_DELAY: Knob<f64> = Knob::usual("degraded_warning_reset_delay", 604800.0);
pub const DELAY_JITTER_OFFSET: Knob<f64> = Knob::usual("delay_jitter_offset", 0.9);
pub const DELAY_JITTER_RANGE: Knob<f64> = Knob::usual("delay_jitter_range", 0.2);
pub const DESIRED_GET_MORE_DELAY: Knob<f64> = Knob::usual("desired_get_more_delay", 0.005);
pub const DESIRED_MAX_SHARDS_PER_TEAM: Knob<i64> = Knob::usual("desired_max_shards_per_team", 1000);
pub const DESIRED_OUTSTANDING_MESSAGES: Knob<i64> = Knob::usual("desired_outstanding_messages", 5000);
pub const DESIRED_TEAMS_PER_SERVER: Knob<i64> = Knob::usual("desired_teams_per_server", 5);
pub const DESIRED_TOTAL_BYTES: Knob<i64> = Knob::usual("desired_total_bytes", 150_000);
pub const DESIRED_UPDATE_BYTES: Knob<i64> = Knob::derived("desired_update_bytes", 300_000, |k| 2 * k.get(&DESIRED_TOTAL_BYTES));
pub const DEST_OVERLOADED_DELAY: Knob<f64> = Knob::usual("dest_overloaded_delay", 0.2);
pub const DETAILED_HEALTH_METRICS_MAX_STALENESS: Knob<f64> = Knob::usual("detailed_health_metrics_max_staleness", 5.0);
pub const DETAILED_METRIC_UPDATE_RATE: Knob<f64> = Knob::usual("detailed_metric_update_rate", 5.0);
pub const DISABLE_ASSERTS: Knob<i64> = Knob::usual("disable_asserts", 0);
pub const DISABLE_DUPLICATE_LOG_WARNING: Knob<bool> = Knob::usual("disable_duplicate_log_warning", false);
pub const DISABLE_POSIX_KERNEL_AIO: Knob<i64> = Knob::usual("disable_posix_kernel_aio", 0);
pub const DISABLED_ENCRYPTION_PROBABILITY_SIM: Knob<f64> = Knob::usual("disabled_encryption_probability_sim", 0.9);
pub const DISK_QUEUE_ADAPTER_MAX_SWITCH_TIME: Knob<f64> = Knob::usual("disk_queue_adapter_max_switch_time", 5.0);
pub const DISK_QUEUE_ADAPTER_MIN_SWITCH_TIME: Knob<f64> = Knob::usual("disk_queue_adapter_min_switch_time", 1.0);
pub const DISK_QUEUE_FILE_EXTENSION_BYTES: Knob<i64> = Knob::usual("disk_queue_file_extension_bytes", 10_485_760);
pub const DISK_QUEUE_FILE_SHRINK_BYTES: Knob<i64> = Knob::usual("disk_queue_file_shrink_bytes", 104_857_600);
pub const DISK_QUEUE_MAX_TRUNCATE_BYTES: Knob<i64> = Knob::usual("disk_queue_max_truncate_bytes", 2_147_483_648);
pub const DURABILITY_LAG_INCREASE_RATE: Knob<f64> = Knob::usual("durability_lag_increase_rate", 1.001);
pub const DURABILITY_LAG_REDUCTION_RATE: Knob<f64> = Knob::usual("durability_lag_reduction_rate", 0.9999);
pub const DURABILITY_LAG_UNLIMITED_THRESHOLD: Knob<i64> = Knob::usual("durability_lag_unlimited_threshold", 50_000_000);
pub const EIO_MAX_PARALLELISM: Knob<i64> = Knob::usual("eio_max_parallelism", 4);
pub const EIO_USE_ODIRECT: Knob<i64> = Knob::usual("eio_use_odirect", 0);
pub const EKP_HEALTH_CHECK_REQUEST_TIMEOUT: Knob<f64> = Knob::usual("ekp_health_check_request_timeout", 10.0);
pub const EMPTY_READ_PENALTY: Knob<i64> = Knob::usual("empty_read_penalty", 20);
pub const ENABLE_ACCUMULATIVE_CHECKSUM: Knob<bool> = Knob::usual("enable_accumulative_checksum", false);
pub const ENABLE_AUDIT_VERBOSE_TRACE: Knob<bool> = Knob::usual("enable_audit_verbose_trace", false);
pub const ENABLE_BLOB_GRANULE_COMPRESSION: Knob<bool> = Knob::usual("enable_blob_granule_compression", false);
pub const ENABLE_BLOB_GRANULE_FILE_LOGICAL_SIZE: Knob<bool> = Knob::usual("enable_blob_granule_file_logical_size", false);
pub const ENABLE_CHAOS_FEATURES: Knob<bool> = Knob::usual("enable_chaos_features", false);
pub const ENABLE_CLEAR_RANGE_EAGER_READS: Knob<bool> = Knob::usual("enable_clear_range_eager_reads", true);
pub const ENABLE_CONFIGURABLE_ENCRYPTION: Knob<bool> = Knob::usual("enable_configurable_encryption", true);
pub const ENABLE_COORDINATOR_DNS_CACHE: Knob<bool> = Knob::usual("enable_coordinator_dns_cache", false);
pub const ENABLE_CROSS_CLUSTER_SUPPORT: Knob<bool> = Knob::usual("enable_cross_cluster_support", true);
pub const ENABLE_DD_PHYSICAL_SHARD: Knob<bool> = Knob::usual("enable_dd_physical_shard", false);
pub const ENABLE_DETAILED_TLOG_POP_TRACE: Knob<bool> = Knob::usual("enable_detailed_tlog_pop_trace", false);
pub const ENABLE_ENCRYPTION_CPU_TIME_LOGGING: Knob<bool> = Knob::usual("enable_encryption_cpu_time_logging", false);
pub const ENABLE_MUTATION_CHECKSUM: Knob<bool> = Knob::usual("enable_mutation_checksum", false);
pub const ENABLE_PHYSICAL_SHARD_MOVE_EXPERIMENT: Knob<bool> = Knob::usual("enable_physical_shard_move_experiment", false);
pub const ENABLE_REBALANCE_STORAGE_QUEUE: Knob<bool> = Knob::usual("enable_rebalance_storage_queue", false);
pub const ENABLE_REST_KMS_COMMUNICATION: Knob<bool> = Knob::usual("enable_rest_kms_communication", false);
pub const ENABLE_SHARDED_ROCKSDB: Knob<bool> = Knob::usual("enable_sharded_rocksdb", false);
pub const ENABLE_STORAGE_QUEUE_AWARE_TEAM_SELECTION: Knob<bool> = Knob::usual("enable_storage_queue_aware_team_selection", false);
pub const ENABLE_VERSION_VECTOR: Knob<bool> = Knob::usual("enable_version_vector", false);
pub const ENABLE_VERSION_VECTOR_HA_OPTIMIZATION: Knob<bool> = Knob::usual("enable_version_vector_ha_optimization", false);
pub const ENABLE_VERSION_VECTOR_TLOG_UNICAST: Knob<bool> = Knob::usual("enable_version_vector_tlog_unicast", false);
pub const ENABLE_WORKER_HEALTH_MONITOR: Knob<bool> = Knob::usual("enable_worker_health_monitor", false);
pub const ENABLE_WRITE_BASED_SHARD_SPLIT: Knob<bool> = Knob::usual("enable_write_based_shard_split", false);
pub const ENCRYPT_CIPHER_KEY_CACHE_TTL: Knob<i64> = Knob::usual("encrypt_cipher_key_cache_ttl", 600);
pub const ENCRYPT_HEADER_AES_CTR_AES_CMAC_AUTH_VERSION: Knob<i64> = Knob::usual("encrypt_header_aes_ctr_aes_cmac_auth_version", 1);
pub const ENCRYPT_HEADER_AES_CTR_HMAC_SHA_AUTH_VERSION: Knob<i64> = Knob::usual("encrypt_header_aes_ctr_hmac_sha_auth_version", 1);
pub const ENCRYPT_HEADER_AES_CTR_NO_AUTH_VERSION: Knob<i64> = Knob::usual("encrypt_header_aes_ctr_no_auth_version", 1);
pub const ENCRYPT_HEADER_AUTH_TOKEN_ALGO: Knob<i64> = Knob::usual("encrypt_header_auth_token_algo", 0);
pub const ENCRYPT_HEADER_AUTH_TOKEN_ENABLED: Knob<bool> = Knob::usual("encrypt_header_auth_token_enabled", false);
pub const ENCRYPT_HEADER_FLAGS_VERSION: Knob<i64> = Knob::usual("encrypt_header_flags_version", 1);
pub const ENCRYPT_INPLACE_ENABLED: Knob<bool> = Knob::usual("encrypt_inplace_enabled", false);
pub const ENCRYPT_KEY_CACHE_LATENCY_LOGGING_INTERVAL: Knob<f64> = Knob::usual("encrypt_key_cache_latency_logging_interval", 60.0);
pub const ENCRYPT_KEY_CACHE_LOGGING_INTERVAL: Knob<f64> = Knob::usual("encrypt_key_cache_logging_interval", 5.0);
pub const ENCRYPT_KEY_CACHE_LOGGING_SKETCH_ACCURACY: Knob<f64> = Knob::usual("encrypt_key_cache_logging_sketch_accuracy", 0.01);
pub const ENCRYPT_KEY_HEALTH_CHECK_INTERVAL: Knob<i64> = Knob::usual("encrypt_key_health_check_interval", 10);
pub const ENCRYPT_KEY_PROXY_FAILURE_TIME: Knob<f64> = Knob::usual("encrypt_key_proxy_failure_time", 0.1);
pub const ENCRYPT_KEY_REFRESH_INTERVAL: Knob<i64> = Knob::usual("encrypt_key_refresh_interval", 480);
pub const ENCRYPT_PROXY_MAX_DBG_TRACE_LENGTH: Knob<i64> = Knob::usual("encrypt_proxy_max_dbg_trace_length", 100_000);
pub const ENCRYPTION_BLOCK_SIZE: Knob<i64> = Knob::usual("encryption_block_size", 4096);
pub const ENCRYPTION_LOGGING_INTERVAL: Knob<f64> = Knob::usual("encryption_logging_interval", 5.0);
pub const ENFORCE_SHARD_COUNT_PER_TEAM: Knob<bool> = Knob::usual("enforce_shard_count_per_team", false);
pub const ENFORCE_TAG_THROTTLING_ON_PROXIES: Knob<bool> = Knob::derived("enforce_tag_throttling_on_proxies", true, |k| k.get(&GLOBAL_TAG_THROTTLING));
pub const ENFORCED_MIN_RECOVERY_DURATION: Knob<f64> = Knob::usual("enforced_min_recovery_duration", 0.085);
pub const EXPECTED_COMMIT_PROXY_FITNESS: Knob<i64> = Knob::usual("expected_commit_proxy_fitness", 2);
pub const EXPECTED_GRV_PROXY_FITNESS: Knob<i64> = Knob::usual("expected_grv_proxy_fitness", 2);
pub const EXPECTED_LOG_ROUTER_FITNESS: Knob<i64> = Knob::usual("expected_log_router_fitness", 2);
pub const EXPECTED_MASTER_FITNESS: Knob<i64> = Knob::usual("expected_master_fitness", 2);
pub const EXPECTED_RESOLVER_FITNESS: Knob<i64> = Knob::usual("expected_resolver_fitness", 2);
pub const EXPECTED_TLOG_FITNESS: Knob<i64> = Knob::usual("expected_tlog_fitness", 2);
pub const FAILURE_DETECTION_DELAY: Knob<i64> = Knob::usual("failure_detection_delay", 4);
pub const FAILURE_MAX_DELAY: Knob<f64> = Knob::usual("failure_max_delay", 5.0);
pub const FAILURE_MIN_DELAY: Knob<f64> = Knob::usual("failure_min_delay", 4.0);
pub const FAST_ALLOC_ALLOW_GUARD_PAGES: Knob<bool> = Knob::usual("fast_alloc_allow_guard_pages", false);
pub const FAST_ALLOC_LOGGING_BYTES: Knob<f64> = Knob::usual("fast_alloc_logging_bytes", 10000000.0);
pub const FAST_NETWORK_LATENCY: Knob<f64> = Knob::usual("fast_network_latency", 0.0008);
pub const FAST_WATCH_TIMEOUT: Knob<f64> = Knob::usual("fast_watch_timeout", 20.0);
pub const FASTRESTORE_APPLIER_FETCH_KEYS_SIZE: Knob<i64> = Knob::usual("fastrestore_applier_fetch_keys_size", 100);
pub const FASTRESTORE_ATOMICOP_WEIGHT: Knob<i64> = Knob::usual("fastrestore_atomicop_weight", 1);
pub const SERVER_FASTRESTORE_ATOMICOP_WEIGHT: Knob<i64> = Knob::usual("fastrestore_atomicop_weight", 1).fixed();
pub const FASTRESTORE_DUMP_INSERT_RANGE_VERSION: Knob<bool> = Knob::usual("fastrestore_dump_insert_range_version", false);
pub const FASTRESTORE_EXPENSIVE_VALIDATION: Knob<bool> = Knob::usual("fastrestore_expensive_validation", false);
pub const FASTRESTORE_FAILURE_TIMEOUT: Knob<i64> = Knob::usual("fastrestore_failure_timeout", 3600);
pub const FASTRESTORE_GET_RANGE_VERSIONS_EXPENSIVE: Knob<bool> = Knob::usual("fastrestore_get_range_versions_expensive", false);
pub const FASTRESTORE_HEARTBEAT_DELAY: Knob<i64> = Knob::usual("fastrestore_heartbeat_delay", 10);
pub const FASTRESTORE_HEARTBEAT_INTERVAL: Knob<i64> = Knob::usual("fastrestore_heartbeat_interval", 60);
pub const FASTRESTORE_HEARTBEAT_MAX_DELAY: Knob<i64> = Knob::usual("fastrestore_heartbeat_max_delay", 10);
pub const FASTRESTORE_LOADER_SEND_MUTATION_MSG_BYTES: Knob<i64> = Knob::usual("fastrestore_loader_send_mutation_msg_bytes", 1_048_576);
pub const FASTRESTORE_MEMORY_THRESHOLD_MB_SOFT: Knob<i64> = Knob::usual("fastrestore_memory_threshold_mb_soft", 6144);
pub const FASTRESTORE_MONITOR_LEADER_DELAY: Knob<i64> = Knob::usual("fastrestore_monitor_leader_delay", 5);
pub const FASTRESTORE_NOT_WRITE_DB: Knob<bool> = Knob::usual("fastrestore_not_write_db", false);
pub const FASTRESTORE_NUM_APPLIERS: Knob<i64> = Knob::usual("fastrestore_num_appliers", 3);
pub const FASTRESTORE_NUM_LOADERS: Knob<i64> = Knob::usual("fastrestore_num_loaders", 3);
pub const FASTRESTORE_NUM_TRACE_EVENTS: Knob<i64> = Knob::usual("fastrestore_num_trace_events", 100);
pub const FASTRESTORE_RATE_UPDATE_SECONDS: Knob<f64> = Knob::usual("fastrestore_rate_update_seconds", 1.0);
pub const FASTRESTORE_REQBATCH_LOG: Knob<bool> = Knob::usual("fastrestore_reqbatch_log", false);
pub const FASTRESTORE_REQBATCH_PARALLEL: Knob<i64> = Knob::usual("fastrestore_reqbatch_parallel", 50);
pub const FASTRESTORE_ROLE_LOGGING_DELAY: Knob<i64> = Knob::usual("fastrestore_role_logging_delay", 5);
pub const FASTRESTORE_SAMPLE_MSG_BYTES: Knob<i64> = Knob::usual("fastrestore_sample_msg_bytes", 1_048_576);
pub const FASTRESTORE_SAMPLING_PERCENT: Knob<f64> = Knob::usual("fastrestore_sampling_percent", 100.0);
pub const FASTRESTORE_SCHED_INFLIGHT_LOAD_REQS: Knob<i64> = Knob::usual("fastrestore_sched_inflight_load_reqs", 50);
pub const FASTRESTORE_SCHED_INFLIGHT_SEND_REQS: Knob<i64> = Knob::usual("fastrestore_sched_inflight_send_reqs", 3);
pub const FASTRESTORE_SCHED_INFLIGHT_SENDPARAM_THRESHOLD: Knob<i64> = Knob::usual("fastrestore_sched_inflight_sendparam_threshold", 10);
pub const FASTRESTORE_SCHED_LOAD_REQ_BATCHSIZE: Knob<i64> = Knob::usual("fastrestore_sched_load_req_batchsize", 5);
pub const FASTRESTORE_SCHED_MAX_CPU_PERCENT: Knob<i64> = Knob::usual("fastrestore_sched_max_cpu_percent", 90);
pub const FASTRESTORE_SCHED_SEND_FUTURE_VB_REQS_BATCH: Knob<i64> = Knob::usual("fastrestore_sched_send_future_vb_reqs_batch", 2);
pub const FASTRESTORE_SCHED_TARGET_CPU_PERCENT: Knob<i64> = Knob::usual("fastrestore_sched_target_cpu_percent", 70);
pub const FASTRESTORE_SCHED_UPDATE_DELAY: Knob<f64> = Knob::usual("fastrestore_sched_update_delay", 0.1);
pub const FASTRESTORE_STRAGGLER_THRESHOLD_SECONDS: Knob<i64> = Knob::usual("fastrestore_straggler_threshold_seconds", 60);
pub const FASTRESTORE_TRACK_REQUEST_LATENCY: Knob<bool> = Knob::usual("fastrestore_track_request_latency", false);
pub const FASTRESTORE_TXN_BATCH_MAX_BYTES: Knob<f64> = Knob::usual("fastrestore_txn_batch_max_bytes", 1048576.0);
pub const FASTRESTORE_TXN_CLEAR_MAX: Knob<i64> = Knob::usual("fastrestore_txn_clear_max", 100);
pub const FASTRESTORE_TXN_EXTRA_DELAY: Knob<f64> = Knob::usual("fastrestore_txn_extra_delay", 0.0);
pub const FASTRESTORE_TXN_RETRY_MAX: Knob<i64> = Knob::usual("fastrestore_txn_retry_max", 10);
pub const FASTRESTORE_UPDATE_PROCESS_STATS_INTERVAL: Knob<i64> = Knob::usual("fastrestore_update_process_stats_interval", 5);
pub const FASTRESTORE_USE_LOG_FILE: Knob<bool> = Knob::usual("fastrestore_use_log_file", true);
pub const FASTRESTORE_USE_RANGE_FILE: Knob<bool> = Knob::usual("fastrestore_use_range_file", true);
pub const FASTRESTORE_VB_LAUNCH_DELAY: Knob<f64> = Knob::usual("fastrestore_vb_launch_delay", 1.0);
pub const FASTRESTORE_VB_MONITOR_DELAY: Knob<i64> = Knob::usual("fastrestore_vb_monitor_delay", 30);
pub const FASTRESTORE_VB_PARALLELISM: Knob<i64> = Knob::usual("fastrestore_vb_parallelism", 5);
pub const FASTRESTORE_VERSIONBATCH_MAX_BYTES: Knob<f64> = Knob::usual("fastrestore_versionbatch_max_bytes", 10485760.0);
pub const FASTRESTORE_WAIT_FOR_MEMORY_LATENCY: Knob<i64> = Knob::usual("fastrestore_wait_for_memory_latency", 10);
pub const FASTRESTORE_WRITE_BW_MB: Knob<f64> = Knob::usual("fastrestore_write_bw_mb", 70.0);
pub const FETCH_BLOCK_BYTES: Knob<i64> = Knob::usual("fetch_block_bytes", 2_000_000);
pub const FETCH_CHANGES_TIMEOUT: Knob<f64> = Knob::usual("fetch_changes_timeout", 3.0);
pub const FETCH_KEYS_LOWER_PRIORITY: Knob<i64> = Knob::usual("fetch_keys_lower_priority", 0);
pub const FETCH_KEYS_PARALLELISM: Knob<i64> = Knob::usual("fetch_keys_parallelism", 2);
pub const FETCH_KEYS_PARALLELISM_BYTES: Knob<i64> = Knob::usual("fetch_keys_parallelism_bytes", 4_000_000);
pub const FETCH_KEYS_PARALLELISM_CHANGE_FEED: Knob<i64> = Knob::usual("fetch_keys_parallelism_change_feed", 6);
pub const FETCH_KEYS_TOO_LONG_TIME_CRITERIA: Knob<f64> = Knob::usual("fetch_keys_too_long_time_criteria", 300.0);
pub const FETCH_SHARD_BUFFER_BYTE_LIMIT: Knob<i64> = Knob::usual("fetch_shard_buffer_byte_limit", 20_000_000);
pub const FETCH_SHARD_UPDATES_BYTE_LIMIT: Knob<i64> = Knob::usual("fetch_shard_updates_byte_limit", 2_500_000);
pub const FETCH_USING_BLOB: Knob<bool> = Knob::usual("fetch_using_blob", false);
pub const FETCH_USING_STREAMING: Knob<bool> = Knob::usual("fetch_using_streaming", false);
pub const FILE_LATENCY_SKETCH_ACCURACY: Knob<f64> = Knob::usual("file_latency_sketch_accuracy", 0.01);
pub const FLOW_CACHEDFILE_WRITE_IO_SIZE: Knob<i64> = Knob::usual("flow_cachedfile_write_io_size", 0);
pub const FLOW_TCP_NODELAY: Knob<i64> = Knob::usual("flow_tcp_nodelay", 1);
pub const FLOW_TCP_QUICKACK: Knob<i64> = Knob::usual("flow_tcp_quickack", 0);
pub const FORCE_GRV_CACHE_OFF: Knob<bool> = Knob::usual("force_grv_cache_off", false);
pub const FORCE_RECOVERY_CHECK_DELAY: Knob<f64> = Knob::usual("force_recovery_check_delay", 5.0);
pub const FORWARD_REQUEST_TOO_OLD: Knob<f64> = Knob::usual("forward_request_too_old", 345600.0);
pub const FRACTION_INDEX_BYTELIMIT_PREFETCH: Knob<f64> = Knob::usual("fraction_index_bytelimit_prefetch", 0.2);
pub const FUTURE_VERSION_BACKOFF_GROWTH: Knob<f64> = Knob::usual("future_version_backoff_growth", 2.0);
pub const FUTURE_VERSION_DELAY: Knob<f64> = Knob::usual("future_version_delay", 1.0);
pub const FUTURE_VERSION_INITIAL_BACKOFF: Knob<f64> = Knob::usual("future_version_initial_backoff", 1.0);
pub const FUTURE_VERSION_MAX_BACKOFF: Knob<f64> = Knob::usual("future_version_max_backoff", 8.0);
pub const FUTURE_VERSION_RETRY_DELAY: Knob<f64> = Knob::usual("future_version_retry_delay", 0.01);
pub const GENERATE_DATA_ENABLED: Knob<bool> = Knob::usual("generate_data_enabled", false);
pub const GENERATE_DATA_PER_VERSION_MAX: Knob<i64> = Knob::usual("generate_data_per_version_max", 10_000);
pub const GET_COMMITTED_VERSION_TIMEOUT: Knob<f64> = Knob::usual("get_committed_version_timeout", 3.0);
pub const GET_GENERATION_QUORUM_TIMEOUT: Knob<f64> = Knob::usual("get_generation_quorum_timeout", 3.0);
pub const GET_KNOB_TIMEOUT: Knob<f64> = Knob::usual("get_knob_timeout", 3.0);
pub const GET_RANGE_SHARD_LIMIT: Knob<i64> = Knob::usual("get_range_shard_limit", 2);
pub const GET_SNAPSHOT_AND_CHANGES_TIMEOUT: Knob<f64> = Knob::usual("get_snapshot_and_changes_timeout", 3.0);
pub const GLOBAL_CONFIG_MIGRATE_TIMEOUT: Knob<f64> = Knob::usual("global_config_migrate_timeout", 5.0);
pub const GLOBAL_CONFIG_REFRESH_BACKOFF: Knob<f64> = Knob::usual("global_config_refresh_backoff", 0.5);
pub const GLOBAL_CONFIG_REFRESH_INTERVAL: Knob<f64> = Knob::usual("global_config_refresh_interval", 1.0);
pub const GLOBAL_CONFIG_REFRESH_MAX_BACKOFF: Knob<f64> = Knob::usual("global_config_refresh_max_backoff", 60.0);
pub const GLOBAL_CONFIG_REFRESH_TIMEOUT: Knob<f64> = Knob::usual("global_config_refresh_timeout", 10.0);
pub const SERVER_GLOBAL_CONFIG_REFRESH_TIMEOUT: Knob<f64> = Knob::usual("global_config_refresh_timeout", 10.0).fixed();
pub const GLOBAL_TAG_THROTTLING: Knob<bool> = Knob::usual("global_tag_throttling", true);
pub const GLOBAL_TAG_THROTTLING_COST_FOLDING_TIME: Knob<f64> = Knob::usual("global_tag_throttling_cost_folding_time", 10.0);
pub const GLOBAL_TAG_THROTTLING_MAX_TAGS_TRACKED: Knob<i64> = Knob::usual("global_tag_throttling_max_tags_tracked", 10);
pub const GLOBAL_TAG_THROTTLING_MIN_RATE: Knob<f64> = Knob::usual("global_tag_throttling_min_rate", 1.0);
pub const GLOBAL_TAG_THROTTLING_PROXY_LOGGING_INTERVAL: Knob<f64> = Knob::usual("global_tag_throttling_proxy_logging_interval", 60.0);
pub const GLOBAL_TAG_THROTTLING_REPORT_ONLY: Knob<bool> = Knob::usual("global_tag_throttling_report_only", false);
pub const GLOBAL_TAG_THROTTLING_RW_FUNGIBILITY_RATIO: Knob<f64> = Knob::usual("global_tag_throttling_rw_fungibility_ratio", 4.0);
pub const GLOBAL_TAG_THROTTLING_TAG_EXPIRE_AFTER: Knob<i64> = Knob::usual("global_tag_throttling_tag_expire_after", 240);
pub const GLOBAL_TAG_THROTTLING_TARGET_RATE_FOLDING_TIME: Knob<f64> = Knob::usual("global_tag_throttling_target_rate_folding_time", 10.0);
pub const GLOBAL_TAG_THROTTLING_TRACE_INTERVAL: Knob<f64> = Knob::usual("global_tag_throttling_trace_interval", 5.0);
pub const GLOBAL_TAG_THROTTLING_TRANSACTION_COUNT_FOLDING_TIME: Knob<f64> = Knob::usual("global_tag_throttling_transaction_count_folding_time", 2.0);
pub const GLOBAL_TAG_THROTTLING_TRANSACTION_RATE_FOLDING_TIME: Knob<f64> = Knob::usual("global_tag_throttling_transaction_rate_folding_time", 10.0);
pub const GRAY_FAILURE_ENABLE_TLOG_RECOVERY_MONITORING: Knob<bool> = Knob::usual("gray_failure_enable_tlog_recovery_monitoring", true);
pub const GRV_BATCH_TIMEOUT: Knob<f64> = Knob::usual("grv_batch_timeout", 0.005);
pub const GRV_CACHE_RK_COOLDOWN: Knob<f64> = Knob::usual("grv_cache_rk_cooldown", 60.0);
pub const GRV_ERROR_RETRY_DELAY: Knob<f64> = Knob::usual("grv_error_retry_delay", 5.0);
pub const GRV_SUSTAINED_THROTTLING_THRESHOLD: Knob<f64> = Knob::usual("grv_sustained_throttling_threshold", 0.1);
pub const HEALTH_MONITOR_CLIENT_REQUEST_INTERVAL_SECS: Knob<i64> = Knob::usual("health_monitor_client_request_interval_secs", 30);
pub const HEALTH_MONITOR_CONNECTION_MAX_CLOSED: Knob<i64> = Knob::usual("health_monitor_connection_max_closed", 5);
pub const HEALTH_MONITOR_MARK_FAILED_UNSTABLE_CONNECTIONS: Knob<bool> = Knob::usual("health_monitor_mark_failed_unstable_connections", true);
pub const HEALTH_POLL_TIME: Knob<f64> = Knob::usual("health_poll_time", 1.0);
pub const HEAP_PROFILER_INTERVAL: Knob<f64> = Knob::usual("heap_profiler_interval", 30.0);
pub const HEARTBEAT_FREQUENCY: Knob<f64> = Knob::usual("heartbeat_frequency", 0.5);
pub const HISTOGRAM_REPORT_INTERVAL: Knob<f64> = Knob::usual("histogram_report_interval", 300.0);
pub const HOSTNAME_RECONNECT_INIT_INTERVAL: Knob<f64> = Knob::usual("hostname_reconnect_init_interval", 0.05);
pub const HOSTNAME_RECONNECT_MAX_INTERVAL: Knob<f64> = Knob::usual("hostname_reconnect_max_interval", 1.0);
pub const HOSTNAME_RESOLVE_INIT_INTERVAL: Knob<f64> = Knob::usual("hostname_resolve_init_interval", 0.05);
pub const HOSTNAME_RESOLVE_MAX_INTERVAL: Knob<f64> = Knob::usual("hostname_resolve_max_interval", 1.0);
pub const HTTP_READ_SIZE: Knob<i64> = Knob::usual("http_read_size", 131_072);
pub const HTTP_REQUEST_AWS_V4_HEADER: Knob<bool> = Knob::usual("http_request_aws_v4_header", true);
pub const HTTP_REQUEST_ID_HEADER: Knob<&'static str> = Knob::usual("http_request_id_header", "");
pub const HTTP_RESPONSE_SKIP_VERIFY_CHECKSUM_FOR_PARTIAL_CONTENT: Knob<bool> = Knob::usual("http_response_skip_verify_checksum_for_partial_content", false);
pub const HTTP_SEND_SIZE: Knob<i64> = Knob::usual("http_send_size", 32_768);
pub const HTTP_VERBOSE_LEVEL: Knob<i64> = Knob::usual("http_verbose_level", 0);
pub const HUGE_ARENA_LOGGING_BYTES: Knob<f64> = Knob::usual("huge_arena_logging_bytes", 100000000.0);
pub const HUGE_ARENA_LOGGING_INTERVAL: Knob<f64> = Knob::usual("huge_arena_logging_interval", 5.0);
pub const IDEMPOTENCY_ID_IN_MEMORY_LIFETIME: Knob<f64> = Knob::usual("idempotency_id_in_memory_lifetime", 10.0);
pub const IDEMPOTENCY_IDS_CLEANER_POLLING_INTERVAL: Knob<f64> = Knob::usual("idempotency_ids_cleaner_polling_interval", 10.0);
pub const IDEMPOTENCY_IDS_MIN_AGE_SECONDS: Knob<f64> = Knob::usual("idempotency_ids_min_age_seconds", 604800.0);
pub const INCOMPATIBLE_PEER_DELAY_BEFORE_LOGGING: Knob<f64> = Knob::usual("incompatible_peer_delay_before_logging", 5.0);
pub const INCOMPATIBLE_PEERS_LOGGING_INTERVAL: Knob<f64> = Knob::usual("incompatible_peers_logging_interval", 600.0);
pub const INCOMPLETE_SHARD_PLUS: Knob<i64> = Knob::usual("incomplete_shard_plus", 4096);
pub const INCREMENTAL_DELETE_INTERVAL: Knob<f64> = Knob::usual("incremental_delete_interval", 1.0);
pub const INCREMENTAL_DELETE_TRUNCATE_AMOUNT: Knob<i64> = Knob::usual("incremental_delete_truncate_amount", 500_000_000);
pub const INFLIGHT_PENALTY_HEALTHY: Knob<f64> = Knob::usual("inflight_penalty_healthy", 1.0);
pub const INFLIGHT_PENALTY_ONE_LEFT: Knob<f64> = Knob::usual("inflight_penalty_one_left", 1000.0);
pub const INFLIGHT_PENALTY_UNHEALTHY: Knob<f64> = Knob::usual("inflight_penalty_unhealthy", 500.0);
pub const INIT_MID_SHARD_BYTES: Knob<i64> = Knob::usual("init_mid_shard_bytes", 10_000_000);
pub const INITIAL_DURABILITY_LAG_MULTIPLIER: Knob<f64> = Knob::usual("initial_durability_lag_multiplier", 1.02);
pub const INITIAL_FAILURE_REACTION_DELAY: Knob<f64> = Knob::usual("initial_failure_reaction_delay", 30.0);
pub const INITIAL_RECONNECTION_TIME: Knob<f64> = Knob::usual("initial_reconnection_time", 0.05);
pub const INITIAL_UPDATE_CROSS_DC_INFO_DELAY: Knob<f64> = Knob::usual("initial_update_cross_dc_info_delay", 300.0);
pub const INSTANT_SECOND_REQUEST_MULTIPLIER: Knob<f64> = Knob::usual("instant_second_request_multiplier", 2.0);
pub const IOPS_UNITS_PER_SAMPLE: Knob<i64> = Knob::derived("iops_units_per_sample", 12_000, |k| (10_000_000.0 / k.get(&STORAGE_METRICS_AVERAGE_INTERVAL_PER_KSECONDS) / 100.0) as i64);
pub const IS_ACCEPTABLE_DELAY: Knob<f64> = Knob::usual("is_acceptable_delay", 1.5);
pub const KAIO_LATENCY_LOGGING_INTERVAL: Knob<f64> = Knob::usual("kaio_latency_logging_interval", 30.0);
pub const KAIO_LATENCY_SKETCH_ACCURACY: Knob<f64> = Knob::usual("kaio_latency_sketch_accuracy", 0.01);
pub const KEY_BYTES_PER_SAMPLE: Knob<i64> = Knob::usual("key_bytes_per_sample", 20_000);
pub const KEY_LOCATION_MAX_QUEUE_SIZE: Knob<i64> = Knob::usual("key_location_max_queue_size", 1_000_000);
pub const KEY_SERVER_SHARD_BYTES: Knob<i64> = Knob::usual("key_server_shard_bytes", 500_000_000);
pub const KEY_SIZE_LIMIT: Knob<i64> = Knob::usual("key_size_limit", 10_000);
pub const KMS_CONNECTOR_TYPE: Knob<&'static str> = Knob::usual("kms_connector_type", "RESTKmsConnector");
pub const KRM_GET_RANGE_LIMIT: Knob<i64> = Knob::usual("krm_get_range_limit", 100_000);
pub const KRM_GET_RANGE_LIMIT_BYTES: Knob<i64> = Knob::usual("krm_get_range_limit_bytes", 100_000_000);
pub const LAST_LIMITED_RATIO: Knob<f64> = Knob::usual("last_limited_ratio", 2.0);
pub const LATENCY_METRICS_LOGGING_INTERVAL: Knob<f64> = Knob::usual("latency_metrics_logging_interval", 60.0);
pub const LATENCY_SKETCH_ACCURACY: Knob<f64> = Knob::usual("latency_sketch_accuracy", 0.01);
pub const LEGACY_TLOG_UPGRADE_ENTRIES_PER_VERSION: Knob<i64> = Knob::usual("legacy_tlog_upgrade_entries_per_version", 100);
pub const LOAD_BALANCE_BACKOFF_RATE: Knob<f64> = Knob::usual("load_balance_backoff_rate", 2.0);
pub const LOAD_BALANCE_DC_ID_LOCALITY_ENABLED: Knob<i64> = Knob::usual("load_balance_dc_id_locality_enabled", 1);
pub const LOAD_BALANCE_MAX_BACKOFF: Knob<f64> = Knob::usual("load_balance_max_backoff", 5.0);
pub const LOAD_BALANCE_MAX_BAD_OPTIONS: Knob<i64> = Knob::usual("load_balance_max_bad_options", 1);
pub const LOAD_BALANCE_PENALTY_IS_BAD: Knob<bool> = Knob::usual("load_balance_penalty_is_bad", true);
pub const LOAD_BALANCE_START_BACKOFF: Knob<f64> = Knob::usual("load_balance_start_backoff", 0.01);
pub const LOAD_BALANCE_TSS_MISMATCH_TRACE_FULL: Knob<bool> = Knob::usual("load_balance_tss_mismatch_trace_full", false);
pub const LOAD_BALANCE_TSS_MISMATCH_VERIFY_SS: Knob<bool> = Knob::usual("load_balance_tss_mismatch_verify_ss", true);
pub const LOAD_BALANCE_TSS_TIMEOUT: Knob<f64> = Knob::usual("load_balance_tss_timeout", 5.0);
pub const LOAD_BALANCE_ZONE_ID_LOCALITY_ENABLED: Knob<i64> = Knob::usual("load_balance_zone_id_locality_enabled", 0);
pub const LOCATION_CACHE_ENDPOINT_FAILURE_GRACE_PERIOD: Knob<f64> = Knob::usual("location_cache_endpoint_failure_grace_period", 60.0);
pub const LOCATION_CACHE_EVICTION_SIZE: Knob<i64> = Knob::usual("location_cache_eviction_size", 600_000);
pub const LOCATION_CACHE_EVICTION_SIZE_SIM: Knob<i64> = Knob::usual("location_cache_eviction_size_sim", 10);
pub const LOCATION_CACHE_FAILED_ENDPOINT_RETRY_INTERVAL: Knob<f64> = Knob::usual("location_cache_failed_endpoint_retry_interval", 60.0);
pub const LOG_CONNECTION_ATTEMPTS_ENABLED: Knob<bool> = Knob::usual("log_connection_attempts_enabled", false);
pub const LOG_CONNECTION_INTERVAL_SECS: Knob<i64> = Knob::usual("log_connection_interval_secs", 3);
pub const LOG_DIRECTORY: Knob<&'static str> = Knob::usual("log_directory", ".");
pub const LOG_ON_COMPLETION_DELAY: Knob<f64> = Knob::derived("log_on_completion_delay", 5.0, |k| k.get(&DD_QUEUE_LOGGING_INTERVAL));
pub const LOG_RANGE_BLOCK_SIZE: Knob<i64> = Knob::derived("log_range_block_size", 1_000_000, |k| k.get(&CORE_VERSIONSPERSECOND));
pub const LOG_ROUTER_PEEK_FROM_SATELLITES_PREFERRED: Knob<i64> = Knob::usual("log_router_peek_from_satellites_preferred", 1);
pub const LOG_ROUTER_PEEK_SWITCH_DC_TIME: Knob<f64> = Knob::usual("log_router_peek_switch_dc_time", 60.0);
pub const LOG_SYSTEM_PUSHED_DATA_BLOCK_SIZE: Knob<i64> = Knob::usual("log_system_pushed_data_block_size", 100_000);
pub const LOGGING_COMPLETE_STORAGE_COMMIT_PROBABILITY: Knob<f64> = Knob::usual("logging_complete_storage_commit_probability", 0.001);
pub const LOGGING_RECENT_STORAGE_COMMIT_SIZE: Knob<i64> = Knob::usual("logging_recent_storage_commit_size", 20);
pub const LOGGING_ROCKSDB_BG_WORK_PERIOD_SEC: Knob<f64> = Knob::usual("logging_rocksdb_bg_work_period_sec", 300.0);
pub const LOGGING_ROCKSDB_BG_WORK_PROBABILITY: Knob<f64> = Knob::usual("logging_rocksdb_bg_work_probability", 0.001);
pub const LOGGING_ROCKSDB_BG_WORK_WHEN_IO_TIMEOUT: Knob<bool> = Knob::usual("logging_rocksdb_bg_work_when_io_timeout", true);
pub const LOGGING_STORAGE_COMMIT_WHEN_IO_TIMEOUT: Knob<bool> = Knob::usual("logging_storage_commit_when_io_timeout", true);
pub const LONG_BYTE_SAMPLE_RECOVERY_DELAY: Knob<f64> = Knob::usual("long_byte_sample_recovery_delay", 60.0);
pub const LOW_PRIORITY_DELAY_COUNT: Knob<i64> = Knob::usual("low_priority_delay_count", 5);
pub const LOW_PRIORITY_DURABILITY_LAG: Knob<i64> = Knob::usual("low_priority_durability_lag", 200_000_000);
pub const LOW_PRIORITY_MAX_DELAY: Knob<f64> = Knob::usual("low_priority_max_delay", 5.0);
pub const LOW_PRIORITY_STORAGE_QUEUE_BYTES: Knob<i64> = Knob::usual("low_priority_storage_queue_bytes", 77_500_000_000);
pub const MASTER_FAILURE_REACTION_TIME: Knob<f64> = Knob::usual("master_failure_reaction_time", 0.4);
pub const MASTER_FAILURE_SLOPE_DURING_RECOVERY: Knob<f64> = Knob::usual("master_failure_slope_during_recovery", 0.1);
pub const MASTER_SPIN_DELAY: Knob<f64> = Knob::usual("master_spin_delay", 1.0);
pub const MAX_ADDED_SOURCES_MULTIPLIER: Knob<f64> = Knob::usual("max_added_sources_multiplier", 0.0);
pub const MAX_AUTO_THROTTLED_TRANSACTION_TAGS: Knob<i64> = Knob::usual("max_auto_throttled_transaction_tags", 5);
pub const MAX_BATCH_SIZE: Knob<i64> = Knob::usual("max_batch_size", 1000);
pub const MAX_BUGGIFIED_DELAY: Knob<f64> = Knob::usual("max_buggified_delay", 0.0);
pub const MAX_BYTE_SAMPLE_CLEAR_MAP_SIZE: Knob<i64> = Knob::usual("max_byte_sample_clear_map_size", 1_000_000_000);
pub const MAX_CACHE_VERSIONS: Knob<i64> = Knob::usual("max_cache_versions", 10_000_000);
pub const MAX_CLIENT_STATUS_AGE: Knob<f64> = Knob::usual("max_client_status_age", 1.0);
pub const MAX_CLOGGING_LATENCY: Knob<f64> = Knob::usual("max_clogging_latency", 0.0);
pub const MAX_COALESCE_DELAY: Knob<f64> = Knob::usual("max_coalesce_delay", 2e-05);
pub const MAX_COMMIT_BATCH_INTERVAL: Knob<f64> = Knob::usual("max_commit_batch_interval", 2.0);
pub const MAX_COMMIT_PROXY_CONNECTIONS: Knob<i64> = Knob::usual("max_commit_proxy_connections", 5);
pub const MAX_COMMIT_UPDATES: Knob<i64> = Knob::usual("max_commit_updates", 2000);
pub const MAX_COMPUTE_DURATION_LOG_CUTOFF: Knob<f64> = Knob::usual("max_compute_duration_log_cutoff", 0.05);
pub const MAX_COMPUTE_PER_OPERATION: Knob<f64> = Knob::usual("max_compute_per_operation", 0.1);
pub const MAX_COORDINATOR_SNAPSHOT_FAULT_TOLERANCE: Knob<i64> = Knob::usual("max_coordinator_snapshot_fault_tolerance", 1);
pub const MAX_DATA_CLUSTERS: Knob<i64> = Knob::usual("max_data_clusters", 100_000);
pub const MAX_DECRYPTED_BLOCKS: Knob<i64> = Knob::usual("max_decrypted_blocks", 10);
pub const MAX_DELAY_CC_WORST_FIT_CANDIDACY_SECONDS: Knob<f64> = Knob::usual("max_delay_cc_worst_fit_candidacy_seconds", 30.0);
pub const MAX_DEST_CPU_PERCENT: Knob<f64> = Knob::usual("max_dest_cpu_percent", 100.0);
pub const MAX_EVICT_ATTEMPTS: Knob<i64> = Knob::usual("max_evict_attempts", 100);
pub const MAX_FORKED_PROCESS_OUTPUT: Knob<i64> = Knob::usual("max_forked_process_output", 1024);
pub const MAX_GENERATIONS: Knob<f64> = Knob::usual("max_generations", 100.0);
pub const MAX_GENERATIONS_OVERRIDE: Knob<f64> = Knob::usual("max_generations_override", 0.0);
pub const MAX_GENERATIONS_SIM: Knob<f64> = Knob::usual("max_generations_sim", 50.0);
pub const MAX_GRV_PROXY_CONNECTIONS: Knob<i64> = Knob::usual("max_grv_proxy_connections", 3);
pub const MAX_LAGGING_REQUESTS_OUTSTANDING: Knob<i64> = Knob::usual("max_lagging_requests_outstanding", 100_000);
pub const MAX_LARGE_SHARD_BYTES: Knob<i64> = Knob::usual("max_large_shard_bytes", 1_000_000_000);
pub const MAX_MACHINES_FALLING_BEHIND: Knob<i64> = Knob::usual("max_machines_falling_behind", 1);
pub const MAX_MANUAL_THROTTLED_TRANSACTION_TAGS: Knob<i64> = Knob::usual("max_manual_throttled_transaction_tags", 40);
pub const MAX_MESSAGE_SIZE: Knob<i64> = Knob::derived("max_message_size", 120_009, |k| k.get(&LOG_SYSTEM_PUSHED_DATA_BLOCK_SIZE).max(120_001) + 8);
pub const MAX_METRIC_LEVEL: Knob<i64> = Knob::usual("max_metric_level", 25);
pub const MAX_METRIC_SIZE: Knob<i64> = Knob::usual("max_metric_size", 2500);
pub const MAX_METRICS: Knob<i64> = Knob::usual("max_metrics", 600);
pub const MAX_NOTIFICATIONS: Knob<i64> = Knob::usual("max_notifications", 100_000);
pub const MAX_OPEN_TIME: Knob<f64> = Knob::usual("max_open_time", 0.0012);
pub const MAX_OUTSTANDING: Knob<i64> = Knob::usual("max_outstanding", 64);
pub const MAX_OUTSTANDING_WAIT_FAILURE_REQUESTS: Knob<i64> = Knob::usual("max_outstanding_wait_failure_requests", 250);
pub const MAX_PACKET_SEND_BYTES: Knob<i64> = Knob::usual("max_packet_send_bytes", 131_072);
pub const MAX_PARALLEL_QUICK_GET_VALUE: Knob<i64> = Knob::usual("max_parallel_quick_get_value", 10);
pub const MAX_PHYSICAL_SHARD_BYTES: Knob<i64> = Knob::usual("max_physical_shard_bytes", 10_000_000);
pub const MAX_PRIOR_MODIFICATION_DELAY: Knob<f64> = Knob::usual("max_prior_modification_delay", 1.0);
pub const MAX_PROXY_COMPUTE: Knob<f64> = Knob::usual("max_proxy_compute", 2.0);
pub const MAX_PROXY_CONTACT_LAG: Knob<f64> = Knob::usual("max_proxy_contact_lag", 0.2);
pub const MAX_QUEUE_COMMIT_BYTES: Knob<i64> = Knob::usual("max_queue_commit_bytes", 15_000_000);
pub const MAX_READ_TRANSACTION_LIFE_VERSIONS: Knob<i64> = Knob::derived("max_read_transaction_life_versions", 5_000_000, |k| 5 * k.get(&SERVER_VERSIONS_PER_SECOND));
pub const MAX_REBOOT_TIME: Knob<f64> = Knob::usual("max_reboot_time", 5.0);
pub const MAX_RECONNECTION_TIME: Knob<f64> = Knob::usual("max_reconnection_time", 0.5);
pub const MAX_RECOVERY_TIME: Knob<f64> = Knob::usual("max_recovery_time", 20.0);
pub const MAX_RECOVERY_VERSIONS: Knob<i64> = Knob::derived("max_recovery_versions", 200_000_000, |k| 200 * k.get(&SERVER_VERSIONS_PER_SECOND));
pub const MAX_RUNLOOP_SLEEP_DELAY: Knob<f64> = Knob::usual("max_runloop_sleep_delay", 0.0);
pub const MAX_SHARD_BYTES: Knob<i64> = Knob::usual("max_shard_bytes", 500_000_000);
pub const MAX_SKIP_TAGS: Knob<i64> = Knob::usual("max_skip_tags", 1);
pub const MAX_STATUS_REQUESTS_PER_SECOND: Knob<f64> = Knob::usual("max_status_requests_per_second", 256.0);
pub const MAX_STORAGE_COMMIT_TIME: Knob<f64> = Knob::usual("max_storage_commit_time", 200.0);
pub const MAX_STORAGE_SERVER_WATCH_BYTES: Knob<i64> = Knob::usual("max_storage_server_watch_bytes", 100_000_000);
pub const MAX_STORAGE_SNAPSHOT_FAULT_TOLERANCE: Knob<i64> = Knob::usual("max_storage_snapshot_fault_tolerance", 1);
pub const MAX_TAGS_PER_TRANSACTION: Knob<i64> = Knob::usual("max_tags_per_transaction", 5);
pub const MAX_TEAMS_PER_SERVER: Knob<i64> = Knob::derived("max_teams_per_server", 25, |k| 5 * k.get(&DESIRED_TEAMS_PER_SERVER));
pub const MAX_TENANTS_PER_CLUSTER: Knob<i64> = Knob::usual("max_tenants_per_cluster", 1_000_000);
pub const MAX_TL_SS_VERSION_DIFFERENCE: Knob<f64> = Knob::usual("max_tl_ss_version_difference", 1e+99);
pub const MAX_TL_SS_VERSION_DIFFERENCE_BATCH: Knob<f64> = Knob::usual("max_tl_ss_version_difference_batch", 1e+99);
pub const MAX_TPS_HISTORY_SAMPLES: Knob<i64> = Knob::usual("max_tps_history_samples", 600);
pub const MAX_TRACE_EVENT_LENGTH: Knob<i64> = Knob::usual("max_trace_event_length", 4000);
pub const MAX_TRACE_FIELD_LENGTH: Knob<i64> = Knob::usual("max_trace_field_length", 495);
pub const MAX_TRACE_LINES: Knob<i64> = Knob::usual("max_trace_lines", 1_000_000);
pub const MAX_TRACE_SUPPRESSIONS: Knob<i64> = Knob::usual("max_trace_suppressions", 10_000);
pub const MAX_TRANSACTION_TAG_LENGTH: Knob<i64> = Knob::usual("max_transaction_tag_length", 255);
pub const MAX_TRANSACTIONS_PER_BYTE: Knob<f64> = Knob::usual("max_transactions_per_byte", 1000.0);
pub const MAX_TXS_POP_VERSION_HISTORY: Knob<i64> = Knob::usual("max_txs_pop_version_history", 100_000);
pub const MAX_TXS_SEND_MEMORY: Knob<i64> = Knob::usual("max_txs_send_memory", 10_000_000);
pub const MAX_VERSION_CACHE_LAG: Knob<f64> = Knob::usual("max_version_cache_lag", 0.1);
pub const MAX_VERSION_DIFFERENCE: Knob<i64> = Knob::derived("max_version_difference", 20_000_000, |k| 20 * k.get(&SERVER_VERSIONS_PER_SECOND));
pub const MAX_VERSION_RATE_MODIFIER: Knob<f64> = Knob::usual("max_version_rate_modifier", 0.1);
pub const MAX_VERSION_RATE_OFFSET: Knob<i64> = Knob::derived("max_version_rate_offset", 1_000_000, |k| k.get(&SERVER_VERSIONS_PER_SECOND));
pub const MAX_VERSIONS_IN_FLIGHT: Knob<i64> = Knob::derived("max_versions_in_flight", 100_000_000, |k| 100 * k.get(&SERVER_VERSIONS_PER_SECOND));
pub const MAX_VERSIONS_IN_FLIGHT_FORCED: Knob<i64> = Knob::derived("max_versions_in_flight_forced", 600_000_000_000, |k| 600_000 * k.get(&SERVER_VERSIONS_PER_SECOND));
pub const MAX_WRITE_TRANSACTION_LIFE_VERSIONS: Knob<i64> = Knob::derived("max_write_transaction_life_versions", 5_000_000, |k| 5 * k.get(&SERVER_VERSIONS_PER_SECOND));
pub const MAXIMUM_PEEK_BYTES: Knob<i64> = Knob::usual("maximum_peek_bytes", 10_000_000);
pub const MEMORY_USAGE_CHECK_INTERVAL: Knob<f64> = Knob::usual("memory_usage_check_interval", 1.0);
pub const MERGE_RELOCATION_PARALLELISM_PER_TEAM: Knob<f64> = Knob::usual("merge_relocation_parallelism_per_team", 6.0);
pub const METACLUSTER_ASSIGNMENT_AVAILABILITY_TIMEOUT: Knob<f64> = Knob::usual("metacluster_assignment_availability_timeout", 10.0);
pub const METACLUSTER_ASSIGNMENT_CLUSTERS_TO_CHECK: Knob<i64> = Knob::usual("metacluster_assignment_clusters_to_check", 5);
pub const METACLUSTER_ASSIGNMENT_FIRST_CHOICE_DELAY: Knob<f64> = Knob::usual("metacluster_assignment_first_choice_delay", 1.0);
pub const METACLUSTER_RESTORE_BATCH_SIZE: Knob<i64> = Knob::usual("metacluster_restore_batch_size", 1000);
pub const METADATA_VERSION_CACHE_SIZE: Knob<i64> = Knob::usual("metadata_version_cache_size", 1000);
pub const METRIC_DELAY: Knob<f64> = Knob::usual("metric_delay", 0.1);
pub const METRIC_LEVEL_DIVISOR: Knob<f64> = Knob::usual("metric_level_divisor", 1.3862943611198906);
pub const METRIC_LIMIT_RESPONSE_FACTOR: Knob<i64> = Knob::usual("metric_limit_response_factor", 10);
pub const METRIC_LIMIT_START_QUEUE_SIZE: Knob<i64> = Knob::usual("metric_limit_start_queue_size", 10);
pub const METRIC_UPDATE_RATE: Knob<f64> = Knob::usual("metric_update_rate", 0.1);
pub const METRICS_DATA_MODEL: Knob<&'static str> = Knob::usual("metrics_data_model", "none");
pub const METRICS_EMISSION_INTERVAL: Knob<f64> = Knob::usual("metrics_emission_interval", 30.0);
pub const METRICS_EMIT_DDSKETCH: Knob<bool> = Knob::usual("metrics_emit_ddsketch", false);
pub const MID_SHARD_SIZE_MAX_STALENESS: Knob<f64> = Knob::usual("mid_shard_size_max_staleness", 10.0);
pub const MIN_AVAILABLE_SPACE: Knob<i64> = Knob::usual("min_available_space", 100_000_000);
pub const MIN_AVAILABLE_SPACE_RATIO: Knob<f64> = Knob::usual("min_available_space_ratio", 0.05);
pub const MIN_AVAILABLE_SPACE_RATIO_SAFETY_BUFFER: Knob<f64> = Knob::usual("min_available_space_ratio_safety_buffer", 0.01);
pub const MIN_BALANCE_DIFFERENCE: Knob<i64> = Knob::usual("min_balance_difference", 1_000_000);
pub const MIN_BALANCE_TIME: Knob<f64> = Knob::usual("min_balance_time", 0.2);
pub const MIN_BW_HISTORY: Knob<i64> = Knob::usual("min_bw_history", 10);
pub const MIN_BYTE_SAMPLING_PROBABILITY: Knob<f64> = Knob::usual("min_byte_sampling_probability", 0.0);
pub const MIN_CLEANUP_SECONDS: Knob<f64> = Knob::usual("min_cleanup_seconds", 3600.0);
pub const MIN_COALESCE_DELAY: Knob<f64> = Knob::usual("min_coalesce_delay", 1e-05);
pub const MIN_CONFIRM_INTERVAL: Knob<f64> = Knob::usual("min_confirm_interval", 0.05);
pub const MIN_DELAY_CC_WORST_FIT_CANDIDACY_SECONDS: Knob<f64> = Knob::usual("min_delay_cc_worst_fit_candidacy_seconds", 10.0);
pub const MIN_LOGGED_PRIORITY_BUSY_FRACTION: Knob<f64> = Knob::usual("min_logged_priority_busy_fraction", 0.05);
pub const MIN_NETWORK_LATENCY: Knob<f64> = Knob::usual("min_network_latency", 0.0001);
pub const MIN_NOTIFICATIONS: Knob<i64> = Knob::usual("min_notifications", 100);
pub const MIN_OPEN_TIME: Knob<f64> = Knob::usual("min_open_time", 0.0002);
pub const MIN_PACKET_BUFFER_BYTES: Knob<i64> = Knob::usual("min_packet_buffer_bytes", 4096);
pub const MIN_PACKET_BUFFER_FREE_BYTES: Knob<i64> = Knob::usual("min_packet_buffer_free_bytes", 256);
pub const MIN_REBOOT_TIME: Knob<f64> = Knob::usual("min_reboot_time", 4.0);
pub const MIN_SHARD_BYTES: Knob<i64> = Knob::usual("min_shard_bytes", 10_000_000);
pub const MIN_SUBMIT: Knob<i64> = Knob::usual("min_submit", 10);
pub const MIN_TAG_COST: Knob<f64> = Knob::usual("min_tag_cost", 200.0);
pub const MIN_TAG_READ_PAGES_RATE: Knob<i64> = Knob::usual("min_tag_read_pages_rate", 100);
pub const MIN_TAG_WRITE_PAGES_RATE: Knob<i64> = Knob::usual("min_tag_write_pages_rate", 100);
pub const MIN_TRACE_SEVERITY: Knob<i64> = Knob::usual("min_trace_severity", 10);
pub const MOVE_KEYS_KRM_LIMIT: Knob<i64> = Knob::usual("move_keys_krm_limit", 2000);
pub const MOVE_KEYS_KRM_LIMIT_BYTES: Knob<i64> = Knob::usual("move_keys_krm_limit_bytes", 100_000);
pub const MOVE_SHARD_KRM_BYTE_LIMIT: Knob<i64> = Knob::usual("move_shard_krm_byte_limit", 1_000_000);
pub const MOVE_SHARD_KRM_ROW_LIMIT: Knob<i64> = Knob::usual("move_shard_krm_row_limit", 20_000);
pub const MOVEKEYS_LOCK_POLLING_DELAY: Knob<f64> = Knob::usual("movekeys_lock_polling_delay", 5.0);
pub const MOVING_WINDOW_SAMPLE_SIZE: Knob<i64> = Knob::usual("moving_window_sample_size", 10_000_000);
pub const MULTI_CURSOR_PRE_FETCH_LIMIT: Knob<i64> = Knob::usual("multi_cursor_pre_fetch_limit", 10);
pub const MUTATION_BLOCK_SIZE: Knob<i64> = Knob::usual("mutation_block_size", 10_000);
pub const NEEDED_TPS_HISTORY_SAMPLES: Knob<i64> = Knob::usual("needed_tps_history_samples", 200);
pub const NETWORK_BUSYNESS_MONITOR_INTERVAL: Knob<f64> = Knob::usual("network_busyness_monitor_interval", 1.0);
pub const NETWORK_TEST_CLIENT_COUNT: Knob<i64> = Knob::usual("network_test_client_count", 30);
pub const NETWORK_TEST_REPLY_SIZE: Knob<i64> = Knob::usual("network_test_reply_size", 600_000);
pub const NETWORK_TEST_REQUEST_COUNT: Knob<i64> = Knob::usual("network_test_request_count", 0);
pub const NETWORK_TEST_REQUEST_SIZE: Knob<i64> = Knob::usual("network_test_request_size", 1);
pub const NETWORK_TEST_SCRIPT_MODE: Knob<bool> = Knob::usual("network_test_script_mode", false);
pub const NO_RECENT_UPDATES_DURATION: Knob<f64> = Knob::usual("no_recent_updates_duration", 20.0);
pub const NON_DURABLE_MAX_WRITE_DELAY: Knob<f64> = Knob::usual("non_durable_max_write_delay", 2.0);
pub const NOTIFICATION_FULL_CLEAR_TIME: Knob<f64> = Knob::usual("notification_full_clear_time", 10000.0);
pub const OPS_READ_UNITES_PER_SAMPLE: Knob<i64> = Knob::derived("ops_read_unites_per_sample", 12_000, |k| (100.0 * k.get(&STORAGE_METRICS_AVERAGE_INTERVAL)) as i64);
pub const OTEL_UDP_EMISSION_ADDR: Knob<&'static str> = Knob::usual("otel_udp_emission_addr", "127.0.0.1");
pub const OTEL_UDP_EMISSION_PORT: Knob<i64> = Knob::usual("otel_udp_emission_port", 8903);
pub const PACKET_LIMIT: Knob<i64> = Knob::usual("packet_limit", 104_857_600);
pub const PACKET_WARNING: Knob<i64> = Knob::usual("packet_warning", 2_097_152);
pub const PAGE_CACHE_4K: Knob<i64> = Knob::usual("page_cache_4k", 2_147_483_648);
pub const PAGE_CACHE_64K: Knob<i64> = Knob::usual("page_cache_64k", 209_715_200);
pub const PAGE_CACHE_TRUNCATE_LOOKUP_FRACTION: Knob<f64> = Knob::usual("page_cache_truncate_lookup_fraction", 0.1);
pub const PAGE_WRITE_CHECKSUM_HISTORY: Knob<i64> = Knob::usual("page_write_checksum_history", 0);
pub const PARALLEL_GET_MORE_REQUESTS: Knob<i64> = Knob::usual("parallel_get_more_requests", 32);
pub const PEEK_BATCHING_EMPTY_MSG: Knob<bool> = Knob::usual("peek_batching_empty_msg", true);
pub const PEEK_BATCHING_EMPTY_MSG_INTERVAL: Knob<f64> = Knob::usual("peek_batching_empty_msg_interval", 0.005);
pub const PEEK_COUNT_SMALL_MESSAGES: Knob<bool> = Knob::usual("peek_count_small_messages", false);
pub const PEEK_LOGGING_AMOUNT: Knob<i64> = Knob::usual("peek_logging_amount", 5);
pub const PEEK_LOGGING_DELAY: Knob<f64> = Knob::usual("peek_logging_delay", 5.0);
pub const PEEK_MAX_LATENCY: Knob<f64> = Knob::usual("peek_max_latency", 0.5);
pub const PEEK_RESET_INTERVAL: Knob<f64> = Knob::usual("peek_reset_interval", 300.0);
pub const PEEK_STATS_INTERVAL: Knob<f64> = Knob::usual("peek_stats_interval", 10.0);
pub const PEEK_STATS_SLOW_AMOUNT: Knob<f64> = Knob::usual("peek_stats_slow_amount", 2.0);
pub const PEEK_STATS_SLOW_RATIO: Knob<f64> = Knob::usual("peek_stats_slow_ratio", 0.5);
pub const PEEK_TRACKER_EXPIRATION_TIME: Knob<f64> = Knob::usual("peek_tracker_expiration_time", 600.0);
pub const PEEK_USING_STREAMING: Knob<bool> = Knob::usual("peek_using_streaming", false);
pub const PEER_DEGRADATION_CONNECTION_FAILURE_COUNT: Knob<i64> = Knob::usual("peer_degradation_connection_failure_count", 5);
pub const PEER_LATENCY_CHECK_MIN_POPULATION: Knob<i64> = Knob::usual("peer_latency_check_min_population", 30);
pub const PEER_LATENCY_DEGRADATION_PERCENTILE: Knob<f64> = Knob::usual("peer_latency_degradation_percentile", 0.5);
pub const PEER_LATENCY_DEGRADATION_PERCENTILE_SATELLITE: Knob<f64> = Knob::usual("peer_latency_degradation_percentile_satellite", 0.5);
pub const PEER_LATENCY_DEGRADATION_THRESHOLD: Knob<f64> = Knob::usual("peer_latency_degradation_threshold", 0.05);
pub const PEER_LATENCY_DEGRADATION_THRESHOLD_SATELLITE: Knob<f64> = Knob::usual("peer_latency_degradation_threshold_satellite", 0.1);
pub const PEER_TIMEOUT_PERCENTAGE_DEGRADATION_THRESHOLD: Knob<f64> = Knob::usual("peer_timeout_percentage_degradation_threshold", 0.1);
pub const PEER_UNAVAILABLE_FOR_LONG_TIME_TIMEOUT: Knob<i64> = Knob::usual("peer_unavailable_for_long_time_timeout", 3600);
pub const PERPETUAL_WIGGLE_DELAY: Knob<f64> = Knob::usual("perpetual_wiggle_delay", 60.0);
pub const PERPETUAL_WIGGLE_DISABLE_REMOVER: Knob<bool> = Knob::usual("perpetual_wiggle_disable_remover", true);
pub const PERPETUAL_WIGGLE_MIN_AVAILABLE_SPACE_RATIO: Knob<f64> = Knob::usual("perpetual_wiggle_min_available_space_ratio", 0.3);
pub const PERPETUAL_WIGGLE_MIN_BYTES_BALANCE_RATIO: Knob<f64> = Knob::usual("perpetual_wiggle_min_bytes_balance_ratio", 0.85);
pub const PERPETUAL_WIGGLE_PAUSE_AFTER_TSS_TARGET_MET: Knob<bool> = Knob::usual("perpetual_wiggle_pause_after_tss_target_met", true);
pub const PERPETUAL_WIGGLE_SMALL_LOAD_RATIO: Knob<f64> = Knob::usual("perpetual_wiggle_small_load_ratio", 10.0);
pub const PERSIST_FINISH_AUDIT_COUNT: Knob<i64> = Knob::usual("persist_finish_audit_count", 10);
pub const PHYSICAL_SHARD_METRICS_DELAY: Knob<f64> = Knob::usual("physical_shard_metrics_delay", 300.0);
pub const PHYSICAL_SHARD_MOVE_LOG_SEVERITY: Knob<i64> = Knob::usual("physical_shard_move_log_severity", 1);
pub const PHYSICAL_SHARD_MOVE_VERBOSE_TRACKING: Knob<bool> = Knob::usual("physical_shard_move_verbose_tracking", false);
pub const PING_LOGGING_INTERVAL: Knob<f64> = Knob::usual("ping_logging_interval", 3.0);
pub const PING_SKETCH_ACCURACY: Knob<f64> = Knob::usual("ping_sketch_accuracy", 0.1);
pub const POLICY_GENERATIONS: Knob<i64> = Knob::usual("policy_generations", 100);
pub const POLICY_RATING_TESTS: Knob<i64> = Knob::usual("policy_rating_tests", 200);
pub const POLLING_FREQUENCY: Knob<f64> = Knob::usual("polling_frequency", 2.0);
pub const POP_FROM_LOG_DELAY: Knob<f64> = Knob::usual("pop_from_log_delay", 1.0);
pub const PREFIX_COMPRESS_KVS_MEM_SNAPSHOTS: Knob<bool> = Knob::usual("prefix_compress_kvs_mem_snapshots", true);
pub const PREVENT_FAST_SPIN_DELAY: Knob<f64> = Knob::usual("prevent_fast_spin_delay", 0.01);
pub const PRIORITY_ENFORCE_MOVE_OUT_OF_PHYSICAL_SHARD: Knob<i64> = Knob::usual("priority_enforce_move_out_of_physical_shard", 960);
pub const PRIORITY_MERGE_SHARD: Knob<i64> = Knob::usual("priority_merge_shard", 340);
pub const PRIORITY_PERPETUAL_STORAGE_WIGGLE: Knob<i64> = Knob::usual("priority_perpetual_storage_wiggle", 141);
pub const PRIORITY_POPULATE_REGION: Knob<i64> = Knob::usual("priority_populate_region", 600);
pub const PRIORITY_REBALANCE_OVERUTILIZED_TEAM: Knob<i64> = Knob::usual("priority_rebalance_overutilized_team", 122);
pub const PRIORITY_REBALANCE_READ_OVERUTIL_TEAM: Knob<i64> = Knob::usual("priority_rebalance_read_overutil_team", 123);
pub const PRIORITY_REBALANCE_READ_UNDERUTIL_TEAM: Knob<i64> = Knob::usual("priority_rebalance_read_underutil_team", 121);
pub const PRIORITY_REBALANCE_STORAGE_QUEUE: Knob<i64> = Knob::usual("priority_rebalance_storage_queue", 124);
pub const PRIORITY_REBALANCE_UNDERUTILIZED_TEAM: Knob<i64> = Knob::usual("priority_rebalance_underutilized_team", 120);
pub const PRIORITY_RECOVER_MOVE: Knob<i64> = Knob::usual("priority_recover_move", 110);
pub const PRIORITY_SPLIT_SHARD: Knob<i64> = Knob::usual("priority_split_shard", 950);
pub const PRIORITY_TEAM_0_LEFT: Knob<i64> = Knob::usual("priority_team_0_left", 809);
pub const PRIORITY_TEAM_1_LEFT: Knob<i64> = Knob::usual("priority_team_1_left", 800);
pub const PRIORITY_TEAM_2_LEFT: Knob<i64> = Knob::usual("priority_team_2_left", 709);
pub const PRIORITY_TEAM_CONTAINS_UNDESIRED_SERVER: Knob<i64> = Knob::usual("priority_team_contains_undesired_server", 150);
pub const PRIORITY_TEAM_FAILED: Knob<i64> = Knob::usual("priority_team_failed", 805);
pub const PRIORITY_TEAM_HEALTHY: Knob<i64> = Knob::usual("priority_team_healthy", 140);
pub const PRIORITY_TEAM_REDUNDANT: Knob<i64> = Knob::usual("priority_team_redundant", 200);
pub const PRIORITY_TEAM_UNHEALTHY: Knob<i64> = Knob::usual("priority_team_unhealthy", 700);
pub const PROBABILITY_FACTOR_MEMORY_ENGINE_SELECTED_SIM: Knob<i64> = Knob::usual("probability_factor_memory_engine_selected_sim", 2);
pub const PROBABILITY_FACTOR_ROCKSDB_ENGINE_SELECTED_SIM: Knob<i64> = Knob::usual("probability_factor_rocksdb_engine_selected_sim", 2);
pub const PROBABILITY_FACTOR_SQLITE_ENGINE_SELECTED_SIM: Knob<i64> = Knob::usual("probability_factor_sqlite_engine_selected_sim", 2);
pub const PROBABILITY_TEAM_REDUNDANT_DATAMOVE_CHOOSE_TRUE_BEST_DEST: Knob<f64> = Knob::usual("probability_team_redundant_datamove_choose_true_best_dest", 0.0);
pub const PROBABILITY_TEAM_UNHEALTHY_DATAMOVE_CHOOSE_TRUE_BEST_DEST: Knob<f64> = Knob::usual("probability_team_unhealthy_datamove_choose_true_best_dest", 0.0);
pub const PROVISIONAL_DELAY_GROWTH: Knob<f64> = Knob::usual("provisional_delay_growth", 1.5);
pub const PROVISIONAL_MAX_DELAY: Knob<f64> = Knob::usual("provisional_max_delay", 60.0);
pub const PROVISIONAL_START_DELAY: Knob<f64> = Knob::usual("provisional_start_delay", 1.0);
pub const PROXY_COMMIT_OVERHEAD_BYTES: Knob<i64> = Knob::usual("proxy_commit_overhead_bytes", 23);
pub const PROXY_COMPUTE_BUCKETS: Knob<i64> = Knob::usual("proxy_compute_buckets", 20_000);
pub const PROXY_COMPUTE_GROWTH_RATE: Knob<f64> = Knob::usual("proxy_compute_growth_rate", 0.01);
pub const PROXY_MAX_TAG_THROTTLE_DURATION: Knob<f64> = Knob::usual("proxy_max_tag_throttle_duration", 5.0);
pub const PROXY_REJECT_BATCH_QUEUED_TOO_LONG: Knob<bool> = Knob::usual("proxy_reject_batch_queued_too_long", true);
pub const PROXY_SPIN_DELAY: Knob<f64> = Knob::usual("proxy_spin_delay", 0.01);
pub const PROXY_USE_RESOLVER_PRIVATE_MUTATIONS: Knob<bool> = Knob::usual("proxy_use_resolver_private_mutations", false);
pub const PUBLIC_KEY_FILE_MAX_SIZE: Knob<i64> = Knob::usual("public_key_file_max_size", 1_048_576);
pub const PUBLIC_KEY_FILE_REFRESH_INTERVAL_SECONDS: Knob<i64> = Knob::usual("public_key_file_refresh_interval_seconds", 300);
pub const PUSH_MAX_LATENCY: Knob<f64> = Knob::usual("push_max_latency", 0.5);
pub const PUSH_RESET_INTERVAL: Knob<f64> = Knob::usual("push_reset_interval", 300.0);
pub const PUSH_STATS_INTERVAL: Knob<f64> = Knob::usual("push_stats_interval", 10.0);
pub const PUSH_STATS_SLOW_AMOUNT: Knob<f64> = Knob::usual("push_stats_slow_amount", 2.0);
pub const PUSH_STATS_SLOW_RATIO: Knob<f64> = Knob::usual("push_stats_slow_ratio", 0.5);
pub const PW_MAX_SS_LESSTHAN_MIN_BYTES_BALANCE_RATIO: Knob<i64> = Knob::usual("pw_max_ss_lessthan_min_bytes_balance_ratio", 8);
pub const QUARANTINE_TSS_ON_MISMATCH: Knob<bool> = Knob::usual("quarantine_tss_on_mismatch", true);
pub const QUEUE_MODEL_SMOOTHING_AMOUNT: Knob<f64> = Knob::usual("queue_model_smoothing_amount", 2.0);
pub const QUICK_GET_KEY_VALUES_FALLBACK: Knob<bool> = Knob::usual("quick_get_key_values_fallback", true);
pub const QUICK_GET_KEY_VALUES_LIMIT: Knob<i64> = Knob::usual("quick_get_key_values_limit", 2000);
pub const QUICK_GET_KEY_VALUES_LIMIT_BYTES: Knob<i64> = Knob::usual("quick_get_key_values_limit_bytes", 10_000_000);
pub const QUICK_GET_VALUE_FALLBACK: Knob<bool> = Knob::usual("quick_get_value_fallback", true);
pub const RANGESTREAM_BUFFERED_FRAGMENTS_LIMIT: Knob<i64> = Knob::usual("rangestream_buffered_fragments_limit", 20);
pub const RANGESTREAM_FRAGMENT_SIZE: Knob<i64> = Knob::usual("rangestream_fragment_size", 1_000_000);
pub const RANGESTREAM_LIMIT_BYTES: Knob<i64> = Knob::usual("rangestream_limit_bytes", 2_000_000);
pub const RATEKEEPER_BATCH_MAX_RATE: Knob<f64> = Knob::usual("ratekeeper_batch_max_rate", 1000000000.0);
pub const RATEKEEPER_BATCH_MIN_RATE: Knob<f64> = Knob::usual("ratekeeper_batch_min_rate", 0.0);
pub const RATEKEEPER_DEFAULT_LIMIT: Knob<f64> = Knob::usual("ratekeeper_default_limit", 1000000.0);
pub const RATEKEEPER_FAILURE_TIME: Knob<f64> = Knob::usual("ratekeeper_failure_time", 1.0);
pub const RATEKEEPER_LIMIT_REASON_SAMPLE_RATE: Knob<f64> = Knob::usual("ratekeeper_limit_reason_sample_rate", 0.1);
pub const RATEKEEPER_MAX_RATE: Knob<f64> = Knob::usual("ratekeeper_max_rate", 1000000000.0);
pub const RATEKEEPER_MIN_RATE: Knob<f64> = Knob::usual("ratekeeper_min_rate", 0.0);
pub const RATEKEEPER_MONITOR_SS_DELAY: Knob<f64> = Knob::usual("ratekeeper_monitor_ss_delay", 10.0);
pub const RATEKEEPER_MONITOR_SS_THRESHOLD: Knob<i64> = Knob::usual("ratekeeper_monitor_ss_threshold", 5);
pub const RATEKEEPER_PRINT_LIMIT_REASON: Knob<bool> = Knob::usual("ratekeeper_print_limit_reason", false);
pub const REACTOR_FLAGS: Knob<i64> = Knob::usual("reactor_flags", 0);
pub const READ_HOT_SUB_RANGE_CHUNK_SIZE: Knob<i64> = Knob::usual("read_hot_sub_range_chunk_size", 10_000_000);
pub const READ_RANGE_TIME_ESTIMATE: Knob<f64> = Knob::usual("read_range_time_estimate", 5e-05);
pub const READ_REBALANCE_CPU_THRESHOLD: Knob<f64> = Knob::usual("read_rebalance_cpu_threshold", 15.0);
pub const READ_REBALANCE_DIFF_FRAC: Knob<f64> = Knob::usual("read_rebalance_diff_frac", 0.3);
pub const READ_REBALANCE_MAX_SHARD_FRAC: Knob<f64> = Knob::usual("read_rebalance_max_shard_frac", 0.2);
pub const READ_REBALANCE_MIN_READ_BYTES_KS: Knob<f64> = Knob::usual("read_rebalance_min_read_bytes_ks", 1.7976931348623157e+308);
pub const READ_REBALANCE_SHARD_TOPK: Knob<i64> = Knob::derived("read_rebalance_shard_topk", 40, |k| k.get(&READ_REBALANCE_SRC_PARALLELISM) * 2);
pub const READ_REBALANCE_SRC_PARALLELISM: Knob<i64> = Knob::usual("read_rebalance_src_parallelism", 20);
pub const READ_SAMPLING_ENABLED: Knob<bool> = Knob::usual("read_sampling_enabled", false);
pub const READ_TAG_SAMPLE_RATE: Knob<f64> = Knob::usual("read_tag_sample_rate", 0.01);
pub const READ_VALUE_TIME_ESTIMATE: Knob<f64> = Knob::usual("read_value_time_estimate", 5e-05);
pub const READY_QUEUE_RESERVED_SIZE: Knob<i64> = Knob::usual("ready_queue_reserved_size", 8192);
pub const REBALANCE_MAX_RETRIES: Knob<i64> = Knob::usual("rebalance_max_retries", 100);
pub const REBALANCE_STORAGE_QUEUE_LONG_BYTES: Knob<i64> = Knob::derived("rebalance_storage_queue_long_bytes", 150_000_000, |k| (k.get(&TARGET_BYTES_PER_STORAGE_SERVER) as f64 * 0.15) as i64);
pub const REBALANCE_STORAGE_QUEUE_SHARD_PER_KSEC_MIN: Knob<i64> = Knob::derived("rebalance_storage_queue_shard_per_ksec_min", 100_000_000, |k| k.get(&SHARD_MIN_BYTES_PER_KSEC));
pub const REBALANCE_STORAGE_QUEUE_SHORT_BYTES: Knob<i64> = Knob::derived("rebalance_storage_queue_short_bytes", 50_000_000, |k| (k.get(&TARGET_BYTES_PER_STORAGE_SERVER) as f64 * 0.05) as i64);
pub const REBOOT_KV_STORE_DELAY: Knob<f64> = Knob::usual("reboot_kv_store_delay", 0.1);
pub const RECONNECTION_RESET_TIME: Knob<f64> = Knob::usual("reconnection_reset_time", 5.0);
pub const RECONNECTION_TIME_GROWTH_RATE: Knob<f64> = Knob::usual("reconnection_time_growth_rate", 1.2);
pub const RECORD_RECOVER_AT_IN_CSTATE: Knob<bool> = Knob::usual("record_recover_at_in_cstate", false);
pub const RECOVERY_DELAY_SECONDS_PER_GENERATION: Knob<f64> = Knob::usual("recovery_delay_seconds_per_generation", 60.0);
pub const RECOVERY_DELAY_START_GENERATION: Knob<f64> = Knob::usual("recovery_delay_start_generation", 70.0);
pub const RECRUITMENT_IDLE_DELAY: Knob<f64> = Knob::usual("recruitment_idle_delay", 1.0);
pub const RECRUITMENT_TIMEOUT: Knob<f64> = Knob::usual("recruitment_timeout", 600.0);
pub const REDWOOD_DECODECACHE_REUSE_MIN_HEIGHT: Knob<i64> = Knob::usual("redwood_decodecache_reuse_min_height", 2);
pub const REDWOOD_DEFAULT_EXTENT_READ_SIZE: Knob<i64> = Knob::usual("redwood_default_extent_read_size", 1_048_576);
pub const REDWOOD_DEFAULT_EXTENT_SIZE: Knob<i64> = Knob::usual("redwood_default_extent_size", 33_554_432);
pub const REDWOOD_DEFAULT_PAGE_SIZE: Knob<i64> = Knob::usual("redwood_default_page_size", 8192);
pub const REDWOOD_EVICT_UPDATED_PAGES: Knob<bool> = Knob::usual("redwood_evict_updated_pages", true);
pub const REDWOOD_EXTENT_CONCURRENT_READS: Knob<i64> = Knob::usual("redwood_extent_concurrent_reads", 4);
pub const REDWOOD_HISTOGRAM_INTERVAL: Knob<f64> = Knob::usual("redwood_histogram_interval", 30.0);
pub const REDWOOD_IO_PRIORITIES: Knob<&'static str> = Knob::usual("redwood_io_priorities", "32,32,32,32");
pub const REDWOOD_KVSTORE_RANGE_PREFETCH: Knob<bool> = Knob::usual("redwood_kvstore_range_prefetch", true);
pub const REDWOOD_LAZY_CLEAR_BATCH_SIZE_PAGES: Knob<i64> = Knob::usual("redwood_lazy_clear_batch_size_pages", 10);
pub const REDWOOD_LAZY_CLEAR_MAX_PAGES: Knob<i64> = Knob::usual("redwood_lazy_clear_max_pages", 1_000_000);
pub const REDWOOD_LAZY_CLEAR_MIN_PAGES: Knob<i64> = Knob::usual("redwood_lazy_clear_min_pages", 0);
pub const REDWOOD_METRICS_INTERVAL: Knob<f64> = Knob::usual("redwood_metrics_interval", 5.0);
pub const REDWOOD_NODE_MAX_UNBALANCE: Knob<i64> = Knob::usual("redwood_node_max_unbalance", 2);
pub const REDWOOD_PAGE_REBUILD_MAX_SLACK: Knob<f64> = Knob::usual("redwood_page_rebuild_max_slack", 0.33);
pub const REDWOOD_PAGE_REBUILD_SLACK_DISTRIBUTION: Knob<f64> = Knob::usual("redwood_page_rebuild_slack_distribution", 0.5);
pub const REDWOOD_PAGEFILE_GROWTH_SIZE_PAGES: Knob<i64> = Knob::usual("redwood_pagefile_growth_size_pages", 20_000);
pub const REDWOOD_REMAP_CLEANUP_TOLERANCE_RATIO: Knob<f64> = Knob::usual("redwood_remap_cleanup_tolerance_ratio", 0.05);
pub const REDWOOD_REMAP_CLEANUP_WINDOW_BYTES: Knob<i64> = Knob::usual("redwood_remap_cleanup_window_bytes", 4_294_967_296);
pub const REFERENCE_SPILL_UPDATE_STORAGE_BYTE_LIMIT: Knob<i64> = Knob::usual("reference_spill_update_storage_byte_limit", 20_000_000);
pub const RELOCATION_PARALLELISM_PER_DEST_SERVER: Knob<f64> = Knob::usual("relocation_parallelism_per_dest_server", 10.0);
pub const RELOCATION_PARALLELISM_PER_SOURCE_SERVER: Knob<f64> = Knob::usual("relocation_parallelism_per_source_server", 2.0);
pub const REMOTE_KV_STORE: Knob<bool> = Knob::usual("remote_kv_store", false);
pub const REMOTE_KV_STORE_MAX_INIT_DURATION: Knob<f64> = Knob::usual("remote_kv_store_max_init_duration", 10.0);
pub const REMOVE_CLUSTER_TENANT_BATCH_SIZE: Knob<i64> = Knob::usual("remove_cluster_tenant_batch_size", 10_000);
pub const REMOVE_RETRY_DELAY: Knob<f64> = Knob::usual("remove_retry_delay", 1.0);
pub const REPLACE_CONTENTS_BYTES: Knob<i64> = Knob::usual("replace_contents_bytes", 100_000);
pub const REPLACE_INTERFACE_CHECK_DELAY: Knob<f64> = Knob::usual("replace_interface_check_delay", 5.0);
pub const REPLACE_INTERFACE_DELAY: Knob<f64> = Knob::usual("replace_interface_delay", 60.0);
pub const REPLY_BYTE_LIMIT: Knob<i64> = Knob::usual("reply_byte_limit", 80_000);
pub const REPORT_DD_METRICS: Knob<bool> = Knob::usual("report_dd_metrics", true);
pub const REPORT_TRANSACTION_COST_ESTIMATION_DELAY: Knob<f64> = Knob::usual("report_transaction_cost_estimation_delay", 0.1);
pub const REQUIRED_MIN_RECOVERY_DURATION: Knob<f64> = Knob::usual("required_min_recovery_duration", 0.08);
pub const RESET_MASTER_BATCHES: Knob<i64> = Knob::usual("reset_master_batches", 200);
pub const RESET_MASTER_DELAY: Knob<f64> = Knob::usual("reset_master_delay", 300.0);
pub const RESET_RESOLVER_BATCHES: Knob<i64> = Knob::usual("reset_resolver_batches", 200);
pub const RESET_RESOLVER_DELAY: Knob<f64> = Knob::usual("reset_resolver_delay", 300.0);
pub const RESOLVE_PREFER_IPV4_ADDR: Knob<bool> = Knob::usual("resolve_prefer_ipv4_addr", false);
pub const RESOLVER_COALESCE_TIME: Knob<f64> = Knob::usual("resolver_coalesce_time", 1.0);
pub const RESOLVER_STATE_MEMORY_LIMIT: Knob<i64> = Knob::usual("resolver_state_memory_limit", 1_000_000);
pub const RESOURCE_CONSTRAINED_MAX_BACKOFF: Knob<f64> = Knob::usual("resource_constrained_max_backoff", 30.0);
pub const REST_KMS_ALLOW_NOT_SECURE_CONNECTION: Knob<bool> = Knob::usual("rest_kms_allow_not_secure_connection", false);
pub const REST_KMS_CONNECTOR_DISCOVER_KMS_URL_FILE: Knob<&'static str> = Knob::usual("rest_kms_connector_discover_kms_url_file", "");
pub const REST_KMS_CONNECTOR_GET_BLOB_METADATA_ENDPOINT: Knob<&'static str> = Knob::usual("rest_kms_connector_get_blob_metadata_endpoint", "");
pub const REST_KMS_CONNECTOR_GET_ENCRYPTION_KEYS_ENDPOINT: Knob<&'static str> = Knob::usual("rest_kms_connector_get_encryption_keys_endpoint", "");
pub const REST_KMS_CONNECTOR_GET_LATEST_ENCRYPTION_KEYS_ENDPOINT: Knob<&'static str> = Knob::usual("rest_kms_connector_get_latest_encryption_keys_endpoint", "");
pub const REST_KMS_CONNECTOR_KMS_DISCOVERY_URL_MODE: Knob<&'static str> = Knob::usual("rest_kms_connector_kms_discovery_url_mode", "file");
pub const REST_KMS_CONNECTOR_REFRESH_KMS_URLS: Knob<bool> = Knob::usual("rest_kms_connector_refresh_kms_urls", true);
pub const REST_KMS_CONNECTOR_REFRESH_KMS_URLS_INTERVAL_SEC: Knob<f64> = Knob::usual("rest_kms_connector_refresh_kms_urls_interval_sec", 600.0);
pub const REST_KMS_CONNECTOR_REMOVE_TRAILING_NEWLINE: Knob<bool> = Knob::usual("rest_kms_connector_remove_trailing_newline", false);
pub const REST_KMS_CONNECTOR_VALIDATION_TOKEN_DETAILS: Knob<&'static str> = Knob::usual("rest_kms_connector_validation_token_details", "");
pub const REST_KMS_CONNECTOR_VALIDATION_TOKEN_MAX_SIZE: Knob<i64> = Knob::usual("rest_kms_connector_validation_token_max_size", 1024);
pub const REST_KMS_CONNECTOR_VALIDATION_TOKEN_MODE: Knob<&'static str> = Knob::usual("rest_kms_connector_validation_token_mode", "file");
pub const REST_KMS_CONNECTOR_VALIDATION_TOKENS_MAX_PAYLOAD_SIZE: Knob<i64> = Knob::usual("rest_kms_connector_validation_tokens_max_payload_size", 10_240);
pub const REST_KMS_CURRENT_BLOB_METADATA_REQUEST_VERSION: Knob<i64> = Knob::usual("rest_kms_current_blob_metadata_request_version", 1);
pub const REST_KMS_CURRENT_CIPHER_REQUEST_VERSION: Knob<i64> = Knob::usual("rest_kms_current_cipher_request_version", 1);
pub const REST_KMS_MAX_BLOB_METADATA_REQUEST_VERSION: Knob<i64> = Knob::usual("rest_kms_max_blob_metadata_request_version", 1);
pub const REST_KMS_MAX_CIPHER_REQUEST_VERSION: Knob<i64> = Knob::usual("rest_kms_max_cipher_request_version", 1);
pub const REST_LOG_LEVEL: Knob<i64> = Knob::usual("rest_log_level", 3);
pub const RESTCLIENT_CONNECT_TIMEOUT: Knob<i64> = Knob::usual("restclient_connect_timeout", 10);
pub const RESTCLIENT_CONNECT_TRIES: Knob<i64> = Knob::usual("restclient_connect_tries", 10);
pub const RESTCLIENT_MAX_CONNECTION_LIFE: Knob<i64> = Knob::usual("restclient_max_connection_life", 120);
pub const RESTCLIENT_MAX_CONNECTIONPOOL_SIZE: Knob<i64> = Knob::usual("restclient_max_connectionpool_size", 10);
pub const RESTCLIENT_REQUEST_TIMEOUT_SEC: Knob<i64> = Knob::usual("restclient_request_timeout_sec", 120);
pub const RESTCLIENT_REQUEST_TRIES: Knob<i64> = Knob::usual("restclient_request_tries", 10);
pub const RESTORE_DISPATCH_ADDTASK_SIZE: Knob<i64> = Knob::usual("restore_dispatch_addtask_size", 150);
pub const RESTORE_DISPATCH_BATCH_SIZE: Knob<i64> = Knob::usual("restore_dispatch_batch_size", 30_000);
pub const RESTORE_RANGES_READ_BATCH: Knob<i64> = Knob::usual("restore_ranges_read_batch", 10_000);
pub const RESTORE_WRITE_TX_SIZE: Knob<i64> = Knob::usual("restore_write_tx_size", 262_144);
pub const RETRY_RELOCATESHARD_DELAY: Knob<f64> = Knob::usual("retry_relocateshard_delay", 0.1);
pub const ROCKSDB_ALLOW_WRITE_STALL_ON_FLUSH: Knob<bool> = Knob::usual("rocksdb_allow_write_stall_on_flush", true);
pub const ROCKSDB_ATOMIC_FLUSH: Knob<bool> = Knob::usual("rocksdb_atomic_flush", false);
pub const ROCKSDB_BACKGROUND_PARALLELISM: Knob<i64> = Knob::usual("rocksdb_background_parallelism", 3);
pub const ROCKSDB_BLOCK_CACHE_SIZE: Knob<i64> = Knob::usual("rocksdb_block_cache_size", 4_294_967_296);
pub const ROCKSDB_BLOCK_PROTECTION_BYTES_PER_KEY: Knob<i64> = Knob::usual("rocksdb_block_protection_bytes_per_key", 0);
pub const ROCKSDB_BLOCK_SIZE: Knob<i64> = Knob::usual("rocksdb_block_size", 8192);
pub const ROCKSDB_BLOOM_BITS_PER_KEY: Knob<i64> = Knob::usual("rocksdb_bloom_bits_per_key", 10);
pub const ROCKSDB_BLOOM_WHOLE_KEY_FILTERING: Knob<bool> = Knob::usual("rocksdb_bloom_whole_key_filtering", false);
pub const ROCKSDB_CACHE_HIGH_PRI_POOL_RATIO: Knob<f64> = Knob::usual("rocksdb_cache_high_pri_pool_ratio", 0.5);
pub const ROCKSDB_CACHE_INDEX_AND_FILTER_BLOCKS: Knob<bool> = Knob::usual("rocksdb_cache_index_and_filter_blocks", true);
pub const ROCKSDB_CAN_COMMIT_COMPACT_BYTES_LIMIT: Knob<i64> = Knob::usual("rocksdb_can_commit_compact_bytes_limit", 100_000_000_000);
pub const ROCKSDB_CAN_COMMIT_DELAY_ON_OVERLOAD: Knob<f64> = Knob::usual("rocksdb_can_commit_delay_on_overload", 0.2);
pub const ROCKSDB_CAN_COMMIT_DELAY_TIMES_ON_OVERLOAD: Knob<i64> = Knob::usual("rocksdb_can_commit_delay_times_on_overload", 20);
pub const ROCKSDB_CAN_COMMIT_IMMUTABLE_MEMTABLES_LIMIT: Knob<i64> = Knob::usual("rocksdb_can_commit_immutable_memtables_limit", 8);
pub const ROCKSDB_CDCF_DELETION_RATIO: Knob<f64> = Knob::usual("rocksdb_cdcf_deletion_ratio", 0.0);
pub const ROCKSDB_CDCF_DELETION_TRIGGER: Knob<i64> = Knob::usual("rocksdb_cdcf_deletion_trigger", 1);
pub const ROCKSDB_CDCF_SLIDING_WINDOW_SIZE: Knob<i64> = Knob::usual("rocksdb_cdcf_sliding_window_size", 128);
pub const ROCKSDB_CF_METRICS_DELAY: Knob<f64> = Knob::usual("rocksdb_cf_metrics_delay", 900.0);
pub const ROCKSDB_CF_RANGE_DELETION_LIMIT: Knob<i64> = Knob::usual("rocksdb_cf_range_deletion_limit", 0);
pub const ROCKSDB_CHECKPOINT_READ_AHEAD_SIZE: Knob<i64> = Knob::usual("rocksdb_checkpoint_read_ahead_size", 2_097_152);
pub const ROCKSDB_CHECKPOINT_READER_PARALLELISM: Knob<i64> = Knob::usual("rocksdb_checkpoint_reader_parallelism", 4);
pub const ROCKSDB_CHECKPOINT_REPLAY_MARKER: Knob<bool> = Knob::usual("rocksdb_checkpoint_replay_marker", false);
pub const ROCKSDB_COMPACTION_PRI: Knob<i64> = Knob::usual("rocksdb_compaction_pri", 3);
pub const ROCKSDB_COMPACTION_READAHEAD_SIZE: Knob<i64> = Knob::usual("rocksdb_compaction_readahead_size", 2_097_152);
pub const ROCKSDB_COMPACTION_THREAD_PRIORITY: Knob<i64> = Knob::usual("rocksdb_compaction_thread_priority", 0);
pub const ROCKSDB_CREATE_BYTES_SAMPLE_FILE_RETRY_MAX: Knob<i64> = Knob::usual("rocksdb_create_bytes_sample_file_retry_max", 50);
pub const ROCKSDB_DELETE_OBSOLETE_FILE_PERIOD: Knob<i64> = Knob::usual("rocksdb_delete_obsolete_file_period", 21_600);
pub const ROCKSDB_DISABLE_AUTO_COMPACTIONS: Knob<bool> = Knob::usual("rocksdb_disable_auto_compactions", false);
pub const ROCKSDB_EMPTY_RANGE_CHECK: Knob<bool> = Knob::usual("rocksdb_empty_range_check", false);
pub const ROCKSDB_ENABLE_CHECKPOINT_VALIDATION: Knob<bool> = Knob::usual("rocksdb_enable_checkpoint_validation", false);
pub const ROCKSDB_ENABLE_CLEAR_RANGE_EAGER_READS: Knob<bool> = Knob::usual("rocksdb_enable_clear_range_eager_reads", false);
pub const ROCKSDB_ENABLE_COMPACT_ON_DELETION: Knob<bool> = Knob::usual("rocksdb_enable_compact_on_deletion", false);
pub const ROCKSDB_FETCH_QUEUE_HARD_MAX: Knob<i64> = Knob::usual("rocksdb_fetch_queue_hard_max", 100);
pub const ROCKSDB_FETCH_QUEUE_SOFT_MAX: Knob<i64> = Knob::usual("rocksdb_fetch_queue_soft_max", 50);
pub const ROCKSDB_FORCE_DELETERANGE_FOR_CLEARRANGE: Knob<bool> = Knob::usual("rocksdb_force_deleterange_for_clearrange", false);
pub const ROCKSDB_FULLFILE_CHECKSUM: Knob<bool> = Knob::usual("rocksdb_fullfile_checksum", false);
pub const ROCKSDB_HARD_PENDING_COMPACT_BYTES_LIMIT: Knob<i64> = Knob::usual("rocksdb_hard_pending_compact_bytes_limit", 256_000_000_000);
pub const ROCKSDB_HISTOGRAMS_SAMPLE_RATE: Knob<f64> = Knob::usual("rocksdb_histograms_sample_rate", 1.0);
pub const ROCKSDB_IMPORT_MOVE_FILES: Knob<bool> = Knob::usual("rocksdb_import_move_files", false);
pub const ROCKSDB_KEEP_LOG_FILE_NUM: Knob<i64> = Knob::usual("rocksdb_keep_log_file_num", 100);
pub const ROCKSDB_LEVEL0_FILENUM_COMPACTION_TRIGGER: Knob<i64> = Knob::usual("rocksdb_level0_filenum_compaction_trigger", 4);
pub const ROCKSDB_LEVEL0_SLOWDOWN_WRITES_TRIGGER: Knob<i64> = Knob::usual("rocksdb_level0_slowdown_writes_trigger", 20);
pub const ROCKSDB_LEVEL0_STOP_WRITES_TRIGGER: Knob<i64> = Knob::usual("rocksdb_level0_stop_writes_trigger", 36);
pub const ROCKSDB_LEVEL_COMPACTION_DYNAMIC_LEVEL_BYTES: Knob<bool> = Knob::usual("rocksdb_level_compaction_dynamic_level_bytes", true);
pub const ROCKSDB_LEVEL_STYLE_COMPACTION: Knob<bool> = Knob::usual("rocksdb_level_style_compaction", true);
pub const ROCKSDB_LOG_LEVEL_DEBUG: Knob<bool> = Knob::usual("rocksdb_log_level_debug", false);
pub const ROCKSDB_MANUAL_FLUSH_TIME_INTERVAL: Knob<i64> = Knob::usual("rocksdb_manual_flush_time_interval", 600);
pub const ROCKSDB_MAX_AUTO_READAHEAD_SIZE: Knob<i64> = Knob::usual("rocksdb_max_auto_readahead_size", 65_536);
pub const ROCKSDB_MAX_BACKGROUND_JOBS: Knob<i64> = Knob::usual("rocksdb_max_background_jobs", 2);
pub const ROCKSDB_MAX_LOG_FILE_SIZE: Knob<i64> = Knob::usual("rocksdb_max_log_file_size", 10_485_760);
pub const ROCKSDB_MAX_MANIFEST_FILE_SIZE: Knob<i64> = Knob::usual("rocksdb_max_manifest_file_size", 104_857_600);
pub const ROCKSDB_MAX_OPEN_FILES: Knob<i64> = Knob::usual("rocksdb_max_open_files", -1);
pub const ROCKSDB_MAX_SUBCOMPACTIONS: Knob<i64> = Knob::usual("rocksdb_max_subcompactions", 3);
pub const ROCKSDB_MAX_TOTAL_WAL_SIZE: Knob<i64> = Knob::usual("rocksdb_max_total_wal_size", 536_870_912);
pub const ROCKSDB_MAX_WRITE_BUFFER_NUMBER: Knob<i64> = Knob::usual("rocksdb_max_write_buffer_number", 10);
pub const ROCKSDB_MEMTABLE_BYTES: Knob<i64> = Knob::usual("rocksdb_memtable_bytes", 536_870_912);
pub const ROCKSDB_MEMTABLE_MAX_RANGE_DELETIONS: Knob<i64> = Knob::usual("rocksdb_memtable_max_range_deletions", 10_000);
pub const ROCKSDB_MEMTABLE_PREFIX_BLOOM_SIZE_RATIO: Knob<f64> = Knob::usual("rocksdb_memtable_prefix_bloom_size_ratio", 0.1);
pub const ROCKSDB_MEMTABLE_PROTECTION_BYTES_PER_KEY: Knob<i64> = Knob::usual("rocksdb_memtable_protection_bytes_per_key", 0);
pub const ROCKSDB_METRICS_DELAY: Knob<f64> = Knob::usual("rocksdb_metrics_delay", 60.0);
pub const ROCKSDB_METRICS_SAMPLE_INTERVAL: Knob<f64> = Knob::usual("rocksdb_metrics_sample_interval", 0.0);
pub const ROCKSDB_MIN_WRITE_BUFFER_NUMBER_TO_MERGE: Knob<i64> = Knob::usual("rocksdb_min_write_buffer_number_to_merge", 1);
pub const ROCKSDB_MUTE_LOGS: Knob<bool> = Knob::usual("rocksdb_mute_logs", true);
pub const ROCKSDB_PARANOID_FILE_CHECKS: Knob<bool> = Knob::usual("rocksdb_paranoid_file_checks", false);
pub const ROCKSDB_PERFCONTEXT_ENABLE: Knob<bool> = Knob::usual("rocksdb_perfcontext_enable", false);
pub const ROCKSDB_PERFCONTEXT_SAMPLE_RATE: Knob<f64> = Knob::usual("rocksdb_perfcontext_sample_rate", 0.0001);
pub const ROCKSDB_PERIODIC_COMPACTION_SECONDS: Knob<i64> = Knob::usual("rocksdb_periodic_compaction_seconds", 0);
pub const ROCKSDB_PHYSICAL_SHARD_CLEAN_UP_DELAY: Knob<f64> = Knob::usual("rocksdb_physical_shard_clean_up_delay", 15.0);
pub const ROCKSDB_PREFIX_LEN: Knob<i64> = Knob::usual("rocksdb_prefix_len", 11);
pub const ROCKSDB_PROBABILITY_REUSE_ITERATOR_SIM: Knob<f64> = Knob::usual("rocksdb_probability_reuse_iterator_sim", 0.01);
pub const ROCKSDB_READ_CHECKPOINT_TIMEOUT: Knob<f64> = Knob::usual("rocksdb_read_checkpoint_timeout", 5.0);
pub const ROCKSDB_READ_PARALLELISM: Knob<i64> = Knob::usual("rocksdb_read_parallelism", 4);
pub const ROCKSDB_READ_QUEUE_HARD_MAX: Knob<i64> = Knob::usual("rocksdb_read_queue_hard_max", 1000);
pub const ROCKSDB_READ_QUEUE_SOFT_MAX: Knob<i64> = Knob::usual("rocksdb_read_queue_soft_max", 500);
pub const ROCKSDB_READ_QUEUE_WAIT: Knob<f64> = Knob::usual("rocksdb_read_queue_wait", 1.0);
pub const ROCKSDB_READ_RANGE_BOUNDED_ITERATORS_MAX_LIMIT: Knob<i64> = Knob::usual("rocksdb_read_range_bounded_iterators_max_limit", 200);
pub const ROCKSDB_READ_RANGE_ITERATOR_REFRESH_TIME: Knob<f64> = Knob::usual("rocksdb_read_range_iterator_refresh_time", 30.0);
pub const ROCKSDB_READ_RANGE_REUSE_BOUNDED_ITERATORS: Knob<bool> = Knob::usual("rocksdb_read_range_reuse_bounded_iterators", false);
pub const ROCKSDB_READ_RANGE_REUSE_ITERATORS: Knob<bool> = Knob::usual("rocksdb_read_range_reuse_iterators", true);
pub const ROCKSDB_READ_RANGE_ROW_LIMIT: Knob<i64> = Knob::usual("rocksdb_read_range_row_limit", 65_535);
pub const ROCKSDB_READ_RANGE_TIMEOUT: Knob<f64> = Knob::usual("rocksdb_read_range_timeout", 5.0);
pub const ROCKSDB_READ_VALUE_PREFIX_TIMEOUT: Knob<f64> = Knob::usual("rocksdb_read_value_prefix_timeout", 5.0);
pub const ROCKSDB_READ_VALUE_TIMEOUT: Knob<f64> = Knob::usual("rocksdb_read_value_timeout", 5.0);
pub const ROCKSDB_READER_THREAD_PRIORITY: Knob<i64> = Knob::usual("rocksdb_reader_thread_priority", 0);
pub const ROCKSDB_RETURN_OVERLOADED_ON_TIMEOUT: Knob<bool> = Knob::usual("rocksdb_return_overloaded_on_timeout", true);
pub const ROCKSDB_SET_READ_TIMEOUT: Knob<bool> = Knob::usual("rocksdb_set_read_timeout", true);
pub const ROCKSDB_SINGLEKEY_DELETES_MAX: Knob<i64> = Knob::usual("rocksdb_singlekey_deletes_max", 200);
pub const ROCKSDB_SINGLEKEY_DELETES_ON_CLEARRANGE: Knob<bool> = Knob::usual("rocksdb_singlekey_deletes_on_clearrange", true);
pub const ROCKSDB_SKIP_FILE_SIZE_CHECK_ON_OPEN: Knob<bool> = Knob::usual("rocksdb_skip_file_size_check_on_open", true);
pub const ROCKSDB_SKIP_STATS_UPDATE_ON_OPEN: Knob<bool> = Knob::usual("rocksdb_skip_stats_update_on_open", true);
pub const ROCKSDB_SOFT_PENDING_COMPACT_BYTES_LIMIT: Knob<i64> = Knob::usual("rocksdb_soft_pending_compact_bytes_limit", 128_000_000_000);
pub const ROCKSDB_STATS_LEVEL: Knob<i64> = Knob::usual("rocksdb_stats_level", 1);
pub const ROCKSDB_SUGGEST_COMPACT_CLEAR_RANGE: Knob<bool> = Knob::usual("rocksdb_suggest_compact_clear_range", false);
pub const ROCKSDB_TARGET_FILE_SIZE_BASE: Knob<i64> = Knob::usual("rocksdb_target_file_size_base", 0);
pub const ROCKSDB_TARGET_FILE_SIZE_MULTIPLIER: Knob<i64> = Knob::usual("rocksdb_target_file_size_multiplier", 1);
pub const ROCKSDB_UNSAFE_AUTO_FSYNC: Knob<bool> = Knob::usual("rocksdb_unsafe_auto_fsync", false);
pub const ROCKSDB_USE_DIRECT_IO_FLUSH_COMPACTION: Knob<bool> = Knob::usual("rocksdb_use_direct_io_flush_compaction", true);
pub const ROCKSDB_USE_DIRECT_READS: Knob<bool> = Knob::usual("rocksdb_use_direct_reads", true);
pub const ROCKSDB_USE_POINT_DELETE_FOR_SYSTEM_KEYS: Knob<bool> = Knob::usual("rocksdb_use_point_delete_for_system_keys", false);
pub const ROCKSDB_VERIFY_CHECKSUM_BEFORE_RESTORE: Knob<bool> = Knob::usual("rocksdb_verify_checksum_before_restore", true);
pub const ROCKSDB_WAIT_ON_CF_FLUSH: Knob<bool> = Knob::usual("rocksdb_wait_on_cf_flush", false);
pub const ROCKSDB_WAL_RECOVERY_MODE: Knob<i64> = Knob::usual("rocksdb_wal_recovery_mode", 2);
pub const ROCKSDB_WAL_SIZE_LIMIT_MB: Knob<i64> = Knob::usual("rocksdb_wal_size_limit_mb", 0);
pub const ROCKSDB_WAL_TTL_SECONDS: Knob<i64> = Knob::usual("rocksdb_wal_ttl_seconds", 0);
pub const ROCKSDB_WRITE_BUFFER_SIZE: Knob<i64> = Knob::usual("rocksdb_write_buffer_size", 67_108_864);
pub const ROCKSDB_WRITE_RATE_LIMITER_AUTO_TUNE: Knob<bool> = Knob::usual("rocksdb_write_rate_limiter_auto_tune", true);
pub const ROCKSDB_WRITE_RATE_LIMITER_BYTES_PER_SEC: Knob<i64> = Knob::usual("rocksdb_write_rate_limiter_bytes_per_sec", 200_000_000);
pub const ROCKSDB_WRITE_RATE_LIMITER_FAIRNESS: Knob<i64> = Knob::usual("rocksdb_write_rate_limiter_fairness", 10);
pub const ROCKSDB_WRITEBATCH_PROTECTION_BYTES_PER_KEY: Knob<i64> = Knob::usual("rocksdb_writebatch_protection_bytes_per_key", 0);
pub const ROCKSDB_WRITER_THREAD_PRIORITY: Knob<i64> = Knob::usual("rocksdb_writer_thread_priority", 0);
pub const ROLE_REFRESH_LOGGING_INTERVAL: Knob<f64> = Knob::usual("role_refresh_logging_interval", 60.0);
pub const RUN_LOOP_PROFILING_INTERVAL: Knob<f64> = Knob::usual("run_loop_profiling_interval", 0.125);
pub const SAMPLE_EXPIRATION_TIME: Knob<f64> = Knob::usual("sample_expiration_time", 1.0);
pub const SAMPLE_OFFSET_PER_KEY: Knob<i64> = Knob::usual("sample_offset_per_key", 100);
pub const SAMPLE_POLL_TIME: Knob<f64> = Knob::usual("sample_poll_time", 0.1);
pub const SATURATION_PROFILING_LOG_BACKOFF: Knob<f64> = Knob::usual("saturation_profiling_log_backoff", 2.0);
pub const SATURATION_PROFILING_LOG_INTERVAL: Knob<f64> = Knob::usual("saturation_profiling_log_interval", 0.5);
pub const SATURATION_PROFILING_MAX_LOG_INTERVAL: Knob<f64> = Knob::usual("saturation_profiling_max_log_interval", 5.0);
pub const SECOND_REQUEST_BUDGET_GROWTH: Knob<f64> = Knob::usual("second_request_budget_growth", 0.05);
pub const SECOND_REQUEST_MAX_BUDGET: Knob<f64> = Knob::usual("second_request_max_budget", 100.0);
pub const SECOND_REQUEST_MULTIPLIER_DECAY: Knob<f64> = Knob::usual("second_request_multiplier_decay", 0.00025);
pub const SECOND_REQUEST_MULTIPLIER_GROWTH: Knob<f64> = Knob::usual("second_request_multiplier_growth", 0.01);
pub const SECONDS_BEFORE_NO_FAILURE_DELAY: Knob<f64> = Knob::usual("seconds_before_no_failure_delay", 28800.0);
pub const SECONDS_BEFORE_RECRUIT_BACKUP_WORKER: Knob<f64> = Knob::usual("seconds_before_recruit_backup_worker", 4.0);
pub const SEND_ENTIRE_VERSION_VECTOR: Knob<bool> = Knob::usual("send_entire_version_vector", false);
pub const SERVE_AUDIT_STORAGE_PARALLELISM: Knob<i64> = Knob::usual("serve_audit_storage_parallelism", 1);
pub const SERVE_FETCH_CHECKPOINT_PARALLELISM: Knob<i64> = Knob::usual("serve_fetch_checkpoint_parallelism", 4);
pub const SERVER_LIST_DELAY: Knob<f64> = Knob::usual("server_list_delay", 1.0);
pub const SERVER_MEM_LIMIT: Knob<i64> = Knob::usual("server_mem_limit", 8_589_934_592);
pub const SERVER_READY_QUORUM_INTERVAL: Knob<f64> = Knob::derived("server_ready_quorum_interval", 1.0, |k| (k.get(&MAX_READ_TRANSACTION_LIFE_VERSIONS).min(k.get(&MAX_WRITE_TRANSACTION_LIFE_VERSIONS)) as f64 / (5.0 * k.get(&SERVER_VERSIONS_PER_SECOND) as f64)).min(1.0));
pub const SERVER_READY_QUORUM_TIMEOUT: Knob<f64> = Knob::usual("server_ready_quorum_timeout", 15.0);
pub const SERVER_REQUEST_INTERVAL: Knob<f64> = Knob::usual("server_request_interval", 1.0);
pub const SET_TIME_ESTIMATE: Knob<f64> = Knob::usual("set_time_estimate", 5e-05);
pub const SHARD_BYTES_PER_SQRT_BYTES: Knob<i64> = Knob::usual("shard_bytes_per_sqrt_bytes", 45);
pub const SHARD_BYTES_RATIO: Knob<i64> = Knob::usual("shard_bytes_ratio", 4);
pub const SHARD_COUNT_LIMIT: Knob<i64> = Knob::usual("shard_count_limit", 80);
pub const SHARD_ENCODE_LOCATION_METADATA: Knob<bool> = Knob::usual("shard_encode_location_metadata", false);
pub const SHARD_HARD_PENDING_COMPACT_BYTES_LIMIT: Knob<i64> = Knob::usual("shard_hard_pending_compact_bytes_limit", 0);
pub const SHARD_MAX_BYTES_PER_KSEC: Knob<i64> = Knob::usual("shard_max_bytes_per_ksec", 1_000_000_000);
pub const SHARD_MAX_BYTES_READ_PER_KSEC_JITTER: Knob<f64> = Knob::usual("shard_max_bytes_read_per_ksec_jitter", 0.1);
pub const SHARD_MAX_READ_DENSITY_RATIO: Knob<f64> = Knob::usual("shard_max_read_density_ratio", 8.0);
pub const SHARD_MAX_READ_OPS_PER_KSEC: Knob<i64> = Knob::usual("shard_max_read_ops_per_ksec", 45_000_000);
pub const SHARD_METADATA_SCAN_BYTES_LIMIT: Knob<i64> = Knob::usual("shard_metadata_scan_bytes_limit", 10_485_760);
pub const SHARD_MIN_BYTES_PER_KSEC: Knob<i64> = Knob::usual("shard_min_bytes_per_ksec", 100_000_000);
pub const SHARD_READ_HOT_BANDWIDTH_MIN_PER_KSECONDS: Knob<i64> = Knob::usual("shard_read_hot_bandwidth_min_per_kseconds", 1_666_667_000);
pub const SHARD_READ_OPS_CHANGE_THRESHOLD: Knob<i64> = Knob::derived("shard_read_ops_change_threshold", 11_250_000, |k| k.get(&SHARD_MAX_READ_OPS_PER_KSEC) / 4);
pub const SHARD_READY_DELAY: Knob<f64> = Knob::usual("shard_ready_delay", 0.25);
pub const SHARD_SOFT_PENDING_COMPACT_BYTES_LIMIT: Knob<i64> = Knob::usual("shard_soft_pending_compact_bytes_limit", 0);
pub const SHARD_SPLIT_BYTES_PER_KSEC: Knob<i64> = Knob::usual("shard_split_bytes_per_ksec", 250_000_000);
pub const SHARD_STAT_SMOOTH_AMOUNT: Knob<f64> = Knob::usual("shard_stat_smooth_amount", 5.0);
pub const SHARDED_ROCKSDB_ALLOW_WRITE_STALL_ON_FLUSH: Knob<bool> = Knob::usual("sharded_rocksdb_allow_write_stall_on_flush", false);
pub const SHARDED_ROCKSDB_AVERAGE_FILE_SIZE: Knob<i64> = Knob::usual("sharded_rocksdb_average_file_size", 8_388_608);
pub const SHARDED_ROCKSDB_BACKGROUND_PARALLELISM: Knob<i64> = Knob::usual("sharded_rocksdb_background_parallelism", 2);
pub const SHARDED_ROCKSDB_BLOCK_CACHE_SIZE: Knob<i64> = Knob::usual("sharded_rocksdb_block_cache_size", 3_221_225_472);
pub const SHARDED_ROCKSDB_BLOOM_FILTER_BITS: Knob<i64> = Knob::usual("sharded_rocksdb_bloom_filter_bits", 3);
pub const SHARDED_ROCKSDB_CACHE_HIGH_PRI_POOL_RATIO: Knob<f64> = Knob::usual("sharded_rocksdb_cache_high_pri_pool_ratio", 0.5);
pub const SHARDED_ROCKSDB_CACHE_INDEX_AND_FILTER_BLOCKS: Knob<bool> = Knob::usual("sharded_rocksdb_cache_index_and_filter_blocks", true);
pub const SHARDED_ROCKSDB_COMPACT_ON_RANGE_DELETION_THRESHOLD: Knob<i64> = Knob::usual("sharded_rocksdb_compact_on_range_deletion_threshold", 0);
pub const SHARDED_ROCKSDB_COMPACTION_ACTOR_DELAY: Knob<f64> = Knob::usual("sharded_rocksdb_compaction_actor_delay", 3600.0);
pub const SHARDED_ROCKSDB_COMPACTION_PERIOD: Knob<f64> = Knob::usual("sharded_rocksdb_compaction_period", 2592000.0);
pub const SHARDED_ROCKSDB_COMPACTION_SHARD_LIMIT: Knob<i64> = Knob::usual("sharded_rocksdb_compaction_shard_limit", -1);
pub const SHARDED_ROCKSDB_DELAY_COMPACTION_FOR_DATA_MOVE: Knob<bool> = Knob::usual("sharded_rocksdb_delay_compaction_for_data_move", false);
pub const SHARDED_ROCKSDB_HISTOGRAMS_SAMPLE_RATE: Knob<f64> = Knob::usual("sharded_rocksdb_histograms_sample_rate", 0.001);
pub const SHARDED_ROCKSDB_LEVEL0_FILENUM_COMPACTION_TRIGGER: Knob<i64> = Knob::usual("sharded_rocksdb_level0_filenum_compaction_trigger", 4);
pub const SHARDED_ROCKSDB_LEVEL0_SLOWDOWN_WRITES_TRIGGER: Knob<i64> = Knob::usual("sharded_rocksdb_level0_slowdown_writes_trigger", 20);
pub const SHARDED_ROCKSDB_LEVEL0_STOP_WRITES_TRIGGER: Knob<i64> = Knob::usual("sharded_rocksdb_level0_stop_writes_trigger", 36);
pub const SHARDED_ROCKSDB_MAX_BACKGROUND_JOBS: Knob<i64> = Knob::usual("sharded_rocksdb_max_background_jobs", 4);
pub const SHARDED_ROCKSDB_MAX_OPEN_FILES: Knob<i64> = Knob::usual("sharded_rocksdb_max_open_files", 50_000);
pub const SHARDED_ROCKSDB_MAX_SUBCOMPACTIONS: Knob<i64> = Knob::usual("sharded_rocksdb_max_subcompactions", 0);
pub const SHARDED_ROCKSDB_MAX_WRITE_BUFFER_NUMBER: Knob<i64> = Knob::usual("sharded_rocksdb_max_write_buffer_number", 6);
pub const SHARDED_ROCKSDB_MEMTABLE_BLOOM_FILTER_RATIO: Knob<f64> = Knob::usual("sharded_rocksdb_memtable_bloom_filter_ratio", 0.1);
pub const SHARDED_ROCKSDB_MEMTABLE_BUDGET: Knob<i64> = Knob::usual("sharded_rocksdb_memtable_budget", 67_108_864);
pub const SHARDED_ROCKSDB_MEMTABLE_MAX_RANGE_DELETIONS: Knob<i64> = Knob::usual("sharded_rocksdb_memtable_max_range_deletions", 500);
pub const SHARDED_ROCKSDB_PREFIX_LEN: Knob<i64> = Knob::usual("sharded_rocksdb_prefix_len", 11);
pub const SHARDED_ROCKSDB_RATE_LIMITER_MODE: Knob<i64> = Knob::usual("sharded_rocksdb_rate_limiter_mode", 2);
pub const SHARDED_ROCKSDB_READ_ASYNC_IO: Knob<bool> = Knob::usual("sharded_rocksdb_read_async_io", false);
pub const SHARDED_ROCKSDB_REUSE_ITERATORS: Knob<bool> = Knob::usual("sharded_rocksdb_reuse_iterators", false);
pub const SHARDED_ROCKSDB_SUGGEST_COMPACT_CLEAR_RANGE: Knob<bool> = Knob::usual("sharded_rocksdb_suggest_compact_clear_range", true);
pub const SHARDED_ROCKSDB_TARGET_FILE_SIZE_BASE: Knob<i64> = Knob::usual("sharded_rocksdb_target_file_size_base", 16_777_216);
pub const SHARDED_ROCKSDB_TARGET_FILE_SIZE_MULTIPLIER: Knob<i64> = Knob::usual("sharded_rocksdb_target_file_size_multiplier", 1);
pub const SHARDED_ROCKSDB_TOTAL_WRITE_BUFFER_SIZE: Knob<i64> = Knob::usual("sharded_rocksdb_total_write_buffer_size", 2_147_483_648);
pub const SHARDED_ROCKSDB_USE_DIRECT_IO: Knob<bool> = Knob::usual("sharded_rocksdb_use_direct_io", false);
pub const SHARDED_ROCKSDB_VALIDATE_MAPPING_RATIO: Knob<f64> = Knob::usual("sharded_rocksdb_validate_mapping_ratio", 0.01);
pub const SHARDED_ROCKSDB_WRITE_BUFFER_SIZE: Knob<i64> = Knob::usual("sharded_rocksdb_write_buffer_size", 16_777_216);
pub const SHARDED_ROCKSDB_WRITE_RATE_LIMITER_BYTES_PER_SEC: Knob<i64> = Knob::usual("sharded_rocksdb_write_rate_limiter_bytes_per_sec", 314_572_800);
pub const SHUTDOWN_TIMEOUT: Knob<f64> = Knob::usual("shutdown_timeout", 600.0);
pub const SIM_BACKUP_TASKS_PER_AGENT: Knob<i64> = Knob::usual("sim_backup_tasks_per_agent", 10);
pub const SIM_CONNECT_ERROR_MODE: Knob<i64> = Knob::usual("sim_connect_error_mode", 0);
pub const SIM_DISK_BANDWIDTH: Knob<i64> = Knob::usual("sim_disk_bandwidth", 50_000_000);
pub const SIM_DISK_IOPS: Knob<i64> = Knob::usual("sim_disk_iops", 5000);
pub const SIM_KMS_MAX_KEYS: Knob<i64> = Knob::usual("sim_kms_max_keys", 4096);
pub const SIM_KMS_VAULT_MAX_KEYS: Knob<i64> = Knob::usual("sim_kms_vault_max_keys", 4096);
pub const SIM_PAGE_CACHE_4K: Knob<i64> = Knob::usual("sim_page_cache_4k", 100_000_000);
pub const SIM_PAGE_CACHE_64K: Knob<i64> = Knob::usual("sim_page_cache_64k", 10_000_000);
pub const SIM_SHUTDOWN_TIMEOUT: Knob<f64> = Knob::usual("sim_shutdown_timeout", 10.0);
pub const SIM_SPEEDUP_AFTER_SECONDS: Knob<f64> = Knob::usual("sim_speedup_after_seconds", 450.0);
pub const SIMULATION_EKP_TENANT_IDS_TO_DROP: Knob<&'static str> = Knob::usual("simulation_ekp_tenant_ids_to_drop", "-1");
pub const SINGLETON_RECRUIT_BME_DELAY: Knob<f64> = Knob::usual("singleton_recruit_bme_delay", 10.0);
pub const SLOW_LOOP_CUTOFF: Knob<f64> = Knob::usual("slow_loop_cutoff", 0.015);
pub const SLOW_LOOP_SAMPLING_RATE: Knob<f64> = Knob::usual("slow_loop_sampling_rate", 0.1);
pub const SLOW_NETWORK_LATENCY: Knob<f64> = Knob::usual("slow_network_latency", 0.1);
pub const SLOW_SMOOTHING_AMOUNT: Knob<f64> = Knob::usual("slow_smoothing_amount", 10.0);
pub const SLOWTASK_BLOCKED_INTERVAL: Knob<f64> = Knob::usual("slowtask_blocked_interval", 60.0);
pub const SLOWTASK_PROFILING_LOG_BACKOFF: Knob<f64> = Knob::usual("slowtask_profiling_log_backoff", 2.0);
pub const SLOWTASK_PROFILING_LOG_INTERVAL: Knob<f64> = Knob::usual("slowtask_profiling_log_interval", 0.0);
pub const SLOWTASK_PROFILING_MAX_LOG_INTERVAL: Knob<f64> = Knob::usual("slowtask_profiling_max_log_interval", 1.0);
pub const SMOOTHING_AMOUNT: Knob<f64> = Knob::usual("smoothing_amount", 1.0);
pub const SNAP_CREATE_MAX_TIMEOUT: Knob<f64> = Knob::usual("snap_create_max_timeout", 300.0);
pub const SNAP_MINIMUM_TIME_GAP: Knob<f64> = Knob::usual("snap_minimum_time_gap", 5.0);
pub const SNAP_NETWORK_FAILURE_RETRY_LIMIT: Knob<i64> = Knob::usual("snap_network_failure_retry_limit", 10);
pub const SNAPSHOT_ALL_STATEFUL_PROCESSES: Knob<bool> = Knob::usual("snapshot_all_stateful_processes", false);
pub const SOFT_HEAP_LIMIT: Knob<i64> = Knob::usual("soft_heap_limit", 300_000_000);
pub const SPLIT_JITTER_AMOUNT: Knob<f64> = Knob::usual("split_jitter_amount", 0.05);
pub const SPLIT_KEY_SIZE_LIMIT: Knob<i64> = Knob::derived("split_key_size_limit", 5000, |k| k.get(&KEY_SIZE_LIMIT) / 2);
pub const SPLIT_METRICS_MAX_ROWS: Knob<i64> = Knob::usual("split_metrics_max_rows", 10_000);
pub const SPRING_BYTES_STORAGE_SERVER: Knob<i64> = Knob::usual("spring_bytes_storage_server", 100_000_000);
pub const SPRING_BYTES_STORAGE_SERVER_BATCH: Knob<i64> = Knob::usual("spring_bytes_storage_server_batch", 100_000_000);
pub const SPRING_BYTES_TLOG: Knob<i64> = Knob::usual("spring_bytes_tlog", 400_000_000);
pub const SPRING_BYTES_TLOG_BATCH: Knob<i64> = Knob::usual("spring_bytes_tlog_batch", 300_000_000);
pub const SPRING_CLEANING_LAZY_DELETE_BATCH_SIZE: Knob<i64> = Knob::usual("spring_cleaning_lazy_delete_batch_size", 100);
pub const SPRING_CLEANING_LAZY_DELETE_INTERVAL: Knob<f64> = Knob::usual("spring_cleaning_lazy_delete_interval", 0.1);
pub const SPRING_CLEANING_LAZY_DELETE_TIME_ESTIMATE: Knob<f64> = Knob::usual("spring_cleaning_lazy_delete_time_estimate", 0.01);
pub const SPRING_CLEANING_MAX_LAZY_DELETE_PAGES: Knob<i64> = Knob::usual("spring_cleaning_max_lazy_delete_pages", 1_000_000_000);
pub const SPRING_CLEANING_MAX_VACUUM_PAGES: Knob<i64> = Knob::usual("spring_cleaning_max_vacuum_pages", 1_000_000_000);
pub const SPRING_CLEANING_MIN_LAZY_DELETE_PAGES: Knob<i64> = Knob::usual("spring_cleaning_min_lazy_delete_pages", 0);
pub const SPRING_CLEANING_MIN_VACUUM_PAGES: Knob<i64> = Knob::usual("spring_cleaning_min_vacuum_pages", 1);
pub const SPRING_CLEANING_NO_ACTION_INTERVAL: Knob<f64> = Knob::usual("spring_cleaning_no_action_interval", 1.0);
pub const SPRING_CLEANING_VACUUM_INTERVAL: Knob<f64> = Knob::usual("spring_cleaning_vacuum_interval", 1.0);
pub const SPRING_CLEANING_VACUUM_TIME_ESTIMATE: Knob<f64> = Knob::usual("spring_cleaning_vacuum_time_estimate", 0.01);
pub const SPRING_CLEANING_VACUUMS_PER_LAZY_DELETE_PAGE: Knob<f64> = Knob::usual("spring_cleaning_vacuums_per_lazy_delete_page", 0.0);
pub const SQLITE_BTREE_CELL_MAX_LOCAL: Knob<i64> = Knob::derived("sqlite_btree_cell_max_local", 999, |k| (k.get(&SQLITE_BTREE_PAGE_USABLE) - 12) * 64 / 255 - 23);
pub const SQLITE_BTREE_CELL_MIN_LOCAL: Knob<i64> = Knob::derived("sqlite_btree_cell_min_local", 488, |k| (k.get(&SQLITE_BTREE_PAGE_USABLE) - 12) * 32 / 255 - 23);
pub const SQLITE_BTREE_PAGE_USABLE: Knob<i64> = Knob::usual("sqlite_btree_page_usable", 4088);
pub const SQLITE_CHUNK_SIZE_PAGES: Knob<i64> = Knob::usual("sqlite_chunk_size_pages", 25_600);
pub const SQLITE_CHUNK_SIZE_PAGES_SIM: Knob<i64> = Knob::usual("sqlite_chunk_size_pages_sim", 1024);
pub const SQLITE_CURSOR_MAX_LIFETIME_BYTES: Knob<i64> = Knob::usual("sqlite_cursor_max_lifetime_bytes", 1_000_000);
pub const SQLITE_DISK_METRIC_LOGGING_INTERVAL: Knob<f64> = Knob::usual("sqlite_disk_metric_logging_interval", 5.0);
pub const SQLITE_FRAGMENT_MIN_SAVINGS: Knob<f64> = Knob::usual("sqlite_fragment_min_savings", 0.2);
pub const SQLITE_FRAGMENT_OVERFLOW_PAGE_USABLE: Knob<i64> = Knob::derived("sqlite_fragment_overflow_page_usable", 4084, |k| k.get(&SQLITE_BTREE_PAGE_USABLE) - 4);
pub const SQLITE_FRAGMENT_PRIMARY_PAGE_USABLE: Knob<i64> = Knob::derived("sqlite_fragment_primary_page_usable", 990, |k| k.get(&SQLITE_BTREE_CELL_MAX_LOCAL) - 9);
pub const SQLITE_PAGE_SCAN_ERROR_LIMIT: Knob<i64> = Knob::usual("sqlite_page_scan_error_limit", 10_000);
pub const SQLITE_READER_THREADS: Knob<i64> = Knob::usual("sqlite_reader_threads", 64);
pub const SQLITE_WRITE_WINDOW_LIMIT: Knob<i64> = Knob::usual("sqlite_write_window_limit", -1);
pub const SQLITE_WRITE_WINDOW_SECONDS: Knob<f64> = Knob::usual("sqlite_write_window_seconds", -1.0);
pub const SS_THROTTLE_TAGS_TRACKED: Knob<i64> = Knob::usual("ss_throttle_tags_tracked", 1);
pub const START_TRANSACTION_BATCH_INTERVAL_LATENCY_FRACTION: Knob<f64> = Knob::usual("start_transaction_batch_interval_latency_fraction", 0.5);
pub const START_TRANSACTION_BATCH_INTERVAL_MAX: Knob<f64> = Knob::usual("start_transaction_batch_interval_max", 0.01);
pub const START_TRANSACTION_BATCH_INTERVAL_MIN: Knob<f64> = Knob::usual("start_transaction_batch_interval_min", 1e-06);
pub const START_TRANSACTION_BATCH_INTERVAL_SMOOTHER_ALPHA: Knob<f64> = Knob::usual("start_transaction_batch_interval_smoother_alpha", 0.1);
pub const START_TRANSACTION_BATCH_QUEUE_CHECK_INTERVAL: Knob<f64> = Knob::usual("start_transaction_batch_queue_check_interval", 0.001);
pub const START_TRANSACTION_MAX_EMPTY_QUEUE_BUDGET: Knob<f64> = Knob::usual("start_transaction_max_empty_queue_budget", 10.0);
pub const START_TRANSACTION_MAX_QUEUE_SIZE: Knob<i64> = Knob::usual("start_transaction_max_queue_size", 1_000_000);
pub const START_TRANSACTION_MAX_REQUESTS_TO_START: Knob<i64> = Knob::usual("start_transaction_max_requests_to_start", 10_000);
pub const START_TRANSACTION_MAX_TRANSACTIONS_TO_START: Knob<f64> = Knob::usual("start_transaction_max_transactions_to_start", 100000.0);
pub const START_TRANSACTION_RATE_WINDOW: Knob<f64> = Knob::usual("start_transaction_rate_window", 2.0);
pub const STATSD_UDP_EMISSION_ADDR: Knob<&'static str> = Knob::usual("statsd_udp_emission_addr", "127.0.0.1");
pub const STATSD_UDP_EMISSION_PORT: Knob<i64> = Knob::usual("statsd_udp_emission_port", 8125);
pub const STATUS_IDLE_TIMEOUT: Knob<f64> = Knob::usual("status_idle_timeout", 120.0);
pub const STATUS_MIN_TIME_BETWEEN_REQUESTS: Knob<f64> = Knob::usual("status_min_time_between_requests", 0.0);
pub const STORAGE_COMMIT_BYTES: Knob<i64> = Knob::usual("storage_commit_bytes", 10_000_000);
pub const STORAGE_COMMIT_INTERVAL: Knob<f64> = Knob::usual("storage_commit_interval", 0.5);
pub const STORAGE_DISK_CLEANUP_MAX_RETRIES: Knob<i64> = Knob::usual("storage_disk_cleanup_max_retries", 10);
pub const STORAGE_DISK_CLEANUP_RETRY_INTERVAL: Knob<i64> = Knob::usual("storage_disk_cleanup_retry_interval", 30);
pub const STORAGE_DURABILITY_LAG_HARD_MAX: Knob<i64> = Knob::usual("storage_durability_lag_hard_max", 2_000_000_000);
pub const STORAGE_DURABILITY_LAG_MIN_RATE: Knob<f64> = Knob::usual("storage_durability_lag_min_rate", 0.1);
pub const STORAGE_DURABILITY_LAG_REJECT_THRESHOLD: Knob<f64> = Knob::usual("storage_durability_lag_reject_threshold", 0.25);
pub const STORAGE_DURABILITY_LAG_SOFT_MAX: Knob<i64> = Knob::usual("storage_durability_lag_soft_max", 250_000_000);
pub const STORAGE_FEED_QUERY_HARD_LIMIT: Knob<i64> = Knob::usual("storage_feed_query_hard_limit", 100_000);
pub const STORAGE_FETCH_BYTES: Knob<i64> = Knob::usual("storage_fetch_bytes", 2_500_000);
pub const STORAGE_FETCH_KEYS_DELAY: Knob<f64> = Knob::usual("storage_fetch_keys_delay", 0.0);
pub const STORAGE_FETCH_KEYS_USE_COMMIT_BUDGET: Knob<bool> = Knob::usual("storage_fetch_keys_use_commit_budget", false);
pub const STORAGE_HARD_LIMIT_BYTES: Knob<i64> = Knob::usual("storage_hard_limit_bytes", 1_500_000_000);
pub const STORAGE_HARD_LIMIT_BYTES_OVERAGE: Knob<i64> = Knob::usual("storage_hard_limit_bytes_overage", 5_000_000);
pub const STORAGE_HARD_LIMIT_BYTES_OVERAGE_SPEED_UP_SIM: Knob<i64> = Knob::derived("storage_hard_limit_bytes_overage_speed_up_sim", 5_000_000, |k| k.get(&STORAGE_HARD_LIMIT_BYTES_OVERAGE));
pub const STORAGE_HARD_LIMIT_BYTES_SPEED_UP_SIM: Knob<i64> = Knob::derived("storage_hard_limit_bytes_speed_up_sim", 1_500_000_000, |k| k.get(&STORAGE_HARD_LIMIT_BYTES));
pub const STORAGE_HARD_LIMIT_VERSION_OVERAGE: Knob<i64> = Knob::derived("storage_hard_limit_version_overage", 250_000, |k| (k.get(&SERVER_VERSIONS_PER_SECOND) as f64 / 4.0) as i64);
pub const STORAGE_INCLUDE_FEED_STORAGE_QUEUE: Knob<bool> = Knob::usual("storage_include_feed_storage_queue", true);
pub const STORAGE_LIMIT_BYTES: Knob<i64> = Knob::usual("storage_limit_bytes", 500_000);
pub const STORAGE_LOGGING_DELAY: Knob<f64> = Knob::usual("storage_logging_delay", 5.0);
pub const STORAGE_METRIC_TIMEOUT: Knob<f64> = Knob::usual("storage_metric_timeout", 600.0);
pub const STORAGE_METRICS_AVERAGE_INTERVAL: Knob<f64> = Knob::usual("storage_metrics_average_interval", 120.0);
pub const STORAGE_METRICS_AVERAGE_INTERVAL_PER_KSECONDS: Knob<f64> = Knob::derived("storage_metrics_average_interval_per_kseconds", 8.333333333333334, |k| 1000.0 / k.get(&STORAGE_METRICS_AVERAGE_INTERVAL));
pub const STORAGE_METRICS_POLLING_DELAY: Knob<f64> = Knob::usual("storage_metrics_polling_delay", 2.0);
pub const STORAGE_METRICS_RANDOM_DELAY: Knob<f64> = Knob::usual("storage_metrics_random_delay", 0.2);
pub const STORAGE_METRICS_SHARD_LIMIT: Knob<i64> = Knob::usual("storage_metrics_shard_limit", 100);
pub const STORAGE_METRICS_TOO_MANY_SHARDS_DELAY: Knob<f64> = Knob::usual("storage_metrics_too_many_shards_delay", 15.0);
pub const STORAGE_METRICS_UNFAIR_SPLIT_LIMIT: Knob<f64> = Knob::usual("storage_metrics_unfair_split_limit", 0.6666666666666666);
pub const STORAGE_QUOTA_ENABLED: Knob<bool> = Knob::usual("storage_quota_enabled", true);
pub const STORAGE_RECOVERY_VERSION_LAG_LIMIT: Knob<i64> = Knob::derived("storage_recovery_version_lag_limit", 10_000_000, |k| 2 * k.get(&MAX_READ_TRANSACTION_LIFE_VERSIONS));
pub const STORAGE_RECRUITMENT_DELAY: Knob<f64> = Knob::usual("storage_recruitment_delay", 10.0);
pub const STORAGE_ROCKSDB_FETCH_BYTES: Knob<i64> = Knob::usual("storage_rocksdb_fetch_bytes", 2_500_000);
pub const STORAGE_ROCKSDB_LOG_CLEAN_UP_DELAY: Knob<f64> = Knob::usual("storage_rocksdb_log_clean_up_delay", 7200.0);
pub const STORAGE_ROCKSDB_LOG_TTL: Knob<f64> = Knob::usual("storage_rocksdb_log_ttl", 1296000.0);
pub const STORAGE_SERVER_LIST_FETCH_TIMEOUT: Knob<f64> = Knob::usual("storage_server_list_fetch_timeout", 20.0);
pub const STORAGE_SERVER_POLL_METRICS_DELAY: Knob<f64> = Knob::usual("storage_server_poll_metrics_delay", 1.0);
pub const STORAGE_SERVER_READ_CONCURRENCY: Knob<i64> = Knob::usual("storage_server_read_concurrency", 70);
pub const STORAGE_SERVER_REBOOT_ON_IO_TIMEOUT: Knob<bool> = Knob::usual("storage_server_reboot_on_io_timeout", false);
pub const STORAGE_SHARD_CONSISTENCY_CHECK_INTERVAL: Knob<f64> = Knob::usual("storage_shard_consistency_check_interval", 0.0);
pub const STORAGESERVER_READ_PRIORITIES: Knob<&'static str> = Knob::usual("storageserver_read_priorities", "120,10,20,40,60");
pub const STORAGESERVER_READTYPE_PRIORITY_MAP: Knob<&'static str> = Knob::usual("storageserver_readtype_priority_map", "0,1,2,3,4");
pub const STRICTLY_ENFORCE_BYTE_LIMIT: Knob<bool> = Knob::usual("strictly_enforce_byte_limit", false);
pub const SYSTEM_KEY_SIZE_LIMIT: Knob<i64> = Knob::usual("system_key_size_limit", 30_000);
pub const SYSTEM_MONITOR_FREQUENCY: Knob<f64> = Knob::usual("system_monitor_frequency", 5.0);
pub const SYSTEM_MONITOR_INTERVAL: Knob<f64> = Knob::usual("system_monitor_interval", 5.0);
pub const TAG_ENCODE_KEY_SERVERS: Knob<bool> = Knob::usual("tag_encode_key_servers", false);
pub const TAG_MEASUREMENT_INTERVAL: Knob<f64> = Knob::usual("tag_measurement_interval", 5.0);
pub const TAG_THROTTLE_EXPIRATION_INTERVAL: Knob<f64> = Knob::usual("tag_throttle_expiration_interval", 60.0);
pub const TAG_THROTTLE_EXPIRED_CLEANUP_INTERVAL: Knob<f64> = Knob::usual("tag_throttle_expired_cleanup_interval", 30.0);
pub const TAG_THROTTLE_PUSH_INTERVAL: Knob<f64> = Knob::usual("tag_throttle_push_interval", 1.0);
pub const TAG_THROTTLE_RECHECK_INTERVAL: Knob<f64> = Knob::usual("tag_throttle_recheck_interval", 5.0);
pub const TAG_THROTTLE_SMOOTHING_WINDOW: Knob<f64> = Knob::usual("tag_throttle_smoothing_window", 2.0);
pub const TAG_THROTTLING_PAGE_SIZE: Knob<i64> = Knob::usual("tag_throttling_page_size", 4096);
pub const TARGET_AVAILABLE_SPACE_RATIO: Knob<f64> = Knob::usual("target_available_space_ratio", 0.3);
pub const TARGET_BW_LAG: Knob<f64> = Knob::usual("target_bw_lag", 90.0);
pub const TARGET_BW_LAG_BATCH: Knob<f64> = Knob::usual("target_bw_lag_batch", 60.0);
pub const TARGET_BW_LAG_UPDATE: Knob<f64> = Knob::usual("target_bw_lag_update", 9.0);
pub const TARGET_BYTES_PER_STORAGE_SERVER: Knob<i64> = Knob::usual("target_bytes_per_storage_server", 1_000_000_000);
pub const TARGET_BYTES_PER_STORAGE_SERVER_BATCH: Knob<i64> = Knob::usual("target_bytes_per_storage_server_batch", 750_000_000);
pub const TARGET_BYTES_PER_TLOG: Knob<i64> = Knob::usual("target_bytes_per_tlog", 2_400_000_000);
pub const TARGET_BYTES_PER_TLOG_BATCH: Knob<i64> = Knob::usual("target_bytes_per_tlog_batch", 1_400_000_000);
pub const TARGET_DURABILITY_LAG_VERSIONS: Knob<i64> = Knob::usual("target_durability_lag_versions", 350_000_000);
pub const TARGET_DURABILITY_LAG_VERSIONS_BATCH: Knob<i64> = Knob::usual("target_durability_lag_versions_batch", 150_000_000);
pub const TASKBUCKET_CHECK_ACTIVE_AMOUNT: Knob<i64> = Knob::usual("taskbucket_check_active_amount", 10);
pub const TASKBUCKET_CHECK_ACTIVE_DELAY: Knob<f64> = Knob::usual("taskbucket_check_active_delay", 0.5);
pub const TASKBUCKET_CHECK_TIMEOUT_CHANCE: Knob<f64> = Knob::usual("taskbucket_check_timeout_chance", 0.02);
pub const TASKBUCKET_LOGGING_DELAY: Knob<f64> = Knob::usual("taskbucket_logging_delay", 5.0);
pub const TASKBUCKET_MAX_PRIORITY: Knob<i64> = Knob::usual("taskbucket_max_priority", 1);
pub const TASKBUCKET_MAX_TASK_KEYS: Knob<i64> = Knob::usual("taskbucket_max_task_keys", 1000);
pub const TASKBUCKET_TIMEOUT_JITTER_OFFSET: Knob<f64> = Knob::usual("taskbucket_timeout_jitter_offset", 0.9);
pub const TASKBUCKET_TIMEOUT_JITTER_RANGE: Knob<f64> = Knob::usual("taskbucket_timeout_jitter_range", 0.2);
pub const TASKBUCKET_TIMEOUT_VERSIONS: Knob<i64> = Knob::derived("taskbucket_timeout_versions", 60_000_000, |k| 60 * k.get(&CORE_VERSIONSPERSECOND));
pub const TASKS_PER_REACTOR_CHECK: Knob<i64> = Knob::usual("tasks_per_reactor_check", 100);
pub const TENANT_CACHE_LIST_REFRESH_INTERVAL: Knob<i64> = Knob::usual("tenant_cache_list_refresh_interval", 5);
pub const TENANT_CACHE_STORAGE_QUOTA_REFRESH_INTERVAL: Knob<i64> = Knob::usual("tenant_cache_storage_quota_refresh_interval", 10);
pub const TENANT_CACHE_STORAGE_USAGE_REFRESH_INTERVAL: Knob<i64> = Knob::usual("tenant_cache_storage_usage_refresh_interval", 60);
pub const TENANT_CACHE_STORAGE_USAGE_TRACE_INTERVAL: Knob<i64> = Knob::usual("tenant_cache_storage_usage_trace_interval", 300);
pub const TENANT_ENTRY_CACHE_LIST_REFRESH_INTERVAL: Knob<i64> = Knob::usual("tenant_entry_cache_list_refresh_interval", 2);
pub const TENANT_ID_REQUEST_MAX_QUEUE_SIZE: Knob<i64> = Knob::usual("tenant_id_request_max_queue_size", 1_000_000);
pub const TENANT_TOMBSTONE_CLEANUP_INTERVAL: Knob<i64> = Knob::usual("tenant_tombstone_cleanup_interval", 60);
pub const TIME_KEEPER_DELAY: Knob<i64> = Knob::usual("time_keeper_delay", 10);
pub const TIME_KEEPER_MAX_ENTRIES: Knob<i64> = Knob::usual("time_keeper_max_entries", 15_552_000);
pub const TIME_OFFSET_LOGGING_INTERVAL: Knob<f64> = Knob::usual("time_offset_logging_interval", 60.0);
pub const TIMEOUT_RETRY_UPPER_BOUND: Knob<f64> = Knob::usual("timeout_retry_upper_bound", 20.0);
pub const TLOG_DEGRADED_DURATION: Knob<f64> = Knob::usual("tlog_degraded_duration", 5.0);
pub const TLOG_HARD_LIMIT_BYTES: Knob<i64> = Knob::usual("tlog_hard_limit_bytes", 3_000_000_000);
pub const TLOG_IGNORE_POP_AUTO_ENABLE_DELAY: Knob<f64> = Knob::usual("tlog_ignore_pop_auto_enable_delay", 300.0);
pub const TLOG_MAX_CREATE_DURATION: Knob<f64> = Knob::usual("tlog_max_create_duration", 10.0);
pub const TLOG_MESSAGE_BLOCK_BYTES: Knob<i64> = Knob::usual("tlog_message_block_bytes", 10_000_000);
pub const TLOG_MESSAGE_BLOCK_OVERHEAD_FACTOR: Knob<f64> = Knob::derived("tlog_message_block_overhead_factor", 1.0121466709838096, |k| k.get(&TLOG_MESSAGE_BLOCK_BYTES) as f64 / (k.get(&TLOG_MESSAGE_BLOCK_BYTES) - k.get(&MAX_MESSAGE_SIZE)) as f64);
pub const TLOG_PEEK_DELAY: Knob<f64> = Knob::usual("tlog_peek_delay", 0.0005);
pub const TLOG_POP_BATCH_SIZE: Knob<i64> = Knob::usual("tlog_pop_batch_size", 1000);
pub const TLOG_POPPED_VER_LAG_THRESHOLD_FOR_TLOGPOP_TRACE: Knob<i64> = Knob::usual("tlog_popped_ver_lag_threshold_for_tlogpop_trace", 250_000_000);
pub const TLOG_PULL_ASYNC_DATA_WARNING_TIMEOUT_SECS: Knob<f64> = Knob::usual("tlog_pull_async_data_warning_timeout_secs", 120.0);
pub const TLOG_RECOVER_MEMORY_LIMIT: Knob<i64> = Knob::derived("tlog_recover_memory_limit", 2_800_000_000, |k| k.get(&TARGET_BYTES_PER_TLOG) + k.get(&SPRING_BYTES_TLOG));
pub const TLOG_SLOW_REJOIN_WARN_TIMEOUT_SECS: Knob<f64> = Knob::usual("tlog_slow_rejoin_warn_timeout_secs", 60.0);
pub const TLOG_SPILL_REFERENCE_MAX_BATCHES_PER_PEEK: Knob<i64> = Knob::usual("tlog_spill_reference_max_batches_per_peek", 100);
pub const TLOG_SPILL_REFERENCE_MAX_BYTES_PER_BATCH: Knob<i64> = Knob::usual("tlog_spill_reference_max_bytes_per_batch", 16_384);
pub const TLOG_SPILL_REFERENCE_MAX_PEEK_MEMORY_BYTES: Knob<i64> = Knob::usual("tlog_spill_reference_max_peek_memory_bytes", 2_000_000_000);
pub const TLOG_SPILL_THRESHOLD: Knob<i64> = Knob::usual("tlog_spill_threshold", 1_500_000_000);
pub const TLOG_STORAGE_MIN_UPDATE_INTERVAL: Knob<f64> = Knob::usual("tlog_storage_min_update_interval", 0.5);
pub const TLOG_TIMEOUT: Knob<f64> = Knob::usual("tlog_timeout", 0.4);
pub const TLS_CERT_REFRESH_DELAY_SECONDS: Knob<i64> = Knob::usual("tls_cert_refresh_delay_seconds", 43_200);
pub const TLS_CLIENT_CONNECTION_THROTTLE_ATTEMPTS: Knob<i64> = Knob::usual("tls_client_connection_throttle_attempts", 1);
pub const TLS_CLIENT_CONNECTION_THROTTLE_TIMEOUT: Knob<f64> = Knob::usual("tls_client_connection_throttle_timeout", 11.0);
pub const TLS_CLIENT_HANDSHAKE_THREADS: Knob<i64> = Knob::usual("tls_client_handshake_threads", 0);
pub const TLS_HANDSHAKE_LIMIT: Knob<i64> = Knob::usual("tls_handshake_limit", 1000);
pub const TLS_HANDSHAKE_THREAD_STACKSIZE: Knob<i64> = Knob::usual("tls_handshake_thread_stacksize", 65_536);
pub const TLS_MALLOC_ARENA_MAX: Knob<i64> = Knob::usual("tls_malloc_arena_max", 6);
pub const TLS_SERVER_CONNECTION_THROTTLE_ATTEMPTS: Knob<i64> = Knob::usual("tls_server_connection_throttle_attempts", 1);
pub const TLS_SERVER_CONNECTION_THROTTLE_TIMEOUT: Knob<f64> = Knob::usual("tls_server_connection_throttle_timeout", 9.0);
pub const TLS_SERVER_HANDSHAKE_THREADS: Knob<i64> = Knob::usual("tls_server_handshake_threads", 64);
pub const TOKEN_CACHE_SIZE: Knob<i64> = Knob::usual("token_cache_size", 2000);
pub const TOO_MANY: Knob<i64> = Knob::usual("too_many", 1_000_000);
pub const TOO_MANY_CONNECTIONS_CLOSED_RESET_DELAY: Knob<f64> = Knob::usual("too_many_connections_closed_reset_delay", 5.0);
pub const TOO_MANY_CONNECTIONS_CLOSED_TIMEOUT: Knob<i64> = Knob::usual("too_many_connections_closed_timeout", 20);
pub const TR_FLAG_DISABLE_MACHINE_TEAM_REMOVER: Knob<bool> = Knob::usual("tr_flag_disable_machine_team_remover", false);
pub const TR_FLAG_DISABLE_SERVER_TEAM_REMOVER: Knob<bool> = Knob::usual("tr_flag_disable_server_team_remover", false);
pub const TR_FLAG_REMOVE_MT_WITH_MOST_TEAMS: Knob<bool> = Knob::usual("tr_flag_remove_mt_with_most_teams", true);
pub const TR_LOW_SPACE_PIVOT_DELAY_SEC: Knob<f64> = Knob::usual("tr_low_space_pivot_delay_sec", 0.0);
pub const TR_REDUNDANT_TEAM_PERCENTAGE_THRESHOLD: Knob<f64> = Knob::usual("tr_redundant_team_percentage_threshold", 0.01);
pub const TR_REMOVE_MACHINE_TEAM_DELAY: Knob<f64> = Knob::usual("tr_remove_machine_team_delay", 60.0);
pub const TR_REMOVE_SERVER_TEAM_DELAY: Knob<f64> = Knob::usual("tr_remove_server_team_delay", 60.0);
pub const TR_REMOVE_SERVER_TEAM_EXTRA_DELAY: Knob<f64> = Knob::usual("tr_remove_server_team_extra_delay", 5.0);
pub const TRACE_DATETIME_ENABLED: Knob<bool> = Knob::usual("trace_datetime_enabled", true);
pub const TRACE_EVENT_METRIC_UNITS_PER_SAMPLE: Knob<i64> = Knob::usual("trace_event_metric_units_per_sample", 500);
pub const TRACE_EVENT_THROTTLER_MSG_LIMIT: Knob<i64> = Knob::usual("trace_event_throttler_msg_limit", 20_000);
pub const TRACE_EVENT_THROTTLER_SAMPLE_EXPIRY: Knob<i64> = Knob::usual("trace_event_throttler_sample_expiry", 1800);
pub const TRACE_FLUSH_INTERVAL: Knob<f64> = Knob::usual("trace_flush_interval", 0.25);
pub const TRACE_LOG_FILE_IDENTIFIER_MAX_LENGTH: Knob<i64> = Knob::usual("trace_log_file_identifier_max_length", 50);
pub const TRACE_LOG_FLUSH_FAILURE_CHECK_INTERVAL_SECONDS: Knob<i64> = Knob::usual("trace_log_flush_failure_check_interval_seconds", 10);
pub const TRACE_LOG_PING_TIMEOUT_SECONDS: Knob<f64> = Knob::usual("trace_log_ping_timeout_seconds", 5.0);
pub const TRACE_RETRY_OPEN_INTERVAL: Knob<f64> = Knob::usual("trace_retry_open_interval", 1.0);
pub const TRACE_SYNC_ENABLED: Knob<i64> = Knob::usual("trace_sync_enabled", 0);
pub const TRACING_SAMPLE_RATE: Knob<f64> = Knob::usual("tracing_sample_rate", 0.0);
pub const TRACING_UDP_LISTENER_ADDR: Knob<&'static str> = Knob::usual("tracing_udp_listener_addr", "127.0.0.1");
pub const TRACING_UDP_LISTENER_PORT: Knob<i64> = Knob::usual("tracing_udp_listener_port", 8889);
pub const TRACK_TLOG_RECOVERY: Knob<bool> = Knob::usual("track_tlog_recovery", false);
pub const TRANSACTION_SIZE_LIMIT: Knob<i64> = Knob::usual("transaction_size_limit", 10_000_000);
pub const TRANSACTION_TIMEOUT_DELAY_INTERVAL: Knob<f64> = Knob::usual("transaction_timeout_delay_interval", 10.0);
pub const TSC_YIELD_TIME: Knob<i64> = Knob::usual("tsc_yield_time", 1_000_000);
pub const TSS_DD_CHECK_INTERVAL: Knob<f64> = Knob::usual("tss_dd_check_interval", 60.0);
pub const TSS_HACK_IDENTITY_MAPPING: Knob<bool> = Knob::usual("tss_hack_identity_mapping", false);
pub const TSS_LARGE_TRACE_SIZE: Knob<i64> = Knob::usual("tss_large_trace_size", 50_000);
pub const TSS_METRICS_LOGGING_INTERVAL: Knob<f64> = Knob::usual("tss_metrics_logging_interval", 120.0);
pub const TSS_RECRUITMENT_TIMEOUT: Knob<f64> = Knob::derived("tss_recruitment_timeout", 30.0, |k| 3.0 * k.get(&STORAGE_RECRUITMENT_DELAY));
pub const TXN_STATE_SEND_AMOUNT: Knob<i64> = Knob::usual("txn_state_send_amount", 4);
pub const TXS_POPPED_MAX_DELAY: Knob<f64> = Knob::usual("txs_popped_max_delay", 1.0);
pub const UNKNOWN_CC_TIMEOUT: Knob<f64> = Knob::usual("unknown_cc_timeout", 600.0);
pub const UNKNOWN_TENANT_RETRY_DELAY: Knob<f64> = Knob::usual("unknown_tenant_retry_delay", 0.01);
pub const UPDATE_DELAY: Knob<f64> = Knob::usual("update_delay", 0.001);
pub const UPDATE_REMOTE_LOG_VERSION_INTERVAL: Knob<f64> = Knob::usual("update_remote_log_version_interval", 2.0);
pub const UPDATE_STORAGE_BYTE_LIMIT: Knob<i64> = Knob::usual("update_storage_byte_limit", 1_000_000);
pub const USE_OLD_NEEDED_SERVERS: Knob<bool> = Knob::usual("use_old_needed_servers", false);
pub const VALUE_SIZE_LIMIT: Knob<i64> = Knob::usual("value_size_limit", 100_000);
pub const VERSION_LAG_METRIC_INTERVAL: Knob<f64> = Knob::usual("version_lag_metric_interval", 0.5);
pub const VERSION_MESSAGES_ENTRY_BYTES_WITH_OVERHEAD: Knob<i64> = Knob::derived("version_messages_entry_bytes_with_overhead", 17, |k| (16.0 * k.get(&VERSION_MESSAGES_OVERHEAD_FACTOR_1024THS) as f64 / 1024.0).ceil() as i64);
pub const VERSION_MESSAGES_OVERHEAD_FACTOR_1024THS: Knob<i64> = Knob::usual("version_messages_overhead_factor_1024ths", 1072);
pub const VERSIONS_PER_SECOND: Knob<i64> = Knob::usual("versions_per_second", 1_000_000);
pub const SERVER_VERSIONS_PER_SECOND: Knob<i64> = Knob::usual("versions_per_second", 1_000_000).fixed();
pub const WAIT_FAILURE_DELAY_LIMIT: Knob<f64> = Knob::usual("wait_failure_delay_limit", 1.0);
pub const WAIT_FOR_BLOB_MANAGER_JOIN_DELAY: Knob<f64> = Knob::usual("wait_for_blob_manager_join_delay", 1.0);
pub const WAIT_FOR_CONSISTENCYSCAN_JOIN_DELAY: Knob<f64> = Knob::usual("wait_for_consistencyscan_join_delay", 1.0);
pub const WAIT_FOR_DISTRIBUTOR_JOIN_DELAY: Knob<f64> = Knob::usual("wait_for_distributor_join_delay", 1.0);
pub const WAIT_FOR_ENCRYPT_KEY_PROXY_JOIN_DELAY: Knob<f64> = Knob::usual("wait_for_encrypt_key_proxy_join_delay", 1.0);
pub const WAIT_FOR_GOOD_RECRUITMENT_DELAY: Knob<f64> = Knob::usual("wait_for_good_recruitment_delay", 1.0);
pub const WAIT_FOR_GOOD_REMOTE_RECRUITMENT_DELAY: Knob<f64> = Knob::usual("wait_for_good_remote_recruitment_delay", 5.0);
pub const WAIT_FOR_RATEKEEPER_JOIN_DELAY: Knob<f64> = Knob::usual("wait_for_ratekeeper_join_delay", 1.0);
pub const WAIT_METRICS_WRONG_SHARD_CHANCE: Knob<f64> = Knob::usual("wait_metrics_wrong_shard_chance", 0.1);
pub const WARM_RANGE_SHARD_LIMIT: Knob<i64> = Knob::usual("warm_range_shard_limit", 100);
pub const WATCH_POLLING_TIME: Knob<f64> = Knob::usual("watch_polling_time", 1.0);
pub const WATCH_TIMEOUT: Knob<f64> = Knob::usual("watch_timeout", 30.0);
pub const WIGGLING_RELOCATION_PARALLELISM_PER_SOURCE_SERVER: Knob<f64> = Knob::usual("wiggling_relocation_parallelism_per_source_server", 2.0);
pub const WIPE_SENSITIVE_DATA_FROM_PACKET_BUFFER: Knob<bool> = Knob::usual("wipe_sensitive_data_from_packet_buffer", true);
pub const WORKER_COORDINATION_PING_DELAY: Knob<i64> = Knob::usual("worker_coordination_ping_delay", 60);
pub const WORKER_FAILURE_TIME: Knob<f64> = Knob::usual("worker_failure_time", 1.0);
pub const WORKER_HEALTH_MONITOR_INTERVAL: Knob<f64> = Knob::usual("worker_health_monitor_interval", 60.0);
pub const WORKER_HEALTH_REPORT_RECENT_DESTROYED_PEER: Knob<bool> = Knob::usual("worker_health_report_recent_destroyed_peer", true);
pub const WORKER_LOGGING_INTERVAL: Knob<f64> = Knob::usual("worker_logging_interval", 5.0);
pub const WORKER_POLL_DELAY: Knob<f64> = Knob::usual("worker_poll_delay", 1.0);
pub const WORKER_START_STORAGE_DELAY: Knob<f64> = Knob::usual("worker_start_storage_delay", 0.0);
pub const WRITE_CLIENT_LATENCY_TRACEEVENT: Knob<bool> = Knob::usual("write_client_latency_traceevent", false);
pub const WRITE_TRACING_ENABLED: Knob<bool> = Knob::usual("write_tracing_enabled", true);
pub const WRONG_SHARD_SERVER_DELAY: Knob<f64> = Knob::usual("wrong_shard_server_delay", 0.01);
pub const ZERO_LENGTH_FILE_PAD: Knob<i64> = Knob::usual("zero_length_file_pad", 1);

pub const KINDS: [(&str, Kind); 1482] = [
    ("abort_on_failure", Kind::Bool),
    ("absolute_max_watches", Kind::Int),
    ("accept_batch_size", Kind::Int),
    ("aggregate_health_metrics_max_staleness", Kind::Double),
    ("all_data_removed_delay", Kind::Double),
    ("allocation_tracing_enabled", Kind::Bool),
    ("allow_dangerous_knobs", Kind::Bool),
    ("allow_large_shard", Kind::Bool),
    ("allow_tokenless_tenant_access", Kind::Bool),
    ("alternatives_failure_delay_ratio", Kind::Double),
    ("alternatives_failure_max_delay", Kind::Double),
    ("alternatives_failure_min_delay", Kind::Double),
    ("alternatives_failure_reset_time", Kind::Double),
    ("alternatives_failure_skip_delay", Kind::Double),
    ("alternatives_failure_slow_delay_ratio", Kind::Double),
    ("alternatives_failure_slow_max_delay", Kind::Double),
    ("always_accept_delay", Kind::Double),
    ("always_causal_read_risky", Kind::Bool),
    ("anonymous_physical_shard_transition_time", Kind::Double),
    ("apply_block_size", Kind::Int),
    ("apply_max_decay_rate", Kind::Double),
    ("apply_max_increase_factor", Kind::Double),
    ("apply_max_lock_bytes", Kind::Int),
    ("apply_min_lock_bytes", Kind::Int),
    ("apply_mutation_bytes", Kind::Int),
    ("attempt_recruitment_delay", Kind::Double),
    ("audit_datamove_post_check", Kind::Bool),
    ("audit_datamove_post_check_retry_count_max", Kind::Int),
    ("audit_datamove_pre_check", Kind::Bool),
    ("audit_logging_enabled", Kind::Bool),
    ("audit_retry_count_max", Kind::Int),
    ("audit_storage_rate_per_server_max", Kind::Int),
    ("audit_time_window", Kind::Double),
    ("auto_tag_throttle_durability_lag_versions", Kind::Long),
    ("auto_tag_throttle_duration", Kind::Double),
    ("auto_tag_throttle_ramp_up_time", Kind::Double),
    ("auto_tag_throttle_spring_bytes_storage_server", Kind::Long),
    ("auto_tag_throttle_start_aggregation_time", Kind::Double),
    ("auto_tag_throttle_storage_queue_bytes", Kind::Long),
    ("auto_tag_throttle_update_frequency", Kind::Double),
    ("auto_tag_throttling_enabled", Kind::Bool),
    ("auto_throttle_target_tag_busyness", Kind::Double),
    ("automatic_trace_dump", Kind::Int),
    ("available_space_pivot_ratio", Kind::Double),
    ("available_space_ratio_cutoff", Kind::Double),
    ("backoff_growth_rate", Kind::Double),
    ("backup_aggregate_poll_rate", Kind::Double),
    ("backup_aggregate_poll_rate_update_interval", Kind::Double),
    ("backup_block_size", Kind::Int),
    ("backup_concurrent_deletes", Kind::Int),
    ("backup_container_local_allow_relative_path", Kind::Bool),
    ("backup_copy_tasks", Kind::Int),
    ("backup_default_snapshot_interval_sec", Kind::Int),
    ("backup_dispatch_addtask_size", Kind::Int),
    ("backup_error_delay", Kind::Double),
    ("backup_file_block_bytes", Kind::Int),
    ("backup_get_range_limit_bytes", Kind::Int),
    ("backup_local_file_write_block", Kind::Int),
    ("backup_lock_bytes", Kind::Int),
    ("backup_log_write_batch_max_size", Kind::Int),
    ("backup_logfile_block_size", Kind::Int),
    ("backup_map_key_lower_limit", Kind::Int),
    ("backup_map_key_upper_limit", Kind::Int),
    ("backup_max_log_ranges", Kind::Int),
    ("backup_noop_pop_delay", Kind::Double),
    ("backup_poll_progress_seconds", Kind::Int),
    ("backup_range_minwait", Kind::Double),
    ("backup_range_timeout", Kind::Double),
    ("backup_rangefile_block_size", Kind::Int),
    ("backup_shard_task_limit", Kind::Int),
    ("backup_sim_copy_log_ranges", Kind::Int),
    ("backup_simulated_limit_bytes", Kind::Int),
    ("backup_snapshot_dispatch_interval_sec", Kind::Int),
    ("backup_status_delay", Kind::Double),
    ("backup_status_jitter", Kind::Double),
    ("backup_tasks_per_agent", Kind::Int),
    ("backup_timeout", Kind::Double),
    ("backup_upload_delay", Kind::Double),
    ("backup_version_delay", Kind::Int),
    ("base_second_request_time", Kind::Double),
    ("basic_load_balance_buckets", Kind::Int),
    ("basic_load_balance_compute_precision", Kind::Int),
    ("basic_load_balance_max_change", Kind::Double),
    ("basic_load_balance_max_prob", Kind::Double),
    ("basic_load_balance_min_cpu", Kind::Double),
    ("basic_load_balance_min_requests", Kind::Double),
    ("basic_load_balance_update_rate", Kind::Double),
    ("behind_check_count", Kind::Int),
    ("behind_check_delay", Kind::Double),
    ("behind_check_versions", Kind::Long),
    ("best_of_amt", Kind::Int),
    ("best_team_max_team_tries", Kind::Int),
    ("best_team_option_count", Kind::Int),
    ("best_team_stuck_delay", Kind::Double),
    ("bg_consistency_check_enabled", Kind::Int),
    ("bg_consistency_check_target_speed_kb", Kind::Int),
    ("bg_delta_bytes_before_compact", Kind::Int),
    ("bg_delta_file_target_bytes", Kind::Int),
    ("bg_delta_file_target_chunk_bytes", Kind::Int),
    ("bg_dynamic_write_amp_decrease_factor", Kind::Double),
    ("bg_dynamic_write_amp_min_factor", Kind::Double),
    ("bg_enable_dynamic_write_amp", Kind::Bool),
    ("bg_enable_merging", Kind::Bool),
    ("bg_enable_read_driven_compaction", Kind::Bool),
    ("bg_enable_split_truncated", Kind::Bool),
    ("bg_hot_snapshot_versions", Kind::Int),
    ("bg_key_tuple_truncate_offset", Kind::Int),
    ("bg_max_granule_parallelism", Kind::Int),
    ("bg_max_merge_fanin", Kind::Int),
    ("bg_max_split_fanout", Kind::Int),
    ("bg_merge_candidate_delay_seconds", Kind::Int),
    ("bg_merge_candidate_threshold_seconds", Kind::Int),
    ("bg_metadata_source", Kind::Text),
    ("bg_rdc_bytes_factor", Kind::Int),
    ("bg_rdc_read_factor", Kind::Int),
    ("bg_rebalance_max_polling_interval", Kind::Double),
    ("bg_rebalance_polling_interval", Kind::Double),
    ("bg_rebalance_switch_check_interval", Kind::Double),
    ("bg_snapshot_file_target_bytes", Kind::Int),
    ("bg_snapshot_file_target_chunk_bytes", Kind::Int),
    ("bg_too_many_granules", Kind::Int),
    ("bg_url", Kind::Text),
    ("bg_use_blob_range_change_log", Kind::Bool),
    ("bg_write_multipart", Kind::Bool),
    ("bgcc_min_interval", Kind::Double),
    ("bgcc_timeout", Kind::Double),
    ("blob_full_restore_mode", Kind::Bool),
    ("blob_granule_compression_filter", Kind::Text),
    ("blob_granule_location_max_queue_size", Kind::Int),
    ("blob_granule_restore_check_interval", Kind::Int),
    ("blob_manager_concurrent_merge_checks", Kind::Int),
    ("blob_manager_failure_time", Kind::Double),
    ("blob_manager_status_exp_backoff_exponent", Kind::Double),
    ("blob_manager_status_exp_backoff_max", Kind::Double),
    ("blob_manager_status_exp_backoff_min", Kind::Double),
    ("blob_manifest_backup", Kind::Bool),
    ("blob_manifest_backup_interval", Kind::Double),
    ("blob_manifest_rw_rows", Kind::Int),
    ("blob_metadata_cache_ttl", Kind::Long),
    ("blob_metadata_refresh_interval", Kind::Long),
    ("blob_migrator_check_interval", Kind::Double),
    ("blob_migrator_error_retries", Kind::Int),
    ("blob_migrator_failure_time", Kind::Double),
    ("blob_restore_manifest_file_max_size", Kind::Int),
    ("blob_restore_manifest_retention_max", Kind::Int),
    ("blob_restore_manifest_url", Kind::Text),
    ("blob_restore_mlogs_retention_secs", Kind::Int),
    ("blob_restore_mlogs_url", Kind::Text),
    ("blob_worker_batch_grv_interval", Kind::Double),
    ("blob_worker_delta_file_write_parallelism", Kind::Int),
    ("blob_worker_delta_write_budget_bytes", Kind::Long),
    ("blob_worker_disk_enabled", Kind::Bool),
    ("blob_worker_do_reject_when_full", Kind::Bool),
    ("blob_worker_empty_grv_interval", Kind::Double),
    ("blob_worker_force_flush_cleanup_delay", Kind::Double),
    ("blob_worker_grv_history_max_size", Kind::Int),
    ("blob_worker_grv_history_min_version_granularity", Kind::Long),
    ("blob_worker_initial_snapshot_parallelism", Kind::Int),
    ("blob_worker_page_cache", Kind::Long),
    ("blob_worker_rdc_parallelism", Kind::Int),
    ("blob_worker_reject_when_full_threshold", Kind::Double),
    ("blob_worker_rejoin_time", Kind::Double),
    ("blob_worker_request_timeout", Kind::Double),
    ("blob_worker_resnapshot_budget_bytes", Kind::Long),
    ("blob_worker_resnapshot_parallelism", Kind::Int),
    ("blob_worker_store_type", Kind::Int),
    ("blob_worker_timeout", Kind::Double),
    ("blob_workerlist_fetch_interval", Kind::Double),
    ("blobstore_concurrent_lists", Kind::Int),
    ("blobstore_concurrent_reads_per_file", Kind::Int),
    ("blobstore_concurrent_requests", Kind::Int),
    ("blobstore_concurrent_uploads", Kind::Int),
    ("blobstore_concurrent_writes_per_file", Kind::Int),
    ("blobstore_connect_timeout", Kind::Int),
    ("blobstore_connect_tries", Kind::Int),
    ("blobstore_delete_requests_per_second", Kind::Int),
    ("blobstore_enable_logging", Kind::Bool),
    ("blobstore_enable_read_cache", Kind::Int),
    ("blobstore_encryption_type", Kind::Text),
    ("blobstore_global_connection_pool", Kind::Bool),
    ("blobstore_latency_logging_accuracy", Kind::Double),
    ("blobstore_latency_logging_interval", Kind::Double),
    ("blobstore_list_requests_per_second", Kind::Int),
    ("blobstore_max_connection_life", Kind::Int),
    ("blobstore_max_delay_connection_failed", Kind::Int),
    ("blobstore_max_delay_retryable_error", Kind::Int),
    ("blobstore_max_recv_bytes_per_second", Kind::Int),
    ("blobstore_max_send_bytes_per_second", Kind::Int),
    ("blobstore_multipart_max_part_size", Kind::Int),
    ("blobstore_multipart_min_part_size", Kind::Int),
    ("blobstore_read_ahead_blocks", Kind::Int),
    ("blobstore_read_block_size", Kind::Int),
    ("blobstore_read_cache_blocks_per_file", Kind::Int),
    ("blobstore_read_requests_per_second", Kind::Int),
    ("blobstore_request_timeout_min", Kind::Int),
    ("blobstore_request_tries", Kind::Int),
    ("blobstore_requests_per_second", Kind::Int),
    ("blobstore_stats_logging_interval", Kind::Double),
    ("blobstore_write_requests_per_second", Kind::Int),
    ("blobworkerstatusstream_limit_bytes", Kind::Long),
    ("blocking_peek_timeout", Kind::Double),
    ("broadcast_batch_size", Kind::Int),
    ("broadcaster_self_update_delay", Kind::Double),
    ("buggified_eventual_consistency", Kind::Double),
    ("buggified_row_limit", Kind::Int),
    ("buggify_all_coordination", Kind::Bool),
    ("buggify_block_bytes", Kind::Int),
    ("buggify_flow_lock_release_delay", Kind::Double),
    ("buggify_limit_bytes", Kind::Int),
    ("buggify_recover_memory_limit", Kind::Double),
    ("buggify_sim_page_cache_4k", Kind::Long),
    ("buggify_sim_page_cache_64k", Kind::Long),
    ("buggify_tlog_storage_min_update_interval", Kind::Double),
    ("buggify_worker_removed_max_lag", Kind::Double),
    ("burstiness_metrics_enabled", Kind::Bool),
    ("burstiness_metrics_log_interval", Kind::Double),
    ("busy_wait_threshold", Kind::Double),
    ("busyness_spike_saturated_threshold", Kind::Double),
    ("busyness_spike_start_threshold", Kind::Double),
    ("bw_estimation_interval", Kind::Double),
    ("bw_fetch_workers_interval", Kind::Double),
    ("bw_lag_decrease_amount", Kind::Double),
    ("bw_lag_increase_amount", Kind::Double),
    ("bw_max_blocked_interval", Kind::Double),
    ("bw_rk_sim_quiesce_delay", Kind::Double),
    ("bw_rw_logging_interval", Kind::Double),
    ("bw_throttling_enabled", Kind::Bool),
    ("byte_sample_load_delay", Kind::Double),
    ("byte_sample_load_parallelism", Kind::Int),
    ("byte_sample_start_delay", Kind::Double),
    ("byte_sampling_factor", Kind::Int),
    ("byte_sampling_overhead", Kind::Int),
    ("bytes_read_units_per_sample", Kind::Long),
    ("bytes_written_units_per_sample", Kind::Long),
    ("cache_eviction_policy", Kind::Text),
    ("cache_refresh_interval_when_all_alternatives_failed", Kind::Double),
    ("candidate_growth_rate", Kind::Double),
    ("candidate_max_delay", Kind::Double),
    ("candidate_min_delay", Kind::Double),
    ("cc_change_delay", Kind::Double),
    ("cc_class_delay", Kind::Double),
    ("cc_degraded_link_expiration_interval", Kind::Double),
    ("cc_degraded_peer_degree_to_exclude", Kind::Int),
    ("cc_degraded_peer_degree_to_exclude_min", Kind::Int),
    ("cc_enable_entire_satellite_monitoring", Kind::Bool),
    ("cc_enable_remote_log_router_monitoring", Kind::Bool),
    ("cc_enable_worker_health_monitor", Kind::Bool),
    ("cc_failover_due_to_health_max_degradation", Kind::Int),
    ("cc_failover_due_to_health_min_degradation", Kind::Int),
    ("cc_health_trigger_failover", Kind::Bool),
    ("cc_health_trigger_recovery", Kind::Bool),
    ("cc_interface_timeout", Kind::Double),
    ("cc_invalidate_excluded_processes", Kind::Bool),
    ("cc_max_exclusion_due_to_health", Kind::Int),
    ("cc_max_health_recovery_count", Kind::Int),
    ("cc_min_degradation_interval", Kind::Double),
    ("cc_prune_clients_interval", Kind::Double),
    ("cc_satellite_degradation_min_bad_server", Kind::Int),
    ("cc_satellite_degradation_min_complainer", Kind::Int),
    ("cc_throttle_singleton_rerecruit_interval", Kind::Double),
    ("cc_tracking_health_recovery_interval", Kind::Double),
    ("cc_worker_health_checking_interval", Kind::Double),
    ("cert_file_max_size", Kind::Int),
    ("change_feed_cache_expire_time", Kind::Double),
    ("change_feed_cache_flush_bytes", Kind::Long),
    ("change_feed_cache_limit_bytes", Kind::Long),
    ("change_feed_cache_size", Kind::Long),
    ("change_feed_coalesce_locations", Kind::Bool),
    ("change_feed_empty_batch_time", Kind::Double),
    ("change_feed_location_limit", Kind::Long),
    ("change_feed_pop_timeout", Kind::Double),
    ("change_feed_start_interval", Kind::Double),
    ("change_feed_stream_min_bytes", Kind::Long),
    ("change_quorum_bad_state_retry_delay", Kind::Double),
    ("change_quorum_bad_state_retry_times", Kind::Int),
    ("changefeedstream_limit_bytes", Kind::Long),
    ("chaos_logging_interval", Kind::Double),
    ("check_free_page_amount", Kind::Int),
    ("check_outstanding_interval", Kind::Double),
    ("check_remote_health_interval", Kind::Double),
    ("check_team_delay", Kind::Double),
    ("checkpoint_transfer_block_bytes", Kind::Int),
    ("clear_buffer_size", Kind::Int),
    ("clear_time_estimate", Kind::Double),
    ("cli_connect_parallelism", Kind::Int),
    ("cli_connect_timeout", Kind::Double),
    ("client_enable_using_cluster_id_key", Kind::Bool),
    ("client_example_amount", Kind::Int),
    ("client_register_interval", Kind::Double),
    ("client_request_interval", Kind::Double),
    ("cluster_controller_logging_delay", Kind::Double),
    ("cluster_recovery_event_name_prefix", Kind::Text),
    ("code_cov_trace_event_severity", Kind::Int),
    ("commit_batches_mem_bytes_hard_limit", Kind::Long),
    ("commit_batches_mem_fraction_of_total", Kind::Double),
    ("commit_batches_mem_to_total_mem_scale_factor", Kind::Double),
    ("commit_proxy_liveness_timeout", Kind::Double),
    ("commit_quorum_timeout", Kind::Double),
    ("commit_sample_cost", Kind::Int),
    ("commit_sleep_time", Kind::Double),
    ("commit_time_estimate", Kind::Double),
    ("commit_transaction_batch_bytes_max", Kind::Int),
    ("commit_transaction_batch_bytes_min", Kind::Int),
    ("commit_transaction_batch_bytes_scale_base", Kind::Double),
    ("commit_transaction_batch_bytes_scale_power", Kind::Double),
    ("commit_transaction_batch_count_max", Kind::Int),
    ("commit_transaction_batch_interval_from_idle", Kind::Double),
    ("commit_transaction_batch_interval_latency_fraction", Kind::Double),
    ("commit_transaction_batch_interval_max", Kind::Double),
    ("commit_transaction_batch_interval_min", Kind::Double),
    ("commit_transaction_batch_interval_smoother_alpha", Kind::Double),
    ("commit_trigger_delay", Kind::Double),
    ("compaction_interval", Kind::Double),
    ("concurrent_audit_task_count_max", Kind::Int),
    ("concurrent_log_router_reads", Kind::Int),
    ("configuration_rows_to_fetch", Kind::Int),
    ("conn_file", Kind::Text),
    ("connection_cleanup_delay", Kind::Double),
    ("connection_id_timeout", Kind::Double),
    ("connection_log_directory", Kind::Text),
    ("connection_monitor_idle_timeout", Kind::Double),
    ("connection_monitor_incoming_idle_multiplier", Kind::Double),
    ("connection_monitor_loop_time", Kind::Double),
    ("connection_monitor_timeout", Kind::Double),
    ("connection_monitor_unreferenced_close_delay", Kind::Double),
    ("connection_rejected_message_delay", Kind::Double),
    ("consistency_check_backward_read", Kind::Bool),
    ("consistency_check_one_round_target_completion_time", Kind::Int),
    ("consistency_check_rate_limit_max", Kind::Int),
    ("consistency_check_urgent_batch_shard_count", Kind::Int),
    ("consistency_check_urgent_next_wait_time", Kind::Int),
    ("consistency_check_urgent_range_begin_0", Kind::Text),
    ("consistency_check_urgent_range_begin_1", Kind::Text),
    ("consistency_check_urgent_range_begin_2", Kind::Text),
    ("consistency_check_urgent_range_begin_3", Kind::Text),
    ("consistency_check_urgent_range_end_0", Kind::Text),
    ("consistency_check_urgent_range_end_1", Kind::Text),
    ("consistency_check_urgent_range_end_2", Kind::Text),
    ("consistency_check_urgent_range_end_3", Kind::Text),
    ("consistency_check_urgent_retry_depth_max", Kind::Int),
    ("consistencyscan_failure_time", Kind::Double),
    ("coordinated_state_onconflict_poll_interval", Kind::Double),
    ("coordinator_leader_connection_timeout", Kind::Double),
    ("coordinator_reconnection_delay", Kind::Double),
    ("coordinator_register_interval", Kind::Double),
    ("copy_log_block_size", Kind::Int),
    ("copy_log_blocks_per_task", Kind::Int),
    ("copy_log_prefetch_blocks", Kind::Int),
    ("copy_log_read_ahead_bytes", Kind::Int),
    ("copy_log_task_duration_nanos", Kind::Double),
    ("core_versionspersecond", Kind::Long),
    ("cp_fetch_tenants_over_storage_quota_interval", Kind::Int),
    ("cpu_pivot_ratio", Kind::Double),
    ("csi_sampling_probability", Kind::Double),
    ("csi_size_limit", Kind::Long),
    ("csi_status_delay", Kind::Double),
    ("data_distribution_failure_reaction_time", Kind::Double),
    ("data_distribution_logging_interval", Kind::Double),
    ("dbinfo_batch_delay", Kind::Double),
    ("dbinfo_failed_delay", Kind::Double),
    ("dbinfo_send_amount", Kind::Int),
    ("dd_build_extra_teams_override", Kind::Int),
    ("dd_check_invalid_locality_delay", Kind::Int),
    ("dd_enable_rebalance_storage_queue_with_light_write_shard", Kind::Bool),
    ("dd_enable_verbose_tracing", Kind::Bool),
    ("dd_enabled_check_delay", Kind::Double),
    ("dd_exclude_min_replicas", Kind::Int),
    ("dd_failure_time", Kind::Double),
    ("dd_fetch_source_parallelism", Kind::Int),
    ("dd_fix_wrong_replicas_delay", Kind::Double),
    ("dd_large_team_delay", Kind::Double),
    ("dd_location_cache_size", Kind::Long),
    ("dd_long_storage_queue_team_majority_percentile", Kind::Double),
    ("dd_long_storage_queue_timespan", Kind::Double),
    ("dd_low_bandwidth_delay", Kind::Double),
    ("dd_max_shards_on_large_teams", Kind::Int),
    ("dd_maximum_large_team_cleanup", Kind::Int),
    ("dd_merge_coalesce_delay", Kind::Double),
    ("dd_merge_limit", Kind::Int),
    ("dd_metrics_report_interval", Kind::Double),
    ("dd_move_keys_parallelism", Kind::Int),
    ("dd_overlap_penalty", Kind::Int),
    ("dd_physical_shard_move_probability", Kind::Double),
    ("dd_prefer_low_read_util_team", Kind::Bool),
    ("dd_queue_counter_max_log", Kind::Double),
    ("dd_queue_counter_refresh_interval", Kind::Double),
    ("dd_queue_counter_summarize", Kind::Bool),
    ("dd_queue_logging_interval", Kind::Double),
    ("dd_queue_max_key_servers", Kind::Int),
    ("dd_rebalance_parallelism", Kind::Int),
    ("dd_rebalance_reset_amount", Kind::Int),
    ("dd_rebalance_storage_queue_time_interval", Kind::Double),
    ("dd_remove_store_engine_delay", Kind::Double),
    ("dd_shard_compare_limit", Kind::Int),
    ("dd_shard_metrics_timeout", Kind::Double),
    ("dd_shard_size_granularity", Kind::Long),
    ("dd_shard_size_granularity_sim", Kind::Long),
    ("dd_shard_tracking_log_severity", Kind::Int),
    ("dd_shard_usable_region_check_rate", Kind::Int),
    ("dd_ss_allowed_versionlag", Kind::Long),
    ("dd_ss_failure_versionlag", Kind::Long),
    ("dd_ss_stuck_time_limit", Kind::Double),
    ("dd_stall_check_delay", Kind::Double),
    ("dd_storage_wiggle_min_ss_age_sec", Kind::Long),
    ("dd_storage_wiggle_pause_threshold", Kind::Int),
    ("dd_storage_wiggle_stuck_threshold", Kind::Int),
    ("dd_team_pivot_update_delay", Kind::Double),
    ("dd_team_zero_server_left_log_delay", Kind::Int),
    ("dd_teams_info_print_interval", Kind::Int),
    ("dd_teams_info_print_yield_count", Kind::Int),
    ("dd_tenant_awareness_enabled", Kind::Bool),
    ("dd_trace_move_bytes_average_interval", Kind::Double),
    ("dd_validate_locality", Kind::Bool),
    ("dd_validate_server_team_count_after_build_team", Kind::Bool),
    ("dd_wait_tss_data_move_delay", Kind::Double),
    ("dd_zero_healthy_team_delay", Kind::Double),
    ("debounce_recruiting_delay", Kind::Double),
    ("debug_use_grv_cache_chance", Kind::Double),
    ("default_auto_commit_proxies", Kind::Int),
    ("default_auto_grv_proxies", Kind::Int),
    ("default_auto_logs", Kind::Int),
    ("default_auto_resolvers", Kind::Int),
    ("default_backoff", Kind::Double),
    ("default_commit_grv_proxies_ratio", Kind::Int),
    ("default_fdb_rocksdb_column_family", Kind::Text),
    ("default_max_backoff", Kind::Double),
    ("default_max_grv_proxies", Kind::Int),
    ("default_max_outstanding_watches", Kind::Int),
    ("degraded_reset_interval", Kind::Double),
    ("degraded_warning_limit", Kind::Double),
    ("degraded_warning_reset_delay", Kind::Double),
    ("delay_jitter_offset", Kind::Double),
    ("delay_jitter_range", Kind::Double),
    ("desired_get_more_delay", Kind::Double),
    ("desired_max_shards_per_team", Kind::Int),
    ("desired_outstanding_messages", Kind::Int),
    ("desired_teams_per_server", Kind::Int),
    ("desired_total_bytes", Kind::Int),
    ("desired_update_bytes", Kind::Int),
    ("dest_overloaded_delay", Kind::Double),
    ("detailed_health_metrics_max_staleness", Kind::Double),
    ("detailed_metric_update_rate", Kind::Double),
    ("disable_asserts", Kind::Int),
    ("disable_duplicate_log_warning", Kind::Bool),
    ("disable_posix_kernel_aio", Kind::Int),
    ("disabled_encryption_probability_sim", Kind::Double),
    ("disk_queue_adapter_max_switch_time", Kind::Double),
    ("disk_queue_adapter_min_switch_time", Kind::Double),
    ("disk_queue_file_extension_bytes", Kind::Long),
    ("disk_queue_file_shrink_bytes", Kind::Long),
    ("disk_queue_max_truncate_bytes", Kind::Long),
    ("durability_lag_increase_rate", Kind::Double),
    ("durability_lag_reduction_rate", Kind::Double),
    ("durability_lag_unlimited_threshold", Kind::Long),
    ("eio_max_parallelism", Kind::Int),
    ("eio_use_odirect", Kind::Int),
    ("ekp_health_check_request_timeout", Kind::Double),
    ("empty_read_penalty", Kind::Long),
    ("enable_accumulative_checksum", Kind::Bool),
    ("enable_audit_verbose_trace", Kind::Bool),
    ("enable_blob_granule_compression", Kind::Bool),
    ("enable_blob_granule_file_logical_size", Kind::Bool),
    ("enable_chaos_features", Kind::Bool),
    ("enable_clear_range_eager_reads", Kind::Bool),
    ("enable_configurable_encryption", Kind::Bool),
    ("enable_coordinator_dns_cache", Kind::Bool),
    ("enable_cross_cluster_support", Kind::Bool),
    ("enable_dd_physical_shard", Kind::Bool),
    ("enable_detailed_tlog_pop_trace", Kind::Bool),
    ("enable_encryption_cpu_time_logging", Kind::Bool),
    ("enable_mutation_checksum", Kind::Bool),
    ("enable_physical_shard_move_experiment", Kind::Bool),
    ("enable_rebalance_storage_queue", Kind::Bool),
    ("enable_rest_kms_communication", Kind::Bool),
    ("enable_sharded_rocksdb", Kind::Bool),
    ("enable_storage_queue_aware_team_selection", Kind::Bool),
    ("enable_version_vector", Kind::Bool),
    ("enable_version_vector_ha_optimization", Kind::Bool),
    ("enable_version_vector_tlog_unicast", Kind::Bool),
    ("enable_worker_health_monitor", Kind::Bool),
    ("enable_write_based_shard_split", Kind::Bool),
    ("encrypt_cipher_key_cache_ttl", Kind::Long),
    ("encrypt_header_aes_ctr_aes_cmac_auth_version", Kind::Int),
    ("encrypt_header_aes_ctr_hmac_sha_auth_version", Kind::Int),
    ("encrypt_header_aes_ctr_no_auth_version", Kind::Int),
    ("encrypt_header_auth_token_algo", Kind::Int),
    ("encrypt_header_auth_token_enabled", Kind::Bool),
    ("encrypt_header_flags_version", Kind::Int),
    ("encrypt_inplace_enabled", Kind::Bool),
    ("encrypt_key_cache_latency_logging_interval", Kind::Double),
    ("encrypt_key_cache_logging_interval", Kind::Double),
    ("encrypt_key_cache_logging_sketch_accuracy", Kind::Double),
    ("encrypt_key_health_check_interval", Kind::Long),
    ("encrypt_key_proxy_failure_time", Kind::Double),
    ("encrypt_key_refresh_interval", Kind::Long),
    ("encrypt_proxy_max_dbg_trace_length", Kind::Int),
    ("encryption_block_size", Kind::Int),
    ("encryption_logging_interval", Kind::Double),
    ("enforce_shard_count_per_team", Kind::Bool),
    ("enforce_tag_throttling_on_proxies", Kind::Bool),
    ("enforced_min_recovery_duration", Kind::Double),
    ("expected_commit_proxy_fitness", Kind::Int),
    ("expected_grv_proxy_fitness", Kind::Int),
    ("expected_log_router_fitness", Kind::Int),
    ("expected_master_fitness", Kind::Int),
    ("expected_resolver_fitness", Kind::Int),
    ("expected_tlog_fitness", Kind::Int),
    ("failure_detection_delay", Kind::Int),
    ("failure_max_delay", Kind::Double),
    ("failure_min_delay", Kind::Double),
    ("fast_alloc_allow_guard_pages", Kind::Bool),
    ("fast_alloc_logging_bytes", Kind::Double),
    ("fast_network_latency", Kind::Double),
    ("fast_watch_timeout", Kind::Double),
    ("fastrestore_applier_fetch_keys_size", Kind::Long),
    ("fastrestore_atomicop_weight", Kind::Long),
    ("fastrestore_dump_insert_range_version", Kind::Bool),
    ("fastrestore_expensive_validation", Kind::Bool),
    ("fastrestore_failure_timeout", Kind::Long),
    ("fastrestore_get_range_versions_expensive", Kind::Bool),
    ("fastrestore_heartbeat_delay", Kind::Long),
    ("fastrestore_heartbeat_interval", Kind::Long),
    ("fastrestore_heartbeat_max_delay", Kind::Long),
    ("fastrestore_loader_send_mutation_msg_bytes", Kind::Long),
    ("fastrestore_memory_threshold_mb_soft", Kind::Long),
    ("fastrestore_monitor_leader_delay", Kind::Long),
    ("fastrestore_not_write_db", Kind::Bool),
    ("fastrestore_num_appliers", Kind::Long),
    ("fastrestore_num_loaders", Kind::Long),
    ("fastrestore_num_trace_events", Kind::Int),
    ("fastrestore_rate_update_seconds", Kind::Double),
    ("fastrestore_reqbatch_log", Kind::Bool),
    ("fastrestore_reqbatch_parallel", Kind::Long),
    ("fastrestore_role_logging_delay", Kind::Long),
    ("fastrestore_sample_msg_bytes", Kind::Long),
    ("fastrestore_sampling_percent", Kind::Double),
    ("fastrestore_sched_inflight_load_reqs", Kind::Int),
    ("fastrestore_sched_inflight_send_reqs", Kind::Int),
    ("fastrestore_sched_inflight_sendparam_threshold", Kind::Int),
    ("fastrestore_sched_load_req_batchsize", Kind::Int),
    ("fastrestore_sched_max_cpu_percent", Kind::Int),
    ("fastrestore_sched_send_future_vb_reqs_batch", Kind::Int),
    ("fastrestore_sched_target_cpu_percent", Kind::Int),
    ("fastrestore_sched_update_delay", Kind::Double),
    ("fastrestore_straggler_threshold_seconds", Kind::Long),
    ("fastrestore_track_request_latency", Kind::Bool),
    ("fastrestore_txn_batch_max_bytes", Kind::Double),
    ("fastrestore_txn_clear_max", Kind::Int),
    ("fastrestore_txn_extra_delay", Kind::Double),
    ("fastrestore_txn_retry_max", Kind::Int),
    ("fastrestore_update_process_stats_interval", Kind::Long),
    ("fastrestore_use_log_file", Kind::Bool),
    ("fastrestore_use_range_file", Kind::Bool),
    ("fastrestore_vb_launch_delay", Kind::Double),
    ("fastrestore_vb_monitor_delay", Kind::Long),
    ("fastrestore_vb_parallelism", Kind::Long),
    ("fastrestore_versionbatch_max_bytes", Kind::Double),
    ("fastrestore_wait_for_memory_latency", Kind::Long),
    ("fastrestore_write_bw_mb", Kind::Double),
    ("fetch_block_bytes", Kind::Int),
    ("fetch_changes_timeout", Kind::Double),
    ("fetch_keys_lower_priority", Kind::Int),
    ("fetch_keys_parallelism", Kind::Int),
    ("fetch_keys_parallelism_bytes", Kind::Int),
    ("fetch_keys_parallelism_change_feed", Kind::Int),
    ("fetch_keys_too_long_time_criteria", Kind::Double),
    ("fetch_shard_buffer_byte_limit", Kind::Int),
    ("fetch_shard_updates_byte_limit", Kind::Int),
    ("fetch_using_blob", Kind::Bool),
    ("fetch_using_streaming", Kind::Bool),
    ("file_latency_sketch_accuracy", Kind::Double),
    ("flow_cachedfile_write_io_size", Kind::Int),
    ("flow_tcp_nodelay", Kind::Int),
    ("flow_tcp_quickack", Kind::Int),
    ("force_grv_cache_off", Kind::Bool),
    ("force_recovery_check_delay", Kind::Double),
    ("forward_request_too_old", Kind::Double),
    ("fraction_index_bytelimit_prefetch", Kind::Double),
    ("future_version_backoff_growth", Kind::Double),
    ("future_version_delay", Kind::Double),
    ("future_version_initial_backoff", Kind::Double),
    ("future_version_max_backoff", Kind::Double),
    ("future_version_retry_delay", Kind::Double),
    ("generate_data_enabled", Kind::Bool),
    ("generate_data_per_version_max", Kind::Int),
    ("get_committed_version_timeout", Kind::Double),
    ("get_generation_quorum_timeout", Kind::Double),
    ("get_knob_timeout", Kind::Double),
    ("get_range_shard_limit", Kind::Int),
    ("get_snapshot_and_changes_timeout", Kind::Double),
    ("global_config_migrate_timeout", Kind::Double),
    ("global_config_refresh_backoff", Kind::Double),
    ("global_config_refresh_interval", Kind::Double),
    ("global_config_refresh_max_backoff", Kind::Double),
    ("global_config_refresh_timeout", Kind::Double),
    ("global_tag_throttling", Kind::Bool),
    ("global_tag_throttling_cost_folding_time", Kind::Double),
    ("global_tag_throttling_max_tags_tracked", Kind::Long),
    ("global_tag_throttling_min_rate", Kind::Double),
    ("global_tag_throttling_proxy_logging_interval", Kind::Double),
    ("global_tag_throttling_report_only", Kind::Bool),
    ("global_tag_throttling_rw_fungibility_ratio", Kind::Double),
    ("global_tag_throttling_tag_expire_after", Kind::Long),
    ("global_tag_throttling_target_rate_folding_time", Kind::Double),
    ("global_tag_throttling_trace_interval", Kind::Double),
    ("global_tag_throttling_transaction_count_folding_time", Kind::Double),
    ("global_tag_throttling_transaction_rate_folding_time", Kind::Double),
    ("gray_failure_enable_tlog_recovery_monitoring", Kind::Bool),
    ("grv_batch_timeout", Kind::Double),
    ("grv_cache_rk_cooldown", Kind::Double),
    ("grv_error_retry_delay", Kind::Double),
    ("grv_sustained_throttling_threshold", Kind::Double),
    ("health_monitor_client_request_interval_secs", Kind::Int),
    ("health_monitor_connection_max_closed", Kind::Int),
    ("health_monitor_mark_failed_unstable_connections", Kind::Bool),
    ("health_poll_time", Kind::Double),
    ("heap_profiler_interval", Kind::Double),
    ("heartbeat_frequency", Kind::Double),
    ("histogram_report_interval", Kind::Double),
    ("hostname_reconnect_init_interval", Kind::Double),
    ("hostname_reconnect_max_interval", Kind::Double),
    ("hostname_resolve_init_interval", Kind::Double),
    ("hostname_resolve_max_interval", Kind::Double),
    ("http_read_size", Kind::Int),
    ("http_request_aws_v4_header", Kind::Bool),
    ("http_request_id_header", Kind::Text),
    ("http_response_skip_verify_checksum_for_partial_content", Kind::Bool),
    ("http_send_size", Kind::Int),
    ("http_verbose_level", Kind::Int),
    ("huge_arena_logging_bytes", Kind::Double),
    ("huge_arena_logging_interval", Kind::Double),
    ("idempotency_id_in_memory_lifetime", Kind::Double),
    ("idempotency_ids_cleaner_polling_interval", Kind::Double),
    ("idempotency_ids_min_age_seconds", Kind::Double),
    ("incompatible_peer_delay_before_logging", Kind::Double),
    ("incompatible_peers_logging_interval", Kind::Double),
    ("incomplete_shard_plus", Kind::Int),
    ("incremental_delete_interval", Kind::Double),
    ("incremental_delete_truncate_amount", Kind::Long),
    ("inflight_penalty_healthy", Kind::Double),
    ("inflight_penalty_one_left", Kind::Double),
    ("inflight_penalty_unhealthy", Kind::Double),
    ("init_mid_shard_bytes", Kind::Int),
    ("initial_durability_lag_multiplier", Kind::Double),
    ("initial_failure_reaction_delay", Kind::Double),
    ("initial_reconnection_time", Kind::Double),
    ("initial_update_cross_dc_info_delay", Kind::Double),
    ("instant_second_request_multiplier", Kind::Double),
    ("iops_units_per_sample", Kind::Long),
    ("is_acceptable_delay", Kind::Double),
    ("kaio_latency_logging_interval", Kind::Double),
    ("kaio_latency_sketch_accuracy", Kind::Double),
    ("key_bytes_per_sample", Kind::Long),
    ("key_location_max_queue_size", Kind::Int),
    ("key_server_shard_bytes", Kind::Int),
    ("key_size_limit", Kind::Long),
    ("kms_connector_type", Kind::Text),
    ("krm_get_range_limit", Kind::Int),
    ("krm_get_range_limit_bytes", Kind::Int),
    ("last_limited_ratio", Kind::Double),
    ("latency_metrics_logging_interval", Kind::Double),
    ("latency_sketch_accuracy", Kind::Double),
    ("legacy_tlog_upgrade_entries_per_version", Kind::Int),
    ("load_balance_backoff_rate", Kind::Double),
    ("load_balance_dc_id_locality_enabled", Kind::Int),
    ("load_balance_max_backoff", Kind::Double),
    ("load_balance_max_bad_options", Kind::Int),
    ("load_balance_penalty_is_bad", Kind::Bool),
    ("load_balance_start_backoff", Kind::Double),
    ("load_balance_tss_mismatch_trace_full", Kind::Bool),
    ("load_balance_tss_mismatch_verify_ss", Kind::Bool),
    ("load_balance_tss_timeout", Kind::Double),
    ("load_balance_zone_id_locality_enabled", Kind::Int),
    ("location_cache_endpoint_failure_grace_period", Kind::Double),
    ("location_cache_eviction_size", Kind::Int),
    ("location_cache_eviction_size_sim", Kind::Int),
    ("location_cache_failed_endpoint_retry_interval", Kind::Double),
    ("log_connection_attempts_enabled", Kind::Bool),
    ("log_connection_interval_secs", Kind::Int),
    ("log_directory", Kind::Text),
    ("log_on_completion_delay", Kind::Double),
    ("log_range_block_size", Kind::Int),
    ("log_router_peek_from_satellites_preferred", Kind::Int),
    ("log_router_peek_switch_dc_time", Kind::Double),
    ("log_system_pushed_data_block_size", Kind::Int),
    ("logging_complete_storage_commit_probability", Kind::Double),
    ("logging_recent_storage_commit_size", Kind::Int),
    ("logging_rocksdb_bg_work_period_sec", Kind::Double),
    ("logging_rocksdb_bg_work_probability", Kind::Double),
    ("logging_rocksdb_bg_work_when_io_timeout", Kind::Bool),
    ("logging_storage_commit_when_io_timeout", Kind::Bool),
    ("long_byte_sample_recovery_delay", Kind::Double),
    ("low_priority_delay_count", Kind::Int),
    ("low_priority_durability_lag", Kind::Long),
    ("low_priority_max_delay", Kind::Double),
    ("low_priority_storage_queue_bytes", Kind::Long),
    ("master_failure_reaction_time", Kind::Double),
    ("master_failure_slope_during_recovery", Kind::Double),
    ("master_spin_delay", Kind::Double),
    ("max_added_sources_multiplier", Kind::Double),
    ("max_auto_throttled_transaction_tags", Kind::Long),
    ("max_batch_size", Kind::Int),
    ("max_buggified_delay", Kind::Double),
    ("max_byte_sample_clear_map_size", Kind::Int),
    ("max_cache_versions", Kind::Long),
    ("max_client_status_age", Kind::Double),
    ("max_clogging_latency", Kind::Double),
    ("max_coalesce_delay", Kind::Double),
    ("max_commit_batch_interval", Kind::Double),
    ("max_commit_proxy_connections", Kind::Int),
    ("max_commit_updates", Kind::Int),
    ("max_compute_duration_log_cutoff", Kind::Double),
    ("max_compute_per_operation", Kind::Double),
    ("max_coordinator_snapshot_fault_tolerance", Kind::Long),
    ("max_data_clusters", Kind::Int),
    ("max_decrypted_blocks", Kind::Int),
    ("max_delay_cc_worst_fit_candidacy_seconds", Kind::Double),
    ("max_dest_cpu_percent", Kind::Double),
    ("max_evict_attempts", Kind::Int),
    ("max_forked_process_output", Kind::Long),
    ("max_generations", Kind::Double),
    ("max_generations_override", Kind::Double),
    ("max_generations_sim", Kind::Double),
    ("max_grv_proxy_connections", Kind::Int),
    ("max_lagging_requests_outstanding", Kind::Long),
    ("max_large_shard_bytes", Kind::Int),
    ("max_machines_falling_behind", Kind::Int),
    ("max_manual_throttled_transaction_tags", Kind::Long),
    ("max_message_size", Kind::Long),
    ("max_metric_level", Kind::Long),
    ("max_metric_size", Kind::Long),
    ("max_metrics", Kind::Int),
    ("max_notifications", Kind::Int),
    ("max_open_time", Kind::Double),
    ("max_outstanding", Kind::Int),
    ("max_outstanding_wait_failure_requests", Kind::Int),
    ("max_packet_send_bytes", Kind::Int),
    ("max_parallel_quick_get_value", Kind::Int),
    ("max_physical_shard_bytes", Kind::Long),
    ("max_prior_modification_delay", Kind::Double),
    ("max_proxy_compute", Kind::Double),
    ("max_proxy_contact_lag", Kind::Double),
    ("max_queue_commit_bytes", Kind::Long),
    ("max_read_transaction_life_versions", Kind::Long),
    ("max_reboot_time", Kind::Double),
    ("max_reconnection_time", Kind::Double),
    ("max_recovery_time", Kind::Double),
    ("max_recovery_versions", Kind::Long),
    ("max_runloop_sleep_delay", Kind::Double),
    ("max_shard_bytes", Kind::Int),
    ("max_skip_tags", Kind::Int),
    ("max_status_requests_per_second", Kind::Double),
    ("max_storage_commit_time", Kind::Double),
    ("max_storage_server_watch_bytes", Kind::Int),
    ("max_storage_snapshot_fault_tolerance", Kind::Long),
    ("max_tags_per_transaction", Kind::Int),
    ("max_teams_per_server", Kind::Int),
    ("max_tenants_per_cluster", Kind::Int),
    ("max_tl_ss_version_difference", Kind::Double),
    ("max_tl_ss_version_difference_batch", Kind::Double),
    ("max_tps_history_samples", Kind::Int),
    ("max_trace_event_length", Kind::Int),
    ("max_trace_field_length", Kind::Int),
    ("max_trace_lines", Kind::Int),
    ("max_trace_suppressions", Kind::Int),
    ("max_transaction_tag_length", Kind::Int),
    ("max_transactions_per_byte", Kind::Double),
    ("max_txs_pop_version_history", Kind::Int),
    ("max_txs_send_memory", Kind::Long),
    ("max_version_cache_lag", Kind::Double),
    ("max_version_difference", Kind::Long),
    ("max_version_rate_modifier", Kind::Double),
    ("max_version_rate_offset", Kind::Long),
    ("max_versions_in_flight", Kind::Long),
    ("max_versions_in_flight_forced", Kind::Long),
    ("max_write_transaction_life_versions", Kind::Long),
    ("maximum_peek_bytes", Kind::Int),
    ("memory_usage_check_interval", Kind::Double),
    ("merge_relocation_parallelism_per_team", Kind::Double),
    ("metacluster_assignment_availability_timeout", Kind::Double),
    ("metacluster_assignment_clusters_to_check", Kind::Int),
    ("metacluster_assignment_first_choice_delay", Kind::Double),
    ("metacluster_restore_batch_size", Kind::Int),
    ("metadata_version_cache_size", Kind::Int),
    ("metric_delay", Kind::Double),
    ("metric_level_divisor", Kind::Double),
    ("metric_limit_response_factor", Kind::Int),
    ("metric_limit_start_queue_size", Kind::Int),
    ("metric_update_rate", Kind::Double),
    ("metrics_data_model", Kind::Text),
    ("metrics_emission_interval", Kind::Double),
    ("metrics_emit_ddsketch", Kind::Bool),
    ("mid_shard_size_max_staleness", Kind::Double),
    ("min_available_space", Kind::Long),
    ("min_available_space_ratio", Kind::Double),
    ("min_available_space_ratio_safety_buffer", Kind::Double),
    ("min_balance_difference", Kind::Long),
    ("min_balance_time", Kind::Double),
    ("min_bw_history", Kind::Int),
    ("min_byte_sampling_probability", Kind::Double),
    ("min_cleanup_seconds", Kind::Double),
    ("min_coalesce_delay", Kind::Double),
    ("min_confirm_interval", Kind::Double),
    ("min_delay_cc_worst_fit_candidacy_seconds", Kind::Double),
    ("min_logged_priority_busy_fraction", Kind::Double),
    ("min_network_latency", Kind::Double),
    ("min_notifications", Kind::Int),
    ("min_open_time", Kind::Double),
    ("min_packet_buffer_bytes", Kind::Int),
    ("min_packet_buffer_free_bytes", Kind::Int),
    ("min_reboot_time", Kind::Double),
    ("min_shard_bytes", Kind::Int),
    ("min_submit", Kind::Int),
    ("min_tag_cost", Kind::Double),
    ("min_tag_read_pages_rate", Kind::Long),
    ("min_tag_write_pages_rate", Kind::Long),
    ("min_trace_severity", Kind::Int),
    ("move_keys_krm_limit", Kind::Int),
    ("move_keys_krm_limit_bytes", Kind::Int),
    ("move_shard_krm_byte_limit", Kind::Int),
    ("move_shard_krm_row_limit", Kind::Int),
    ("movekeys_lock_polling_delay", Kind::Double),
    ("moving_window_sample_size", Kind::Long),
    ("multi_cursor_pre_fetch_limit", Kind::Int),
    ("mutation_block_size", Kind::Int),
    ("needed_tps_history_samples", Kind::Int),
    ("network_busyness_monitor_interval", Kind::Double),
    ("network_test_client_count", Kind::Int),
    ("network_test_reply_size", Kind::Int),
    ("network_test_request_count", Kind::Int),
    ("network_test_request_size", Kind::Int),
    ("network_test_script_mode", Kind::Bool),
    ("no_recent_updates_duration", Kind::Double),
    ("non_durable_max_write_delay", Kind::Double),
    ("notification_full_clear_time", Kind::Double),
    ("ops_read_unites_per_sample", Kind::Long),
    ("otel_udp_emission_addr", Kind::Text),
    ("otel_udp_emission_port", Kind::Int),
    ("packet_limit", Kind::Long),
    ("packet_warning", Kind::Long),
    ("page_cache_4k", Kind::Long),
    ("page_cache_64k", Kind::Long),
    ("page_cache_truncate_lookup_fraction", Kind::Double),
    ("page_write_checksum_history", Kind::Int),
    ("parallel_get_more_requests", Kind::Int),
    ("peek_batching_empty_msg", Kind::Bool),
    ("peek_batching_empty_msg_interval", Kind::Double),
    ("peek_count_small_messages", Kind::Bool),
    ("peek_logging_amount", Kind::Int),
    ("peek_logging_delay", Kind::Double),
    ("peek_max_latency", Kind::Double),
    ("peek_reset_interval", Kind::Double),
    ("peek_stats_interval", Kind::Double),
    ("peek_stats_slow_amount", Kind::Double),
    ("peek_stats_slow_ratio", Kind::Double),
    ("peek_tracker_expiration_time", Kind::Double),
    ("peek_using_streaming", Kind::Bool),
    ("peer_degradation_connection_failure_count", Kind::Int),
    ("peer_latency_check_min_population", Kind::Int),
    ("peer_latency_degradation_percentile", Kind::Double),
    ("peer_latency_degradation_percentile_satellite", Kind::Double),
    ("peer_latency_degradation_threshold", Kind::Double),
    ("peer_latency_degradation_threshold_satellite", Kind::Double),
    ("peer_timeout_percentage_degradation_threshold", Kind::Double),
    ("peer_unavailable_for_long_time_timeout", Kind::Int),
    ("perpetual_wiggle_delay", Kind::Double),
    ("perpetual_wiggle_disable_remover", Kind::Bool),
    ("perpetual_wiggle_min_available_space_ratio", Kind::Double),
    ("perpetual_wiggle_min_bytes_balance_ratio", Kind::Double),
    ("perpetual_wiggle_pause_after_tss_target_met", Kind::Bool),
    ("perpetual_wiggle_small_load_ratio", Kind::Double),
    ("persist_finish_audit_count", Kind::Int),
    ("physical_shard_metrics_delay", Kind::Double),
    ("physical_shard_move_log_severity", Kind::Int),
    ("physical_shard_move_verbose_tracking", Kind::Bool),
    ("ping_logging_interval", Kind::Double),
    ("ping_sketch_accuracy", Kind::Double),
    ("policy_generations", Kind::Int),
    ("policy_rating_tests", Kind::Int),
    ("polling_frequency", Kind::Double),
    ("pop_from_log_delay", Kind::Double),
    ("prefix_compress_kvs_mem_snapshots", Kind::Bool),
    ("prevent_fast_spin_delay", Kind::Double),
    ("priority_enforce_move_out_of_physical_shard", Kind::Int),
    ("priority_merge_shard", Kind::Int),
    ("priority_perpetual_storage_wiggle", Kind::Int),
    ("priority_populate_region", Kind::Int),
    ("priority_rebalance_overutilized_team", Kind::Int),
    ("priority_rebalance_read_overutil_team", Kind::Int),
    ("priority_rebalance_read_underutil_team", Kind::Int),
    ("priority_rebalance_storage_queue", Kind::Int),
    ("priority_rebalance_underutilized_team", Kind::Int),
    ("priority_recover_move", Kind::Int),
    ("priority_split_shard", Kind::Int),
    ("priority_team_0_left", Kind::Int),
    ("priority_team_1_left", Kind::Int),
    ("priority_team_2_left", Kind::Int),
    ("priority_team_contains_undesired_server", Kind::Int),
    ("priority_team_failed", Kind::Int),
    ("priority_team_healthy", Kind::Int),
    ("priority_team_redundant", Kind::Int),
    ("priority_team_unhealthy", Kind::Int),
    ("probability_factor_memory_engine_selected_sim", Kind::Int),
    ("probability_factor_rocksdb_engine_selected_sim", Kind::Int),
    ("probability_factor_sqlite_engine_selected_sim", Kind::Int),
    ("probability_team_redundant_datamove_choose_true_best_dest", Kind::Double),
    ("probability_team_unhealthy_datamove_choose_true_best_dest", Kind::Double),
    ("provisional_delay_growth", Kind::Double),
    ("provisional_max_delay", Kind::Double),
    ("provisional_start_delay", Kind::Double),
    ("proxy_commit_overhead_bytes", Kind::Int),
    ("proxy_compute_buckets", Kind::Int),
    ("proxy_compute_growth_rate", Kind::Double),
    ("proxy_max_tag_throttle_duration", Kind::Double),
    ("proxy_reject_batch_queued_too_long", Kind::Bool),
    ("proxy_spin_delay", Kind::Double),
    ("proxy_use_resolver_private_mutations", Kind::Bool),
    ("public_key_file_max_size", Kind::Int),
    ("public_key_file_refresh_interval_seconds", Kind::Int),
    ("push_max_latency", Kind::Double),
    ("push_reset_interval", Kind::Double),
    ("push_stats_interval", Kind::Double),
    ("push_stats_slow_amount", Kind::Double),
    ("push_stats_slow_ratio", Kind::Double),
    ("pw_max_ss_lessthan_min_bytes_balance_ratio", Kind::Int),
    ("quarantine_tss_on_mismatch", Kind::Bool),
    ("queue_model_smoothing_amount", Kind::Double),
    ("quick_get_key_values_fallback", Kind::Bool),
    ("quick_get_key_values_limit", Kind::Int),
    ("quick_get_key_values_limit_bytes", Kind::Int),
    ("quick_get_value_fallback", Kind::Bool),
    ("rangestream_buffered_fragments_limit", Kind::Int),
    ("rangestream_fragment_size", Kind::Long),
    ("rangestream_limit_bytes", Kind::Long),
    ("ratekeeper_batch_max_rate", Kind::Double),
    ("ratekeeper_batch_min_rate", Kind::Double),
    ("ratekeeper_default_limit", Kind::Double),
    ("ratekeeper_failure_time", Kind::Double),
    ("ratekeeper_limit_reason_sample_rate", Kind::Double),
    ("ratekeeper_max_rate", Kind::Double),
    ("ratekeeper_min_rate", Kind::Double),
    ("ratekeeper_monitor_ss_delay", Kind::Double),
    ("ratekeeper_monitor_ss_threshold", Kind::Int),
    ("ratekeeper_print_limit_reason", Kind::Bool),
    ("reactor_flags", Kind::Long),
    ("read_hot_sub_range_chunk_size", Kind::Long),
    ("read_range_time_estimate", Kind::Double),
    ("read_rebalance_cpu_threshold", Kind::Double),
    ("read_rebalance_diff_frac", Kind::Double),
    ("read_rebalance_max_shard_frac", Kind::Double),
    ("read_rebalance_min_read_bytes_ks", Kind::Double),
    ("read_rebalance_shard_topk", Kind::Int),
    ("read_rebalance_src_parallelism", Kind::Int),
    ("read_sampling_enabled", Kind::Bool),
    ("read_tag_sample_rate", Kind::Double),
    ("read_value_time_estimate", Kind::Double),
    ("ready_queue_reserved_size", Kind::Int),
    ("rebalance_max_retries", Kind::Int),
    ("rebalance_storage_queue_long_bytes", Kind::Long),
    ("rebalance_storage_queue_shard_per_ksec_min", Kind::Long),
    ("rebalance_storage_queue_short_bytes", Kind::Long),
    ("reboot_kv_store_delay", Kind::Double),
    ("reconnection_reset_time", Kind::Double),
    ("reconnection_time_growth_rate", Kind::Double),
    ("record_recover_at_in_cstate", Kind::Bool),
    ("recovery_delay_seconds_per_generation", Kind::Double),
    ("recovery_delay_start_generation", Kind::Double),
    ("recruitment_idle_delay", Kind::Double),
    ("recruitment_timeout", Kind::Double),
    ("redwood_decodecache_reuse_min_height", Kind::Int),
    ("redwood_default_extent_read_size", Kind::Int),
    ("redwood_default_extent_size", Kind::Int),
    ("redwood_default_page_size", Kind::Int),
    ("redwood_evict_updated_pages", Kind::Bool),
    ("redwood_extent_concurrent_reads", Kind::Int),
    ("redwood_histogram_interval", Kind::Double),
    ("redwood_io_priorities", Kind::Text),
    ("redwood_kvstore_range_prefetch", Kind::Bool),
    ("redwood_lazy_clear_batch_size_pages", Kind::Int),
    ("redwood_lazy_clear_max_pages", Kind::Int),
    ("redwood_lazy_clear_min_pages", Kind::Int),
    ("redwood_metrics_interval", Kind::Double),
    ("redwood_node_max_unbalance", Kind::Int),
    ("redwood_page_rebuild_max_slack", Kind::Double),
    ("redwood_page_rebuild_slack_distribution", Kind::Double),
    ("redwood_pagefile_growth_size_pages", Kind::Int),
    ("redwood_remap_cleanup_tolerance_ratio", Kind::Double),
    ("redwood_remap_cleanup_window_bytes", Kind::Long),
    ("reference_spill_update_storage_byte_limit", Kind::Long),
    ("relocation_parallelism_per_dest_server", Kind::Double),
    ("relocation_parallelism_per_source_server", Kind::Double),
    ("remote_kv_store", Kind::Bool),
    ("remote_kv_store_max_init_duration", Kind::Double),
    ("remove_cluster_tenant_batch_size", Kind::Int),
    ("remove_retry_delay", Kind::Double),
    ("replace_contents_bytes", Kind::Long),
    ("replace_interface_check_delay", Kind::Double),
    ("replace_interface_delay", Kind::Double),
    ("reply_byte_limit", Kind::Int),
    ("report_dd_metrics", Kind::Bool),
    ("report_transaction_cost_estimation_delay", Kind::Double),
    ("required_min_recovery_duration", Kind::Double),
    ("reset_master_batches", Kind::Int),
    ("reset_master_delay", Kind::Double),
    ("reset_resolver_batches", Kind::Int),
    ("reset_resolver_delay", Kind::Double),
    ("resolve_prefer_ipv4_addr", Kind::Bool),
    ("resolver_coalesce_time", Kind::Double),
    ("resolver_state_memory_limit", Kind::Long),
    ("resource_constrained_max_backoff", Kind::Double),
    ("rest_kms_allow_not_secure_connection", Kind::Bool),
    ("rest_kms_connector_discover_kms_url_file", Kind::Text),
    ("rest_kms_connector_get_blob_metadata_endpoint", Kind::Text),
    ("rest_kms_connector_get_encryption_keys_endpoint", Kind::Text),
    ("rest_kms_connector_get_latest_encryption_keys_endpoint", Kind::Text),
    ("rest_kms_connector_kms_discovery_url_mode", Kind::Text),
    ("rest_kms_connector_refresh_kms_urls", Kind::Bool),
    ("rest_kms_connector_refresh_kms_urls_interval_sec", Kind::Double),
    ("rest_kms_connector_remove_trailing_newline", Kind::Bool),
    ("rest_kms_connector_validation_token_details", Kind::Text),
    ("rest_kms_connector_validation_token_max_size", Kind::Int),
    ("rest_kms_connector_validation_token_mode", Kind::Text),
    ("rest_kms_connector_validation_tokens_max_payload_size", Kind::Int),
    ("rest_kms_current_blob_metadata_request_version", Kind::Int),
    ("rest_kms_current_cipher_request_version", Kind::Int),
    ("rest_kms_max_blob_metadata_request_version", Kind::Int),
    ("rest_kms_max_cipher_request_version", Kind::Int),
    ("rest_log_level", Kind::Int),
    ("restclient_connect_timeout", Kind::Int),
    ("restclient_connect_tries", Kind::Int),
    ("restclient_max_connection_life", Kind::Int),
    ("restclient_max_connectionpool_size", Kind::Int),
    ("restclient_request_timeout_sec", Kind::Int),
    ("restclient_request_tries", Kind::Int),
    ("restore_dispatch_addtask_size", Kind::Int),
    ("restore_dispatch_batch_size", Kind::Int),
    ("restore_ranges_read_batch", Kind::Int),
    ("restore_write_tx_size", Kind::Int),
    ("retry_relocateshard_delay", Kind::Double),
    ("rocksdb_allow_write_stall_on_flush", Kind::Bool),
    ("rocksdb_atomic_flush", Kind::Bool),
    ("rocksdb_background_parallelism", Kind::Int),
    ("rocksdb_block_cache_size", Kind::Long),
    ("rocksdb_block_protection_bytes_per_key", Kind::Int),
    ("rocksdb_block_size", Kind::Long),
    ("rocksdb_bloom_bits_per_key", Kind::Int),
    ("rocksdb_bloom_whole_key_filtering", Kind::Bool),
    ("rocksdb_cache_high_pri_pool_ratio", Kind::Double),
    ("rocksdb_cache_index_and_filter_blocks", Kind::Bool),
    ("rocksdb_can_commit_compact_bytes_limit", Kind::Long),
    ("rocksdb_can_commit_delay_on_overload", Kind::Double),
    ("rocksdb_can_commit_delay_times_on_overload", Kind::Int),
    ("rocksdb_can_commit_immutable_memtables_limit", Kind::Int),
    ("rocksdb_cdcf_deletion_ratio", Kind::Double),
    ("rocksdb_cdcf_deletion_trigger", Kind::Long),
    ("rocksdb_cdcf_sliding_window_size", Kind::Long),
    ("rocksdb_cf_metrics_delay", Kind::Double),
    ("rocksdb_cf_range_deletion_limit", Kind::Int),
    ("rocksdb_checkpoint_read_ahead_size", Kind::Long),
    ("rocksdb_checkpoint_reader_parallelism", Kind::Int),
    ("rocksdb_checkpoint_replay_marker", Kind::Bool),
    ("rocksdb_compaction_pri", Kind::Int),
    ("rocksdb_compaction_readahead_size", Kind::Long),
    ("rocksdb_compaction_thread_priority", Kind::Int),
    ("rocksdb_create_bytes_sample_file_retry_max", Kind::Int),
    ("rocksdb_delete_obsolete_file_period", Kind::Long),
    ("rocksdb_disable_auto_compactions", Kind::Bool),
    ("rocksdb_empty_range_check", Kind::Bool),
    ("rocksdb_enable_checkpoint_validation", Kind::Bool),
    ("rocksdb_enable_clear_range_eager_reads", Kind::Bool),
    ("rocksdb_enable_compact_on_deletion", Kind::Bool),
    ("rocksdb_fetch_queue_hard_max", Kind::Int),
    ("rocksdb_fetch_queue_soft_max", Kind::Int),
    ("rocksdb_force_deleterange_for_clearrange", Kind::Bool),
    ("rocksdb_fullfile_checksum", Kind::Bool),
    ("rocksdb_hard_pending_compact_bytes_limit", Kind::Long),
    ("rocksdb_histograms_sample_rate", Kind::Double),
    ("rocksdb_import_move_files", Kind::Bool),
    ("rocksdb_keep_log_file_num", Kind::Int),
    ("rocksdb_level0_filenum_compaction_trigger", Kind::Int),
    ("rocksdb_level0_slowdown_writes_trigger", Kind::Int),
    ("rocksdb_level0_stop_writes_trigger", Kind::Int),
    ("rocksdb_level_compaction_dynamic_level_bytes", Kind::Bool),
    ("rocksdb_level_style_compaction", Kind::Bool),
    ("rocksdb_log_level_debug", Kind::Bool),
    ("rocksdb_manual_flush_time_interval", Kind::Int),
    ("rocksdb_max_auto_readahead_size", Kind::Int),
    ("rocksdb_max_background_jobs", Kind::Long),
    ("rocksdb_max_log_file_size", Kind::Int),
    ("rocksdb_max_manifest_file_size", Kind::Int),
    ("rocksdb_max_open_files", Kind::Int),
    ("rocksdb_max_subcompactions", Kind::Int),
    ("rocksdb_max_total_wal_size", Kind::Long),
    ("rocksdb_max_write_buffer_number", Kind::Int),
    ("rocksdb_memtable_bytes", Kind::Long),
    ("rocksdb_memtable_max_range_deletions", Kind::Int),
    ("rocksdb_memtable_prefix_bloom_size_ratio", Kind::Double),
    ("rocksdb_memtable_protection_bytes_per_key", Kind::Int),
    ("rocksdb_metrics_delay", Kind::Double),
    ("rocksdb_metrics_sample_interval", Kind::Double),
    ("rocksdb_min_write_buffer_number_to_merge", Kind::Int),
    ("rocksdb_mute_logs", Kind::Bool),
    ("rocksdb_paranoid_file_checks", Kind::Bool),
    ("rocksdb_perfcontext_enable", Kind::Bool),
    ("rocksdb_perfcontext_sample_rate", Kind::Double),
    ("rocksdb_periodic_compaction_seconds", Kind::Long),
    ("rocksdb_physical_shard_clean_up_delay", Kind::Double),
    ("rocksdb_prefix_len", Kind::Int),
    ("rocksdb_probability_reuse_iterator_sim", Kind::Double),
    ("rocksdb_read_checkpoint_timeout", Kind::Double),
    ("rocksdb_read_parallelism", Kind::Int),
    ("rocksdb_read_queue_hard_max", Kind::Int),
    ("rocksdb_read_queue_soft_max", Kind::Int),
    ("rocksdb_read_queue_wait", Kind::Double),
    ("rocksdb_read_range_bounded_iterators_max_limit", Kind::Int),
    ("rocksdb_read_range_iterator_refresh_time", Kind::Double),
    ("rocksdb_read_range_reuse_bounded_iterators", Kind::Bool),
    ("rocksdb_read_range_reuse_iterators", Kind::Bool),
    ("rocksdb_read_range_row_limit", Kind::Int),
    ("rocksdb_read_range_timeout", Kind::Double),
    ("rocksdb_read_value_prefix_timeout", Kind::Double),
    ("rocksdb_read_value_timeout", Kind::Double),
    ("rocksdb_reader_thread_priority", Kind::Int),
    ("rocksdb_return_overloaded_on_timeout", Kind::Bool),
    ("rocksdb_set_read_timeout", Kind::Bool),
    ("rocksdb_singlekey_deletes_max", Kind::Int),
    ("rocksdb_singlekey_deletes_on_clearrange", Kind::Bool),
    ("rocksdb_skip_file_size_check_on_open", Kind::Bool),
    ("rocksdb_skip_stats_update_on_open", Kind::Bool),
    ("rocksdb_soft_pending_compact_bytes_limit", Kind::Long),
    ("rocksdb_stats_level", Kind::Int),
    ("rocksdb_suggest_compact_clear_range", Kind::Bool),
    ("rocksdb_target_file_size_base", Kind::Int),
    ("rocksdb_target_file_size_multiplier", Kind::Int),
    ("rocksdb_unsafe_auto_fsync", Kind::Bool),
    ("rocksdb_use_direct_io_flush_compaction", Kind::Bool),
    ("rocksdb_use_direct_reads", Kind::Bool),
    ("rocksdb_use_point_delete_for_system_keys", Kind::Bool),
    ("rocksdb_verify_checksum_before_restore", Kind::Bool),
    ("rocksdb_wait_on_cf_flush", Kind::Bool),
    ("rocksdb_wal_recovery_mode", Kind::Int),
    ("rocksdb_wal_size_limit_mb", Kind::Long),
    ("rocksdb_wal_ttl_seconds", Kind::Long),
    ("rocksdb_write_buffer_size", Kind::Long),
    ("rocksdb_write_rate_limiter_auto_tune", Kind::Bool),
    ("rocksdb_write_rate_limiter_bytes_per_sec", Kind::Long),
    ("rocksdb_write_rate_limiter_fairness", Kind::Int),
    ("rocksdb_writebatch_protection_bytes_per_key", Kind::Int),
    ("rocksdb_writer_thread_priority", Kind::Int),
    ("role_refresh_logging_interval", Kind::Double),
    ("run_loop_profiling_interval", Kind::Double),
    ("sample_expiration_time", Kind::Double),
    ("sample_offset_per_key", Kind::Long),
    ("sample_poll_time", Kind::Double),
    ("saturation_profiling_log_backoff", Kind::Double),
    ("saturation_profiling_log_interval", Kind::Double),
    ("saturation_profiling_max_log_interval", Kind::Double),
    ("second_request_budget_growth", Kind::Double),
    ("second_request_max_budget", Kind::Double),
    ("second_request_multiplier_decay", Kind::Double),
    ("second_request_multiplier_growth", Kind::Double),
    ("seconds_before_no_failure_delay", Kind::Double),
    ("seconds_before_recruit_backup_worker", Kind::Double),
    ("send_entire_version_vector", Kind::Bool),
    ("serve_audit_storage_parallelism", Kind::Int),
    ("serve_fetch_checkpoint_parallelism", Kind::Int),
    ("server_list_delay", Kind::Double),
    ("server_mem_limit", Kind::Long),
    ("server_ready_quorum_interval", Kind::Double),
    ("server_ready_quorum_timeout", Kind::Double),
    ("server_request_interval", Kind::Double),
    ("set_time_estimate", Kind::Double),
    ("shard_bytes_per_sqrt_bytes", Kind::Int),
    ("shard_bytes_ratio", Kind::Int),
    ("shard_count_limit", Kind::Int),
    ("shard_encode_location_metadata", Kind::Bool),
    ("shard_hard_pending_compact_bytes_limit", Kind::Long),
    ("shard_max_bytes_per_ksec", Kind::Long),
    ("shard_max_bytes_read_per_ksec_jitter", Kind::Double),
    ("shard_max_read_density_ratio", Kind::Double),
    ("shard_max_read_ops_per_ksec", Kind::Long),
    ("shard_metadata_scan_bytes_limit", Kind::Int),
    ("shard_min_bytes_per_ksec", Kind::Long),
    ("shard_read_hot_bandwidth_min_per_kseconds", Kind::Long),
    ("shard_read_ops_change_threshold", Kind::Long),
    ("shard_ready_delay", Kind::Double),
    ("shard_soft_pending_compact_bytes_limit", Kind::Long),
    ("shard_split_bytes_per_ksec", Kind::Long),
    ("shard_stat_smooth_amount", Kind::Double),
    ("sharded_rocksdb_allow_write_stall_on_flush", Kind::Bool),
    ("sharded_rocksdb_average_file_size", Kind::Int),
    ("sharded_rocksdb_background_parallelism", Kind::Int),
    ("sharded_rocksdb_block_cache_size", Kind::Long),
    ("sharded_rocksdb_bloom_filter_bits", Kind::Int),
    ("sharded_rocksdb_cache_high_pri_pool_ratio", Kind::Double),
    ("sharded_rocksdb_cache_index_and_filter_blocks", Kind::Bool),
    ("sharded_rocksdb_compact_on_range_deletion_threshold", Kind::Int),
    ("sharded_rocksdb_compaction_actor_delay", Kind::Double),
    ("sharded_rocksdb_compaction_period", Kind::Double),
    ("sharded_rocksdb_compaction_shard_limit", Kind::Int),
    ("sharded_rocksdb_delay_compaction_for_data_move", Kind::Bool),
    ("sharded_rocksdb_histograms_sample_rate", Kind::Double),
    ("sharded_rocksdb_level0_filenum_compaction_trigger", Kind::Int),
    ("sharded_rocksdb_level0_slowdown_writes_trigger", Kind::Int),
    ("sharded_rocksdb_level0_stop_writes_trigger", Kind::Int),
    ("sharded_rocksdb_max_background_jobs", Kind::Int),
    ("sharded_rocksdb_max_open_files", Kind::Int),
    ("sharded_rocksdb_max_subcompactions", Kind::Int),
    ("sharded_rocksdb_max_write_buffer_number", Kind::Long),
    ("sharded_rocksdb_memtable_bloom_filter_ratio", Kind::Double),
    ("sharded_rocksdb_memtable_budget", Kind::Long),
    ("sharded_rocksdb_memtable_max_range_deletions", Kind::Int),
    ("sharded_rocksdb_prefix_len", Kind::Int),
    ("sharded_rocksdb_rate_limiter_mode", Kind::Long),
    ("sharded_rocksdb_read_async_io", Kind::Bool),
    ("sharded_rocksdb_reuse_iterators", Kind::Bool),
    ("sharded_rocksdb_suggest_compact_clear_range", Kind::Bool),
    ("sharded_rocksdb_target_file_size_base", Kind::Int),
    ("sharded_rocksdb_target_file_size_multiplier", Kind::Int),
    ("sharded_rocksdb_total_write_buffer_size", Kind::Long),
    ("sharded_rocksdb_use_direct_io", Kind::Bool),
    ("sharded_rocksdb_validate_mapping_ratio", Kind::Double),
    ("sharded_rocksdb_write_buffer_size", Kind::Long),
    ("sharded_rocksdb_write_rate_limiter_bytes_per_sec", Kind::Long),
    ("shutdown_timeout", Kind::Double),
    ("sim_backup_tasks_per_agent", Kind::Int),
    ("sim_connect_error_mode", Kind::Int),
    ("sim_disk_bandwidth", Kind::Long),
    ("sim_disk_iops", Kind::Long),
    ("sim_kms_max_keys", Kind::Int),
    ("sim_kms_vault_max_keys", Kind::Int),
    ("sim_page_cache_4k", Kind::Long),
    ("sim_page_cache_64k", Kind::Long),
    ("sim_shutdown_timeout", Kind::Double),
    ("sim_speedup_after_seconds", Kind::Double),
    ("simulation_ekp_tenant_ids_to_drop", Kind::Text),
    ("singleton_recruit_bme_delay", Kind::Double),
    ("slow_loop_cutoff", Kind::Double),
    ("slow_loop_sampling_rate", Kind::Double),
    ("slow_network_latency", Kind::Double),
    ("slow_smoothing_amount", Kind::Double),
    ("slowtask_blocked_interval", Kind::Double),
    ("slowtask_profiling_log_backoff", Kind::Double),
    ("slowtask_profiling_log_interval", Kind::Double),
    ("slowtask_profiling_max_log_interval", Kind::Double),
    ("smoothing_amount", Kind::Double),
    ("snap_create_max_timeout", Kind::Double),
    ("snap_minimum_time_gap", Kind::Double),
    ("snap_network_failure_retry_limit", Kind::Long),
    ("snapshot_all_stateful_processes", Kind::Bool),
    ("soft_heap_limit", Kind::Long),
    ("split_jitter_amount", Kind::Double),
    ("split_key_size_limit", Kind::Long),
    ("split_metrics_max_rows", Kind::Int),
    ("spring_bytes_storage_server", Kind::Long),
    ("spring_bytes_storage_server_batch", Kind::Long),
    ("spring_bytes_tlog", Kind::Long),
    ("spring_bytes_tlog_batch", Kind::Long),
    ("spring_cleaning_lazy_delete_batch_size", Kind::Int),
    ("spring_cleaning_lazy_delete_interval", Kind::Double),
    ("spring_cleaning_lazy_delete_time_estimate", Kind::Double),
    ("spring_cleaning_max_lazy_delete_pages", Kind::Int),
    ("spring_cleaning_max_vacuum_pages", Kind::Int),
    ("spring_cleaning_min_lazy_delete_pages", Kind::Int),
    ("spring_cleaning_min_vacuum_pages", Kind::Int),
    ("spring_cleaning_no_action_interval", Kind::Double),
    ("spring_cleaning_vacuum_interval", Kind::Double),
    ("spring_cleaning_vacuum_time_estimate", Kind::Double),
    ("spring_cleaning_vacuums_per_lazy_delete_page", Kind::Double),
    ("sqlite_btree_cell_max_local", Kind::Int),
    ("sqlite_btree_cell_min_local", Kind::Int),
    ("sqlite_btree_page_usable", Kind::Int),
    ("sqlite_chunk_size_pages", Kind::Int),
    ("sqlite_chunk_size_pages_sim", Kind::Int),
    ("sqlite_cursor_max_lifetime_bytes", Kind::Long),
    ("sqlite_disk_metric_logging_interval", Kind::Double),
    ("sqlite_fragment_min_savings", Kind::Double),
    ("sqlite_fragment_overflow_page_usable", Kind::Int),
    ("sqlite_fragment_primary_page_usable", Kind::Int),
    ("sqlite_page_scan_error_limit", Kind::Int),
    ("sqlite_reader_threads", Kind::Int),
    ("sqlite_write_window_limit", Kind::Int),
    ("sqlite_write_window_seconds", Kind::Double),
    ("ss_throttle_tags_tracked", Kind::Long),
    ("start_transaction_batch_interval_latency_fraction", Kind::Double),
    ("start_transaction_batch_interval_max", Kind::Double),
    ("start_transaction_batch_interval_min", Kind::Double),
    ("start_transaction_batch_interval_smoother_alpha", Kind::Double),
    ("start_transaction_batch_queue_check_interval", Kind::Double),
    ("start_transaction_max_empty_queue_budget", Kind::Double),
    ("start_transaction_max_queue_size", Kind::Int),
    ("start_transaction_max_requests_to_start", Kind::Int),
    ("start_transaction_max_transactions_to_start", Kind::Double),
    ("start_transaction_rate_window", Kind::Double),
    ("statsd_udp_emission_addr", Kind::Text),
    ("statsd_udp_emission_port", Kind::Int),
    ("status_idle_timeout", Kind::Double),
    ("status_min_time_between_requests", Kind::Double),
    ("storage_commit_bytes", Kind::Int),
    ("storage_commit_interval", Kind::Double),
    ("storage_disk_cleanup_max_retries", Kind::Int),
    ("storage_disk_cleanup_retry_interval", Kind::Int),
    ("storage_durability_lag_hard_max", Kind::Long),
    ("storage_durability_lag_min_rate", Kind::Double),
    ("storage_durability_lag_reject_threshold", Kind::Double),
    ("storage_durability_lag_soft_max", Kind::Long),
    ("storage_feed_query_hard_limit", Kind::Int),
    ("storage_fetch_bytes", Kind::Int),
    ("storage_fetch_keys_delay", Kind::Double),
    ("storage_fetch_keys_use_commit_budget", Kind::Bool),
    ("storage_hard_limit_bytes", Kind::Long),
    ("storage_hard_limit_bytes_overage", Kind::Long),
    ("storage_hard_limit_bytes_overage_speed_up_sim", Kind::Long),
    ("storage_hard_limit_bytes_speed_up_sim", Kind::Long),
    ("storage_hard_limit_version_overage", Kind::Long),
    ("storage_include_feed_storage_queue", Kind::Bool),
    ("storage_limit_bytes", Kind::Int),
    ("storage_logging_delay", Kind::Double),
    ("storage_metric_timeout", Kind::Double),
    ("storage_metrics_average_interval", Kind::Double),
    ("storage_metrics_average_interval_per_kseconds", Kind::Double),
    ("storage_metrics_polling_delay", Kind::Double),
    ("storage_metrics_random_delay", Kind::Double),
    ("storage_metrics_shard_limit", Kind::Int),
    ("storage_metrics_too_many_shards_delay", Kind::Double),
    ("storage_metrics_unfair_split_limit", Kind::Double),
    ("storage_quota_enabled", Kind::Bool),
    ("storage_recovery_version_lag_limit", Kind::Long),
    ("storage_recruitment_delay", Kind::Double),
    ("storage_rocksdb_fetch_bytes", Kind::Int),
    ("storage_rocksdb_log_clean_up_delay", Kind::Double),
    ("storage_rocksdb_log_ttl", Kind::Double),
    ("storage_server_list_fetch_timeout", Kind::Double),
    ("storage_server_poll_metrics_delay", Kind::Double),
    ("storage_server_read_concurrency", Kind::Int),
    ("storage_server_reboot_on_io_timeout", Kind::Bool),
    ("storage_shard_consistency_check_interval", Kind::Double),
    ("storageserver_read_priorities", Kind::Text),
    ("storageserver_readtype_priority_map", Kind::Text),
    ("strictly_enforce_byte_limit", Kind::Bool),
    ("system_key_size_limit", Kind::Long),
    ("system_monitor_frequency", Kind::Double),
    ("system_monitor_interval", Kind::Double),
    ("tag_encode_key_servers", Kind::Bool),
    ("tag_measurement_interval", Kind::Double),
    ("tag_throttle_expiration_interval", Kind::Double),
    ("tag_throttle_expired_cleanup_interval", Kind::Double),
    ("tag_throttle_push_interval", Kind::Double),
    ("tag_throttle_recheck_interval", Kind::Double),
    ("tag_throttle_smoothing_window", Kind::Double),
    ("tag_throttling_page_size", Kind::Long),
    ("target_available_space_ratio", Kind::Double),
    ("target_bw_lag", Kind::Double),
    ("target_bw_lag_batch", Kind::Double),
    ("target_bw_lag_update", Kind::Double),
    ("target_bytes_per_storage_server", Kind::Long),
    ("target_bytes_per_storage_server_batch", Kind::Long),
    ("target_bytes_per_tlog", Kind::Long),
    ("target_bytes_per_tlog_batch", Kind::Long),
    ("target_durability_lag_versions", Kind::Long),
    ("target_durability_lag_versions_batch", Kind::Long),
    ("taskbucket_check_active_amount", Kind::Int),
    ("taskbucket_check_active_delay", Kind::Double),
    ("taskbucket_check_timeout_chance", Kind::Double),
    ("taskbucket_logging_delay", Kind::Double),
    ("taskbucket_max_priority", Kind::Int),
    ("taskbucket_max_task_keys", Kind::Int),
    ("taskbucket_timeout_jitter_offset", Kind::Double),
    ("taskbucket_timeout_jitter_range", Kind::Double),
    ("taskbucket_timeout_versions", Kind::Int),
    ("tasks_per_reactor_check", Kind::Int),
    ("tenant_cache_list_refresh_interval", Kind::Int),
    ("tenant_cache_storage_quota_refresh_interval", Kind::Int),
    ("tenant_cache_storage_usage_refresh_interval", Kind::Int),
    ("tenant_cache_storage_usage_trace_interval", Kind::Int),
    ("tenant_entry_cache_list_refresh_interval", Kind::Int),
    ("tenant_id_request_max_queue_size", Kind::Int),
    ("tenant_tombstone_cleanup_interval", Kind::Int),
    ("time_keeper_delay", Kind::Long),
    ("time_keeper_max_entries", Kind::Long),
    ("time_offset_logging_interval", Kind::Double),
    ("timeout_retry_upper_bound", Kind::Double),
    ("tlog_degraded_duration", Kind::Double),
    ("tlog_hard_limit_bytes", Kind::Long),
    ("tlog_ignore_pop_auto_enable_delay", Kind::Double),
    ("tlog_max_create_duration", Kind::Double),
    ("tlog_message_block_bytes", Kind::Long),
    ("tlog_message_block_overhead_factor", Kind::Double),
    ("tlog_peek_delay", Kind::Double),
    ("tlog_pop_batch_size", Kind::Int),
    ("tlog_popped_ver_lag_threshold_for_tlogpop_trace", Kind::Long),
    ("tlog_pull_async_data_warning_timeout_secs", Kind::Double),
    ("tlog_recover_memory_limit", Kind::Long),
    ("tlog_slow_rejoin_warn_timeout_secs", Kind::Double),
    ("tlog_spill_reference_max_batches_per_peek", Kind::Long),
    ("tlog_spill_reference_max_bytes_per_batch", Kind::Long),
    ("tlog_spill_reference_max_peek_memory_bytes", Kind::Long),
    ("tlog_spill_threshold", Kind::Long),
    ("tlog_storage_min_update_interval", Kind::Double),
    ("tlog_timeout", Kind::Double),
    ("tls_cert_refresh_delay_seconds", Kind::Int),
    ("tls_client_connection_throttle_attempts", Kind::Int),
    ("tls_client_connection_throttle_timeout", Kind::Double),
    ("tls_client_handshake_threads", Kind::Int),
    ("tls_handshake_limit", Kind::Int),
    ("tls_handshake_thread_stacksize", Kind::Int),
    ("tls_malloc_arena_max", Kind::Int),
    ("tls_server_connection_throttle_attempts", Kind::Int),
    ("tls_server_connection_throttle_timeout", Kind::Double),
    ("tls_server_handshake_threads", Kind::Int),
    ("token_cache_size", Kind::Int),
    ("too_many", Kind::Int),
    ("too_many_connections_closed_reset_delay", Kind::Double),
    ("too_many_connections_closed_timeout", Kind::Int),
    ("tr_flag_disable_machine_team_remover", Kind::Bool),
    ("tr_flag_disable_server_team_remover", Kind::Bool),
    ("tr_flag_remove_mt_with_most_teams", Kind::Bool),
    ("tr_low_space_pivot_delay_sec", Kind::Double),
    ("tr_redundant_team_percentage_threshold", Kind::Double),
    ("tr_remove_machine_team_delay", Kind::Double),
    ("tr_remove_server_team_delay", Kind::Double),
    ("tr_remove_server_team_extra_delay", Kind::Double),
    ("trace_datetime_enabled", Kind::Bool),
    ("trace_event_metric_units_per_sample", Kind::Int),
    ("trace_event_throttler_msg_limit", Kind::Int),
    ("trace_event_throttler_sample_expiry", Kind::Int),
    ("trace_flush_interval", Kind::Double),
    ("trace_log_file_identifier_max_length", Kind::Int),
    ("trace_log_flush_failure_check_interval_seconds", Kind::Long),
    ("trace_log_ping_timeout_seconds", Kind::Double),
    ("trace_retry_open_interval", Kind::Double),
    ("trace_sync_enabled", Kind::Int),
    ("tracing_sample_rate", Kind::Double),
    ("tracing_udp_listener_addr", Kind::Text),
    ("tracing_udp_listener_port", Kind::Int),
    ("track_tlog_recovery", Kind::Bool),
    ("transaction_size_limit", Kind::Int),
    ("transaction_timeout_delay_interval", Kind::Double),
    ("tsc_yield_time", Kind::Long),
    ("tss_dd_check_interval", Kind::Double),
    ("tss_hack_identity_mapping", Kind::Bool),
    ("tss_large_trace_size", Kind::Int),
    ("tss_metrics_logging_interval", Kind::Double),
    ("tss_recruitment_timeout", Kind::Double),
    ("txn_state_send_amount", Kind::Int),
    ("txs_popped_max_delay", Kind::Double),
    ("unknown_cc_timeout", Kind::Double),
    ("unknown_tenant_retry_delay", Kind::Double),
    ("update_delay", Kind::Double),
    ("update_remote_log_version_interval", Kind::Double),
    ("update_storage_byte_limit", Kind::Long),
    ("use_old_needed_servers", Kind::Bool),
    ("value_size_limit", Kind::Long),
    ("version_lag_metric_interval", Kind::Double),
    ("version_messages_entry_bytes_with_overhead", Kind::Long),
    ("version_messages_overhead_factor_1024ths", Kind::Int),
    ("versions_per_second", Kind::Long),
    ("wait_failure_delay_limit", Kind::Double),
    ("wait_for_blob_manager_join_delay", Kind::Double),
    ("wait_for_consistencyscan_join_delay", Kind::Double),
    ("wait_for_distributor_join_delay", Kind::Double),
    ("wait_for_encrypt_key_proxy_join_delay", Kind::Double),
    ("wait_for_good_recruitment_delay", Kind::Double),
    ("wait_for_good_remote_recruitment_delay", Kind::Double),
    ("wait_for_ratekeeper_join_delay", Kind::Double),
    ("wait_metrics_wrong_shard_chance", Kind::Double),
    ("warm_range_shard_limit", Kind::Int),
    ("watch_polling_time", Kind::Double),
    ("watch_timeout", Kind::Double),
    ("wiggling_relocation_parallelism_per_source_server", Kind::Double),
    ("wipe_sensitive_data_from_packet_buffer", Kind::Bool),
    ("worker_coordination_ping_delay", Kind::Int),
    ("worker_failure_time", Kind::Double),
    ("worker_health_monitor_interval", Kind::Double),
    ("worker_health_report_recent_destroyed_peer", Kind::Bool),
    ("worker_logging_interval", Kind::Double),
    ("worker_poll_delay", Kind::Double),
    ("worker_start_storage_delay", Kind::Double),
    ("write_client_latency_traceevent", Kind::Bool),
    ("write_tracing_enabled", Kind::Bool),
    ("wrong_shard_server_delay", Kind::Double),
    ("zero_length_file_pad", Kind::Int),
];

pub const DERIVED: [Reading; 51] = [
    Reading::Whole(&APPLY_BLOCK_SIZE),
    Reading::Whole(&BACKUP_BLOCK_SIZE),
    Reading::Real(&BACKUP_RANGE_MINWAIT),
    Reading::Real(&BACKUP_RANGE_TIMEOUT),
    Reading::Whole(&BACKUP_VERSION_DELAY),
    Reading::Whole(&BEHIND_CHECK_VERSIONS),
    Reading::Whole(&BG_DELTA_BYTES_BEFORE_COMPACT),
    Reading::Whole(&BG_DELTA_FILE_TARGET_BYTES),
    Reading::Whole(&BG_MERGE_CANDIDATE_DELAY_SECONDS),
    Reading::Whole(&BLOBSTORE_CONCURRENT_REQUESTS),
    Reading::Whole(&BLOBSTORE_CONCURRENT_UPLOADS),
    Reading::Whole(&BUGGIFIED_ROW_LIMIT),
    Reading::Whole(&BYTES_WRITTEN_UNITS_PER_SAMPLE),
    Reading::Whole(&COPY_LOG_BLOCK_SIZE),
    Reading::Whole(&COPY_LOG_READ_AHEAD_BYTES),
    Reading::Whole(&DESIRED_UPDATE_BYTES),
    Reading::Switch(&ENFORCE_TAG_THROTTLING_ON_PROXIES),
    Reading::Whole(&IOPS_UNITS_PER_SAMPLE),
    Reading::Real(&LOG_ON_COMPLETION_DELAY),
    Reading::Whole(&LOG_RANGE_BLOCK_SIZE),
    Reading::Whole(&MAX_MESSAGE_SIZE),
    Reading::Whole(&MAX_READ_TRANSACTION_LIFE_VERSIONS),
    Reading::Whole(&MAX_RECOVERY_VERSIONS),
    Reading::Whole(&MAX_TEAMS_PER_SERVER),
    Reading::Whole(&MAX_VERSION_DIFFERENCE),
    Reading::Whole(&MAX_VERSION_RATE_OFFSET),
    Reading::Whole(&MAX_VERSIONS_IN_FLIGHT),
    Reading::Whole(&MAX_VERSIONS_IN_FLIGHT_FORCED),
    Reading::Whole(&MAX_WRITE_TRANSACTION_LIFE_VERSIONS),
    Reading::Whole(&OPS_READ_UNITES_PER_SAMPLE),
    Reading::Whole(&READ_REBALANCE_SHARD_TOPK),
    Reading::Whole(&REBALANCE_STORAGE_QUEUE_LONG_BYTES),
    Reading::Whole(&REBALANCE_STORAGE_QUEUE_SHARD_PER_KSEC_MIN),
    Reading::Whole(&REBALANCE_STORAGE_QUEUE_SHORT_BYTES),
    Reading::Real(&SERVER_READY_QUORUM_INTERVAL),
    Reading::Whole(&SHARD_READ_OPS_CHANGE_THRESHOLD),
    Reading::Whole(&SPLIT_KEY_SIZE_LIMIT),
    Reading::Whole(&SQLITE_BTREE_CELL_MAX_LOCAL),
    Reading::Whole(&SQLITE_BTREE_CELL_MIN_LOCAL),
    Reading::Whole(&SQLITE_FRAGMENT_OVERFLOW_PAGE_USABLE),
    Reading::Whole(&SQLITE_FRAGMENT_PRIMARY_PAGE_USABLE),
    Reading::Whole(&STORAGE_HARD_LIMIT_BYTES_OVERAGE_SPEED_UP_SIM),
    Reading::Whole(&STORAGE_HARD_LIMIT_BYTES_SPEED_UP_SIM),
    Reading::Whole(&STORAGE_HARD_LIMIT_VERSION_OVERAGE),
    Reading::Real(&STORAGE_METRICS_AVERAGE_INTERVAL_PER_KSECONDS),
    Reading::Whole(&STORAGE_RECOVERY_VERSION_LAG_LIMIT),
    Reading::Whole(&TASKBUCKET_TIMEOUT_VERSIONS),
    Reading::Real(&TLOG_MESSAGE_BLOCK_OVERHEAD_FACTOR),
    Reading::Whole(&TLOG_RECOVER_MEMORY_LIMIT),
    Reading::Real(&TSS_RECRUITMENT_TIMEOUT),
    Reading::Whole(&VERSION_MESSAGES_ENTRY_BYTES_WITH_OVERHEAD),
];
