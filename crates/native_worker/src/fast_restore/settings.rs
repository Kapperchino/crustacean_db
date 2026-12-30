use crustacean_backup::restore::{
    applier::{self, Persistence},
    batch_requests::{Chatter, Profiling, RequestKnobs},
    controller::{self, FileUse, Insertions, Skyline},
    loader::{self, Scrutiny},
    role::RoleKnobs,
    worker::WorkerKnobs,
};
use crustacean_knobs::{book::Knobs, table};

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct RestoreSettings {
    pub role: RoleKnobs,
    pub requests: RequestKnobs,
    pub failure_seconds: i64,
    pub heartbeat_seconds: i64,
    pub most_rows: i32,
    pub longest_value: i64,
    pub loaders: i64,
    pub appliers: i64,
    pub sampled_percent: f64,
    pub transaction_bytes: f64,
    pub transaction_clears: f64,
    pub transaction_retries: i64,
    pub transaction_delay: f64,
    pub batch_bytes: f64,
    pub monitor_seconds: f64,
    pub launch_seconds: f64,
    pub election_seconds: f64,
    pub liveness_seconds: f64,
    pub atomic_weight: i64,
    pub fetched_keys: i64,
    pub message_bytes: f64,
    pub sample_bytes: i64,
    pub schedule_seconds: f64,
    pub loading_files: i64,
    pub sending_batches: i64,
    pub loads_per_round: i64,
    pub sending_files: i64,
    pub future_sends: i64,
    pub traced_requests: i64,
    pub write_megabytes: f64,
    pub rate_seconds: f64,
    pub scrutiny: Scrutiny,
    pub skyline: Skyline,
    pub persistence: Persistence,
    pub range_files: FileUse,
    pub log_files: FileUse,
    pub insertions: Insertions,
}

impl From<&Knobs> for RestoreSettings {
    fn from(knobs: &Knobs) -> Self {
        let whole = |knob| knobs.get::<i64>(knob);
        let real = |knob| knobs.get::<f64>(knob);
        let choice = |knob| usize::from(knobs.get::<bool>(knob));
        Self {
            role: RoleKnobs {
                soft_memory_megabytes: whole(&table::FASTRESTORE_MEMORY_THRESHOLD_MB_SOFT) as f64,
                memory_wait_seconds: whole(&table::FASTRESTORE_WAIT_FOR_MEMORY_LATENCY) as f64,
                usage_seconds: whole(&table::FASTRESTORE_UPDATE_PROCESS_STATS_INTERVAL) as f64,
                logging_seconds: whole(&table::FASTRESTORE_ROLE_LOGGING_DELAY) as f64,
                target_cpu_percent: whole(&table::FASTRESTORE_SCHED_TARGET_CPU_PERCENT) as f64,
                maximum_cpu_percent: whole(&table::FASTRESTORE_SCHED_MAX_CPU_PERCENT) as f64,
                parallel_batches: whole(&table::FASTRESTORE_VB_PARALLELISM),
            },
            requests: RequestKnobs {
                parallel_replies: whole(&table::FASTRESTORE_REQBATCH_PARALLEL),
                straggler_seconds: whole(&table::FASTRESTORE_STRAGGLER_THRESHOLD_SECONDS),
                chatter: [Chatter::Quiet, Chatter::Logged]
                    [choice(&table::FASTRESTORE_REQBATCH_LOG)],
                profiling: [Profiling::Off, Profiling::On]
                    [choice(&table::FASTRESTORE_TRACK_REQUEST_LATENCY)],
            },
            failure_seconds: whole(&table::FASTRESTORE_FAILURE_TIMEOUT),
            heartbeat_seconds: whole(&table::FASTRESTORE_HEARTBEAT_INTERVAL),
            most_rows: whole(&table::TOO_MANY) as i32,
            longest_value: whole(&table::VALUE_SIZE_LIMIT),
            loaders: whole(&table::FASTRESTORE_NUM_LOADERS),
            appliers: whole(&table::FASTRESTORE_NUM_APPLIERS),
            sampled_percent: real(&table::FASTRESTORE_SAMPLING_PERCENT),
            transaction_bytes: real(&table::FASTRESTORE_TXN_BATCH_MAX_BYTES),
            transaction_clears: whole(&table::FASTRESTORE_TXN_CLEAR_MAX) as f64,
            transaction_retries: whole(&table::FASTRESTORE_TXN_RETRY_MAX),
            transaction_delay: real(&table::FASTRESTORE_TXN_EXTRA_DELAY),
            batch_bytes: real(&table::FASTRESTORE_VERSIONBATCH_MAX_BYTES),
            monitor_seconds: whole(&table::FASTRESTORE_VB_MONITOR_DELAY) as f64,
            launch_seconds: real(&table::FASTRESTORE_VB_LAUNCH_DELAY),
            election_seconds: whole(&table::FASTRESTORE_MONITOR_LEADER_DELAY) as f64,
            liveness_seconds: whole(&table::FASTRESTORE_HEARTBEAT_MAX_DELAY) as f64,
            atomic_weight: whole(&table::FASTRESTORE_ATOMICOP_WEIGHT),
            fetched_keys: whole(&table::FASTRESTORE_APPLIER_FETCH_KEYS_SIZE),
            message_bytes: whole(&table::FASTRESTORE_LOADER_SEND_MUTATION_MSG_BYTES) as f64,
            sample_bytes: whole(&table::FASTRESTORE_SAMPLE_MSG_BYTES),
            schedule_seconds: real(&table::FASTRESTORE_SCHED_UPDATE_DELAY),
            loading_files: whole(&table::FASTRESTORE_SCHED_INFLIGHT_LOAD_REQS),
            sending_batches: whole(&table::FASTRESTORE_SCHED_INFLIGHT_SEND_REQS),
            loads_per_round: whole(&table::FASTRESTORE_SCHED_LOAD_REQ_BATCHSIZE),
            sending_files: whole(&table::FASTRESTORE_SCHED_INFLIGHT_SENDPARAM_THRESHOLD),
            future_sends: whole(&table::FASTRESTORE_SCHED_SEND_FUTURE_VB_REQS_BATCH),
            traced_requests: whole(&table::FASTRESTORE_NUM_TRACE_EVENTS),
            write_megabytes: real(&table::FASTRESTORE_WRITE_BW_MB),
            rate_seconds: real(&table::FASTRESTORE_RATE_UPDATE_SECONDS),
            scrutiny: [Scrutiny::Relaxed, Scrutiny::Strict]
                [choice(&table::FASTRESTORE_EXPENSIVE_VALIDATION)],
            skyline: [Skyline::Uniform, Skyline::FromRows]
                [choice(&table::FASTRESTORE_GET_RANGE_VERSIONS_EXPENSIVE)],
            persistence: [Persistence::Stored, Persistence::Skipped]
                [choice(&table::FASTRESTORE_NOT_WRITE_DB)],
            range_files: [FileUse::Ignored, FileUse::Used]
                [choice(&table::FASTRESTORE_USE_RANGE_FILE)],
            log_files: [FileUse::Ignored, FileUse::Used][choice(&table::FASTRESTORE_USE_LOG_FILE)],
            insertions: [Insertions::Summarized, Insertions::Dumped]
                [choice(&table::FASTRESTORE_DUMP_INSERT_RANGE_VERSION)],
        }
    }
}

impl RestoreSettings {
    pub fn worker(&self) -> WorkerKnobs {
        WorkerKnobs {
            failure_seconds: self.failure_seconds,
            heartbeat_seconds: self.heartbeat_seconds,
            sampled_percent: self.sampled_percent,
            loaders: self.loaders,
            appliers: self.appliers,
            transaction_bytes: self.transaction_bytes,
            batch_bytes: self.batch_bytes,
            election_seconds: self.election_seconds,
            requests: self.requests,
        }
    }

    pub fn controller(&self) -> controller::Knobs {
        controller::Knobs {
            role: self.role,
            batch_bytes: self.batch_bytes,
            launch_seconds: self.launch_seconds,
            monitor_seconds: self.monitor_seconds,
            liveness_seconds: self.liveness_seconds,
            rate_seconds: self.rate_seconds,
            write_megabytes: self.write_megabytes,
            appliers: self.appliers,
            loaders: self.loaders,
            row_limit: self.most_rows,
            skyline: self.skyline,
            range_files: self.range_files,
            log_files: self.log_files,
            insertions: self.insertions,
        }
    }

    pub fn loader(&self) -> loader::Knobs {
        loader::Knobs {
            role: self.role,
            message_bytes: self.message_bytes,
            sample_bytes: self.sample_bytes,
            schedule_seconds: self.schedule_seconds,
            sending_batches: self.sending_batches,
            loading_files: self.loading_files,
            sending_files: self.sending_files,
            future_sends: self.future_sends,
            loads_per_round: self.loads_per_round,
            scrutiny: self.scrutiny,
        }
    }

    pub fn applier(&self) -> applier::Knobs {
        applier::Knobs {
            role: self.role,
            transaction_bytes: self.transaction_bytes,
            transaction_clears: self.transaction_clears,
            transaction_retries: self.transaction_retries,
            transaction_delay_seconds: self.transaction_delay,
            fetched_keys: self.fetched_keys,
            initial_write_megabytes: self.write_megabytes / self.appliers as f64,
            atomic_weight: self.atomic_weight,
            traced_requests: self.traced_requests,
            longest_value: self.longest_value,
            persistence: self.persistence,
        }
    }
}
