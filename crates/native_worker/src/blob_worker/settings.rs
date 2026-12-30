use bytes::Bytes;
use crustacean_backup::tool::settings::system_ranges;
use crustacean_blob::{
    amplification::{Adjustment, Tuning},
    container::Filter,
    merging::Limits,
};
use crustacean_granules::{
    depot::Upload,
    manager::{service as management, world as manager},
    manifest,
    migrating::Rhythm,
    paging::PageRows,
    records::Sizing,
    regions::Portion,
    tenants::Source,
    worker::{
        service::{Offer, Start},
        world::{EarlyStop, Knobs as WorkerKnobs, Switch},
    },
};
use crustacean_knobs::{book::Knobs, knob::Knob, table};

#[derive(Clone, Debug, PartialEq)]
pub struct BlobSettings {
    pub location: Bytes,
    pub source: Source,
    pub initial_snapshots: i64,
    pub truncated_offset: i32,
    pub truncated_splits: Switch,
    pub full_share: f64,
    pub knobs: WorkerKnobs,
    pub written_per_ksec: i64,
    pub merge_checks: i64,
    pub merge_fanin: usize,
    pub longest_value: usize,
    pub many: usize,
    pub rejoin_seconds: f64,
    pub range_log: Switch,
    pub backoff: Backoff,
    pub listing_spacing: f64,
    pub debounce: f64,
    pub recruiting_delay: f64,
    pub checking: Switch,
    pub check_timeout: f64,
    pub check_spacing: f64,
    pub dumping: Switch,
    pub dump_spacing: f64,
    pub log_retention: f64,
    pub logs: Bytes,
    pub manifests: Bytes,
    pub manifest_bytes: i64,
    pub kept_manifests: usize,
    pub rhythm: Rhythm,
}

pub struct Migration {
    pub rhythm: Rhythm,
    pub logs: Bytes,
    pub manifests: manifest::Knobs,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Backoff {
    pub first: f64,
    pub longest: f64,
    pub growth: f64,
}

fn text(knobs: &Knobs, knob: &Knob<&'static str>) -> Bytes {
    knobs.text(knob).into()
}

fn switch(knobs: &Knobs, knob: &Knob<bool>) -> Switch {
    match knobs.get(knob) {
        true => Switch::On,
        false => Switch::Off,
    }
}

fn worker(knobs: &Knobs) -> WorkerKnobs {
    let is_exact = knobs.get(&table::BG_KEY_TUPLE_TRUNCATE_OFFSET) == 0
        || knobs.get(&table::BG_ENABLE_SPLIT_TRUNCATED);
    WorkerKnobs {
        tuning: Tuning {
            compaction_bytes: knobs.get(&table::BG_DELTA_BYTES_BEFORE_COMPACT) as i32,
            snapshot_bytes: knobs.get(&table::BG_SNAPSHOT_FILE_TARGET_BYTES) as i32,
            least_share: knobs.get(&table::BG_DYNAMIC_WRITE_AMP_MIN_FACTOR),
            decrease: knobs.get(&table::BG_DYNAMIC_WRITE_AMP_DECREASE_FACTOR),
            adjustment: match knobs.get(&table::BG_ENABLE_DYNAMIC_WRITE_AMP) {
                true => Adjustment::Dynamic,
                false => Adjustment::Fixed,
            },
        },
        delta_file_bytes: knobs.get(&table::BG_DELTA_FILE_TARGET_BYTES),
        delta_chunk_bytes: knobs.get(&table::BG_DELTA_FILE_TARGET_CHUNK_BYTES) as usize,
        snapshot_file_bytes: knobs.get(&table::BG_SNAPSHOT_FILE_TARGET_BYTES),
        snapshot_chunk_bytes: knobs.get(&table::BG_SNAPSHOT_FILE_TARGET_CHUNK_BYTES) as usize,
        filter: knobs
            .get(&table::ENABLE_BLOB_GRANULE_COMPRESSION)
            .then_some(Filter::Copy),
        upload: match knobs.get(&table::BG_WRITE_MULTIPART) {
            true => Upload::InParts,
            false => Upload::Whole,
        },
        sizing: match knobs.get(&table::ENABLE_BLOB_GRANULE_FILE_LOGICAL_SIZE) {
            true => Sizing::Logical,
            false => Sizing::Stored,
        },
        early_stop: match is_exact {
            true => EarlyStop::Allowed,
            false => EarlyStop::Forbidden,
        },
        resnapshot_budget: knobs.get(&table::BLOB_WORKER_RESNAPSHOT_BUDGET_BYTES),
        delta_budget: knobs.get(&table::BLOB_WORKER_DELTA_WRITE_BUDGET_BYTES),
        hot_versions: knobs.get(&table::BG_HOT_SNAPSHOT_VERSIONS),
        merging: switch(knobs, &table::BG_ENABLE_MERGING),
        merge_delay: knobs.get(&table::BG_MERGE_CANDIDATE_DELAY_SECONDS) as f64,
        merge_threshold: knobs.get(&table::BG_MERGE_CANDIDATE_THRESHOLD_SECONDS) as f64,
        least_shard_writes: knobs.get(&table::SHARD_MIN_BYTES_PER_KSEC),
        spin_delay: knobs.get(&table::PREVENT_FAST_SPIN_DELAY),
        split_fanout: knobs.get(&table::BG_MAX_SPLIT_FANOUT) as usize,
        life_versions: knobs.get(&table::MAX_READ_TRANSACTION_LIFE_VERSIONS),
        flush_cleanup_delay: knobs.get(&table::BLOB_WORKER_FORCE_FLUSH_CLEANUP_DELAY),
        read_driven: switch(knobs, &table::BG_ENABLE_READ_DRIVEN_COMPACTION),
        read_factor: knobs.get(&table::BG_RDC_READ_FACTOR),
        read_driven_parallelism: knobs.get(&table::BLOB_WORKER_RDC_PARALLELISM) as usize,
        grv_spacing: knobs.get(&table::BLOB_WORKER_GRV_HISTORY_MIN_VERSION_GRANULARITY),
        grv_history: knobs.get(&table::BLOB_WORKER_GRV_HISTORY_MAX_SIZE) as usize,
        grv_idle: knobs.get(&table::BLOB_WORKER_EMPTY_GRV_INTERVAL),
        grv_batching: knobs.get(&table::BLOB_WORKER_BATCH_GRV_INTERVAL),
        request_timeout: knobs.get(&table::BLOB_WORKER_REQUEST_TIMEOUT),
        feed_lag: knobs.get(&table::TARGET_BW_LAG_UPDATE)
            * knobs.get(&table::SERVER_VERSIONS_PER_SECOND) as f64,
        rejecting: switch(knobs, &table::BLOB_WORKER_DO_REJECT_WHEN_FULL),
        full_memory: 0,
        restore_page: knobs.get(&table::BLOB_MANIFEST_RW_ROWS) as i32,
        disks: Switch::Off,
        most_tenants: knobs.get(&table::MAX_TENANTS_PER_CLUSTER) as usize,
    }
}

impl From<&Knobs> for BlobSettings {
    fn from(knobs: &Knobs) -> Self {
        Self {
            location: text(knobs, &table::BG_URL),
            source: match knobs.text(&table::BG_METADATA_SOURCE).as_str() {
                "tenant" => Source::Tenant,
                _ => Source::Shared,
            },
            initial_snapshots: knobs.get(&table::BLOB_WORKER_INITIAL_SNAPSHOT_PARALLELISM),
            truncated_offset: knobs.get(&table::BG_KEY_TUPLE_TRUNCATE_OFFSET) as i32,
            truncated_splits: switch(knobs, &table::BG_ENABLE_SPLIT_TRUNCATED),
            full_share: knobs.get(&table::BLOB_WORKER_REJECT_WHEN_FULL_THRESHOLD),
            knobs: worker(knobs),
            written_per_ksec: knobs.get(&table::SHARD_SPLIT_BYTES_PER_KSEC),
            merge_checks: knobs.get(&table::BLOB_MANAGER_CONCURRENT_MERGE_CHECKS),
            merge_fanin: knobs.get(&table::BG_MAX_MERGE_FANIN) as usize,
            longest_value: knobs.get(&table::VALUE_SIZE_LIMIT) as usize,
            many: knobs.get(&table::TOO_MANY) as usize,
            rejoin_seconds: knobs.get(&table::BLOB_WORKER_REJOIN_TIME),
            range_log: switch(knobs, &table::BG_USE_BLOB_RANGE_CHANGE_LOG),
            backoff: Backoff {
                first: knobs.get(&table::BLOB_MANAGER_STATUS_EXP_BACKOFF_MIN),
                longest: knobs.get(&table::BLOB_MANAGER_STATUS_EXP_BACKOFF_MAX),
                growth: knobs.get(&table::BLOB_MANAGER_STATUS_EXP_BACKOFF_EXPONENT),
            },
            listing_spacing: knobs.get(&table::BLOB_WORKERLIST_FETCH_INTERVAL),
            debounce: knobs.get(&table::DEBOUNCE_RECRUITING_DELAY),
            recruiting_delay: knobs.get(&table::STORAGE_RECRUITMENT_DELAY),
            checking: match knobs.get(&table::BG_CONSISTENCY_CHECK_ENABLED) {
                0 => Switch::Off,
                _ => Switch::On,
            },
            check_timeout: knobs.get(&table::BGCC_TIMEOUT),
            check_spacing: knobs.get(&table::BGCC_MIN_INTERVAL),
            dumping: switch(knobs, &table::BLOB_MANIFEST_BACKUP),
            dump_spacing: knobs.get(&table::BLOB_MANIFEST_BACKUP_INTERVAL),
            log_retention: knobs.get(&table::BLOB_RESTORE_MLOGS_RETENTION_SECS) as f64,
            logs: text(knobs, &table::BLOB_RESTORE_MLOGS_URL),
            manifests: text(knobs, &table::BLOB_RESTORE_MANIFEST_URL),
            manifest_bytes: knobs.get(&table::BLOB_RESTORE_MANIFEST_FILE_MAX_SIZE),
            kept_manifests: knobs.get(&table::BLOB_RESTORE_MANIFEST_RETENTION_MAX) as usize,
            rhythm: Rhythm {
                check: knobs.get(&table::BLOB_MIGRATOR_CHECK_INTERVAL),
                retries: knobs.get(&table::BLOB_MIGRATOR_ERROR_RETRIES) as i32,
                most_splits: knobs.get(&table::SPLIT_METRICS_MAX_ROWS) as usize,
                portion: Portion {
                    rows: knobs.get(&table::KRM_GET_RANGE_LIMIT) as i32,
                    bytes: Some(knobs.get(&table::KRM_GET_RANGE_LIMIT_BYTES) as i32),
                },
            },
        }
    }
}

impl BlobSettings {
    pub fn offer(&self, memory: u64) -> Offer {
        Offer {
            start: Start::Recruited,
            source: self.source,
            location: self.location.to_vec(),
            knobs: WorkerKnobs {
                full_memory: (self.full_share * memory as f64) as i64,
                ..self.knobs
            },
        }
    }

    fn manifests(&self) -> manifest::Knobs {
        manifest::Knobs {
            page: PageRows(self.knobs.restore_page),
            file_bytes: self.manifest_bytes,
            chunk_bytes: self.knobs.snapshot_chunk_bytes,
            kept: self.kept_manifests,
            location: self.manifests.clone(),
        }
    }

    pub fn migration(&self) -> Migration {
        Migration {
            rhythm: self.rhythm,
            logs: self.logs.clone(),
            manifests: self.manifests(),
        }
    }

    pub fn management(&self, epoch: i64) -> management::Offer {
        let knobs = &self.knobs;
        management::Offer {
            epoch,
            source: self.source,
            knobs: manager::Knobs {
                snapshot_bytes: knobs.snapshot_file_bytes,
                written_per_ksec: self.written_per_ksec,
                least_written_per_ksec: knobs.least_shard_writes,
                truncated_elements: self.truncated_offset.max(0) as usize,
                splitting_truncated: self.truncated_splits,
                split_fanout: knobs.split_fanout,
                merging: knobs.merging,
                merge_delay: knobs.merge_delay,
                merge_checks: self.merge_checks,
                merge_limits: Limits {
                    granules: self.merge_fanin,
                    key_bytes: self.longest_value / 2,
                    granule_bytes: knobs.snapshot_file_bytes,
                    written_per_ksec: knobs.least_shard_writes,
                },
                range_log: self.range_log,
                life_versions: knobs.life_versions,
                many: self.many,
                most_tenants: knobs.most_tenants,
                disks: knobs.disks,
                rejoin_seconds: self.rejoin_seconds,
                first_backoff: self.backoff.first,
                longest_backoff: self.backoff.longest,
                backoff_growth: self.backoff.growth,
                listing_spacing: self.listing_spacing,
                debounce: self.debounce,
                recruiting_delay: self.recruiting_delay,
                spin_delay: knobs.spin_delay,
                checking: self.checking,
                check_timeout: self.check_timeout,
                check_spacing: self.check_spacing,
                dump_spacing: self.dump_spacing,
                log_retention: self.log_retention,
                location: self.location.clone(),
                manifests: self.manifests(),
                logs: self.logs.clone(),
                system: system_ranges().into(),
            },
        }
    }

    pub fn reply_bytes(&self) -> i32 {
        (self.knobs.delta_file_bytes / 4) as i32
    }
}
