use std::rc::Rc;

use bytes::Bytes;
use crustacean_backup::{
    container::{place::RelativePaths, shelf},
    database::Privilege,
    file::{
        cleaning::CleaningKnobs,
        depot::{ACCESS, Knobs},
    },
    layers::publishing::Rhythm,
    replica::mirror::ReplicaKnobs,
    subspace::Subspace,
    task_bucket::{
        bucket::{Access, Bucket, Limits, Urgency},
        milestone::Milestones,
        task::Priority,
    },
    tool::{files::converting::ConvertKnobs, office::OfficeKnobs},
};
use crustacean_native_web::{network::WIRE_KNOBS, store::DEFAULTS};
use crustacean_web::{
    blob::{address::Signature, endpoint::StoreKnobs, knobs::Knob},
    connection::{PartialContent, Verbosity, WireKnobs},
};

use crate::knobs::Chosen;

const PROTOCOL: u64 = 0x0FDB_00B0_7300_0000;
const MEBIBYTE: i64 = 1 << 20;
const LARGEST_VALUE: i64 = 100_000;
const LARGEST_SYSTEM_KEY: i64 = 30_000;
const FILE_SPACE: &[u8] = b"\xff\x02/backup-agent/";
const REPLICA_SPACE: &[u8] = b"\xff\x02/db-backup-agent/";
const TASKS: &[u8] = b"tasks";
const FUTURES: &[u8] = b"futures";

pub struct Tuning {
    pub read_limit: i32,
    pub row_limit: usize,
    pub written_block: i64,
    pub relative_paths: RelativePaths,
    pub tasks: Limits,
    pub files: Knobs,
    pub replicas: ReplicaKnobs,
    pub office: OfficeKnobs,
    pub shelf: shelf::Knobs,
    pub conversion: ConvertKnobs,
    pub store: Rc<StoreKnobs>,
    pub wire: Rc<WireKnobs>,
}

fn wire(chosen: &Chosen) -> WireKnobs {
    let usual = WIRE_KNOBS.clone();
    let checked = "http_response_skip_verify_checksum_for_partial_content";
    WireKnobs {
        read_bytes: chosen.whole("http_read_size", usual.read_bytes as i64) as usize,
        send_bytes: chosen.whole("http_send_size", usual.send_bytes as i64) as usize,
        connect_tries: chosen.whole("restclient_connect_tries", usual.connect_tries),
        verbosity: Verbosity::from(chosen.whole("http_verbose_level", 0) as i32),
        partial_content: match chosen.whole(checked, 0) {
            0 => PartialContent::Checked,
            _ => PartialContent::Trusted,
        },
        request_id: chosen.text("http_request_id_header"),
    }
}

fn store(chosen: &Chosen, tasks_per_agent: i64) -> StoreKnobs {
    let uploads = chosen.whole("blobstore_concurrent_uploads", 2 * tasks_per_agent);
    let lists = chosen.whole("blobstore_concurrent_lists", 20);
    let requests = chosen.whole("blobstore_concurrent_requests", uploads + lists + 5);
    let named = [
        (Knob::ConnectTries, "connect_tries"),
        (Knob::ConnectTimeout, "connect_timeout"),
        (Knob::MaxConnectionLife, "max_connection_life"),
        (Knob::RequestTries, "request_tries"),
        (Knob::RequestTimeoutMin, "request_timeout_min"),
        (Knob::RequestsPerSecond, "requests_per_second"),
        (Knob::ListRequestsPerSecond, "list_requests_per_second"),
        (Knob::WriteRequestsPerSecond, "write_requests_per_second"),
        (Knob::ReadRequestsPerSecond, "read_requests_per_second"),
        (Knob::DeleteRequestsPerSecond, "delete_requests_per_second"),
        (Knob::MultipartMaxPartSize, "multipart_max_part_size"),
        (Knob::MultipartMinPartSize, "multipart_min_part_size"),
        (Knob::ConcurrentReadsPerFile, "concurrent_reads_per_file"),
        (Knob::ConcurrentWritesPerFile, "concurrent_writes_per_file"),
        (Knob::EnableReadCache, "enable_read_cache"),
        (Knob::ReadBlockSize, "read_block_size"),
        (Knob::ReadAheadBlocks, "read_ahead_blocks"),
        (Knob::ReadCacheBlocksPerFile, "read_cache_blocks_per_file"),
        (Knob::MaxSendBytesPerSecond, "max_send_bytes_per_second"),
        (Knob::MaxRecvBytesPerSecond, "max_recv_bytes_per_second"),
        (Knob::GlobalConnectionPool, "global_connection_pool"),
        (Knob::MaxDelayRetryableError, "max_delay_retryable_error"),
        (
            Knob::MaxDelayConnectionFailed,
            "max_delay_connection_failed",
        ),
    ];
    let defaults = DEFAULTS
        .with(Knob::ConcurrentUploads, uploads as i32)
        .with(Knob::ConcurrentLists, lists as i32)
        .with(Knob::ConcurrentRequests, requests as i32);
    let defaults = named.into_iter().fold(defaults, |knobs, (knob, name)| {
        let usual = i64::from(knobs[knob]);
        let value = chosen.whole(&format!("blobstore_{name}"), usual);
        knobs.with(knob, value as i32)
    });
    StoreKnobs {
        defaults,
        signature: match chosen.whole("http_request_aws_v4_header", 1) {
            0 => Signature::Second,
            _ => Signature::Fourth,
        },
        encryption: String::from_utf8_lossy(&chosen.text("blobstore_encryption_type")).into(),
        deletions: requests as usize,
    }
}

impl From<&Chosen> for Tuning {
    fn from(chosen: &Chosen) -> Self {
        let whole = |name, usual| chosen.whole(name, usual);
        let real = |name, usual| chosen.real(name, usual);
        let versions_per_second = whole("core_versionspersecond", 1_000_000);
        let per_second = versions_per_second as f64;
        let block_versions = whole("log_range_block_size", versions_per_second);
        let many = whole("too_many", 1_000_000);
        let priority = whole("taskbucket_max_priority", 1) as u32;
        let timeout = whole("taskbucket_timeout_versions", 60 * versions_per_second);
        let lock_bytes = whole("backup_lock_bytes", 100_000_000);
        let range_seconds = real("backup_range_timeout", timeout as f64 / per_second / 2.0);
        let log_blocks = whole("backup_max_log_ranges", 21);
        let log_block_bytes = whole("backup_logfile_block_size", MEBIBYTE);
        let prefetched = whole("copy_log_prefetch_blocks", 3);
        let tasks_per_agent = whole("backup_tasks_per_agent", 10);
        let shard_tasks = whole("backup_shard_task_limit", 1000);
        let spin_seconds = real("prevent_fast_spin_delay", 0.01);
        Self {
            read_limit: whole("backup_get_range_limit_bytes", 1_000_000) as i32,
            row_limit: many as usize,
            written_block: whole("backup_local_file_write_block", MEBIBYTE),
            relative_paths: match whole("backup_container_local_allow_relative_path", 0) {
                0 => RelativePaths::Refused,
                _ => RelativePaths::Allowed,
            },
            tasks: Limits {
                highest_priority: Priority(priority),
                timeout_versions: timeout as u32,
                timeout_check_odds: real("taskbucket_check_timeout_chance", 0.02),
                timeout_jitter_offset: real("taskbucket_timeout_jitter_offset", 0.9),
                timeout_jitter_range: real("taskbucket_timeout_jitter_range", 0.2),
                activity_check_seconds: real("taskbucket_check_active_delay", 0.5),
                activity_checks: whole("taskbucket_check_active_amount", 10) as _,
                requeued_keys: whole("taskbucket_max_task_keys", 1000) as _,
                versions_per_second,
            },
            files: Knobs {
                versions_per_second,
                poll_versions_per_second: versions_per_second,
                least_wait_seconds: real("backup_range_minwait", (range_seconds / 2.0).max(1.0)),
                block_versions,
                row_limit: many,
                lock_bytes,
                row_bytes: LARGEST_VALUE + LARGEST_SYSTEM_KEY,
                shard_tasks: shard_tasks as _,
                log_blocks: log_blocks as _,
                range_file_block_bytes: whole("backup_rangefile_block_size", MEBIBYTE),
                log_file_block_bytes: log_block_bytes,
                dispatched_tasks: whole("backup_dispatch_addtask_size", 50) as _,
                dispatch_seconds: whole("backup_snapshot_dispatch_interval_sec", 600),
                poll_seconds: whole("backup_poll_progress_seconds", 10),
                restore_tasks: whole("restore_dispatch_addtask_size", 150) as _,
                restore_batch: whole("restore_dispatch_batch_size", 30_000) as _,
                restore_write_bytes: whole("restore_write_tx_size", 256 << 10) as _,
                restore_ranges: whole("restore_ranges_read_batch", 10_000) as _,
                spin_seconds,
                highest_priority: priority,
            },
            replicas: ReplicaKnobs {
                range_seconds,
                copy_seconds: real("copy_log_task_duration_nanos", 1e10),
                spin_seconds,
                error_seconds: real("backup_error_delay", 10.0),
                lock_bytes,
                shard_tasks: shard_tasks as _,
                batch_bytes: whole("backup_log_write_batch_max_size", 1_000_000) as _,
                crowded_ranges: whole("backup_map_key_lower_limit", 10_000) as _,
                overcrowded_ranges: whole("backup_map_key_upper_limit", 100_000) as _,
                block_versions: whole("backup_block_size", block_versions / 10),
                hashed_versions: block_versions,
                copied_block_versions: whole("copy_log_block_size", block_versions),
                copied_blocks: whole("copy_log_blocks_per_task", 1000) as _,
                extra_blocks: 0,
                prefetched_blocks: prefetched as _,
                read_ahead_bytes: whole("copy_log_read_ahead_bytes", lock_bytes / prefetched) as _,
                copy_tasks: whole("backup_copy_tasks", 90) as _,
                delay_versions: whole("backup_version_delay", 5 * versions_per_second),
                versions_per_second,
                row_limit: many,
                highest_priority: priority,
            },
            office: OfficeKnobs {
                interval_seconds: whole("backup_default_snapshot_interval_sec", 10 * 24 * 3600),
                versions_per_second,
                tasks: tasks_per_agent,
                spin_seconds,
                rhythm: Rhythm {
                    seconds: real("backup_status_delay", 40.0),
                    jitter: real("backup_status_jitter", 0.05),
                    polls_per_second: real("backup_aggregate_poll_rate", 2.0),
                    review_seconds: real("backup_aggregate_poll_rate_update_interval", 60.0),
                },
                cleaning: CleaningKnobs {
                    least_seconds: real("min_cleanup_seconds", 3600.0),
                    versions_per_second,
                    versions_per_hash: block_versions,
                    rows: many,
                },
            },
            shelf: shelf::Knobs {
                longest_log: log_blocks * block_versions,
                concurrent_deletions: whole("backup_concurrent_deletes", 100) as _,
            },
            conversion: ConvertKnobs {
                protocol: PROTOCOL,
                chunk_bytes: whole("mutation_block_size", 10_000),
                versions_per_hash: block_versions,
                block_bytes: log_block_bytes as i32,
            },
            store: Rc::new(store(chosen, tasks_per_agent)),
            wire: Rc::new(wire(chosen)),
        }
    }
}

impl Default for Tuning {
    fn default() -> Self {
        Self::from(&Chosen::default())
    }
}

fn access() -> Access {
    Access(Vec::<Privilege>::from(ACCESS))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Space {
    Files,
    Replicas,
}

impl Space {
    fn part(self, name: &'static [u8]) -> Subspace {
        let space = match self {
            Self::Files => FILE_SPACE,
            Self::Replicas => REPLICA_SPACE,
        };
        Subspace::starting_with(Bytes::from_static(space)).within(name)
    }

    pub fn bucket(self, tuning: &Tuning) -> Bucket {
        Bucket {
            space: self.part(TASKS),
            access: access(),
            urgency: Urgency::Usual,
            limits: tuning.tasks,
        }
    }

    pub fn milestones(self) -> Milestones {
        Milestones {
            space: self.part(FUTURES),
            access: access(),
        }
    }
}
