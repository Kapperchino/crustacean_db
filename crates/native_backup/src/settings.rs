use bytes::Bytes;
use crustacean_backup::{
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
    tool::office::OfficeKnobs,
};

const VERSIONS_PER_SECOND: i64 = 1_000_000;
const MANY: i64 = 1_000_000;
const MEBIBYTE: i64 = 1 << 20;
const LARGEST_VALUE: i64 = 100_000;
const LARGEST_SYSTEM_KEY: i64 = 30_000;
const SPIN_SECONDS: f64 = 0.01;
const HIGHEST_PRIORITY: u32 = 1;
const FILE_SPACE: &[u8] = b"\xff\x02/backup-agent/";
const REPLICA_SPACE: &[u8] = b"\xff\x02/db-backup-agent/";
const TASKS: &[u8] = b"tasks";
const FUTURES: &[u8] = b"futures";

pub const READ_LIMIT: i32 = 1_000_000;
pub const ROW_LIMIT: usize = MANY as usize;

pub const TASK_LIMITS: Limits = Limits {
    highest_priority: Priority(HIGHEST_PRIORITY),
    timeout_versions: 60 * VERSIONS_PER_SECOND as u32,
    timeout_check_odds: 0.02,
    timeout_jitter_offset: 0.9,
    timeout_jitter_range: 0.2,
    activity_check_seconds: 0.5,
    activity_checks: 10,
    requeued_keys: 1000,
    versions_per_second: VERSIONS_PER_SECOND,
};

pub const FILES: Knobs = Knobs {
    versions_per_second: VERSIONS_PER_SECOND,
    poll_versions_per_second: VERSIONS_PER_SECOND,
    least_wait_seconds: 15.0,
    block_versions: VERSIONS_PER_SECOND,
    row_limit: MANY,
    lock_bytes: 100_000_000,
    row_bytes: LARGEST_VALUE + LARGEST_SYSTEM_KEY,
    shard_tasks: 1000,
    log_blocks: 21,
    range_file_block_bytes: MEBIBYTE,
    log_file_block_bytes: MEBIBYTE,
    dispatched_tasks: 50,
    dispatch_seconds: 600,
    poll_seconds: 10,
    restore_tasks: 150,
    restore_batch: 30_000,
    restore_write_bytes: 256 << 10,
    restore_ranges: 10_000,
    spin_seconds: SPIN_SECONDS,
    highest_priority: HIGHEST_PRIORITY,
};

pub const REPLICAS: ReplicaKnobs = ReplicaKnobs {
    range_seconds: 30.0,
    copy_seconds: 1e10,
    spin_seconds: SPIN_SECONDS,
    error_seconds: 10.0,
    lock_bytes: 100_000_000,
    shard_tasks: 1000,
    batch_bytes: 1_000_000,
    crowded_ranges: 10_000,
    overcrowded_ranges: 100_000,
    block_versions: VERSIONS_PER_SECOND / 10,
    hashed_versions: VERSIONS_PER_SECOND,
    copied_block_versions: VERSIONS_PER_SECOND,
    copied_blocks: 1000,
    extra_blocks: 0,
    prefetched_blocks: 3,
    read_ahead_bytes: 100_000_000 / 3,
    copy_tasks: 90,
    delay_versions: 5 * VERSIONS_PER_SECOND,
    versions_per_second: VERSIONS_PER_SECOND,
    row_limit: MANY,
    highest_priority: HIGHEST_PRIORITY,
};

pub const OFFICE: OfficeKnobs = OfficeKnobs {
    interval_seconds: 10 * 24 * 3600,
    versions_per_second: VERSIONS_PER_SECOND,
    tasks: 10,
    spin_seconds: SPIN_SECONDS,
    rhythm: Rhythm {
        seconds: 40.0,
        jitter: 0.05,
        polls_per_second: 2.0,
        review_seconds: 60.0,
    },
    cleaning: CleaningKnobs {
        least_seconds: 3600.0,
        versions_per_second: VERSIONS_PER_SECOND,
        versions_per_hash: VERSIONS_PER_SECOND,
        rows: MANY,
    },
};

fn access() -> Access {
    Access(Vec::<Privilege>::from(ACCESS))
}

fn part(space: &'static [u8], name: &'static [u8]) -> Subspace {
    Subspace::starting_with(Bytes::from_static(space)).within(name)
}

fn bucket(space: &'static [u8]) -> Bucket {
    Bucket {
        space: part(space, TASKS),
        access: access(),
        urgency: Urgency::Usual,
        limits: TASK_LIMITS,
    }
}

fn milestones(space: &'static [u8]) -> Milestones {
    Milestones {
        space: part(space, FUTURES),
        access: access(),
    }
}

pub fn file_bucket() -> Bucket {
    bucket(FILE_SPACE)
}

pub fn file_milestones() -> Milestones {
    milestones(FILE_SPACE)
}

pub fn replica_bucket() -> Bucket {
    bucket(REPLICA_SPACE)
}

pub fn replica_milestones() -> Milestones {
    milestones(REPLICA_SPACE)
}
