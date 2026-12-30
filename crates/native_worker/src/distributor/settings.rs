use crustacean_knobs::{book::Knobs, table};
use crustacean_runtime::fault::Fault;
use crustacean_shard_movement::{
    distributor::realm::RealmRules, mover::MoveRules, placement::Naming, scrub::office::ScrubRules,
    snapshot::studio::SnapshotRules, tuning::Switch,
};
use crustacean_shard_teams::{
    chooser::Rules,
    figures::SpaceRules,
    metering::{LagRule, QueueRelief, QueueRule, Rhythm},
    portrait::Pose,
    thinning::Pace,
    tracker::{Answer, Priorities},
    upkeep::Tolerance,
    vitals::Vacancy,
    wiggle::Tempo,
};
use crustacean_wire::greeting::ProtocolVersion;

use super::orders::Ranking;

pub fn switch(is_on: bool) -> Switch {
    match is_on {
        true => Switch::On,
        false => Switch::Off,
    }
}

#[derive(Clone, Copy, Debug)]
pub struct TeamGoals {
    pub desired_per_server: usize,
    pub most_per_server: usize,
    pub attempts: usize,
    pub overlap_penalty: i64,
    pub relief: i32,
    pub least_replicas: usize,
}

#[derive(Clone, Copy, Debug)]
pub struct Hiring {
    pub retry: f64,
    pub twin_patience: f64,
    pub twin_check: f64,
    pub idle: f64,
    pub spin: f64,
}

#[derive(Clone, Copy, Debug)]
pub struct Delays {
    pub first_reaction: f64,
    pub failure_reaction: f64,
    pub check: f64,
    pub absence: f64,
    pub announcement: f64,
    pub pivots: f64,
    pub large_team: f64,
    pub none_healthy: f64,
    pub server_list: f64,
    pub metrics_reset: f64,
    pub readiness: f64,
    pub heartbeat: f64,
    pub wrong_replicas: f64,
    pub lament: f64,
    pub wrong_stores: f64,
    pub logging: f64,
}

pub struct Settings {
    pub ranking: Ranking,
    pub priorities: Priorities,
    pub moves: MoveRules,
    pub parallel_moves: i64,
    pub empty_read_penalty: i64,
    pub versions_per_second: f64,
    pub space: SpaceRules,
    pub choice: Rules,
    pub goals: TeamGoals,
    pub pace: Pace,
    pub pose: Pose,
    pub lags: LagRule,
    pub queues: QueueRule,
    pub relief: QueueRelief,
    pub rhythm: Rhythm,
    pub vacancy: Vacancy,
    pub tempo: Tempo,
    pub least_wiggle_room: f64,
    pub least_wiggle_age: f64,
    pub cleaned_large_teams: i32,
    pub hiring: Hiring,
    pub delays: Delays,
    pub realm: RealmRules,
    pub audits: ScrubRules,
    pub snapshots: SnapshotRules,
}

fn priorities(knobs: &Knobs) -> Priorities {
    let priority = |knob| knobs.get(knob) as i32;
    Priorities {
        healthy: priority(&table::PRIORITY_TEAM_HEALTHY),
        wiggling: priority(&table::PRIORITY_PERPETUAL_STORAGE_WIGGLE),
        undesired: priority(&table::PRIORITY_TEAM_CONTAINS_UNDESIRED_SERVER),
        redundant: priority(&table::PRIORITY_TEAM_REDUNDANT),
        populate_region: priority(&table::PRIORITY_POPULATE_REGION),
        unhealthy: priority(&table::PRIORITY_TEAM_UNHEALTHY),
        two_left: priority(&table::PRIORITY_TEAM_2_LEFT),
        one_left: priority(&table::PRIORITY_TEAM_1_LEFT),
        failed: priority(&table::PRIORITY_TEAM_FAILED),
        none_left: priority(&table::PRIORITY_TEAM_0_LEFT),
    }
}

fn moves(knobs: &Knobs) -> MoveRules {
    let number = |knob| knobs.get(knob) as i32;
    MoveRules {
        naming: Naming::Servers,
        range_rows: number(&table::MOVE_KEYS_KRM_LIMIT),
        range_bytes: number(&table::MOVE_KEYS_KRM_LIMIT_BYTES),
        shard_rows: number(&table::MOVE_SHARD_KRM_ROW_LIMIT),
        shard_bytes: number(&table::MOVE_SHARD_KRM_BYTE_LIMIT),
        audit_rows: number(&table::KRM_GET_RANGE_LIMIT),
        audit_bytes: number(&table::KRM_GET_RANGE_LIMIT_BYTES),
        audit_retries: number(&table::AUDIT_DATAMOVE_POST_CHECK_RETRY_COUNT_MAX),
        audits_before: switch(knobs.get(&table::AUDIT_DATAMOVE_PRE_CHECK)),
        audits_after: switch(knobs.get(&table::AUDIT_DATAMOVE_POST_CHECK)),
        encoded_locations: Switch::Off,
        added_sources: knobs.get(&table::MAX_ADDED_SOURCES_MULTIPLIER),
        ready_pause: knobs.get(&table::SHARD_READY_DELAY),
        ready_timeout: knobs.get(&table::SERVER_READY_QUORUM_TIMEOUT),
        twin_patience: knobs.get(&table::DD_WAIT_TSS_DATA_MOVE_DELAY),
        removal_pause: knobs.get(&table::REMOVE_RETRY_DELAY),
        tag_skips: number(&table::MAX_SKIP_TAGS),
        mirrored_twins: Switch::Off,
        source_rows: number(&table::DD_QUEUE_MAX_KEY_SERVERS),
        enabled_pause: knobs.get(&table::DD_ENABLED_CHECK_DELAY),
        lease_pause: knobs.get(&table::MOVEKEYS_LOCK_POLLING_DELAY),
        move_severity: number(&table::PHYSICAL_SHARD_MOVE_LOG_SEVERITY),
    }
}

fn space(knobs: &Knobs) -> SpaceRules {
    SpaceRules {
        cutoff: knobs.get(&table::AVAILABLE_SPACE_RATIO_CUTOFF),
        target: knobs.get(&table::TARGET_AVAILABLE_SPACE_RATIO),
        least_ratio: knobs.get(&table::MIN_AVAILABLE_SPACE_RATIO),
        buffer: knobs.get(&table::MIN_AVAILABLE_SPACE_RATIO_SAFETY_BUFFER),
        least_space: knobs.get(&table::MIN_AVAILABLE_SPACE),
    }
}

fn choice(knobs: &Knobs) -> Rules {
    Rules {
        space: space(knobs),
        space_pivot: knobs.get(&table::AVAILABLE_SPACE_PIVOT_RATIO),
        cpu_pivot: knobs.get(&table::CPU_PIVOT_RATIO),
        most_cpu: knobs.get(&table::MAX_DEST_CPU_PERCENT),
        queue_percentile: knobs.get(&table::DD_LONG_STORAGE_QUEUE_TEAM_MAJORITY_PERCENTILE),
        options: knobs.get(&table::BEST_TEAM_OPTION_COUNT) as usize,
        tries: knobs.get(&table::BEST_TEAM_MAX_TEAM_TRIES) as usize,
        most_shards: knobs.get(&table::DESIRED_MAX_SHARDS_PER_TEAM) as usize,
    }
}

fn goals(knobs: &Knobs) -> TeamGoals {
    TeamGoals {
        desired_per_server: knobs.get(&table::DESIRED_TEAMS_PER_SERVER) as usize,
        most_per_server: knobs.get(&table::MAX_TEAMS_PER_SERVER) as usize,
        attempts: knobs.get(&table::BEST_OF_AMT) as usize,
        overlap_penalty: knobs.get(&table::DD_OVERLAP_PENALTY),
        relief: knobs.get(&table::DD_BUILD_EXTRA_TEAMS_OVERRIDE).max(0) as i32,
        least_replicas: knobs.get(&table::DD_EXCLUDE_MIN_REPLICAS).max(0) as usize,
    }
}

fn pace(knobs: &Knobs) -> Pace {
    Pace {
        machine_delay: knobs.get(&table::TR_REMOVE_MACHINE_TEAM_DELAY),
        server_delay: knobs.get(&table::TR_REMOVE_SERVER_TEAM_DELAY),
        calm_delay: knobs.get(&table::TR_REMOVE_SERVER_TEAM_EXTRA_DELAY),
        stall_check: knobs.get(&table::DD_STALL_CHECK_DELAY),
        low_space_delay: knobs.get(&table::TR_LOW_SPACE_PIVOT_DELAY_SEC),
        target_space: knobs.get(&table::TARGET_AVAILABLE_SPACE_RATIO),
        redundancy: knobs.get(&table::TR_REDUNDANT_TEAM_PERCENTAGE_THRESHOLD),
        desired_per_member: knobs.get(&table::DESIRED_TEAMS_PER_SERVER) as usize,
        yields_to_wiggle: Answer::from(knobs.get(&table::PERPETUAL_WIGGLE_DISABLE_REMOVER)),
    }
}

fn pose(knobs: &Knobs) -> Pose {
    Pose {
        interval: knobs.get(&table::DD_TEAMS_INFO_PRINT_INTERVAL) as f64,
        yield_every: knobs.get(&table::DD_TEAMS_INFO_PRINT_YIELD_COUNT) as i32,
        desired_per_server: knobs.get(&table::DESIRED_TEAMS_PER_SERVER) as i32,
        most_per_server: knobs.get(&table::MAX_TEAMS_PER_SERVER) as i32,
    }
}

fn tempo(knobs: &Knobs) -> Tempo {
    Tempo {
        delay: knobs.get(&table::PERPETUAL_WIGGLE_DELAY),
        check_delay: knobs.get(&table::CHECK_TEAM_DELAY),
        small_load: knobs.get(&table::PERPETUAL_WIGGLE_SMALL_LOAD_RATIO),
        least_balance: knobs.get(&table::PERPETUAL_WIGGLE_MIN_BYTES_BALANCE_RATIO),
        most_light_servers: knobs.get(&table::PW_MAX_SS_LESSTHAN_MIN_BYTES_BALANCE_RATIO),
        twins_come_first: Answer::from(
            knobs.get(&table::PERPETUAL_WIGGLE_PAUSE_AFTER_TSS_TARGET_MET),
        ),
        tolerance: Tolerance {
            relocations: knobs.get(&table::DD_STORAGE_WIGGLE_PAUSE_THRESHOLD) as i32,
            stuck: knobs.get(&table::DD_STORAGE_WIGGLE_STUCK_THRESHOLD) as i32,
        },
    }
}

fn hiring(knobs: &Knobs) -> Hiring {
    Hiring {
        retry: knobs.get(&table::STORAGE_RECRUITMENT_DELAY),
        twin_patience: knobs.get(&table::TSS_RECRUITMENT_TIMEOUT),
        twin_check: knobs.get(&table::TSS_DD_CHECK_INTERVAL),
        idle: knobs.get(&table::RECRUITMENT_IDLE_DELAY),
        spin: knobs.get(&table::PREVENT_FAST_SPIN_DELAY),
    }
}

fn delays(knobs: &Knobs) -> Delays {
    Delays {
        first_reaction: knobs.get(&table::INITIAL_FAILURE_REACTION_DELAY),
        failure_reaction: knobs.get(&table::DATA_DISTRIBUTION_FAILURE_REACTION_TIME),
        check: knobs.get(&table::CHECK_TEAM_DELAY),
        absence: knobs.get(&table::DD_CHECK_INVALID_LOCALITY_DELAY) as f64,
        announcement: knobs.get(&table::LOG_ON_COMPLETION_DELAY),
        pivots: knobs.get(&table::DD_TEAM_PIVOT_UPDATE_DELAY),
        large_team: knobs.get(&table::DD_LARGE_TEAM_DELAY),
        none_healthy: knobs.get(&table::DD_ZERO_HEALTHY_TEAM_DELAY),
        server_list: knobs.get(&table::SERVER_LIST_DELAY),
        metrics_reset: knobs.get(&table::METRIC_DELAY),
        readiness: knobs.get(&table::SERVER_READY_QUORUM_INTERVAL),
        heartbeat: knobs.get(&table::WAIT_FAILURE_DELAY_LIMIT),
        wrong_replicas: knobs.get(&table::DD_FIX_WRONG_REPLICAS_DELAY),
        lament: knobs.get(&table::DD_TEAM_ZERO_SERVER_LEFT_LOG_DELAY) as f64,
        wrong_stores: knobs.get(&table::DD_REMOVE_STORE_ENGINE_DELAY),
        logging: knobs.get(&table::DATA_DISTRIBUTION_LOGGING_INTERVAL),
    }
}

fn realm(knobs: &Knobs) -> RealmRules {
    let shards_on_large_teams = knobs.get(&table::DD_MAX_SHARDS_ON_LARGE_TEAMS) as i32;
    let tenants =
        knobs.get(&table::DD_TENANT_AWARENESS_ENABLED) || knobs.get(&table::STORAGE_QUOTA_ENABLED);
    RealmRules {
        encoded_locations: Switch::Off,
        physical_shards: Switch::Off,
        large_teams: switch(shards_on_large_teams > 0),
        tenants: switch(tenants),
        shards_on_large_teams,
    }
}

fn audits(knobs: &Knobs) -> ScrubRules {
    let number = |knob| knobs.get(knob) as i32;
    ScrubRules {
        tasks: number(&table::CONCURRENT_AUDIT_TASK_COUNT_MAX),
        retries: number(&table::AUDIT_RETRY_COUNT_MAX),
        bytes_per_second: number(&table::AUDIT_STORAGE_RATE_PER_SERVER_MAX),
        verbose: switch(knobs.get(&table::ENABLE_AUDIT_VERBOSE_TRACE)),
        kept: number(&table::PERSIST_FINISH_AUDIT_COUNT),
        region_rows: number(&table::KRM_GET_RANGE_LIMIT),
        region_bytes: number(&table::KRM_GET_RANGE_LIMIT_BYTES),
        release: ProtocolVersion::CURRENT.0,
    }
}

fn snapshots(knobs: &Knobs) -> SnapshotRules {
    SnapshotRules {
        longest: knobs.get(&table::SNAP_CREATE_MAX_TIMEOUT),
        remembered: knobs.get(&table::SNAP_MINIMUM_TIME_GAP),
        first_backoff: knobs.get(&table::PREVENT_FAST_SPIN_DELAY),
        retries: knobs.get(&table::SNAP_NETWORK_FAILURE_RETRY_LIMIT),
        storage_tolerance: knobs.get(&table::MAX_STORAGE_SNAPSHOT_FAULT_TOLERANCE) as i32,
        coordinator_tolerance: knobs.get(&table::MAX_COORDINATOR_SNAPSHOT_FAULT_TOLERANCE) as i32,
        everyone: switch(knobs.get(&table::SNAPSHOT_ALL_STATEFUL_PROCESSES)),
    }
}

impl TryFrom<&Knobs> for Settings {
    type Error = Fault;

    fn try_from(knobs: &Knobs) -> Result<Self, Fault> {
        Ok(Self {
            ranking: Ranking::try_from(knobs)?,
            priorities: priorities(knobs),
            moves: moves(knobs),
            parallel_moves: knobs.get(&table::DD_MOVE_KEYS_PARALLELISM),
            empty_read_penalty: knobs.get(&table::EMPTY_READ_PENALTY),
            versions_per_second: knobs.get(&table::SERVER_VERSIONS_PER_SECOND) as f64,
            space: space(knobs),
            choice: choice(knobs),
            goals: goals(knobs),
            pace: pace(knobs),
            pose: pose(knobs),
            lags: LagRule {
                stuck_after: knobs.get(&table::DD_SS_STUCK_TIME_LIMIT),
                failing: knobs.get(&table::DD_SS_FAILURE_VERSIONLAG),
                allowed: knobs.get(&table::DD_SS_ALLOWED_VERSIONLAG),
            },
            queues: QueueRule {
                long: knobs.get(&table::REBALANCE_STORAGE_QUEUE_LONG_BYTES),
                short: knobs.get(&table::REBALANCE_STORAGE_QUEUE_SHORT_BYTES),
                patience: knobs.get(&table::DD_LONG_STORAGE_QUEUE_TIMESPAN),
                interval: knobs.get(&table::DD_REBALANCE_STORAGE_QUEUE_TIME_INTERVAL),
            },
            relief: match knobs.get(&table::ENABLE_REBALANCE_STORAGE_QUEUE) {
                true => QueueRelief::Enabled,
                false => QueueRelief::Disabled,
            },
            rhythm: Rhythm {
                steady: knobs.get(&table::STORAGE_METRICS_POLLING_DELAY),
                random: knobs.get(&table::STORAGE_METRICS_RANDOM_DELAY),
            },
            vacancy: Vacancy {
                fresh_versions: knobs.get(&table::MAX_READ_TRANSACTION_LIFE_VERSIONS),
                recheck_delay: knobs.get(&table::ALL_DATA_REMOVED_DELAY),
            },
            tempo: tempo(knobs),
            least_wiggle_room: knobs.get(&table::PERPETUAL_WIGGLE_MIN_AVAILABLE_SPACE_RATIO),
            least_wiggle_age: knobs.get(&table::DD_STORAGE_WIGGLE_MIN_SS_AGE_SEC) as f64,
            cleaned_large_teams: knobs.get(&table::DD_MAXIMUM_LARGE_TEAM_CLEANUP) as i32,
            hiring: hiring(knobs),
            delays: delays(knobs),
            realm: realm(knobs),
            audits: audits(knobs),
            snapshots: snapshots(knobs),
        })
    }
}
