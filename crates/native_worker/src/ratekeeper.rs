use std::{cell::RefCell, rc::Rc};

use crustacean_grv_proxy::proxy::TagThrottling;
use crustacean_knobs::{book::Knobs, table};
use crustacean_native_database::database::NativeDatabase;
use crustacean_native_network::service::{Asked, Inbox};
use crustacean_ratekeeper::{
    backlog::{Buffer, Folding},
    blob::{BlobKnobs, BlobThrottling},
    proxies::ProxyKnobs,
    quota_throttler::QuotaThrottler,
    quotas::{QuotaKnobs, Quotas},
    rate::{Explanations, LimitKnobs, RateKnobs},
    ratekeeper::{Enforcement, Publication, Ratekeeper, RatekeeperKnobs},
    tag_throttler::{TagKnobs, TagThrottler},
    throttler::Throttler,
    throttles::{AutoKnobs, Automation},
    uid::Uid as Id,
};
use crustacean_runtime::{event::Event, fault::Fault, host::Host, priority::Priority};
use crustacean_wire::{
    interface::{ratekeeper::RatekeeperInterface, recruitment::InitializeRatekeeperRequest},
    uid::Uid,
};
use crustacean_worker::role::Role;
use futures::FutureExt;

use crate::{
    doors::Doors,
    employment::Post,
    household::Household,
    rate_world::{Desks, NativeWorld},
    tuning::Tuning,
    voice::Voice,
};

fn blobs(knobs: &Knobs) -> BlobKnobs {
    BlobKnobs {
        usual_lag: knobs.get(&table::TARGET_BW_LAG),
        estimation_interval: knobs.get(&table::BW_ESTIMATION_INTERVAL),
        rising_ratio: knobs.get(&table::BW_LAG_INCREASE_AMOUNT),
        falling_ratio: knobs.get(&table::BW_LAG_DECREASE_AMOUNT),
        longest_block: knobs.get(&table::BW_MAX_BLOCKED_INTERVAL),
        log_interval: knobs.get(&table::BW_RW_LOGGING_INTERVAL),
        fetch_interval: knobs.get(&table::BW_FETCH_WORKERS_INTERVAL),
        versions_per_second: knobs.get(&table::SERVER_VERSIONS_PER_SECOND),
        patience_end: knobs.get(&table::SIM_SPEEDUP_AFTER_SECONDS)
            + knobs.get(&table::BW_RK_SIM_QUIESCE_DELAY),
        most_recoveries: knobs.get(&table::MAX_GENERATIONS) as f64,
        least_history: knobs.get(&table::MIN_BW_HISTORY) as i32,
        throttling: match knobs.get(&table::BW_THROTTLING_ENABLED) {
            true => BlobThrottling::Enabled,
            false => BlobThrottling::Disabled,
        },
    }
}

fn quotas(knobs: &Knobs) -> QuotaKnobs {
    QuotaKnobs {
        cost_folding_time: knobs.get(&table::GLOBAL_TAG_THROTTLING_COST_FOLDING_TIME),
        count_folding_time: knobs.get(&table::GLOBAL_TAG_THROTTLING_TRANSACTION_COUNT_FOLDING_TIME),
        rate_folding_time: knobs.get(&table::GLOBAL_TAG_THROTTLING_TRANSACTION_RATE_FOLDING_TIME),
        target_folding_time: knobs.get(&table::GLOBAL_TAG_THROTTLING_TARGET_RATE_FOLDING_TIME),
        least_rate: knobs.get(&table::GLOBAL_TAG_THROTTLING_MIN_RATE),
        trace_interval: knobs.get(&table::GLOBAL_TAG_THROTTLING_TRACE_INTERVAL),
        expire_after: knobs.get(&table::GLOBAL_TAG_THROTTLING_TAG_EXPIRE_AFTER),
        most_tags: knobs.get(&table::GLOBAL_TAG_THROTTLING_MAX_TAGS_TRACKED),
        page_size: knobs.get(&table::TAG_THROTTLING_PAGE_SIZE),
    }
}

fn tags(knobs: &Knobs) -> TagKnobs {
    TagKnobs {
        automatic: AutoKnobs {
            smoothing_window: knobs.get(&table::TAG_THROTTLE_SMOOTHING_WINDOW),
            most_tags: knobs.get(&table::MAX_AUTO_THROTTLED_TRANSACTION_TAGS),
            aggregation_time: knobs.get(&table::AUTO_TAG_THROTTLE_START_AGGREGATION_TIME),
            update_interval: knobs.get(&table::AUTO_TAG_THROTTLE_UPDATE_FREQUENCY),
            duration: knobs.get(&table::AUTO_TAG_THROTTLE_DURATION),
            ramp_up_time: knobs.get(&table::AUTO_TAG_THROTTLE_RAMP_UP_TIME),
            target_busyness: knobs.get(&table::AUTO_THROTTLE_TARGET_TAG_BUSYNESS),
        },
        default_automation: match knobs.get(&table::AUTO_TAG_THROTTLING_ENABLED) {
            true => Automation::Enabled,
            false => Automation::Disabled,
        },
        most_manual_tags: knobs.get(&table::MAX_MANUAL_THROTTLED_TRANSACTION_TAGS),
        cleanup_interval: knobs.get(&table::TAG_THROTTLE_EXPIRED_CLEANUP_INTERVAL),
        least_cost: knobs.get(&table::MIN_TAG_COST),
        longest_queue: knobs.get(&table::AUTO_TAG_THROTTLE_STORAGE_QUEUE_BYTES),
        longest_lag: knobs.get(&table::AUTO_TAG_THROTTLE_DURABILITY_LAG_VERSIONS),
    }
}

fn rates(knobs: &Knobs, tuning: &Tuning) -> RateKnobs {
    RateKnobs {
        normal: LimitKnobs {
            storage: tuning.storage_queue,
            log: tuning.log_queue,
            version_difference: knobs.get(&table::MAX_TL_SS_VERSION_DIFFERENCE),
            durability_lag: knobs.get(&table::TARGET_DURABILITY_LAG_VERSIONS),
            blob_lag: knobs.get(&table::TARGET_BW_LAG),
            least_rate: knobs.get(&table::RATEKEEPER_MIN_RATE),
            most_rate: knobs.get(&table::RATEKEEPER_MAX_RATE),
        },
        batch: LimitKnobs {
            storage: tuning.batch_storage_queue,
            log: tuning.batch_log_queue,
            version_difference: knobs.get(&table::MAX_TL_SS_VERSION_DIFFERENCE_BATCH),
            durability_lag: knobs.get(&table::TARGET_DURABILITY_LAG_VERSIONS_BATCH),
            blob_lag: knobs.get(&table::TARGET_BW_LAG_BATCH),
            least_rate: knobs.get(&table::RATEKEEPER_BATCH_MIN_RATE),
            most_rate: knobs.get(&table::RATEKEEPER_BATCH_MAX_RATE),
        },
        folding: Folding {
            usual: knobs.get(&table::SMOOTHING_AMOUNT),
            slow: knobs.get(&table::SLOW_SMOOTHING_AMOUNT),
        },
        transaction_size: knobs.get(&table::TRANSACTION_SIZE_LIMIT) as f64,
        transactions_per_byte: knobs.get(&table::MAX_TRANSACTIONS_PER_BYTE),
        least_space: tuning.least_space,
        least_space_ratio: tuning.least_space_ratio,
        readable_versions: tuning.longest_version_step,
        versions_per_second: knobs.get(&table::SERVER_VERSIONS_PER_SECOND),
        initial_lag_multiplier: knobs.get(&table::INITIAL_DURABILITY_LAG_MULTIPLIER),
        lag_reduction: knobs.get(&table::DURABILITY_LAG_REDUCTION_RATE),
        lag_increase: knobs.get(&table::DURABILITY_LAG_INCREASE_RATE),
        lag_leeway: knobs.get(&table::DURABILITY_LAG_UNLIMITED_THRESHOLD),
        default_rate: knobs.get(&table::RATEKEEPER_DEFAULT_LIMIT),
        list_timeout: knobs.get(&table::STORAGE_SERVER_LIST_FETCH_TIMEOUT),
        explanation_odds: knobs.get(&table::RATEKEEPER_LIMIT_REASON_SAMPLE_RATE),
        spared_machines: knobs.get(&table::MAX_MACHINES_FALLING_BEHIND) as i32,
        least_samples: knobs.get(&table::NEEDED_TPS_HISTORY_SAMPLES) as i32,
        most_samples: knobs.get(&table::MAX_TPS_HISTORY_SAMPLES) as i32,
        explanations: match knobs.get(&table::RATEKEEPER_PRINT_LIMIT_REASON) {
            true => Explanations::Sampled,
            false => Explanations::Omitted,
        },
    }
}

fn rules(knobs: &Knobs, tuning: &Tuning) -> RatekeeperKnobs {
    RatekeeperKnobs {
        rate: rates(knobs, tuning),
        blob: blobs(knobs),
        throttling: Buffer {
            target: knobs.get(&table::AUTO_TAG_THROTTLE_STORAGE_QUEUE_BYTES),
            spring: knobs.get(&table::AUTO_TAG_THROTTLE_SPRING_BYTES_STORAGE_SERVER),
        },
        metric_interval: knobs.get(&table::METRIC_UPDATE_RATE),
        jitter_offset: knobs.get(&table::DELAY_JITTER_OFFSET),
        list_interval: knobs.get(&table::SERVER_LIST_DELAY),
        census_interval: knobs.get(&table::RATEKEEPER_MONITOR_SS_DELAY),
        measurement_interval: knobs.get(&table::TAG_MEASUREMENT_INTERVAL),
        push_interval: knobs.get(&table::TAG_THROTTLE_PUSH_INTERVAL),
        limited_ratio: knobs.get(&table::LAST_LIMITED_RATIO),
        least_write_rate: knobs.get(&table::MIN_TAG_WRITE_PAGES_RATE),
        hard_storage_limit: knobs.get(&table::STORAGE_HARD_LIMIT_BYTES),
        most_excess: knobs.get(&table::RATEKEEPER_MONITOR_SS_THRESHOLD) as i32,
        proxies: ProxyKnobs {
            most_grv: knobs.get(&table::DEFAULT_MAX_GRV_PROXIES) as i32,
            commit_share: knobs.get(&table::DEFAULT_COMMIT_GRV_PROXIES_RATIO) as i32,
        },
        enforcement: match tuning.tag_throttling {
            TagThrottling::ByProxy => Enforcement::Proxies,
            TagThrottling::ByClients => Enforcement::Clients,
        },
        publication: match knobs.get(&table::GLOBAL_TAG_THROTTLING_REPORT_ONLY) {
            true => Publication::ReportOnly,
            false => Publication::Enforced,
        },
    }
}

struct Seat(Rc<Household>);

impl Drop for Seat {
    fn drop(&mut self) {
        self.0.ratekeeper.set(None);
    }
}

fn open(doors: &Doors, id: Uid) -> (RatekeeperInterface, Desks) {
    let network = &doors.0.network;
    let usual = Priority::DEFAULT_ENDPOINT;
    let desks = Desks {
        rates: Inbox::open(network, usual),
        halts: Inbox::open(network, usual),
        costs: Inbox::open(network, usual),
        failure: RefCell::default(),
    };
    let failure = Inbox::open(network, usual);
    let interface = RatekeeperInterface {
        wait_failure: doors.at(failure.token()),
        get_rate_info: doors.at(desks.rates.token()),
        halt: doors.at(desks.halts.token()),
        report_commit_costs: doors.at(desks.costs.token()),
        locality: doors.0.locality.clone(),
        id,
    };
    desks.failure.replace(Some(failure));
    (interface, desks)
}

async fn keep_rates(household: Rc<Household>, id: Uid, desks: Desks) -> Result<(), Fault> {
    let _seat = Seat(household.clone());
    let database =
        NativeDatabase::open_for_server(&household.network, household.cluster_file.clone())?;
    let voice = Voice {
        host: household.host().clone(),
        id,
    };
    let world = NativeWorld {
        household: household.clone(),
        voice: voice.clone(),
        database: database.clone(),
        desks: Rc::new(desks),
    };
    let knobs = &household.knobs;
    let throttler = match knobs.get(&table::GLOBAL_TAG_THROTTLING) {
        true => {
            let spared = knobs.get(&table::MAX_MACHINES_FALLING_BEHIND) as usize;
            let quotas = Quotas::new(voice.clone(), quotas(knobs), spared);
            Throttler::Quotas(QuotaThrottler::new(voice.clone(), world.clone(), quotas))
        }
        false => Throttler::Tags(TagThrottler::new(voice.clone(), world.clone(), tags(knobs))),
    };
    let rules = rules(knobs, &household.tuning);
    let ratekeeper = Ratekeeper::new(Id([id.first, id.second]), voice, world, rules, throttler);
    let outcome = ratekeeper.run().await;
    database.close();
    outcome
}

pub fn recruit(doors: &Doors, asked: Asked<InitializeRatekeeperRequest>) {
    let Asked { request, caller } = asked;
    let household = doors.0.clone();
    let seated = household.ratekeeper.get();
    let interface = seated.unwrap_or_else(|| {
        let (interface, desks) = open(doors, request.id);
        let post = Post {
            role: Role::Ratekeeper,
            id: request.id,
        };
        post.begin(&household);
        let host = household.host();
        post.show(host, "recruited.waitFailure", &interface.wait_failure);
        post.show(host, "recruited.getRateInfo", &interface.get_rate_info);
        post.show(host, "recruited.haltRatekeeper", &interface.halt);
        post.show(
            host,
            "recruited.reportCommitCostEstimation",
            &interface.report_commit_costs,
        );
        household.ratekeeper.set(Some(interface.clone()));
        let work = keep_rates(household.clone(), request.id, desks);
        post.employ(&household, work.boxed_local());
        interface
    });
    let received = Event::info(c"Ratekeeper_InitRequest")
        .about([request.id.first, request.id.second])
        .detail(c"RatekeeperId", interface.id.abbreviated());
    household.host().report(received);
    caller.answer(Ok(interface));
}
