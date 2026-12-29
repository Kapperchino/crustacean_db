use std::{cell::RefCell, rc::Rc};

use crustacean_grv_proxy::proxy::TagThrottling;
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

const VERSIONS_PER_SECOND: i64 = 1_000_000;
const UNLIMITED: f64 = 1e99;
const MOST_RATE: f64 = 1e9;
const SPARED_ZONES: usize = 1;
const BLOB: BlobKnobs = BlobKnobs {
    usual_lag: 90.0,
    estimation_interval: 10.0,
    rising_ratio: 1.1,
    falling_ratio: 0.9,
    longest_block: 10.0,
    log_interval: 5.0,
    fetch_interval: 5.0,
    versions_per_second: VERSIONS_PER_SECOND,
    patience_end: 950.0,
    most_recoveries: 100.0,
    least_history: 10,
    throttling: BlobThrottling::Enabled,
};
const QUOTAS: QuotaKnobs = QuotaKnobs {
    cost_folding_time: 10.0,
    count_folding_time: 2.0,
    rate_folding_time: 10.0,
    target_folding_time: 10.0,
    least_rate: 1.0,
    trace_interval: 5.0,
    expire_after: 240,
    most_tags: 10,
    page_size: 4_096,
};
const TAGS: TagKnobs = TagKnobs {
    automatic: AutoKnobs {
        smoothing_window: 2.0,
        most_tags: 5,
        aggregation_time: 5.0,
        update_interval: 10.0,
        duration: 240.0,
        ramp_up_time: 120.0,
        target_busyness: 0.1,
    },
    default_automation: Automation::Enabled,
    most_manual_tags: 40,
    cleanup_interval: 30.0,
    least_cost: 200.0,
    longest_queue: 800_000_000,
    longest_lag: 250_000_000,
};

fn knobs(tuning: &Tuning) -> RatekeeperKnobs {
    RatekeeperKnobs {
        rate: RateKnobs {
            normal: LimitKnobs {
                storage: tuning.storage_queue,
                log: tuning.log_queue,
                version_difference: UNLIMITED,
                durability_lag: 350_000_000,
                blob_lag: 90.0,
                least_rate: 0.0,
                most_rate: MOST_RATE,
            },
            batch: LimitKnobs {
                storage: tuning.batch_storage_queue,
                log: tuning.batch_log_queue,
                version_difference: UNLIMITED,
                durability_lag: 150_000_000,
                blob_lag: 60.0,
                least_rate: 0.0,
                most_rate: MOST_RATE,
            },
            folding: Folding {
                usual: 1.0,
                slow: 10.0,
            },
            transaction_size: 1e7,
            transactions_per_byte: 1_000.0,
            least_space: tuning.least_space,
            least_space_ratio: tuning.least_space_ratio,
            readable_versions: tuning.longest_version_step,
            versions_per_second: VERSIONS_PER_SECOND,
            initial_lag_multiplier: 1.02,
            lag_reduction: 0.9999,
            lag_increase: 1.001,
            lag_leeway: 50_000_000,
            default_rate: 1e6,
            list_timeout: 20.0,
            explanation_odds: 0.1,
            spared_machines: 1,
            least_samples: 200,
            most_samples: 600,
            explanations: Explanations::Omitted,
        },
        blob: BLOB,
        throttling: Buffer {
            target: 800_000_000,
            spring: 200_000_000,
        },
        metric_interval: 0.1,
        jitter_offset: 0.9,
        list_interval: 1.0,
        census_interval: 10.0,
        measurement_interval: 5.0,
        push_interval: 1.0,
        limited_ratio: 2.0,
        least_write_rate: 100,
        hard_storage_limit: 1_500_000_000,
        most_excess: 5,
        proxies: ProxyKnobs {
            most_grv: 4,
            commit_share: 3,
        },
        enforcement: match tuning.tag_throttling {
            TagThrottling::ByProxy => Enforcement::Proxies,
            TagThrottling::ByClients => Enforcement::Clients,
        },
        publication: Publication::Enforced,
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
    let database = NativeDatabase::open(&household.network, household.cluster_file.clone())?;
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
    let throttler = match household.tuning.tag_throttling {
        TagThrottling::ByProxy => {
            let quotas = Quotas::new(voice.clone(), QUOTAS, SPARED_ZONES);
            Throttler::Quotas(QuotaThrottler::new(voice.clone(), world.clone(), quotas))
        }
        TagThrottling::ByClients => {
            Throttler::Tags(TagThrottler::new(voice.clone(), world.clone(), TAGS))
        }
    };
    let knobs = knobs(&household.tuning);
    let ratekeeper = Ratekeeper::new(Id([id.first, id.second]), voice, world, knobs, throttler);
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
