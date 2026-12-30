use std::{cell::RefCell, rc::Rc};

use crustacean_core::{error::ErrorCode, key::KeyRange};
use crustacean_grv_proxy::{
    distributor::{Distributor, Event as Tidings, Move},
    lease::LeasePolicy,
    proxy::{CausalityPolicy, Proxy, Settings, TagThrottling},
    recent::Span,
    rhythm::Tempo,
    tenure::{Ending, Listing, Standing},
};
use crustacean_knobs::{book::Knobs, table};
use crustacean_native_coordinator::requests::arrivals;
use crustacean_native_database::database::NativeDatabase;
use crustacean_native_network::service::{Asked, Inbox, Place, Vacancy};
use crustacean_ratekeeper::allowance::Release;
use crustacean_runtime::{
    crew::Crew,
    event::Event,
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use crustacean_wire::{
    domain::Flag,
    interface::{
        common::Void,
        database_info::{LatencyBandConfig, RecoveryState},
        distributor::DistributorMetricsRequest,
        proxy::{
            GetReadVersionRequest, GlobalConfigRequest, GrvProxyInterface, HealthMetricsRequest,
        },
        recruitment::InitializeGrvProxyRequest,
    },
    reply::ReplyPromise,
    uid::Uid,
};
use crustacean_worker::role::{Role, Trait};
use futures::{
    FutureExt,
    future::{Fuse, select},
    select_biased,
};

use crate::{
    booth::{Booth, Counterpart, ReadCall, Shift, told},
    counters::Ledger,
    doors::Doors,
    employment::{Post, await_failure, refresh},
    household::{Household, News},
    insistence::{insist, unless_gone},
    samples::LatencyBands,
    sequencer::spelled,
    shelf::Shelf,
    voice::Voice,
};

fn settings(knobs: &Knobs, tag_throttling: TagThrottling) -> Settings {
    Settings {
        queue_limit: knobs.get(&table::START_TRANSACTION_MAX_QUEUE_SIZE),
        most_requests: knobs.get(&table::START_TRANSACTION_MAX_REQUESTS_TO_START) as usize,
        recheck: knobs.get(&table::START_TRANSACTION_BATCH_QUEUE_CHECK_INTERVAL),
        tempo: Tempo {
            shortest: knobs.get(&table::START_TRANSACTION_BATCH_INTERVAL_MIN),
            longest: knobs.get(&table::START_TRANSACTION_BATCH_INTERVAL_MAX),
            latency_fraction: knobs.get(&table::START_TRANSACTION_BATCH_INTERVAL_LATENCY_FRACTION),
            smoothing: knobs.get(&table::START_TRANSACTION_BATCH_INTERVAL_SMOOTHER_ALPHA),
        },
        lease: LeasePolicy {
            duration: knobs.get(&table::REQUIRED_MIN_RECOVERY_DURATION),
            shortest_interval: knobs.get(&table::MIN_CONFIRM_INTERVAL),
            most_pending: knobs.get(&table::MAX_COMMIT_UPDATES) as usize,
        },
        causality: match knobs.get(&table::ALWAYS_CAUSAL_READ_RISKY) {
            true => CausalityPolicy::AlwaysRisky,
            false => CausalityPolicy::AsRequested,
        },
        tag_throttling,
        release: Release {
            window: knobs.get(&table::START_TRANSACTION_RATE_WINDOW),
            most_started: knobs.get(&table::START_TRANSACTION_MAX_TRANSACTIONS_TO_START),
            most_idle_budget: knobs.get(&table::START_TRANSACTION_MAX_EMPTY_QUEUE_BUDGET),
        },
        longest_throttling: knobs.get(&table::PROXY_MAX_TAG_THROTTLE_DURATION),
        tolerated_strain: knobs.get(&table::GRV_SUSTAINED_THROTTLING_THRESHOLD),
        detail_interval: knobs.get(&table::DETAILED_METRIC_UPDATE_RATE),
        recent: Span {
            seconds: knobs.get(&table::BASIC_LOAD_BALANCE_UPDATE_RATE),
            buckets: knobs.get(&table::BASIC_LOAD_BALANCE_BUCKETS) as usize,
        },
        busyness_scale: knobs.get(&table::BASIC_LOAD_BALANCE_COMPUTE_PRECISION) as i32,
    }
}

const MOST_SHARDS: i32 = 1_000_000;

type Selling = Proxy<Voice, Counterpart, Counterpart>;

struct Desks {
    versions: Inbox<GetReadVersionRequest>,
    failure: Inbox<ReplyPromise<Void>>,
    health: Inbox<HealthMetricsRequest>,
    settings: Inbox<GlobalConfigRequest>,
}

pub struct NativeGrvProxy {
    household: Rc<Household>,
    terms: InitializeGrvProxyRequest,
    voice: Voice,
    desks: RefCell<Option<Desks>>,
}

fn at_once() -> Fuse<Operation<()>> {
    std::future::ready(Ok(())).boxed_local().fuse()
}

fn percent(share: f64) -> i64 {
    (100.0 * share) as i64
}

fn limits(config: Option<&LatencyBandConfig>) -> Option<Vec<f64>> {
    config.map(|config| config.read_versions.bands.clone())
}

impl NativeGrvProxy {
    pub fn recruit(doors: &Doors, asked: Asked<InitializeGrvProxyRequest>) {
        let Asked { request, caller } = asked;
        let household = doors.0.clone();
        let network = &household.network;
        let versions = Vacancy::new(network, Priority::READ_SOCKET);
        let failure = Vacancy::new(network, Priority::DEFAULT_ENDPOINT);
        let health = Vacancy::new(network, Priority::DEFAULT_ENDPOINT);
        let settings = Vacancy::new(network, Priority::DEFAULT_ENDPOINT);
        let first = network.insert_adjacent(&[
            versions.stream,
            failure.stream,
            health.stream,
            settings.stream,
        ])[0];
        let mut places = household.locality.entries.iter();
        let own = places.find(|entry| entry.key == b"processid"[..]);
        let interface = GrvProxyInterface {
            process_id: own.and_then(|entry| entry.value.clone()),
            provisional: Flag::Off,
            get_read_version: doors.at(first),
        };
        let post = Post {
            role: Role::GrvProxy,
            id: first,
        };
        let master = request.master.get_commit_version().endpoint.token;
        post.begin_with(
            &household,
            vec![Trait {
                name: c"ForMaster".to_owned(),
                value: master.abbreviated().into(),
            }],
        );
        let host = household.host();
        post.show(
            host,
            "recruited.getConsistentReadVersion",
            &interface.get_read_version,
        );
        post.show(host, "recruited.waitFailure", &interface.wait_failure());
        post.show(
            host,
            "recruited.getHealthMetrics",
            &interface.get_health_metrics(),
        );
        let proxy = Self {
            voice: Voice {
                host: host.clone(),
                id: first,
            },
            desks: RefCell::new(Some(Desks {
                versions: versions.at(first),
                failure: failure.at(first.adjusted(1)),
                health: health.at(first.adjusted(2)),
                settings: settings.at(first.adjusted(3)),
            })),
            household: household.clone(),
            terms: request,
        };
        post.employ(&household, proxy.hold_office().boxed_local());
        caller.answer(Ok(interface));
    }

    fn entity(&self) -> [u64; 2] {
        let Uid { first, second } = self.voice.id;
        [first, second]
    }

    async fn hold_office(self) -> Result<(), Fault> {
        let serving = Box::pin(self.serve());
        let removal = Box::pin(self.await_removal());
        let outcome = select(serving, removal).await.factor_first().0;
        match outcome {
            Err(fault) => {
                let ended = Event::info(c"GrvProxyTerminated").about(self.entity());
                self.voice.report(ended.because(fault));
                match Ending::from(fault.code) {
                    Ending::Expected => Ok(()),
                    Ending::Unexpected => Err(fault),
                }
            }
            outcome => outcome,
        }
    }

    fn standing(&self) -> Standing {
        self.household.news.get().map_or(Standing::Serving, |news| {
            let mut proxies = news.0.client.grv_proxies.iter();
            let is_listed =
                proxies.any(|proxy| proxy.get_read_version.endpoint.token == self.voice.id);
            let listing = match is_listed {
                true => Listing::Listed,
                false => Listing::Missing,
            };
            Standing::of(self.terms.recovery_count, news.0.recovery_count, listing)
        })
    }

    async fn await_removal(&self) -> Result<(), Fault> {
        while self.standing() == Standing::Serving {
            self.household.news.next_change().await?;
        }
        Err(Fault::genuine(ErrorCode::WORKER_REMOVED))
    }

    fn news_of(&self, least: RecoveryState) -> Option<News> {
        self.household.news.get().filter(|news| {
            news.0.master_lifetime == self.terms.master_lifetime
                && news.0.recovery_state as i32 >= least as i32
        })
    }

    async fn await_logs(&self) -> Result<News, Fault> {
        let mut news = self.news_of(RecoveryState::AcceptingCommits);
        while news.is_none() {
            self.household.news.next_change().await?;
            news = self.news_of(RecoveryState::AcceptingCommits);
        }
        news.ok_or(Fault::INTERNAL)
    }

    async fn serve(&self) -> Result<(), Fault> {
        let desks = self.desks.take().ok_or(Fault::INTERNAL)?;
        let crew = Crew::default();
        crew.add(await_failure(desks.failure));
        crew.add(refresh(
            self.voice.host.clone(),
            Role::GrvProxy,
            self.voice.id,
        ));
        let known = self.household.news.get();
        let started = Event::info(c"GrvProxyServerCore")
            .about(self.entity())
            .detail(
                c"MasterId",
                self.terms
                    .master
                    .get_commit_version()
                    .endpoint
                    .token
                    .abbreviated(),
            )
            .detail(
                c"MasterLifetime",
                spelled(self.terms.master_lifetime.clone()),
            )
            .detail(
                c"RecoveryCount",
                known.map_or(0, |news| news.0.recovery_count) as i64,
            );
        self.voice.report(started);
        let master = self
            .household
            .host()
            .place(&self.terms.master.get_live_committed_version());
        let booth = Rc::new(Booth::new(&self.household, self.voice.clone(), master));
        let _shift = Shift(booth.clone());
        let counterpart = Counterpart(booth.clone());
        let selling: Rc<Selling> = Proxy::new(
            self.voice.clone(),
            counterpart.clone(),
            counterpart,
            settings(&self.household.knobs, self.household.tuning.tag_throttling),
        );
        self.log(&booth, &selling);
        let news = self.await_logs().await?;
        let logs = Rc::new(news.0.log_system.clone());
        booth.logs.replace(Some(logs));
        let calls = booth.clone();
        let requests = arrivals(desks.versions, move |asked| ReadCall::new(&calls, asked));
        booth.crew.add(selling.clone().serve(requests));
        booth.crew.add(selling.clone().keep_lease());
        booth.crew.add(watch_shards(booth.clone()));
        booth.crew.add(tell_health(booth.clone(), desks.health));
        let database = NativeDatabase::open_for_server(
            &self.household.network,
            self.household.cluster_file.clone(),
        )?;
        let shelf = Shelf::over(self.voice.clone(), database);
        booth.crew.add(shelf.serve(desks.settings));
        let following = Box::pin(self.follow(&booth));
        let failures = select(crew.failure(), booth.crew.failure());
        let failure = async { failures.await.factor_first().0 };
        select(following, Box::pin(failure)).await.factor_first().0
    }

    fn log(&self, booth: &Rc<Booth>, selling: &Rc<Selling>) {
        let host = self.voice.host.clone();
        let samples = booth.samples.all().into_iter();
        samples.for_each(|sample| booth.crew.add(sample.log(host.clone())));
        let ledger = Ledger {
            kind: c"GrvProxyMetrics",
            topic: "GrvProxyMetrics".into(),
            id: self.voice.id,
        };
        let (known, selling) = (Rc::downgrade(booth), selling.clone());
        let counters = booth.counters.clone();
        booth.crew.add(counters.log(host, ledger, move |event| {
            let gauges = selling.gauges();
            let allowed = known.upgrade().map(|booth| booth.allowed.get());
            let allowed = allowed.unwrap_or_default();
            event
                .detail(c"SystemGRVQueueSize", gauges.queued.immediate)
                .detail(c"DefaultGRVQueueSize", gauges.queued.normal)
                .detail(c"BatchGRVQueueSize", gauges.queued.batch)
                .detail(c"SystemAndDefaultTxnRateAllowed", allowed.normal as i64)
                .detail(c"BatchTransactionRateAllowed", allowed.batch as i64)
                .detail(c"SystemAndDefaultTxnLimit", gauges.limits.normal as i64)
                .detail(c"BatchTransactionLimit", gauges.limits.batch as i64)
                .detail(
                    c"PercentageOfDefaultGRVQueueProcessed",
                    percent(gauges.processed_normal),
                )
                .detail(
                    c"PercentageOfBatchGRVQueueProcessed",
                    percent(gauges.processed_batch),
                )
        }));
    }

    async fn follow(&self, booth: &Rc<Booth>) -> Result<(), Fault> {
        let mut known = None;
        let mut bands = Crew::default();
        loop {
            if let Some(news) = self.news_of(RecoveryState::RecoveryTransaction) {
                booth.logs.replace(Some(Rc::new(news.0.log_system.clone())));
            }
            let news = self.household.news.get();
            let wanted = news.and_then(|news| limits(news.0.latency_bands.as_ref()));
            if wanted != known {
                bands = self.measure(booth, wanted.as_deref());
                known = wanted;
            }
            let failure = bands.failure();
            let change = self.household.news.next_change();
            select(change, failure).await.factor_first().0?;
        }
    }

    fn measure(&self, booth: &Rc<Booth>, limits: Option<&[f64]>) -> Crew {
        let present = i64::from(limits.is_some());
        let updating = Event::info(c"LatencyBandGrvUpdatingConfig")
            .unnamed()
            .detail(c"Present", present);
        self.voice.report(updating);
        let crew = Crew::default();
        let limits = limits.filter(|limits| !limits.is_empty());
        let bands = limits.map(|limits| {
            let now = self.voice.now();
            LatencyBands::new(c"GRVLatencyBands", self.voice.id, limits, now)
        });
        bands
            .iter()
            .for_each(|bands| crew.add(bands.clone().log(self.voice.host.clone())));
        booth.bands.replace(bands);
        crew
    }
}

async fn tell_health(booth: Rc<Booth>, inbox: Inbox<HealthMetricsRequest>) -> Result<(), Fault> {
    loop {
        let asked = inbox.next().await?;
        let health = match asked.request.detailed {
            Flag::On => &booth.detailed_health,
            Flag::Off => &booth.health,
        };
        asked.caller.answer(Ok(told(&health.borrow())));
    }
}

struct Survey {
    booth: Rc<Booth>,
    due: Fuse<Operation<()>>,
    reply: Fuse<Operation<i64>>,
}

impl Survey {
    fn distributor(&self) -> Option<Distribution> {
        let news = self.booth.household.news.get()?;
        let distributor = news.0.distributor.as_ref()?;
        Some(Distribution {
            id: distributor.id,
            metrics: self
                .booth
                .household
                .network
                .station()
                .place(&distributor.get_metrics),
        })
    }

    fn presence(&self) -> Distributor {
        match self.distributor() {
            Some(_) => Distributor::Present,
            None => Distributor::Absent,
        }
    }

    fn ask(&self) -> Fuse<Operation<i64>> {
        let network = self.booth.household.network.clone();
        let asked = self.distributor().map(|distributor| {
            async move {
                let range = KeyRange::until_key(b"\xff"[..].into());
                let answer = insist(network, distributor.metrics, |reply| {
                    DistributorMetricsRequest {
                        range: range.clone(),
                        limit: MOST_SHARDS,
                        reply,
                        only_middle: Flag::On,
                    }
                });
                let reply = unless_gone(answer.await).await?;
                let middle = reply.middle_shard_size;
                middle.ok_or_else(|| Fault::violated("the middle shard size was asked for"))
            }
            .boxed_local()
        });
        asked.map_or_else(Fuse::terminated, FutureExt::fuse)
    }

    fn act(&mut self, next: Move, cause: Option<Fault>) -> Result<(), Fault> {
        let (due, reply) = match next {
            Move::Idle => (Fuse::terminated(), Fuse::terminated()),
            Move::AskAtOnce => (at_once(), Fuse::terminated()),
            Move::Ask => (Fuse::terminated(), self.ask()),
            Move::AskLater => {
                let host = &self.booth.voice;
                let staleness = self
                    .booth
                    .household
                    .knobs
                    .get(&table::MID_SHARD_SIZE_MAX_STALENESS);
                let rest = host.pause(staleness, Priority::DEFAULT_DELAY);
                (rest.fuse(), Fuse::terminated())
            }
            Move::Fail => Err(cause.unwrap_or(Fault::INTERNAL))?,
        };
        self.due = due;
        self.reply = reply;
        Ok(())
    }

    fn greet(&self) {
        let news = self.booth.household.news.get();
        let id = news.map_or(Uid::default(), |news| news.0.id);
        let greeted = match self.distributor() {
            Some(distributor) => {
                Event::info(c"DataDistributorChanged").detail(c"DDID", distributor.id.abbreviated())
            }
            None => Event::info(c"DataDistributorDied"),
        };
        self.booth
            .voice
            .report(greeted.about([id.first, id.second]));
    }
}

struct Distribution {
    id: Uid,
    metrics: Place,
}

async fn watch_shards(booth: Rc<Booth>) -> Result<(), Fault> {
    let mut survey = Survey {
        booth,
        due: Fuse::terminated(),
        reply: Fuse::terminated(),
    };
    survey.act(Move::at_start(survey.presence()), None)?;
    loop {
        let mut change = survey.booth.household.news.next_change().fuse();
        select_biased! {
            changed = change => {
                changed?;
                survey.greet();
                survey.act(Move::after(Tidings::Changed(survey.presence())), None)?;
            }
            due = &mut survey.due => {
                due?;
                survey.act(Move::after(Tidings::Due(survey.presence())), None)?;
            }
            reply = &mut survey.reply => match reply {
                Ok(middle) => {
                    survey.booth.middle_shard.set(middle);
                    survey.act(Move::after(Tidings::Measured), None)?;
                }
                Err(fault) => {
                    let failed = Event::info(c"DDMidShardSizeUpdateFail").unnamed();
                    survey.booth.voice.report(failed.because(fault));
                    survey.act(Move::after(Tidings::Failed(fault.code)), Some(fault))?;
                }
            }
        }
    }
}
