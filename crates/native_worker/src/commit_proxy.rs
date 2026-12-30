use std::{
    cell::{OnceCell, RefCell},
    rc::Rc,
};

use crustacean_backup::database::{Database, Dialect};
use crustacean_commit_proxy::{
    admission::{Admission, Quotas},
    batch::commit,
    batcher::Limits,
    batching::{Rules, batch_commits},
    correspondence::{CostReports, QuotaReports, correspond},
    distribution::relay_metrics,
    exclusions::check_exclusion,
    expiry::expire_idempotency_ids,
    granules::GranuleService,
    locations::LocationService,
    office::{
        BatchRule, Call, Era, Listing, Load, MemoryRule, Pipeline, ProxyOffice, Readiness, Roll,
        hold_office,
    },
    pops::follow_remote_logs,
    queries::serve,
    rejoin::serve_rejoins,
    restoration::receive_state,
    snapshots::take_snapshot,
    tenant_ids::TenantIdService,
};
use crustacean_core::error::ErrorCode;
use crustacean_knobs::table;
use crustacean_management::idempotency::clean;
use crustacean_native_console::draft::NativeDraft;
use crustacean_native_database::office::NativeOffice;
use crustacean_native_network::service::{Asked, Inbox};
use crustacean_runtime::{
    crew::Crew,
    deadline::{TIMED_OUT, within},
    event::{Event, Severity},
    eventual::Eventual,
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
    promise::Promised,
    trigger::Watched,
};
use crustacean_wire::{
    domain::Flag,
    interface::{
        common::Void,
        database_info::{CommitLatencyBands, RecoveryState},
        proxy::CommitProxyInterface,
        recruitment::InitializeCommitProxyRequest,
    },
    reply::ReplyPromise,
    uid::Uid,
};
use crustacean_worker::role::{Role, Trait};
use futures::{FutureExt, future::select};

use crate::{
    commit_batch::NativeBatch,
    doors::Doors,
    employment::{Post, await_failure, refresh},
    front_desk::FrontDesk,
    household::{Household, News},
    key_ring::mode_name,
    proxy_data::{ProxyData, Room},
    proxy_inboxes::Switchboard,
    proxy_queries::{ExclusionCall, Query, StatePiece},
    proxy_stats::ProxyStats,
    samples::LatencyBands,
    voice::Voice,
};

pub struct NativeCommitProxy {
    household: Rc<Household>,
    voice: Voice,
    terms: InitializeCommitProxyRequest,
    news: Rc<Watched<Option<News>>>,
    stats: Rc<ProxyStats>,
    crew: Crew,
    failure: RefCell<Option<Inbox<ReplyPromise<Void>>>>,
    room: RefCell<Option<Room>>,
    desk: OnceCell<FrontDesk>,
    followed: RefCell<Promised<()>>,
    last_commit: RefCell<Eventual<()>>,
    bands: RefCell<Option<CommitLatencyBands>>,
    measuring: Crew,
}

fn entity(Uid { first, second }: Uid) -> [u64; 2] {
    [first, second]
}

fn unopened() -> Fault {
    Fault::violated("the office of a proxy is open")
}

fn listed(household: &Household, id: Uid) -> Listing {
    let news = household.news.get();
    let is_listed = news.is_some_and(|news| {
        let mut proxies = news.0.client.commit_proxies.iter();
        proxies.any(|proxy| proxy.commit.endpoint.token == id)
    });
    match is_listed {
        true => Listing::Listed,
        false => Listing::Missing,
    }
}

async fn clean_identities(host: Voice, data: Rc<ProxyData>) -> Result<(), Fault> {
    let tuning = data.household.tuning;
    let office = NativeOffice::new(&data.database);
    let rest = || host.pause(tuning.identity_interval, Priority::DEFAULT_DELAY);
    rest().await?;
    loop {
        let rested = rest();
        let draft = NativeDraft::from(data.database.begin(Dialect::ReadsItsWrites));
        clean(&office, &draft, tuning.identity_age).await?;
        rested.await?;
    }
}

impl NativeCommitProxy {
    pub fn recruit(doors: &Doors, asked: Asked<InitializeCommitProxyRequest>) {
        let Asked { request, caller } = asked;
        let household = doors.0.clone();
        let Switchboard {
            first,
            failure,
            inboxes,
        } = Switchboard::open(&household.network);
        let mut places = household.locality.entries.iter();
        let own = places.find(|entry| entry.key == b"processid"[..]);
        let interface = CommitProxyInterface {
            process_id: own.and_then(|entry| entry.value.clone()),
            provisional: Flag::Off,
            commit: doors.at(first),
        };
        let post = Post {
            role: Role::CommitProxy,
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
        post.show(host, "recruited.commit", &interface.commit);
        post.show(
            host,
            "recruited.getConsistentReadVersion",
            &interface.get_read_version(),
        );
        post.show(
            host,
            "recruited.getKeyServersLocations",
            &interface.get_key_locations(),
        );
        post.show(
            host,
            "recruited.getStorageServerRejoinInfo",
            &interface.get_storage_rejoin_info(),
        );
        post.show(host, "recruited.waitFailure", &interface.wait_failure());
        post.show(host, "recruited.txnState", &interface.transaction_state());
        post.show(host, "recruited.getTenantId", &interface.get_tenant_id());
        let voice = Voice {
            host: host.clone(),
            id: first,
        };
        let stats = ProxyStats::new(
            &voice,
            &household.histograms,
            request.recovery_transaction_version,
        );
        let news = Rc::new(Watched::new(None));
        let office = Self {
            room: RefCell::new(Some(Room {
                household: household.clone(),
                voice: voice.clone(),
                terms: request.clone(),
                inboxes,
                stats: stats.clone(),
                news: news.clone(),
            })),
            household: household.clone(),
            voice,
            terms: request,
            news,
            stats,
            crew: Crew::default(),
            failure: RefCell::new(Some(failure)),
            desk: OnceCell::new(),
            followed: RefCell::new(Promised::never()),
            last_commit: RefCell::new(Eventual::ready(())),
            bands: RefCell::default(),
            measuring: Crew::default(),
        };
        post.employ(&household, hold_office(office).boxed_local());
        caller.answer(Ok(interface));
    }

    fn data(&self) -> Result<Rc<ProxyData>, Fault> {
        let desk = self.desk.get().ok_or_else(unopened)?;
        Ok(desk.0.clone())
    }

    fn is_ours(&self, news: &News) -> bool {
        news.0.master_lifetime == self.terms.master_lifetime
    }

    fn recovery_of(&self, news: &News) -> i32 {
        match self.is_ours(news) {
            true => news.0.recovery_state as i32,
            false => 0,
        }
    }

    fn serve(&self, desk: &FrontDesk) {
        let crew = &desk.0.crew;
        crew.add(follow_remote_logs(desk.clone()));
        crew.add(serve::<_, TenantIdService>(desk.clone()));
        crew.add(serve::<_, LocationService>(desk.clone()));
        crew.add(serve::<_, GranuleService>(desk.clone()));
        crew.add(serve_rejoins(desk.clone()));
        crew.add(relay_metrics(desk.clone()));
        crew.add(correspond::<_, CostReports>(desk.clone()));
        if desk.0.is_first() {
            crew.add(clean_identities(self.voice.clone(), desk.0.clone()));
        }
        crew.add(expire_idempotency_ids(desk.clone()));
        crew.add(correspond::<_, QuotaReports>(desk.clone()));
    }

    fn memory_limit(&self) -> i64 {
        let knobs = &self.household.knobs;
        MemoryRule {
            hard_limit: self.household.tuning.most_held_commits,
            server_limit: self.household.memory as i64,
            share: knobs.get(&table::COMMIT_BATCHES_MEM_FRACTION_OF_TOTAL),
            scale: knobs.get(&table::COMMIT_BATCHES_MEM_TO_TOTAL_MEM_SCALE_FACTOR),
        }
        .limit()
    }

    fn at_the_desk(&self, begin: impl FnOnce(&FrontDesk)) {
        self.desk.get().map(begin).unwrap_or_default();
    }
}

impl ProxyOffice for NativeCommitProxy {
    fn enter(&self) {
        let mode = Event::info(c"CPEncryptionAtRestMode")
            .about(entity(self.voice.id))
            .detail(c"Mode", mode_name(self.terms.encryption.kind));
        self.voice.report(mode);
        let failure = self.failure.take();
        failure
            .into_iter()
            .for_each(|failure| self.crew.add(await_failure(failure)));
        let host = self.voice.host.clone();
        self.crew
            .add(refresh(host, Role::CommitProxy, self.voice.id));
        self.stats.log(&self.crew);
    }

    fn leave(&self) {
        self.crew.dismiss();
        self.measuring.dismiss();
        self.at_the_desk(|desk| desk.0.crew.dismiss());
    }

    fn readiness(&self) -> Readiness {
        let news = self.news.get();
        let is_ready = news.is_some_and(|news| {
            self.recovery_of(&news) >= RecoveryState::RecoveryTransaction as i32
        });
        match is_ready {
            true => Readiness::Ready,
            false => Readiness::Waiting,
        }
    }

    fn own_news(&self) -> Operation<()> {
        self.news.next_change().boxed_local()
    }

    fn open(&self) -> Result<(), Fault> {
        self.followed.replace(self.news.next_change());
        let room = self.room.take().ok_or_else(unopened)?;
        let desk = FrontDesk(ProxyData::open(room)?);
        self.adopt_latency_bands();
        let limit = Event::info(c"CommitBatchesMemoryLimit")
            .unnamed()
            .detail(c"BytesLimit", self.memory_limit());
        self.voice.report(limit);
        self.serve(&desk);
        self.desk.set(desk).unwrap_or_default();
        Ok(())
    }

    fn recovered(&self) -> Operation<()> {
        let data = self.data();
        async move { data?.world.store.recovered().await }.boxed_local()
    }

    fn begin_batching(&self) {
        let news = self.news.get();
        let proxies = news.map_or(1, |news| news.0.client.commit_proxies.len());
        let knobs = &self.household.knobs;
        let batch = BatchRule {
            least: knobs.get(&table::COMMIT_TRANSACTION_BATCH_BYTES_MIN) as i32,
            most: knobs.get(&table::COMMIT_TRANSACTION_BATCH_BYTES_MAX) as i32,
            base: knobs.get(&table::COMMIT_TRANSACTION_BATCH_BYTES_SCALE_BASE),
            power: knobs.get(&table::COMMIT_TRANSACTION_BATCH_BYTES_SCALE_POWER),
        };
        let rules = Rules {
            limits: Limits {
                transactions: knobs.get(&table::COMMIT_TRANSACTION_BATCH_COUNT_MAX) as usize,
                desired_bytes: i64::from(batch.bytes(proxies)),
                longest_transaction: knobs.get(&table::TRANSACTION_SIZE_LIMIT),
                interval_from_idle: knobs.get(&table::COMMIT_TRANSACTION_BATCH_INTERVAL_FROM_IDLE),
                trigger_delay: knobs.get(&table::COMMIT_TRIGGER_DELAY),
            },
            longest_interval: knobs.get(&table::MAX_COMMIT_BATCH_INTERVAL),
            admission: Admission {
                memory: self.memory_limit(),
                warning: knobs.get(&table::PACKET_WARNING),
                quotas: match knobs.get(&table::STORAGE_QUOTA_ENABLED) {
                    true => Quotas::Enforced,
                    false => Quotas::Ignored,
                },
            },
        };
        self.at_the_desk(|desk| desk.0.crew.add(batch_commits(desk.clone(), rules)));
    }

    fn listen(&self, call: Call) -> Operation<()> {
        match (call, self.data()) {
            (_, Err(fault)) => std::future::ready(Err(fault)).boxed_local(),
            (Call::News, Ok(_)) => self.followed.borrow().clone().boxed_local(),
            (Call::Failure, Ok(data)) => {
                let failures = select(self.crew.failure(), data.crew.failure());
                let failure = async {
                    let failure = failures.await.factor_first().0;
                    failure.map_err(|fault| match fault.code {
                        ErrorCode::BROKEN_PROMISE => Fault::genuine(ErrorCode::TLOG_FAILED),
                        _ => fault,
                    })
                };
                failure.boxed_local()
            }
            (Call::Batch, Ok(data)) => async move {
                let batch = data.batches.next().await?;
                data.arrivals.batch.replace(Some(batch));
                Ok(())
            }
            .boxed_local(),
            (Call::Snapshot, Ok(data)) => async move {
                let asked = data.inboxes.snapshots.next().await?;
                data.arrivals.snapshot.replace(Some(asked));
                Ok(())
            }
            .boxed_local(),
            (Call::Exclusion, Ok(data)) => async move {
                let asked = data.inboxes.exclusions.next().await?;
                data.arrivals.exclusion.replace(Some(asked));
                Ok(())
            }
            .boxed_local(),
            (Call::State, Ok(data)) => async move {
                let asked = data.inboxes.state.next().await?;
                data.arrivals.state.replace(Some(asked));
                Ok(())
            }
            .boxed_local(),
        }
    }

    fn follow_news(&self) {
        self.followed.replace(self.news.next_change());
    }

    fn era(&self) -> Era {
        let news = self.news.get();
        let state = news.map_or(0, |news| self.recovery_of(&news));
        match state {
            state if state < RecoveryState::RecoveryTransaction as i32 => Era::Foreign,
            state if state < RecoveryState::AcceptingCommits as i32 => Era::Recovering,
            _ => Era::Accepting,
        }
    }

    fn adopt_log_system(&self) -> Result<(), Fault> {
        let news = self.news.get().ok_or_else(unopened)?;
        self.data()?.adopt_log_system(&news)
    }

    fn adopt_latency_bands(&self) {
        let news = self.news.get();
        let wanted = news.and_then(|news| news.0.latency_bands.clone());
        let wanted = wanted.map(|bands| bands.commits);
        if *self.bands.borrow() != wanted {
            self.measuring.dismiss();
            let present = i64::from(wanted.is_some());
            let updating = Event::info(c"LatencyBandCommitUpdatingConfig")
                .unnamed()
                .detail(c"Present", present);
            self.voice.report(updating);
            let limits = wanted.as_ref().map(|wanted| &wanted.latencies.bands);
            let limits = limits.filter(|limits| !limits.is_empty());
            let bands = limits.map(|limits| {
                let now = self.voice.now();
                LatencyBands::new(c"CommitLatencyBands", self.voice.id, limits, now)
            });
            bands.iter().for_each(|bands| {
                let host = self.voice.host.clone();
                self.measuring.add(bands.clone().log(host));
            });
            self.stats.bands.replace(bands);
            self.bands.replace(wanted);
        }
    }

    fn load(&self) -> Load {
        let desk = self.desk.get();
        let is_filled = desk.is_some_and(|desk| {
            let batch = desk.0.arrivals.batch.borrow();
            batch.as_ref().is_some_and(|batch| !batch.calls.is_empty())
        });
        match is_filled {
            true => Load::Filled,
            false => Load::Empty,
        }
    }

    fn pipeline(&self) -> Pipeline {
        match self.last_commit.borrow().is_settled() {
            true => Pipeline::Idle,
            false => Pipeline::Committing,
        }
    }

    fn commit(&self) {
        self.at_the_desk(|FrontDesk(data)| {
            let batch = data.arrivals.batch.take();
            batch.into_iter().for_each(|batch| {
                let work = commit(NativeBatch::new(data, batch));
                let host = self.voice.clone();
                let patience = data.knob(&table::COMMIT_PROXY_LIVENESS_TIMEOUT);
                let committed = Eventual::launch(async move {
                    let committed = within(&host, patience, work).await;
                    committed.map_err(|fault| match fault {
                        TIMED_OUT => Fault::genuine(ErrorCode::FAILED_TO_PROGRESS),
                        fault => fault,
                    })
                });
                data.crew.add(committed.clone().into_future());
                self.last_commit.replace(committed);
            });
        });
    }

    fn skip_batch(&self) {
        self.at_the_desk(|FrontDesk(data)| drop(data.arrivals.batch.take()));
    }

    fn take_snapshot(&self) {
        self.at_the_desk(|desk| {
            let FrontDesk(data) = desk;
            let asked = data.arrivals.snapshot.take();
            asked
                .into_iter()
                .for_each(|asked| data.crew.add(take_snapshot(desk.clone(), Query(asked))));
        });
    }

    fn check_exclusion(&self) {
        self.at_the_desk(|desk| {
            let FrontDesk(data) = desk;
            let asked = data.arrivals.exclusion.take();
            asked.into_iter().for_each(|asked| {
                let call = ExclusionCall::new(data, asked);
                data.crew.add(check_exclusion(desk.clone(), call));
            });
        });
    }

    fn receive_state(&self) {
        self.at_the_desk(|desk| {
            let FrontDesk(data) = desk;
            let asked = data.arrivals.state.take();
            asked.into_iter().for_each(|asked| {
                let part = StatePiece(asked);
                data.crew.add(receive_state(desk.clone(), part));
            });
        });
    }

    fn roll(&self) -> Roll {
        let count = |news: Option<News>| news.map_or(0, |news| news.0.recovery_count);
        Roll {
            listing: listed(&self.household, self.voice.id),
            recruited: self.terms.recovery_count,
            published: count(self.household.news.get()),
            known: count(self.news.get()),
        }
    }

    fn adopt_news(&self) {
        self.news.set(self.household.news.get());
    }

    fn news(&self) -> Operation<()> {
        self.household.news.next_change().boxed_local()
    }

    fn report_end(&self, severity: Severity, fault: &Fault) {
        let ended = Event::new(severity, c"CommitProxyTerminated").about(entity(self.voice.id));
        self.voice.report(ended.because(*fault));
    }
}
