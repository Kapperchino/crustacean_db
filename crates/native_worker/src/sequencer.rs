use std::{cell::RefCell, ffi::CStr, rc::Rc};

use bytes::Bytes;
use crustacean_core::{error::ErrorCode, key::KeyRange, version::Version};
use crustacean_native_coordinator::requests::arrivals;
use crustacean_native_network::{
    service::{Asked, Caller, Inbox, Place, Remote, Vacancy},
    station::{Native, NativeNetwork},
};
use crustacean_resolver::split::{Edge, Split, SplitRequest};
use crustacean_runtime::{
    call::{Answer, Call},
    crew::Crew,
    event::Event,
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use crustacean_sequencer::{
    assignment::{Assignment, AssignmentRequest, ProxyId, RequestNumber},
    balancer::{Balance, Resolver},
    committed::{Lock, Report, Snapshot},
    pace::{Drift, Pace},
    sequencer::{Meter, Metric, Recovery, ReportAnswer, Sequencer, Settings},
};
use crustacean_wire::{
    domain::Flag,
    identity::Identified,
    interface::{
        common::{VersionVector, Void},
        master::{
            GetCommitVersionReply, GetCommitVersionRequest, LifetimeToken,
            LiveCommittedVersionReply, LiveCommittedVersionRequest, MasterInterface,
            ReportCommittedVersionRequest, ResolverMove, UpdateRecoveryDataRequest,
        },
        recruitment::RecruitMasterRequest,
        resolver::{ResolutionMetricsRequest, ResolutionSplitRequest, ResolverInterface},
    },
    reply::{ReplyPromise, Request},
    uid::Uid,
    value::Value,
};
use crustacean_worker::role::Role;
use futures::{
    FutureExt,
    future::{Either, pending, select, select_all},
};

use crate::{
    counters::{Counters, Ledger},
    doors::Doors,
    employment::{Post, refresh},
    household::Household,
    tuning::Tuning,
    voice::Voice,
};

const COUNTERS: [&CStr; 5] = [
    c"GetCommitVersionRequests",
    c"GetLiveCommittedVersionRequests",
    c"ReportLiveCommittedVersionRequests",
    c"WaitForPrevCommitRequests",
    c"NonWaitForPrevCommitRequests",
];
const VERSIONS_PER_SECOND: i64 = 1_000_000;
const DRIFT: Drift = Drift {
    fraction: 0.1,
    limit: VERSIONS_PER_SECOND,
};
const CONTROLLER_PATIENCE: f64 = 10.0;
const NORMAL_ENDS: [ErrorCode; 14] = [
    ErrorCode::COORDINATED_STATE_CONFLICT,
    ErrorCode::NO_MORE_SERVERS,
    ErrorCode::TLOG_STOPPED,
    ErrorCode::NEW_COORDINATORS_TIMED_OUT,
    ErrorCode::BROKEN_PROMISE,
    ErrorCode::RECRUITMENT_FAILED,
    ErrorCode::WORKER_REMOVED,
    ErrorCode::CLUSTER_RECOVERY_FAILED,
    ErrorCode::MASTER_MAX_VERSIONS_IN_FLIGHT,
    ErrorCode::TLOG_FAILED,
    ErrorCode::COMMIT_PROXY_FAILED,
    ErrorCode::RESOLVER_FAILED,
    ErrorCode::BACKUP_WORKER_FAILED,
    ErrorCode::GRV_PROXY_FAILED,
];
const RETRY: f64 = 0.1;
const ALL_KEYS_END: &[u8] = b"\xff\xff";

type Sequencing = Sequencer<Voice, Tally, RemoteResolver>;

#[derive(Clone)]
struct Tally {
    host: Native,
    counters: Rc<Counters>,
}

impl Meter for Tally {
    fn count(&self, metric: Metric) {
        let index = match metric {
            Metric::AssignmentRequest => 0,
            Metric::SnapshotRequest => 1,
            Metric::Report => 2,
            Metric::DelayedReport { .. } => 3,
            Metric::PromptReport => 4,
        };
        self.counters.add(self.host.now(), index, 1);
    }
}

struct Reply<T: Identified + Value>(Caller<T>);

impl Answer<Assignment> for Reply<GetCommitVersionReply> {
    fn send(self, assignment: Assignment) {
        let moves = assignment.changes.moves.iter();
        self.0.answer(Ok(GetCommitVersionReply {
            resolver_changes: moves
                .map(|change| ResolverMove {
                    range: change.range.clone(),
                    destination: change.to.0 as i32,
                })
                .collect(),
            resolver_changes_version: assignment.changes.since,
            version: assignment.version,
            previous_version: assignment.previous,
            request_number: assignment.number.0,
        }));
    }

    fn withhold(self) {
        self.0.withhold();
    }
}

impl Answer<Snapshot> for Reply<LiveCommittedVersionReply> {
    fn send(self, snapshot: Snapshot) {
        self.0.answer(Ok(LiveCommittedVersionReply {
            debug_id: None,
            version: snapshot.version,
            locked: match snapshot.lock {
                Lock::Locked => Flag::On,
                Lock::Unlocked => Flag::Off,
            },
            metadata_version: snapshot.metadata_version,
            minimum_known_committed: snapshot.known_committed,
            version_vector: VersionVector::at(Version::NONE),
        }));
    }

    fn withhold(self) {
        self.0.withhold();
    }
}

impl Answer<()> for Reply<Void> {
    fn send(self, (): ()) {
        self.0.answer(Ok(Void {}));
    }

    fn withhold(self) {
        self.0.withhold();
    }
}

impl ReportAnswer for Reply<Void> {
    fn supersede(&self, _version: Version) {}
}

struct RemoteResolver {
    network: NativeNetwork,
    load: Place,
    split: Place,
}

impl RemoteResolver {
    fn new(network: &NativeNetwork, interface: &ResolverInterface) -> Self {
        Self {
            network: network.clone(),
            load: Place::from(&interface.metrics),
            split: Place::from(&interface.split),
        }
    }

    async fn insist<Q: Request>(
        network: NativeNetwork,
        place: Place,
        request: impl Fn(ReplyPromise<Q::Reply>) -> Q,
    ) -> Result<Q::Reply, Fault>
    where
        Q::Reply: Clone + 'static,
    {
        let remote: Remote<Q> = Remote::at(&network, place);
        let mut answer = remote.ask(&request).await;
        while let Err(Fault {
            code: ErrorCode::REQUEST_MAYBE_DELIVERED,
            ..
        }) = answer
        {
            let host = network.station();
            host.pause(RETRY, Priority::RESOLUTION_METRICS).await?;
            answer = remote.ask(&request).await;
        }
        match answer {
            Err(Fault {
                code: ErrorCode::BROKEN_PROMISE,
                ..
            }) => pending().await,
            answer => answer,
        }
    }
}

impl Resolver for RemoteResolver {
    fn load(&self) -> Operation<i64> {
        let asked = Self::insist(self.network.clone(), self.load, |reply| {
            ResolutionMetricsRequest { reply }
        });
        async move { asked.await.map(|reply| reply.value) }.boxed_local()
    }

    fn split(&self, request: &SplitRequest) -> Operation<Split> {
        let SplitRequest {
            range,
            amount,
            edge,
        } = request.clone();
        let asked = Self::insist(self.network.clone(), self.split, move |reply| {
            ResolutionSplitRequest {
                range: range.clone(),
                offset: amount,
                front: match edge {
                    Edge::Front => Flag::On,
                    Edge::Back => Flag::Off,
                },
                reply,
            }
        });
        async move {
            let reply = asked.await?;
            Ok(Split {
                key: reply.key,
                used: reply.used,
            })
        }
        .boxed_local()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Audience {
    Granted,
    Missed,
}

struct Desks {
    assignments: Inbox<GetCommitVersionRequest>,
    snapshots: Inbox<LiveCommittedVersionRequest>,
    reports: Inbox<ReportCommittedVersionRequest>,
    recoveries: Inbox<UpdateRecoveryDataRequest>,
}

impl Desks {
    fn open(self, network: &NativeNetwork, sequencing: &Rc<Sequencing>, crew: &Crew) {
        let assignments = arrivals(self.assignments, |asked| Call {
            question: AssignmentRequest {
                proxy: proxy(asked.request.proxy),
                number: RequestNumber(asked.request.request_number),
                processed: RequestNumber(asked.request.most_recent_processed_request),
            },
            answer: Reply(asked.caller),
        });
        let snapshots = arrivals(self.snapshots, |asked| Call {
            question: (),
            answer: Reply(asked.caller),
        });
        let reports = arrivals(self.reports, report);
        let known = network.clone();
        let recoveries = arrivals(self.recoveries, move |asked| recovery(&known, asked));
        crew.add(sequencing.clone().assign_versions(assignments));
        crew.add(sequencing.clone().track_committed(snapshots, reports));
        crew.add(sequencing.clone().recover(recoveries));
    }
}

pub struct NativeSequencer {
    household: Rc<Household>,
    terms: RecruitMasterRequest,
    interface: MasterInterface,
    desks: RefCell<Option<Desks>>,
    _failure: Inbox<ReplyPromise<Void>>,
}

fn entity(id: Uid) -> [u64; 2] {
    [id.first, id.second]
}

fn spelled(token: LifetimeToken) -> String {
    format!("{}#{}", token.cluster_controller.abbreviated(), token.count)
}

fn proxy(id: Uid) -> ProxyId {
    ProxyId(entity(id))
}

fn recovery(
    network: &NativeNetwork,
    Asked { request, caller }: Asked<UpdateRecoveryDataRequest>,
) -> Call<Recovery<RemoteResolver>, Reply<Void>> {
    let proxies = request.commit_proxies.iter();
    let resolvers = request.resolvers.iter();
    Call {
        question: Recovery {
            first_version: request.recovery_transaction_version,
            last_epoch_end: request.last_epoch_end,
            epoch: request.version_epoch.map(Version),
            primary_locality: request.primary_locality.0,
            proxies: proxies
                .map(|interface| proxy(interface.commit.endpoint.token))
                .collect(),
            resolvers: resolvers
                .map(|interface| RemoteResolver::new(network, interface))
                .collect(),
        },
        answer: Reply(caller),
    }
}

fn report(
    Asked { request, caller }: Asked<ReportCommittedVersionRequest>,
) -> Call<Report, Reply<Void>> {
    Call {
        question: Report {
            version: request.version,
            lock: match request.locked {
                Flag::On => Lock::Locked,
                Flag::Off => Lock::Unlocked,
            },
            metadata_version: request.metadata_version,
            known_committed: request.minimum_known_committed,
            after: None,
        },
        answer: Reply(caller),
    }
}

fn settings(tuning: &Tuning) -> Settings {
    Settings {
        pace: Pace {
            per_second: VERSIONS_PER_SECOND,
            longest_step: tuning.longest_version_step,
            drift: DRIFT,
        },
        balance: Balance {
            interval: tuning.balance_interval,
            tolerance: tuning.balance_tolerance,
            keys: KeyRange::until_key(Bytes::from_static(ALL_KEYS_END)),
        },
    }
}

fn is_expected(code: ErrorCode) -> bool {
    NORMAL_ENDS.contains(&code)
}

impl NativeSequencer {
    pub fn recruit(doors: &Doors, asked: Asked<RecruitMasterRequest>) {
        let Asked { request, caller } = asked;
        let household = doors.0.clone();
        let sequencer = Self::open(doors, request);
        let interface = sequencer.interface.clone();
        let post = Post {
            role: Role::Master,
            id: sequencer.id(),
        };
        post.begin(&household);
        let host = household.host();
        post.show(host, "recruited.waitFailure", &interface.wait_failure);
        post.show(
            host,
            "recruited.getCommitVersion",
            &interface.get_commit_version(),
        );
        post.show(
            host,
            "recruited.getLiveCommittedVersion",
            &interface.get_live_committed_version(),
        );
        post.show(
            host,
            "recruited.reportLiveCommittedVersion",
            &interface.report_live_committed_version(),
        );
        post.show(
            host,
            "recruited.updateRecoveryData",
            &interface.update_recovery_data(),
        );
        post.employ(&household, sequencer.reign().boxed_local());
        caller.answer(Ok(interface));
    }

    fn open(doors: &Doors, terms: RecruitMasterRequest) -> Self {
        let household = doors.0.clone();
        let network = &household.network;
        let failure = Vacancy::new(network, Priority::DEFAULT_ENDPOINT);
        let assignments = Vacancy::new(network, Priority::GET_CONSISTENT_READ_VERSION);
        let snapshots = Vacancy::new(network, Priority::GET_LIVE_COMMITTED_VERSION);
        let reports = Vacancy::new(network, Priority::REPORT_LIVE_COMMITTED_VERSION);
        let recoveries = Vacancy::new(network, Priority::UPDATE_RECOVERY_TRANSACTION_VERSION);
        let first = network.insert_adjacent(&[
            failure.stream,
            assignments.stream,
            snapshots.stream,
            reports.stream,
            recoveries.stream,
        ])[0];
        Self {
            interface: MasterInterface {
                locality: household.locality.clone(),
                wait_failure: doors.at(first),
            },
            _failure: failure.at(first),
            desks: RefCell::new(Some(Desks {
                assignments: assignments.at(first.adjusted(1)),
                snapshots: snapshots.at(first.adjusted(2)),
                reports: reports.at(first.adjusted(3)),
                recoveries: recoveries.at(first.adjusted(4)),
            })),
            household,
            terms,
        }
    }

    fn id(&self) -> Uid {
        self.interface.get_commit_version().endpoint.token
    }

    fn terminated(&self) -> Event {
        Event::info(c"MasterTerminated").about(entity(self.id()))
    }

    fn audience(&self) -> Option<Audience> {
        let controller = self.household.controller_id();
        let informed = self.household.news.get();
        let informed_by = informed.map(|news| news.edition().controller);
        (controller.is_some() && controller == informed_by).then_some(Audience::Granted)
    }

    async fn await_controller(&self) -> Result<Audience, Fault> {
        let host = self.household.host();
        let mut patience = host.pause(CONTROLLER_PATIENCE, Priority::DEFAULT_DELAY);
        let mut audience = self.audience();
        while audience.is_none() {
            let changes = [
                self.household.foyer.leader.next_change(),
                self.household.news.next_change(),
            ];
            audience = match select(select_all(changes), &mut patience).await {
                Either::Left(((changed, ..), _)) => changed.map(|()| self.audience())?,
                Either::Right((late, _)) => late.map(|()| Some(Audience::Missed))?,
            };
        }
        audience.ok_or(Fault::INTERNAL)
    }

    fn successor(&self) -> Option<LifetimeToken> {
        let news = self.household.news.get()?;
        let own = &self.terms.lifetime;
        let latest = news.0.master_lifetime.clone();
        let is_latest = news.0.master.get_commit_version().endpoint.token == self.id();
        let is_valid = own.cluster_controller == latest.cluster_controller
            && (own.count >= latest.count || is_latest);
        (!is_valid).then_some(latest)
    }

    async fn await_successor(&self) -> Result<(), Fault> {
        let mut successor = self.successor();
        while successor.is_none() {
            self.household.news.next_change().await?;
            successor = self.successor();
        }
        successor.into_iter().for_each(|successor| {
            let replaced = self
                .terminated()
                .detail(c"Reason", "LifetimeToken")
                .detail(c"MyToken", spelled(self.terms.lifetime.clone()))
                .detail(c"CurrentToken", spelled(successor));
            self.household.host().report(replaced);
        });
        Err(Fault::genuine(ErrorCode::WORKER_REMOVED))
    }

    async fn reign(self) -> Result<(), Fault> {
        match self.await_controller().await? {
            Audience::Granted => self.serve().await,
            Audience::Missed => {
                let nobody = Uid::default();
                let informed = self.household.news.get();
                let informed_by = informed.map(|news| news.edition().controller);
                let controller = self.household.controller_id();
                let late = self
                    .terminated()
                    .detail(c"Reason", "Timeout")
                    .detail(c"CCInterface", controller.unwrap_or(nobody).abbreviated())
                    .detail(
                        c"DBInfoInterface",
                        informed_by.unwrap_or(nobody).abbreviated(),
                    );
                self.household.host().report(late);
                Ok(())
            }
        }
    }

    fn start(&self, crew: &Crew) {
        let network = &self.household.network;
        let host = self.household.host().clone();
        let id = self.id();
        let tally = Tally {
            host: host.clone(),
            counters: Rc::new(Counters::named(&COUNTERS)),
        };
        let sequencing: Rc<Sequencing> = Sequencer::new(
            Voice {
                host: host.clone(),
                id,
            },
            tally.clone(),
            settings(&self.household.tuning),
        );
        let ledger = Ledger {
            kind: c"MasterMetrics",
            topic: "MasterMetrics",
            id,
        };
        let named = self.household.locality.entries.iter();
        let is_placed = named.clone().any(|entry| entry.key == b"dcid"[..]);
        if self.terms.force_recovery == Flag::On && !is_placed {
            host.report(Event::error(c"ForcedRecoveryRequiresDcID").unnamed());
        }
        crew.add(tally.counters.log(host.clone(), ledger, |event| event));
        crew.add(sequencing.clone().balance());
        crew.add(refresh(host, Role::Master, id));
        let desks = self.desks.take();
        desks
            .into_iter()
            .for_each(|desks| desks.open(network, &sequencing, crew));
    }

    async fn serve(self) -> Result<(), Fault> {
        let crew = Crew::default();
        self.start(&crew);
        let host = self.household.host().clone();
        let lifetime = Event::info(c"MasterLifetime")
            .about(entity(self.id()))
            .detail(c"LifetimeToken", spelled(self.terms.lifetime.clone()));
        host.report(lifetime);
        let watched = Box::pin(self.await_successor());
        let outcome = select(crew.failure(), watched).await.factor_first().0;
        host.pause(0.0, Priority::DEFAULT_DELAY).await?;
        crew.dismiss();
        match outcome {
            Err(fault) if is_expected(fault.code) => {
                host.report(self.terminated().because(fault));
                Ok(())
            }
            outcome => outcome,
        }
    }
}
