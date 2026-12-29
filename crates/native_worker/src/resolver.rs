use std::{cell::RefCell, convert::Infallible, ffi::CStr, rc::Rc};

use bytes::Bytes;
use crustacean_commit_proxy::{assembly::Place, restoration::StatePart, world::Row};
use crustacean_core::key::KeyRange;
use crustacean_native_coordinator::requests::arrivals;
use crustacean_native_network::{
    service::{Asked, Inbox},
    station::Native,
};
use crustacean_resolver::{
    office::{Call, Readiness, ResolverOffice, Standing, hold_office},
    resolver::{Balancing, Resolver, Settings},
    sample::Sampling,
    split::{Edge, Split, SplitRequest},
};
use crustacean_runtime::{
    call::{self, Answer},
    crew::Crew,
    event::Event,
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use crustacean_wire::{
    address::RequestStream,
    domain::Flag,
    interface::{
        common::Void,
        database_info::RecoveryState,
        recruitment::InitializeResolverRequest,
        resolver::{
            ResolutionMetricsReply, ResolutionMetricsRequest, ResolutionSplitReply,
            ResolutionSplitRequest, ResolveBatchRequest, ResolverInterface,
            TransactionStateRequest,
        },
        settings::EncryptionKind,
    },
    reply::ReplyPromise,
    uid::Uid,
};
use crustacean_worker::role::Role;
use futures::{FutureExt, StreamExt, future::pending};

use crate::{
    counters::{Counters, Ledger},
    doors::Doors,
    employment::{Post, await_failure, refresh},
    household::Household,
    resolving::{BatchCall, Loyal, Stopwatches, Tally},
    tuning::Tuning,
    voice::Voice,
};

const COUNTERS: [&CStr; 15] = [
    c"ResolveBatchIn",
    c"ResolveBatchStart",
    c"ResolvedTransactions",
    c"ResolvedBytes",
    c"ResolvedReadConflictRanges",
    c"ResolvedWriteConflictRanges",
    c"TransactionsAccepted",
    c"TransactionsTooOld",
    c"TransactionsConflicted",
    c"ResolvedStateTransactions",
    c"ResolvedStateMutations",
    c"ResolvedStateBytes",
    c"ResolveBatchOut",
    c"MetricsRequests",
    c"SplitRequests",
];
const REST: f64 = 0.0001;
const LONGEST_SPLIT_KEY: usize = 5_000;
const COST_PER_KEY: i64 = 100;
const SAMPLE_INTERVAL: f64 = 0.1;
const ALL_KEYS_END: &[u8] = b"\xff\xff";

type Resolving = Resolver<Voice, Tally, Loyal, BatchCall>;

struct LoadCall(Asked<ResolutionMetricsRequest>);

impl Answer<i64> for LoadCall {
    fn send(self, value: i64) {
        self.0.caller.answer(Ok(ResolutionMetricsReply { value }));
    }

    fn withhold(self) {
        self.0.caller.withhold();
    }
}

struct SplitCall(Asked<ResolutionSplitRequest>);

impl Answer<Split> for SplitCall {
    fn send(self, Split { key, used }: Split) {
        self.0.caller.answer(Ok(ResolutionSplitReply { key, used }));
    }

    fn withhold(self) {
        self.0.caller.withhold();
    }
}

pub struct NoPart(Infallible);

impl StatePart for NoPart {
    fn sequence(&self) -> i64 {
        match self.0 {}
    }

    fn place(&self) -> Place {
        match self.0 {}
    }
}

struct Desks {
    batches: Inbox<ResolveBatchRequest>,
    loads: Inbox<ResolutionMetricsRequest>,
    splits: Inbox<ResolutionSplitRequest>,
    failure: Inbox<ReplyPromise<Void>>,
}

pub struct NativeResolver {
    household: Rc<Household>,
    terms: InitializeResolverRequest,
    interface: ResolverInterface,
    resolver: Rc<Resolving>,
    tally: Tally,
    desks: RefCell<Option<Desks>>,
    state: Rc<Inbox<TransactionStateRequest>>,
    crew: Crew,
}

fn settings(terms: &InitializeResolverRequest, tuning: &Tuning) -> Settings {
    Settings {
        proxies: terms.commit_proxy_count as usize,
        window: tuning.conflict_window,
        state_limit: tuning.resolver_state_limit,
        rest: REST,
        keys: KeyRange::until_key(Bytes::from_static(ALL_KEYS_END)),
        sampling: Sampling {
            unit: tuning.sample_unit,
            longest_key: LONGEST_SPLIT_KEY,
        },
        balancing: (terms.resolver_count > 1).then_some(Balancing {
            cost_per_key: COST_PER_KEY,
            memory: tuning.sample_memory,
            interval: SAMPLE_INTERVAL,
        }),
    }
}

fn described(kind: EncryptionKind) -> &'static str {
    match kind {
        EncryptionKind::Disabled => "disabled",
        EncryptionKind::DomainAware => "domain_aware",
        EncryptionKind::ClusterAware => "cluster_aware",
    }
}

fn entity(id: Uid) -> [u64; 2] {
    [id.first, id.second]
}

impl NativeResolver {
    pub fn recruit(doors: &Doors, asked: Asked<InitializeResolverRequest>) {
        let Asked { request, caller } = asked;
        let household = doors.0.clone();
        let office = Self::open(doors, request);
        let interface = office.interface.clone();
        let post = Post {
            role: Role::Resolver,
            id: interface.id,
        };
        post.begin(&household);
        let host = household.host();
        post.show(host, "recruited.resolve", &interface.resolve);
        post.show(host, "recruited.metrics", &interface.metrics);
        post.show(host, "recruited.split", &interface.split);
        post.show(host, "recruited.waitFailure", &interface.wait_failure);
        post.employ(&household, hold_office(office).boxed_local());
        caller.answer(Ok(interface));
    }

    fn open(doors: &Doors, terms: InitializeResolverRequest) -> Self {
        let household = doors.0.clone();
        let network = &household.network;
        let host = household.host().clone();
        let usual = Priority::DEFAULT_ENDPOINT;
        let desks = Desks {
            batches: Inbox::open(network, usual),
            loads: Inbox::open(network, Priority::RESOLUTION_METRICS),
            splits: Inbox::open(network, Priority::RESOLUTION_METRICS),
            failure: Inbox::open(network, usual),
        };
        let state = Rc::new(Inbox::open(network, usual));
        let at = |token| -> RequestStream { doors.at(token) };
        let tally = Tally {
            host: host.clone(),
            counters: Rc::new(Counters::named(&COUNTERS)),
            stopwatches: Stopwatches::new(&household.histograms),
        };
        let id = Uid::random();
        Self {
            interface: ResolverInterface {
                id,
                locality: household.locality.clone(),
                resolve: at(desks.batches.token()),
                metrics: at(desks.loads.token()),
                split: at(desks.splits.token()),
                wait_failure: at(desks.failure.token()),
                transaction_state: at(state.token()),
            },
            resolver: Resolver::new(
                Voice { host, id },
                tally.clone(),
                Loyal,
                settings(&terms, &household.tuning),
            ),
            desks: RefCell::new(Some(desks)),
            crew: Crew::default(),
            household,
            terms,
            tally,
            state,
        }
    }

    fn serve(&self, desks: Desks) {
        let Desks {
            batches,
            loads,
            splits,
            failure,
        } = desks;
        let host = self.household.host().clone();
        self.crew.add(await_failure(failure));
        let batches = arrivals(batches, move |asked| BatchCall::new(&host, asked));
        let loads = arrivals(loads, |asked| call::Call {
            question: (),
            answer: LoadCall(asked),
        });
        let splits = arrivals(splits, |asked: Asked<ResolutionSplitRequest>| call::Call {
            question: SplitRequest {
                range: asked.request.range.clone(),
                amount: asked.request.offset,
                edge: match asked.request.front {
                    Flag::On => Edge::Front,
                    Flag::Off => Edge::Back,
                },
            },
            answer: SplitCall(asked),
        });
        let resolver = self.resolver.clone();
        self.crew.add(resolver.serve(
            batches.boxed_local(),
            loads.boxed_local(),
            splits.boxed_local(),
        ));
    }
}

impl ResolverOffice for NativeResolver {
    type Host = Native;
    type Part = NoPart;

    fn host(&self) -> &Native {
        self.household.host()
    }

    fn enter(&self) {
        let (host, id) = (self.host().clone(), self.interface.id);
        self.crew.add(refresh(host.clone(), Role::Resolver, id));
        let ledger = Ledger {
            kind: c"ResolverMetrics",
            topic: "ResolverMetrics".into(),
            id,
        };
        let resolver = self.resolver.clone();
        let counters = self.tally.counters.clone();
        self.crew
            .add(counters.log(host.clone(), ledger, move |event| {
                let progress = resolver.progress();
                event
                    .detail(c"Version", progress.version.0)
                    .detail(c"NeededVersion", progress.needed.0)
                    .detail(c"TotalStateBytes", progress.state_bytes)
            }));
        let entered = Event::info(c"ResolverInit")
            .about(entity(id))
            .detail(c"RecoveryCount", self.terms.recovery_count as i64)
            .detail(c"EncryptMode", described(self.terms.encryption.kind));
        host.report(entered);
    }

    fn leave(&self) {
        self.crew.dismiss();
    }

    fn readiness(&self) -> Readiness {
        let news = self.household.news.get();
        let is_ready = news.is_some_and(|news| {
            news.0.master_lifetime == self.terms.master_lifetime
                && news.0.recovery_state as i32 >= RecoveryState::RecoveryTransaction as i32
        });
        match is_ready {
            true => Readiness::Ready,
            false => Readiness::Waiting,
        }
    }

    fn news(&self) -> Operation<()> {
        self.household.news.next_change().boxed_local()
    }

    fn open(&self) -> Result<Option<Operation<()>>, Fault> {
        Ok(None)
    }

    fn chain_logs(&self) {}

    fn resolve(&self) {
        let desks = self.desks.take();
        desks.into_iter().for_each(|desks| self.serve(desks));
    }

    fn listen(&self, call: Call) -> Operation<()> {
        match call {
            Call::Work => self.crew.failure().boxed_local(),
            Call::Failure => pending().boxed_local(),
            Call::State => {
                let state = self.state.clone();
                async move { state.next().await.map(drop) }.boxed_local()
            }
        }
    }

    fn part(&self) -> Result<NoPart, Fault> {
        Err(Fault::violated(
            "a resolver without private mutations gets no state",
        ))
    }

    fn employ(&self, work: Operation<()>) {
        self.crew.add(work);
    }

    fn standing(&self) -> Standing {
        let own = self.interface.id;
        let is_replaced = self.household.news.get().is_some_and(|news| {
            news.0.recovery_count >= self.terms.recovery_count
                && news.0.resolvers.iter().all(|resolver| resolver.id != own)
        });
        match is_replaced {
            true => Standing::Removed,
            false => Standing::Serving,
        }
    }

    fn report_end(&self, fault: &Fault) {
        let ended = Event::info(c"ResolverTerminated").about(entity(self.interface.id));
        self.host().report(ended.because(*fault));
    }

    fn keep(&self, part: &NoPart) {
        match part.0 {}
    }

    fn system_ciphers(&self) -> Option<Operation<()>> {
        None
    }

    fn rows_from(&self, _begin: &[u8]) -> Vec<Row> {
        Vec::new()
    }

    fn restore(&self, _rows: &[Row]) -> Result<(), Fault> {
        Ok(())
    }

    fn finish_restoring(&self) {}

    fn pass_on(&self, part: NoPart) {
        match part.0 {}
    }
}
