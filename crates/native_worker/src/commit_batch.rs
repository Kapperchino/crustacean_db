use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, BTreeSet, VecDeque},
    future::ready,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_commit_proxy::{
    access::{Refusal as Trespass, is_admissible},
    backups::BACKED_UP_SYSTEM_KEYS,
    batch::{
        Batch, BatchDesk, Domain, Encryption, Measure, Milestone, Phase, Queue,
        answering::{Answering, Curiosity, Identity as Repeatability, Refusal},
        effects::{
            Awareness, Content, Coordinators, Effects, Lock, Opening, Place as Seat, Reach,
            Recovery, Requirement, RestartStage, Standing, Tenancy,
        },
        logging::Logging,
        processing::{Pace, Processing},
        queueing::{Lead, QueueRule, Queueing, Refusals, ResetRule},
        resolving::{Headers, Resolving},
        writing::{Backup, Envelope, Interest, Kind, Picked, Space, Tail, Writing, Written},
    },
    dispatch::Dispatch,
    expiry::{IdempotencyKey, Notice, Tidings},
    metadata::{Occasion, Outcome},
    pipeline::{Announcement, BatchNumber, Room},
    pops::Recorded,
    restoration::{DatabaseLock, Restored},
    ruling::Ruling,
    scope::{Domain as Owner, Keyring},
    system::{
        COORDINATORS, DATABASE_LOCKED, METADATA_VERSION, MUST_CONTAIN_SYSTEM_MUTATIONS,
        SYSTEM_BEGIN, SYSTEM_KEYS, Subspace,
    },
    world::StateStore,
};
use crustacean_core::{
    error::ErrorCode, interval::Interval, key::KeyRange, tag::Locality, version::Version,
};
use crustacean_encryption::key::DomainId;
use crustacean_knobs::table;
use crustacean_native_database::message::{NO_SPAN, fresh_span};
use crustacean_native_network::service::Place;
use crustacean_runtime::{
    event::{Event, Repetition, Reporter, Severity},
    eventual::Eventual,
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
    promise::Promised,
};
use crustacean_wire::{
    domain::Flag,
    interface::{
        common::SpanContext,
        master::{
            ChangeCoordinatorsRequest, GetCommitVersionReply, GetCommitVersionRequest,
            LiveCommittedVersionReply, LiveCommittedVersionRequest, ReportCommittedVersionRequest,
        },
        proxy::{CommitId, MutationRecord},
        resolver::{ResolveBatchReply, StateTransaction},
        settings::EncryptionKind,
    },
    uid::Uid,
};
use futures::{FutureExt, future::try_join_all};

use crate::{
    commit::{Commit, is_clear, is_nothing},
    commit_call::{change_of, concerns_state, text_bytes},
    copies::{BackupLog, Copies, Identity, identities},
    envoy::Envoy,
    insistence::{insist, unless_gone},
    key_ring::{CipherOf, KeyRing, Usage, ring},
    log_adapter::StateCommit,
    log_sets::{LogSystem, Order},
    outgoing::Outgoing,
    proxy_data::{Dispatched, ProxyData},
    proxy_stats::Count,
    resolution::{Partition, Terms},
    traces::{attach, trace},
    voice::Voice,
};

const PAGE: usize = 256;
const TENANTS_REQUIRED: u32 = 2;

#[derive(Clone, Copy, Default)]
struct Versions {
    version: Version,
    previous: Version,
}

struct StoreCommit {
    message: Promised<Rc<StateCommit>>,
    durable: Eventual<()>,
}

struct Work {
    data: Rc<ProxyData>,
    voice: Voice,
    commits: Vec<Commit>,
    held: i64,
    started_at: f64,
    number: i64,
    debug_id: Option<Uid>,
    span: SpanContext,
    operations: usize,
    bytes: usize,
    bucket: usize,
    outgoing: RefCell<Outgoing<LogSystem>>,
    versions: Cell<Versions>,
    assigned: RefCell<Option<GetCommitVersionReply>>,
    live: RefCell<Option<LiveCommittedVersionReply>>,
    rest: RefCell<Eventual<()>>,
    released: RefCell<Eventual<()>>,
    dispatch: RefCell<Option<Dispatch>>,
    judging: RefCell<Vec<Eventual<Rc<ResolveBatchReply>>>>,
    resolution: RefCell<Vec<Rc<ResolveBatchReply>>>,
    largest: Cell<usize>,
    rulings: RefCell<Vec<Ruling>>,
    lock: Cell<Option<Lock>>,
    store_commits: RefCell<Vec<StoreCommit>>,
    coordinators: RefCell<Option<Bytes>>,
    after: RefCell<Restored>,
    current: RefCell<Option<MutationRecord>>,
    copies: RefCell<Copies>,
    logs: RefCell<VecDeque<BackupLog>>,
    tail: Cell<Tail>,
    message: RefCell<Option<Rc<StateCommit>>>,
    logged: RefCell<Option<Eventual<Version>>>,
    asked_ciphers: RefCell<Eventual<Vec<CipherOf>>>,
    ciphers: RefCell<Ciphers>,
    writers: RefCell<BTreeSet<i64>>,
    written: RefCell<Option<MutationRecord>>,
}

#[derive(Clone)]
pub struct NativeBatch(Rc<Work>);

fn at_once<T: 'static>(outcome: Result<T, Fault>) -> Operation<T> {
    ready(outcome).boxed_local()
}

fn flag(lock: DatabaseLock) -> Flag {
    match lock {
        DatabaseLock::Open => Flag::Off,
        DatabaseLock::Locked => Flag::On,
    }
}

fn database_lock(flag: Flag) -> DatabaseLock {
    match flag {
        Flag::Off => DatabaseLock::Open,
        Flag::On => DatabaseLock::Locked,
    }
}

fn recovery(outcome: Outcome) -> Recovery {
    match outcome {
        Outcome::Applied => Recovery::Unforced,
        Outcome::Reconfigured => Recovery::Forced,
    }
}

fn unsealed() -> Fault {
    Fault::violated("clients send their mutations open")
}

fn number(domain: Owner) -> DomainId {
    match domain {
        Owner::System => DomainId::SYSTEM,
        Owner::Default => DomainId::DEFAULT,
        Owner::Tenant(id) => DomainId(id),
    }
}

type Ciphers = BTreeMap<i64, CipherOf>;

fn by_domain(ciphers: Vec<CipherOf>) -> Ciphers {
    let ciphers = ciphers.into_iter();
    ciphers.map(|cipher| (cipher.domain().0, cipher)).collect()
}

fn holds(keys: &Subspace, key: &[u8]) -> bool {
    (keys.prefix()..keys.end()).contains(&key)
}

fn is_filled(value: Option<Bytes>) -> bool {
    value.is_some_and(|value| !value.is_empty())
}

impl NativeBatch {
    pub fn new(data: &Rc<ProxyData>, dispatched: Dispatched) -> Self {
        let commits: Vec<Commit> = dispatched.calls.into_iter().map(Commit::from).collect();
        let operations: usize = commits.iter().map(Commit::operations).sum();
        let bytes: usize = commits.iter().map(Commit::mutation_bytes).sum();
        let bucket = match operations {
            0 => 0,
            operations => {
                let buckets = data.knob(&table::PROXY_COMPUTE_BUCKETS) as usize;
                let longest_pair =
                    data.knob(&table::VALUE_SIZE_LIMIT) + data.knob(&table::KEY_SIZE_LIMIT);
                (buckets * bytes / (operations * longest_pair as usize)).min(buckets - 1)
            }
        };
        let number = data.batches_started.get() + 1;
        data.batches_started.set(number);
        data.pipeline.borrow_mut().enter(BatchNumber(number));
        let is_debugged = commits.iter().any(|commit| commit.debug_id.is_some());
        Self(Rc::new(Work {
            voice: data.voice.clone(),
            held: dispatched.bytes,
            started_at: data.voice.now(),
            number,
            debug_id: is_debugged.then(Uid::random),
            span: fresh_span(),
            operations,
            bytes,
            bucket,
            outgoing: RefCell::new(Outgoing::through(data.log_system())),
            versions: Cell::default(),
            assigned: RefCell::default(),
            live: RefCell::default(),
            rest: RefCell::new(Eventual::ready(())),
            released: RefCell::new(Eventual::ready(())),
            dispatch: RefCell::default(),
            judging: RefCell::default(),
            resolution: RefCell::default(),
            largest: Cell::new(0),
            rulings: RefCell::default(),
            lock: Cell::new(None),
            store_commits: RefCell::default(),
            coordinators: RefCell::default(),
            after: RefCell::new(Restored {
                lock: DatabaseLock::Open,
                metadata_version: None,
            }),
            current: RefCell::default(),
            copies: RefCell::default(),
            logs: RefCell::default(),
            tail: Cell::new(Tail::Finished),
            message: RefCell::default(),
            logged: RefCell::default(),
            asked_ciphers: RefCell::new(Eventual::ready(Vec::new())),
            ciphers: RefCell::default(),
            writers: RefCell::default(),
            written: RefCell::default(),
            data: data.clone(),
            commits,
        }))
    }
}

impl Work {
    fn batch(&self) -> BatchNumber {
        BatchNumber(self.number)
    }

    fn read_window(&self) -> i64 {
        self.data.household.tuning.longest_version_step
    }

    fn trace(&self, location: &'static str) {
        self.debug_id
            .into_iter()
            .for_each(|id| trace(&self.voice, c"CommitDebug", id, location));
    }

    fn stored(&self, key: &[u8]) -> Option<Bytes> {
        self.data.world.get(key)
    }

    fn database_lock(&self) -> DatabaseLock {
        match is_filled(self.stored(DATABASE_LOCKED)) {
            true => DatabaseLock::Locked,
            false => DatabaseLock::Open,
        }
    }

    fn queue_place(&self, queue: Queue) -> i64 {
        match queue {
            Queue::Versions => self.data.versions_released.get(),
            Queue::Logs => self.data.logs_released.get(),
        }
    }

    fn release_estimate(&self) -> f64 {
        let pace = self.data.pace.borrow();
        pace.delay(self.bucket, self.operations as i64)
    }

    fn keep_store_commit(&self) {
        let message = self.data.state_log.next_message();
        let durable = Eventual::launch(self.data.world.store.clone().commit());
        self.store_commits
            .borrow_mut()
            .push(StoreCommit { message, durable });
    }

    fn acknowledge_store(&self) -> Result<(), Fault> {
        self.store_commits.borrow().iter().try_for_each(|commit| {
            match commit.durable.outcome() {
                None => Ok(()),
                Some(Err(fault)) => Err(*fault),
                Some(Ok(())) => Err(Fault::violated("a commit is durable once it is logged")),
            }?;
            let message = commit.message.outcome().transpose()?;
            let message =
                message.ok_or_else(|| Fault::violated("the store tells what it commits"))?;
            message.acknowledged.settle(Ok(()));
            Ok(())
        })
    }

    fn foreign(&self, seat: Seat) -> StateTransaction {
        self.resolution.borrow()[0].state_mutations[seat.version][seat.transaction].clone()
    }

    fn encryption(&self) -> Encryption {
        match self.data.terms.encryption.kind {
            EncryptionKind::Disabled => Encryption::Disabled,
            EncryptionKind::DomainAware => Encryption::DomainAware,
            EncryptionKind::ClusterAware => Encryption::ClusterAware,
        }
    }

    fn key_ring(&self, usage: Usage) -> KeyRing {
        ring(&self.data.household, usage)
    }

    fn domain_of(&self, mutation: &MutationRecord) -> DomainId {
        let keyring = match self.encryption() {
            Encryption::ClusterAware => Keyring::Shared,
            Encryption::DomainAware | Encryption::Disabled => Keyring::PerTenant,
        };
        let catalog = self.data.catalog.borrow();
        number(Owner::of(change_of(mutation), &catalog.tenants, keyring))
    }

    fn sealed(&self, mutation: MutationRecord, domain: DomainId) -> Result<MutationRecord, Fault> {
        match self.encryption() {
            Encryption::Disabled => Ok(mutation),
            Encryption::DomainAware | Encryption::ClusterAware => {
                let ciphers = self.ciphers.borrow();
                let cipher = ciphers.get(&domain.0);
                let missing = || Fault::violated("a key is fetched before it seals");
                cipher.ok_or_else(missing)?.sealed(mutation)
            }
        }
    }

    fn system_cipher(&self) -> Option<CipherOf> {
        self.ciphers.borrow().get(&DomainId::SYSTEM.0).cloned()
    }

    fn write(&self, mutation: MutationRecord, written: MutationRecord) {
        let tags = {
            let catalog = self.data.catalog.borrow();
            catalog.shards.tags_at(&mutation.first)
        };
        let mut outgoing = self.outgoing.borrow_mut();
        outgoing.address(tags.iter().copied());
        outgoing.write_mutation(written);
    }

    fn current(&self) -> Result<MutationRecord, Fault> {
        let current = self.current.borrow().clone();
        current.ok_or_else(|| Fault::violated("a mutation is picked before it is written"))
    }

    fn pick(&self, mutation: MutationRecord) -> Picked {
        let picked = Picked {
            kind: match (is_nothing(&mutation), is_clear(&mutation)) {
                (true, _) => Kind::Nothing,
                (false, true) => Kind::Range,
                (false, false) => Kind::Point,
            },
            envelope: Envelope::Open,
            space: match holds(&SYSTEM_KEYS, &mutation.first) {
                true => Space::System,
                false => Space::Data,
            },
            bytes: text_bytes(&mutation) as i64,
        };
        self.current.replace(Some(mutation));
        picked
    }

    fn report(&self, event: Event) {
        self.voice.report(event);
    }

    fn reset(&self, kind: &'static std::ffi::CStr, place: Place, queue: Queue) {
        let reset = Event::new(Severity::Alarm, kind)
            .detail(c"PeerAddr", place.contact.primary.to_string())
            .detail(c"PeerAddress", place.contact.primary.to_string())
            .detail(c"CurrentBatch", self.number)
            .detail(c"InProcessBatch", self.queue_place(queue));
        self.report(reset);
        self.data.network().reset(place.contact.primary);
    }
}

impl BatchDesk for NativeBatch {
    type Host = Voice;

    fn host(&self) -> &Voice {
        &self.0.voice
    }

    fn size(&self) -> usize {
        self.0.commits.len()
    }

    fn encryption(&self) -> Encryption {
        self.0.encryption()
    }

    fn tenant(&self, transaction: usize) -> Option<Domain> {
        self.0.commits[transaction].tenant
    }

    fn begin(&self, _phase: Phase) {}

    fn end(&self) {}

    fn mark(&self, milestone: Milestone) {
        self.0.trace(match milestone {
            Milestone::GettingVersion => "CommitProxyServer.commitBatch.GettingCommitVersion",
            Milestone::GotVersion => "CommitProxyServer.commitBatch.GotCommitVersion",
            Milestone::Resolved => "CommitProxyServer.commitBatch.AfterResolution",
            Milestone::Processing => "CommitProxyServer.commitBatch.ProcessingMutations",
            Milestone::ForeignEffects => "CommitProxyServer.commitBatch.ApplyMetadataEffect",
            Milestone::Rulings => "CommitProxyServer.commitBatch.DetermineCommittedTransactions",
            Milestone::OwnEffects => "CommitProxyServer.commitBatch.ApplyMetadataToCommittedTxn",
            Milestone::Assigned => "CommitProxyServer.commitBatch.AssignMutationToSS",
            Milestone::StoredState => "CommitProxyServer.commitBatch.AfterStoreCommits",
            Milestone::Logged => "CommitProxyServer.commitBatch.AfterLogPush",
            Milestone::Announced => "CommitProxyServer.commitBatch.AfterReportRawCommittedVersion",
        });
    }

    fn measure(&self, measure: Measure, seconds: f64) {
        self.0.data.stats.measure(measure, seconds);
    }

    fn behind(&self, queue: Queue) -> i64 {
        self.0.number - self.0.queue_place(queue)
    }

    fn turn(&self, queue: Queue) -> Operation<()> {
        let released = match queue {
            Queue::Versions => &self.0.data.versions_released,
            Queue::Logs => &self.0.data.logs_released,
        };
        released.at_least(self.0.number - 1).boxed_local()
    }

    fn release_memory(&self) {
        let held = &self.0.data.stats.held_bytes;
        held.set(held.get() - self.0.held);
    }
}

impl Batch for NativeBatch {
    fn open(&self) {
        let work = &self.0;
        work.data.stats.add(Count::BatchesReceived, 1);
        let marked = work.commits.iter().filter_map(|commit| commit.debug_id);
        marked
            .zip(work.debug_id.iter().cycle())
            .for_each(|(id, batch)| {
                attach(&work.voice, c"CommitAttachID", id, *batch);
            });
        work.trace("CommitProxyServer.commitBatch.Before");
    }
}

impl Queueing for NativeBatch {
    fn queue_rule(&self) -> QueueRule {
        QueueRule {
            reset: ResetRule {
                most_batches: self.0.data.knob(&table::RESET_MASTER_BATCHES),
                pause: self.0.data.knob(&table::RESET_MASTER_DELAY),
            },
            longest_wait: self.0.read_window() as f64
                / self.0.data.knob(&table::SERVER_VERSIONS_PER_SECOND) as f64,
            refusals: match self.0.data.knob(&table::PROXY_REJECT_BATCH_QUEUED_TOO_LONG) {
                true => Refusals::Allowed,
                false => Refusals::Forbidden,
            },
        }
    }

    fn last_master_reset(&self) -> f64 {
        self.0.data.reset_master_at.get()
    }

    fn reset_master(&self) {
        let work = &self.0;
        let reset = Event::new(Severity::Alarm, c"ResetMasterNetwork")
            .detail(c"CurrentBatch", work.number)
            .detail(c"InProcessBatch", work.queue_place(Queue::Versions));
        work.report(reset);
        let master = work.data.master().contact.primary;
        work.data.network().reset(master);
        work.data.reset_master_at.set(work.voice.now());
    }

    fn lead(&self, transaction: usize) -> Lead {
        self.0.commits[transaction].lead()
    }

    fn refuse(&self, waited: f64) {
        let work = &self.0;
        let refused = Event::new(Severity::Alarm, c"ProxyReject")
            .repeated(Repetition::OncePer(std::time::Duration::from_millis(100)))
            .detail(c"QDelay", waited)
            .detail(c"Transactions", work.commits.len())
            .detail(c"BatchNumber", work.number);
        work.report(refused);
        work.data.pipeline.borrow_mut().refuse(work.batch());
        work.data.versions_released.set(work.number);
    }

    fn answer_refused(&self) {
        let work = &self.0;
        work.data.pipeline.borrow_mut().skip_logging(work.batch());
        work.data.logs_released.set(work.number);
        work.commits
            .iter()
            .for_each(|commit| commit.answer(Err(ErrorCode::TRANSACTION_TOO_OLD)));
        let stats = &work.data.stats;
        stats.add(Count::BatchesAnswered, 1);
        stats.add(Count::Answered, work.commits.len());
        stats.add(Count::QueuedTooLong, work.commits.len());
    }

    fn time_release(&self) {
        let estimate = self.0.release_estimate();
        let rest = self
            .0
            .voice
            .pause(estimate, Priority::PROXY_MASTER_VERSION_REPLY);
        self.0.rest.replace(Eventual::launch(rest));
    }

    fn ask_version(&self) -> Operation<()> {
        let work = self.0.clone();
        async move {
            let data = &work.data;
            let request_number = data.request_number.get();
            data.request_number.set(request_number + 1);
            let most_recent_processed_request = data.processed_request.get();
            let request = |reply| GetCommitVersionRequest {
                request_number,
                most_recent_processed_request,
                proxy: work.voice.id,
                reply,
                span: work.span.clone(),
            };
            let asked = insist(data.network().clone(), data.master(), request);
            let reply = unless_gone(asked.await).await?;
            work.assigned.replace(Some(reply));
            Ok(())
        }
        .boxed_local()
    }

    fn adopt_version(&self) {
        let work = &self.0;
        let data = &work.data;
        let assigned = work.assigned.take();
        assigned.into_iter().for_each(|reply| {
            data.processed_request.set(reply.request_number);
            data.stats.add(Count::Versioned, work.commits.len());
            data.stats.last_assigned.set(reply.version);
            data.pipeline
                .borrow_mut()
                .assign(work.batch(), reply.version);
            work.versions.set(Versions {
                version: reply.version,
                previous: reply.previous_version,
            });
            let mut reigns = data.reigns.borrow_mut();
            reply.resolver_changes.iter().for_each(|change| {
                let since = reply.resolver_changes_version;
                reigns.reassign(&change.range, since, change.destination as usize);
            });
        });
    }
}

impl Resolving for NativeBatch {
    fn resolver_reset_rule(&self) -> ResetRule {
        ResetRule {
            most_batches: self.0.data.knob(&table::RESET_RESOLVER_BATCHES),
            pause: self.0.data.knob(&table::RESET_RESOLVER_DELAY),
        }
    }

    fn last_resolver_reset(&self) -> f64 {
        self.0.data.reset_resolvers_at.get()
    }

    fn reset_resolvers(&self) {
        let work = &self.0;
        work.data.resolvers.iter().for_each(|resolver| {
            work.reset(c"ResetResolverNetwork", resolver.place, Queue::Logs);
        });
        work.data.reset_resolvers_at.set(work.voice.now());
    }

    fn ask_resolvers(&self) -> Result<(), Fault> {
        let work = &self.0;
        let data = &work.data;
        let Versions { version, previous } = work.versions.get();
        let partition = Partition::of(
            &work.commits,
            version,
            &data.reigns.borrow(),
            data.resolvers.len(),
            self.tenancy(),
        )?;
        let claimed = work.commits.iter().map(Commit::claimed_ranges).sum();
        let largest = work.commits.iter().map(Commit::expected_bytes).max();
        work.largest.set(largest.unwrap_or_default());
        data.stats.add(Count::ConflictRanges, claimed);
        data.stats.add(Count::Resolving, work.commits.len());
        let terms = Rc::new(Terms {
            previous,
            version,
            received: data.stats.version.get(),
            debug_id: work.debug_id,
            span: work.span.clone(),
        });
        let judging = data.resolvers.iter().zip(partition.dockets);
        let judging = judging.map(|(resolver, docket)| {
            let judged = docket.judged(data.network().clone(), resolver.place, terms.clone());
            let (host, answers) = (work.voice.clone(), resolver.answers.clone());
            Eventual::launch(async move {
                let asked = host.now();
                let reply = judged.await?;
                answers.sample_seconds(host.now() - asked);
                Ok(reply)
            })
        });
        work.judging.replace(judging.collect());
        work.dispatch.replace(Some(partition.dispatch));
        Ok(())
    }

    fn headers(&self) -> Headers {
        Headers::Plain
    }

    fn ask_ciphers(&self, domains: &[Domain]) {
        let domains: Vec<DomainId> = domains.iter().map(|Domain(id)| DomainId(*id)).collect();
        let ring = self.0.key_ring(Usage::Log);
        let asked = Eventual::launch(async move { ring.latest(&domains).await });
        self.0.asked_ciphers.replace(asked);
    }

    fn release_versions_later(&self) {
        let (rest, data) = (self.0.rest.borrow().clone(), self.0.data.clone());
        let (batch, number) = (self.0.batch(), self.0.number);
        let released = Eventual::launch(async move {
            rest.await?;
            data.pipeline.borrow_mut().release_versions(batch);
            data.versions_released.set(number);
            Ok(())
        });
        self.0.released.replace(released);
    }

    fn rulings(&self) -> Operation<()> {
        let work = self.0.clone();
        async move {
            let judging = work.judging.take().into_iter();
            let resolution = try_join_all(judging.map(IntoFuture::into_future)).await?;
            work.resolution.replace(resolution);
            Ok(())
        }
        .boxed_local()
    }

    fn ciphers(&self) -> Operation<()> {
        let work = self.0.clone();
        let asked = work.asked_ciphers.borrow().clone();
        async move {
            work.ciphers.replace(by_domain(asked.await?));
            Ok(())
        }
        .boxed_local()
    }
}

impl Effects for NativeBatch {
    fn resolvers(&self) -> usize {
        self.0.resolution.borrow().len()
    }

    fn versions(&self, resolver: usize) -> usize {
        self.0.resolution.borrow()[resolver].state_mutations.len()
    }

    fn transactions_at(&self, resolver: usize, version: usize) -> usize {
        self.0.resolution.borrow()[resolver].state_mutations[version].len()
    }

    fn foreign_ruling(&self, resolver: usize, seat: Seat) -> Ruling {
        let resolution = self.0.resolution.borrow();
        let changes = &resolution[resolver].state_mutations[seat.version];
        match changes[seat.transaction].committed {
            Flag::On => Ruling::Committed,
            Flag::Off => Ruling::Conflict,
        }
    }

    fn foreign_content(&self, seat: Seat) -> Content {
        let resolution = self.0.resolution.borrow();
        let changes = &resolution[0].state_mutations[seat.version];
        match changes[seat.transaction].mutations.is_empty() {
            true => Content::Empty,
            false => Content::Filled,
        }
    }

    fn tenancy(&self) -> Tenancy {
        let news = self.0.data.news.get();
        match news.map(|news| news.0.client.tenant_mode.mode) {
            Some(TENANTS_REQUIRED) => Tenancy::Required,
            _ => Tenancy::Lenient,
        }
    }

    fn check_foreign_tenants(&self, seat: Seat) -> Result<Ruling, Fault> {
        let foreign = self.0.foreign(seat);
        let written = foreign
            .tenants
            .ok_or_else(|| Fault::violated("a state change tells the tenants it writes to"))?;
        let catalog = self.0.data.catalog.borrow();
        let changes = foreign.mutations.iter().map(change_of);
        match is_admissible(&catalog.tenants, &written, changes) {
            true => Ok(Ruling::Committed),
            false => Ok(Ruling::Conflict),
        }
    }

    fn apply_foreign(&self, seat: Seat) -> Result<Recovery, Fault> {
        let foreign = self.0.foreign(seat);
        let occasion = Occasion::Commit { retiring_at: None };
        let version = self.0.versions.get().version;
        let data = &self.0.data;
        data.apply(&foreign.mutations, occasion, version, None)
            .map(recovery)
    }

    fn keep_store_commit(&self) {
        self.0.keep_store_commit();
    }

    fn restart_store(&self) -> Result<(), Fault> {
        self.0.data.world.store.resync();
        self.0.acknowledge_store()?;
        self.0.store_commits.take();
        Ok(())
    }

    fn combine_rulings(&self) -> Result<Lock, Fault> {
        let work = &self.0;
        let resolution = work.resolution.borrow();
        let codes = resolution.iter().map(|reply| {
            let codes = reply.committed.iter();
            codes.map(|code| Ruling::from_code(*code).unwrap_or(Ruling::Conflict))
        });
        let dispatch = work.dispatch.borrow();
        let dispatch = dispatch
            .as_ref()
            .ok_or_else(|| Fault::violated("rulings follow the questions"))?;
        work.rulings.replace(dispatch.combine(codes));
        let version = work.versions.get().version;
        work.data.state_log.set_next_version(version);
        let lock = match work.database_lock() {
            DatabaseLock::Open => Lock::Open,
            DatabaseLock::Locked => Lock::Locked,
        };
        work.lock.set(Some(lock));
        Ok(lock)
    }

    fn requirement(&self) -> Requirement {
        match is_filled(self.0.stored(MUST_CONTAIN_SYSTEM_MUTATIONS)) {
            true => Requirement::SystemKeys,
            false => Requirement::Nothing,
        }
    }

    fn reach(&self, transaction: usize) -> Reach {
        self.0.commits[transaction].reach()
    }

    fn ruling(&self, transaction: usize) -> Ruling {
        self.0.rulings.borrow()[transaction]
    }

    fn overrule(&self, transaction: usize, ruling: Ruling) {
        self.0.rulings.borrow_mut()[transaction] = ruling;
    }

    fn awareness(&self, transaction: usize) -> Awareness {
        self.0.commits[transaction].awareness
    }

    fn standing(&self, Domain(tenant): Domain) -> Standing {
        let catalog = self.0.data.catalog.borrow();
        let tenants = &catalog.tenants;
        match (tenants.contains(tenant), tenants.is_restricted(tenant)) {
            (false, _) => Standing::Unknown,
            (true, true) => Standing::Restricted,
            (true, false) => Standing::Admitted,
        }
    }

    fn report_unknown(&self, Domain(tenant): Domain) {
        let unknown = Event::new(Severity::Warning, c"CommitProxyTenantNotFound")
            .detail(c"Tenant", tenant)
            .detail(c"Context", "Commit");
        self.0.report(unknown);
    }

    fn note_writer(&self, Domain(tenant): Domain) {
        self.0.writers.borrow_mut().insert(tenant);
    }

    fn split_raw_access(&self, transaction: usize) -> Result<(), Fault> {
        let catalog = self.0.data.catalog.borrow();
        let split = self.0.commits[transaction].split_raw_access(&catalog.tenants);
        let reason = match split {
            Ok(_) => Ok(None),
            Err(Trespass::InvertedClear) => Err(Fault::genuine(ErrorCode::INVERTED_RANGE)),
            Err(Trespass::UnknownOwner) => Ok(Some("Raw write to unknown tenant")),
            Err(Trespass::ChangesTenants) => Ok(Some(
                "Tenant change and normal key write in same transaction",
            )),
        }?;
        reason.map_or(Ok(()), |reason| {
            let illegal = Event::new(Severity::Warning, c"IllegalTenantAccess")
                .repeated(Repetition::OncePerTenSeconds)
                .detail(c"Reason", reason);
            self.0.report(illegal);
            Err(Fault::genuine(ErrorCode::ILLEGAL_TENANT_ACCESS))
        })
    }

    fn refuse_access(&self, transaction: usize, fault: &Fault) {
        self.0.commits[transaction].answer(Err(fault.code));
    }

    fn apply_own(&self, transaction: usize) -> Result<Recovery, Fault> {
        let work = &self.0;
        let commit = &work.commits[transaction];
        let transaction = commit.transaction.borrow();
        let mutations = &transaction.mutations;
        let Versions { version, .. } = work.versions.get();
        let mut changes = mutations.iter().map(change_of);
        match changes.any(concerns_state) {
            false => Ok(Recovery::Unforced),
            true => {
                let mut outgoing = work.outgoing.borrow_mut();
                let mut envoy = Envoy {
                    outgoing: &mut outgoing,
                    voice: &work.voice,
                    span: &commit.span,
                    mutations,
                    cipher: work.system_cipher(),
                };
                let occasion = Occasion::Commit {
                    retiring_at: Some(version.next()),
                };
                work.data
                    .apply(mutations, occasion, version, Some(&mut envoy))
                    .map(recovery)
            }
        }
    }

    fn report_restart(&self, stage: RestartStage) {
        let restarting = Event::new(Severity::Warning, c"RestartingTxnSubsystem").detail(
            c"Stage",
            match stage {
                RestartStage::AwaitCommit => "AwaitCommit",
                RestartStage::ProxyShutdown => "ProxyShutdown",
            },
        );
        self.0.report(restarting);
    }

    fn adopt_private_mutations(&self) {}

    fn finish_effects(&self) -> Result<(), Fault> {
        let work = &self.0;
        work.after.replace(Restored {
            lock: work.database_lock(),
            metadata_version: work.stored(METADATA_VERSION),
        });
        work.keep_store_commit();
        work.data.stats.version.set(work.versions.get().version);
        if !work.data.restored.is_settled() {
            work.data.restored.settle(Ok(()));
        }
        Ok(())
    }

    fn coordinators(&self) -> Coordinators {
        match self.0.stored(COORDINATORS) == *self.0.coordinators.borrow() {
            true => Coordinators::Kept,
            false => Coordinators::Changed,
        }
    }

    fn change_coordinators(&self) -> Operation<()> {
        let work = self.0.clone();
        async move {
            let news = work.data.news.get();
            let news = news.ok_or_else(|| Fault::violated("a proxy knows its controller"))?;
            let place = work
                .data
                .network()
                .station()
                .place(&news.0.controller.change_coordinators);
            let connection = work.stored(COORDINATORS).unwrap_or_default();
            let master = work.data.master().token;
            let asked = insist(work.data.network().clone(), place, |reply| {
                ChangeCoordinatorsRequest {
                    connection: connection.clone(),
                    reply,
                    master,
                }
            });
            unless_gone(asked.await).await.map(drop)
        }
        .boxed_local()
    }

    fn missing_domains(&self) -> Vec<Domain> {
        let (writers, ciphers) = (self.0.writers.borrow(), self.0.ciphers.borrow());
        let missing = writers
            .iter()
            .filter(|tenant| !ciphers.contains_key(*tenant));
        missing.copied().map(Domain).collect()
    }

    fn ask_missing_ciphers(&self, domains: &[Domain]) -> Operation<()> {
        let domains: Vec<DomainId> = domains.iter().map(|Domain(id)| DomainId(*id)).collect();
        let work = self.0.clone();
        async move {
            let ring = work.key_ring(Usage::LogAfterResolution);
            let found = by_domain(ring.latest(&domains).await?);
            work.ciphers.borrow_mut().extend(found);
            Ok(())
        }
        .boxed_local()
    }
}

impl Writing for NativeBatch {
    fn longest_breath(&self) -> i64 {
        self.0.data.knob(&table::DESIRED_TOTAL_BYTES)
    }

    fn mutations(&self, transaction: usize) -> usize {
        self.0.commits[transaction].operations()
    }

    fn open_transaction(&self, transaction: usize) -> Result<(), Fault> {
        let span = &self.0.commits[transaction].span;
        self.0.outgoing.borrow_mut().begin_transaction(span);
        Ok(())
    }

    fn pick(&self, transaction: usize, position: usize) -> Result<Picked, Fault> {
        let mutation = {
            let transaction = self.0.commits[transaction].transaction.borrow();
            transaction.mutations[position].clone()
        };
        Ok(self.0.pick(mutation))
    }

    fn address(&self) {
        let current = self.0.current.borrow();
        let catalog = self.0.data.catalog.borrow();
        let tags = current.iter().map(|mutation| {
            let change = change_of(mutation);
            catalog.audience(change)
        });
        self.0.outgoing.borrow_mut().address(tags.flatten());
    }

    fn charge(&self, transaction: usize, position: usize) {
        let commit = &self.0.commits[transaction];
        let current = self.0.current.borrow();
        let mut estimate = commit.estimate.borrow_mut();
        let charged = current.iter().zip(estimate.as_mut());
        charged.for_each(|(mutation, estimate)| {
            let data = &self.0.data;
            data.charge(mutation, position, &commit.tags, estimate);
        });
    }

    fn close_transaction(&self, transaction: usize) {
        let estimate = self.0.commits[transaction].estimate.borrow();
        estimate.iter().for_each(|estimate| {
            let expensive = estimate.expensive_estimates as usize;
            self.0.data.stats.add(Count::ExpensiveClears, expensive);
        });
    }

    fn write_open(&self) {
        let current = self.0.current.borrow().clone();
        self.0.written.replace(current.clone());
        let mut outgoing = self.0.outgoing.borrow_mut();
        current
            .into_iter()
            .for_each(|mutation| outgoing.write_mutation(mutation));
    }

    fn check_sealed(&self) -> Operation<()> {
        at_once(Err(unsealed()))
    }

    fn write_sealed(&self) {}

    fn domain(&self) -> Domain {
        let current = self.0.current.borrow();
        let DomainId(domain) = current
            .as_ref()
            .map_or(DomainId::DEFAULT, |mutation| self.0.domain_of(mutation));
        Domain(domain)
    }

    fn seal(&self, Domain(domain): Domain) -> Result<(), Fault> {
        let sealed = self.0.sealed(self.0.current()?, DomainId(domain))?;
        self.0.written.replace(Some(sealed.clone()));
        self.0.outgoing.borrow_mut().write_mutation(sealed);
        Ok(())
    }

    fn backup(&self) -> Backup {
        match self.0.data.catalog.borrow().backups.regions() > 1 {
            true => Backup::Running,
            false => Backup::Idle,
        }
    }

    fn interest(&self) -> Interest {
        let current = self.0.current.borrow();
        let is_recorded = current.as_ref().is_some_and(|mutation| {
            let first = mutation.first.as_ref();
            let written = match is_clear(mutation) {
                true => Interval::new(first, &mutation.second).ok(),
                false => None,
            };
            let reaches = BACKED_UP_SYSTEM_KEYS.iter().any(|keys| match written {
                Some(interval) => keys.clip(interval).is_some(),
                None => holds(keys, first),
            });
            first < SYSTEM_BEGIN || first == METADATA_VERSION || reaches
        });
        match is_recorded {
            true => Interest::Recorded,
            false => Interest::Ignored,
        }
    }

    fn back_up_whole(&self) -> Result<(), Fault> {
        let mutation = self.0.current()?;
        let catalog = self.0.data.catalog.borrow();
        let destinations = catalog.backups.at(&mutation.first).iter().cloned();
        let written = self.0.written.borrow().clone();
        let written = written.ok_or_else(|| Fault::violated("a copy follows its original"))?;
        self.0.copies.borrow_mut().record(destinations, &written);
        Ok(())
    }

    fn back_up_clips(&self) -> Result<(), Fault> {
        let mutation = self.0.current()?;
        let cleared = Interval::new(&mutation.first, &mutation.second).map_err(Fault::genuine)?;
        let catalog = self.0.data.catalog.borrow();
        let mut copies = self.0.copies.borrow_mut();
        catalog.backups.clipped(cleared).try_for_each(|clip| {
            let [begin, end] = [clip.keys.begin(), clip.keys.end()].map(Bytes::copy_from_slice);
            let range = KeyRange::new(begin, end).map_err(Fault::genuine)?;
            let clipped = MutationRecord::clear(&range).expanded();
            let domain = self.0.domain_of(&clipped);
            let clipped = self.0.sealed(clipped, domain)?;
            copies.record(clip.value.iter().cloned(), &clipped);
            Ok(())
        })
    }

    fn backup_logs(&self) -> usize {
        self.0.logs.replace(self.0.copies.take().logs());
        self.0.logs.borrow().len()
    }

    fn begin_backup_logs(&self) {
        self.0.outgoing.borrow_mut().begin_transaction(&NO_SPAN);
    }

    fn open_backup_log(&self) {
        self.0.tail.set(Tail::More);
    }

    fn backup_tail(&self) -> Tail {
        self.0.tail.get()
    }

    fn copy_backup_block(&self) -> i64 {
        self.0.tail.set(Tail::Finished);
        let logs = self.0.logs.borrow();
        logs.front().map_or(0, BackupLog::bytes) as i64
    }

    fn close_backup_log(&self) {
        let version = self.0.versions.get().version;
        let log = self.0.logs.borrow_mut().pop_front();
        log.into_iter()
            .flat_map(|log| log.records(version))
            .for_each(|record| self.0.write(record.clone(), record));
    }

    fn add_idempotency_ids(&self) -> Result<(), Fault> {
        let work = &self.0;
        let version = work.versions.get().version;
        let is_locked = work.lock.get() == Some(Lock::Locked);
        let rulings = work.rulings.borrow().clone();
        let is_kept = |transaction: usize, commit: &Commit| {
            let is_admitted = !is_locked || commit.awareness == Awareness::Aware;
            let is_committed = rulings[transaction] == Ruling::Committed;
            is_committed && is_admitted && !commit.identity.is_empty()
        };
        work.commits
            .chunks(PAGE)
            .enumerate()
            .filter_map(|(page, commits)| {
                let known = commits.iter().enumerate();
                let known =
                    known.filter(|(position, commit)| is_kept(page * PAGE + position, commit));
                let known = known.map(|(position, commit)| Identity {
                    id: &commit.identity,
                    position: position as u8,
                });
                identities(version, page as u8, work.voice.now(), known)
            })
            .try_for_each(|record| {
                let sealed = work.sealed(record.clone(), work.domain_of(&record))?;
                work.write(record, sealed);
                Ok(())
            })
    }

    fn expired_ids(&self) -> usize {
        self.0.data.idempotency_clears.borrow().len()
    }

    fn pick_expired(&self, position: usize) -> Picked {
        let expired = self.0.data.idempotency_clears.borrow()[position].clone();
        let tags = {
            let catalog = self.0.data.catalog.borrow();
            catalog.shards.tags_at(&expired.first)
        };
        let mut outgoing = self.0.outgoing.borrow_mut();
        outgoing.address(tags.iter().copied());
        self.0.pick(expired)
    }

    fn forget_expired(&self) {
        self.0.data.idempotency_clears.take();
    }

    fn finish_writing(&self, written: Written) {
        let stats = &self.0.data.stats;
        stats.add(Count::Mutations, written.mutations as usize);
        stats.add(Count::MutationBytes, written.bytes as usize);
    }
}

impl Processing for NativeBatch {
    fn begin_processing(&self) {
        let pipeline = &self.0.data.pipeline;
        pipeline.borrow_mut().process(self.0.batch());
    }

    fn start_counting(&self) {
        let stats = &self.0.data.stats;
        stats.add(Count::Resolved, self.0.commits.len());
    }

    fn opening(&self) -> Result<Opening, Fault> {
        self.0.coordinators.replace(self.0.stored(COORDINATORS));
        match self.0.data.stats.version.get() {
            Version(0) => Ok(Opening::Awaited),
            _ => Ok(Opening::Passed),
        }
    }

    fn room(&self) -> Room {
        self.0.data.pipeline.borrow().room(self.0.batch())
    }

    fn begin_waiting(&self) {}

    fn finish_waiting(&self) {}

    fn committed_enough(&self) -> Operation<()> {
        let Version(version) = self.0.versions.get().version;
        let committed = &self.0.data.stats.committed;
        committed
            .at_least(Version(version - self.0.read_window()))
            .boxed_local()
    }

    fn proxies_changed(&self) -> Operation<()> {
        self.0.data.news.next_change().boxed_local()
    }

    fn ask_committed_version(&self) -> Operation<()> {
        let work = self.0.clone();
        async move {
            let master = &work.data.terms.master;
            let place = work
                .data
                .network()
                .station()
                .place(&master.get_live_committed_version());
            let asked = insist(work.data.network().clone(), place, |reply| {
                LiveCommittedVersionRequest {
                    debug_id: work.debug_id,
                    reply,
                    span: work.span.clone(),
                    max_version: Version::NONE,
                }
            });
            work.live.replace(Some(asked.await?));
            Ok(())
        }
        .boxed_local()
    }

    fn adopt_committed_version(&self) {
        let live = self.0.live.take();
        live.into_iter().for_each(|live| {
            let standing = Restored {
                lock: database_lock(live.locked),
                metadata_version: live.metadata_version,
            };
            self.0.data.advance_committed(live.version, standing);
        });
    }

    fn spin_delay(&self) -> f64 {
        self.0.data.knob(&table::PROXY_SPIN_DELAY)
    }

    fn take_state_messages(&self) -> Result<(), Fault> {
        let commits = self.0.store_commits.borrow();
        let last = commits.last().and_then(|commit| commit.message.outcome());
        let message = last.ok_or_else(|| Fault::violated("the store told its last commit"))??;
        self.0.message.replace(Some(message));
        Ok(())
    }

    fn push(&self) -> Result<(), Fault> {
        let work = &self.0;
        let data = &work.data;
        let logs = data.log_system();
        let next = Outgoing::through(logs.clone());
        let mut outgoing = work.outgoing.replace(next);
        let message = work.message.borrow();
        message
            .iter()
            .for_each(|message| outgoing.write_state(&message.messages));
        let parcels = outgoing.finish();
        let empty = parcels.iter().filter(|parcel| parcel.is_empty()).count();
        let ratio = empty as f64 / parcels.len() as f64;
        data.stats.empty_parcels.add(ratio);
        let Versions { version, previous } = work.versions.get();
        let order = Order {
            previous,
            version,
            known_committed: data.stats.committed.get(),
            least_known_committed: data.least_known_committed.get(),
            debug_id: work.debug_id,
        };
        let pushed = logs.push(order, parcels);
        pushed.replies.iter().cloned().for_each(|reply| {
            data.crew.add(async move { reply.await.map(drop) });
        });
        work.logged
            .replace(Some(Eventual::launch(pushed.known_committed())));
        data.pipeline.borrow_mut().log(work.batch());
        Ok(())
    }

    fn release_logging(&self) {
        let work = &self.0;
        let pipeline = &work.data.pipeline;
        pipeline.borrow_mut().release_logging(work.batch());
        work.data.logs_released.set(work.number);
    }

    fn pace(&self, spent: f64) -> Pace {
        Pace {
            operations: self.0.operations as i64,
            estimate: self.0.release_estimate(),
            spent,
            longest_unreported: self.0.data.knob(&table::MAX_COMPUTE_DURATION_LOG_CUTOFF),
        }
    }

    fn learn(&self, pace: Pace) -> f64 {
        let mut known = self.0.data.pace.borrow_mut();
        known.learn(self.0.bucket, pace.operations, pace.spent);
        let learned = known.operation(self.0.bucket);
        self.0.data.stats.learn_compute(learned);
        learned
    }

    fn report_slow(&self, pace: Pace, learned: f64) {
        let operations = self.0.operations as f64;
        let slow = Event::info(c"LongComputeDuration")
            .repeated(Repetition::OncePerTenSeconds)
            .detail(c"EstimatedComputeDuration", pace.estimate)
            .detail(c"ComputeDuration", pace.spent)
            .detail(
                c"ComputePerOperation",
                self.0
                    .data
                    .knob(&table::MAX_COMPUTE_PER_OPERATION)
                    .min(pace.spent / operations),
            )
            .detail(c"LatencyBucket", self.0.bucket)
            .detail(c"UpdatedComputePerOperationEstimate", learned)
            .detail(c"BatchBytes", self.0.bytes)
            .detail(c"BatchOperations", self.0.operations);
        self.0.report(slow);
    }
}

impl Logging for NativeBatch {
    fn logged(&self) -> Operation<()> {
        let logged = self.0.logged.borrow().clone();
        async move {
            let logged = logged.ok_or_else(|| Fault::violated("a batch was sent to the logs"))?;
            logged.await.map(drop)
        }
        .boxed_local()
    }

    fn overtaken(&self) -> Operation<()> {
        let version = self.0.versions.get().version;
        let committed = &self.0.data.stats.committed;
        committed.at_least(version.next()).boxed_local()
    }

    fn adopt_known_committed(&self) {
        let logged = self.0.logged.borrow();
        let outcome = logged.as_ref().and_then(Eventual::outcome);
        let known = outcome.and_then(|outcome| outcome.as_ref().ok());
        known.into_iter().for_each(|version| {
            let least = &self.0.data.least_known_committed;
            least.set(least.get().max(*version));
        });
    }

    fn note_latency(&self) {}

    fn pop_state_messages(&self) -> Result<(), Fault> {
        let work = &self.0;
        let message = work.message.borrow();
        message.iter().for_each(|message| {
            let version = work.versions.get().version;
            let mut pops = work.data.books.pops.borrow_mut();
            let most_pops = work.data.knob(&table::MAX_TXS_POP_VERSION_HISTORY) as usize;
            match pops.record(version, message.popped, most_pops) {
                Recorded::Nothing | Recorded::Kept => {}
                Recorded::OldestDiscarded => work.report(
                    Event::new(Severity::Alarm, c"DiscardingTxsPopHistory")
                        .by(Reporter::Nobody)
                        .once_per_second(),
                ),
            }
            let logs = work.data.log_system();
            logs.pop_state(message.popped, Locality::INVALID);
        });
        Ok(())
    }
}

impl Answering for NativeBatch {
    fn confirm_version(&self) {}

    fn acknowledge_store(&self) -> Result<(), Fault> {
        self.0.acknowledge_store()
    }

    fn announcement(&self) -> Announcement {
        self.0.data.pipeline.borrow_mut().persist(self.0.batch())
    }

    fn announce(&self) -> Operation<()> {
        let work = self.0.clone();
        async move {
            let master = &work.data.terms.master;
            let place = work
                .data
                .network()
                .station()
                .place(&master.report_live_committed_version());
            let Versions { version, previous } = work.versions.get();
            let after = work.after.borrow().clone();
            let least = work.data.least_known_committed.get();
            let asked = insist(work.data.network().clone(), place, |reply| {
                ReportCommittedVersionRequest {
                    version,
                    locked: flag(after.lock),
                    metadata_version: after.metadata_version.clone(),
                    minimum_known_committed: least,
                    previous_version: Some(previous),
                    written_tags: None,
                    reply,
                }
            });
            asked.await.map(drop)
        }
        .boxed_local()
    }

    fn advance_committed(&self) -> Result<(), Fault> {
        let version = self.0.versions.get().version;
        let after = self.0.after.borrow().clone();
        self.0.data.advance_committed(version, after);
        Ok(())
    }

    fn begin_answers(&self) {
        let pipeline = &self.0.data.pipeline;
        pipeline.borrow_mut().answer(self.0.batch());
    }

    fn identity(&self, transaction: usize) -> Repeatability {
        match self.0.commits[transaction].identity.is_empty() {
            true => Repeatability::Anonymous,
            false => Repeatability::Repeatable,
        }
    }

    fn curiosity(&self, transaction: usize) -> Curiosity {
        match self.0.commits[transaction].reports_conflicts() {
            true => Curiosity::WantsConflicts,
            false => Curiosity::Satisfied,
        }
    }

    fn answer_committed(&self, transaction: usize) {
        let after = self.0.after.borrow();
        self.0.commits[transaction].answer(Ok(CommitId {
            version: self.0.versions.get().version,
            batch: transaction as u16,
            metadata_version: after.metadata_version.clone(),
            conflicting_ranges: None,
        }));
    }

    fn answer_conflicts(&self, transaction: usize) -> Result<(), Fault> {
        let work = &self.0;
        let resolution = work.resolution.borrow();
        let dispatch = work.dispatch.borrow();
        let dispatch = dispatch.iter();
        let conflicting: Vec<i32> = dispatch
            .flat_map(|dispatch| {
                let placements = dispatch.placements(transaction);
                placements.map(move |placement| (dispatch, placement))
            })
            .flat_map(|(dispatch, placement)| {
                let told = resolution[placement.resolver].conflicting_ranges.iter();
                let told = told.filter(move |told| told.transaction == placement.position as i32);
                let reads = told.flat_map(|told| told.ranges.iter());
                reads.map(move |read| dispatch.original_read(placement, *read as usize) as i32)
            })
            .collect();
        let conflicting = Some(conflicting)
            .filter(|conflicting| !conflicting.is_empty())
            .ok_or_else(|| Fault::violated("a refused transaction has a conflict"))?;
        work.commits[transaction].answer(Ok(CommitId {
            version: Version::NONE,
            batch: transaction as u16,
            metadata_version: None,
            conflicting_ranges: Some(conflicting),
        }));
        Ok(())
    }

    fn refuse_commit(&self, transaction: usize, refusal: Refusal) {
        self.0.commits[transaction].answer(Err(match refusal {
            Refusal::TooOld => ErrorCode::TRANSACTION_TOO_OLD,
            Refusal::Conflict => ErrorCode::NOT_COMMITTED,
        }));
    }

    fn check_answered(&self, transaction: usize) -> Result<(), Fault> {
        let is_answered = self.0.commits[transaction].is_answered();
        is_answered
            .then_some(())
            .ok_or_else(|| Fault::violated("a refused writer has its answer"))
    }

    fn record_latency(&self, transaction: usize, ended: f64) {
        let data = &self.0.data;
        let seconds = ended - self.0.commits[transaction].asked_at;
        data.stats.commits.add(seconds);
        let news = data.news.get();
        let limits = news.and_then(|news| news.0.latency_bands.clone());
        let largest = limits.and_then(|limits| limits.commits.max_commit_bytes);
        let is_large = largest.is_some_and(|largest| self.0.largest.get() > largest as usize);
        let (bands, now) = (data.stats.bands.borrow(), self.0.voice.now());
        bands.iter().for_each(|bands| match is_large {
            true => bands.leave_out(now),
            false => bands.add(now, seconds),
        });
    }

    fn expect_ids(&self, page: u8, count: i16) {
        self.0.data.expected.put(Tidings {
            key: IdempotencyKey {
                version: self.0.versions.get().version,
                batch: page,
            },
            notice: Notice::Expected(count as u32),
        });
    }

    fn count_answers(&self, committed: usize) {
        let (stats, answered) = (&self.0.data.stats, self.0.commits.len());
        stats.add(Count::BatchesAnswered, 1);
        stats.add(Count::Answered, answered);
        stats.add(Count::Conflicts, answered - committed);
        stats.add(Count::Succeeded, committed);
    }

    fn since_coalesced(&self) -> f64 {
        self.0.voice.now() - self.0.data.coalesced_at.get()
    }

    fn coalesce_interval(&self) -> f64 {
        self.0.data.knob(&table::RESOLVER_COALESCE_TIME)
    }

    fn regions(&self) -> usize {
        self.0.data.reigns.borrow().regions()
    }

    fn coalesce(&self) {
        let Version(previous) = self.0.versions.get().previous;
        let window = self.0.data.household.tuning.conflict_window;
        self.0.data.coalesced_at.set(self.0.voice.now());
        let mut reigns = self.0.data.reigns.borrow_mut();
        reigns.forget_before(Version(previous - window));
    }

    fn report_regions(&self) {
        let size = Event::info(c"KeyResolverSize").detail(c"Size", self.regions());
        self.0.report(size);
    }

    fn adapt_interval(&self) {
        let data = &self.0.data;
        let latency = self.0.voice.now() - self.0.started_at;
        let interval = data.smoothing().interval(data.interval.get(), latency);
        data.interval.set(interval);
        data.stats.window.add(interval);
    }

    fn released(&self) -> Operation<()> {
        self.0.released.borrow().clone().into_future().boxed_local()
    }
}
