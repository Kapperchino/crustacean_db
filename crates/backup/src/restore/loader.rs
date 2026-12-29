use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    fmt::{Display, Formatter},
    rc::Rc,
};

use bytes::Bytes;
use crustacean_core::{error::ErrorCode, key::KeyRange, number::General, version::Version};
use crustacean_runtime::{
    crew::Crew,
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Operation},
    last_first::gathered,
    priority::Priority,
    promise::{Promise, Promised},
    trigger::Watched,
    witness::witnessed,
};
use futures::future::{select, try_join_all};

use super::{
    asset::Asset,
    duty::{Complaint, Duty, Mailbox, Shift, serve},
    parsing::{Container, Dated, File, Loading, Parsed, Parser, Sample},
    queue::Queue,
    ranges::RangeVersions,
    role::{Novelty, Reply, Role, RoleKnobs, Stage, Tenure, Title, answer_heartbeat},
    routes::Routes,
};
use crate::{actor::Actor, change::Kind, trace::unsigned, uid::Uid};

const TRACED_LOADS: i64 = 10;
const SAMPLE_OVERHEAD: usize = 8;
const BROKEN_PROMISE: ErrorCode = ErrorCode(1100);
const UNSTABLE_NETWORK: [ErrorCode; 2] = [BROKEN_PROMISE, ErrorCode::OPERATION_CANCELLED];

#[derive(Clone, Copy, Debug, PartialEq)]
#[repr(C)]
pub struct Knobs {
    pub role: RoleKnobs,
    pub message_bytes: f64,
    pub sample_bytes: i64,
    pub schedule_seconds: f64,
    pub sending_batches: i64,
    pub loading_files: i64,
    pub sending_files: i64,
    pub future_sends: i64,
    pub loads_per_round: i64,
    pub scrutiny: Scrutiny,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Scrutiny {
    Relaxed,
    Strict,
}

pub struct Parcel {
    pub applier: Uid,
    pub changes: Vec<Dated>,
}

pub struct Consignment {
    pub batch: i32,
    pub index: i64,
    pub parcels: Vec<Parcel>,
}

pub trait Shipping: Loading {
    type Origin: 'static;

    fn open(&self, container: &Container) -> Result<(), Fault>;
    fn send_samples(&self, batch: i32, samples: &[Sample]) -> Operation<()>;
    fn ship(&self, origin: &Self::Origin, consignment: Consignment) -> Operation<()>;
}

pub struct LoadRequest<O> {
    pub batch: i32,
    pub file: File,
    pub origin: O,
    pub reply: Reply<Novelty>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Cargo {
    Logs,
    Rows,
}

impl Cargo {
    fn flag(self) -> i64 {
        match self {
            Self::Logs => 0,
            Self::Rows => 1,
        }
    }
}

pub struct SendRequest {
    pub batch: i32,
    pub cargo: Cargo,
    pub routes: Routes,
    pub reply: Reply<Novelty>,
}

impl<O> LoadRequest<O> {
    fn describe(&self) -> Bytes {
        let opening = format!("RestoreLoadFileRequest batchIndex:{} param:", self.batch);
        [opening.as_bytes(), &self.file.describe()].concat().into()
    }
}

impl SendRequest {
    fn describe(&self) -> Bytes {
        let name = "RestoreSendMutationsToAppliersRequest";
        let routes = self.routes.appliers().count();
        let holds_rows = self.cargo.flag();
        format!(
            "{name} batchIndex:{} keyToAppliers.size:{routes} useRangeFile:{holds_rows}",
            self.batch
        )
        .into()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Shipped {
    Unsent,
    Sending,
    Sent,
}

impl Display for Shipped {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::Unsent => "invalid",
            Self::Sending => "notReady",
            Self::Sent => "ready",
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Phase {
    Initialized = 1,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct FileKey {
    cargo: Cargo,
    asset: Asset,
}

impl From<&File> for FileKey {
    fn from(file: &File) -> Self {
        Self {
            cargo: match file.source.holds_rows() {
                true => Cargo::Rows,
                false => Cargo::Logs,
            },
            asset: file.asset.clone(),
        }
    }
}

struct Loaded<O> {
    origin: O,
    parsed: Rc<Parsed>,
    parsing: Actor<()>,
}

pub struct Batch<L: Shipping> {
    counters: Rc<L::Counters>,
    loads: Cell<i64>,
    files: RefCell<BTreeMap<FileKey, Rc<Loaded<L::Origin>>>>,
    logs: Cell<Shipped>,
    rows: Cell<Shipped>,
}

impl<L: Shipping> Stage for Batch<L> {
    fn phase(&self) -> i32 {
        Phase::Initialized as i32
    }
}

impl<L: Shipping> Batch<L> {
    fn new(counters: L::Counters) -> Self {
        Self {
            counters: Rc::new(counters),
            loads: Cell::new(0),
            files: RefCell::default(),
            logs: Cell::new(Shipped::Unsent),
            rows: Cell::new(Shipped::Unsent),
        }
    }

    fn shipped(&self, cargo: Cargo) -> &Cell<Shipped> {
        match cargo {
            Cargo::Logs => &self.logs,
            Cargo::Rows => &self.rows,
        }
    }

    fn progress(&self) -> String {
        format!(
            "sendAllRanges: {} sendAllLogs: {}",
            self.rows.get(),
            self.logs.get()
        )
    }

    fn is_fully_shipped(&self) -> bool {
        [Cargo::Logs, Cargo::Rows]
            .into_iter()
            .all(|cargo| self.shipped(cargo).get() == Shipped::Sent)
    }
}

#[derive(Clone, Copy, Debug, Default)]
struct Traffic {
    sending: i64,
    loading: i64,
    sent_batch: i32,
}

#[derive(Clone, Copy, Debug, PartialEq, PartialOrd)]
struct Turn {
    batch: i32,
    start: f64,
}

impl Display for Turn {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "RestoreLoaderSchedSendLoadParamRequest:  batchIndex:{} toSchedFutureIsReady:0 start:{}",
            self.batch,
            General::brief(self.start)
        )
    }
}

#[derive(Clone, Copy, Debug, Default)]
struct Round {
    loads: usize,
    shipping: i64,
    early_turns: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Demand {
    Idle,
    Waiting,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Congestion {
    Light,
    Heavy,
}

struct Shared<L: Shipping> {
    role: Rc<Role<L, Batch<L>>>,
    knobs: Knobs,
    versions: RefCell<Option<Rc<RangeVersions>>>,
    loading: RefCell<Queue<i32, LoadRequest<L::Origin>>>,
    sending: RefCell<Queue<i32, SendRequest>>,
    turns: RefCell<Queue<Turn, Promise<()>>>,
    demand: Watched<Demand>,
    traffic: Cell<Traffic>,
    shipping: RefCell<BTreeMap<i32, i64>>,
}

pub struct Loader<L: Shipping>(Rc<Shared<L>>);

pub enum LoaderLetter<O> {
    Heartbeat(Reply<Novelty>),
    Configure(Vec<(KeyRange, Version)>, Reply<Novelty>),
    Load(Result<LoadRequest<O>, Fault>),
    Send(SendRequest),
    Initialize(i32, Reply<Novelty>),
    FinishBatch(i32, Reply<Novelty>),
    Finish(Tenure, Reply<Novelty>),
}

impl<L: Shipping> Duty for Loader<L> {
    type Letter = LoaderLetter<L::Origin>;

    fn topic(letter: &Self::Letter) -> &'static str {
        match letter {
            LoaderLetter::Heartbeat(_) => "heartbeat",
            LoaderLetter::Configure(..) => "updateRestoreSysInfo",
            LoaderLetter::Load(_) => "loadFile",
            LoaderLetter::Send(_) => "sendMutations",
            LoaderLetter::Initialize(..) => "initVersionBatch",
            LoaderLetter::FinishBatch(..) => "finishVersionBatch",
            LoaderLetter::Finish(..) => "finishRestore",
        }
    }

    fn handle(&self, letter: Self::Letter, crew: &Crew) -> Result<Shift, Fault> {
        let mut shift = Shift::Working;
        match letter {
            LoaderLetter::Heartbeat(reply) => crew.add(self.clone().answer_heartbeat(reply)),
            LoaderLetter::Configure(versions, reply) => self.configure(&versions, reply),
            LoaderLetter::Load(request) => {
                let request = request?;
                self.surroundings().open(&request.file.container)?;
                self.request_load(request);
            }
            LoaderLetter::Send(request) => self.request_send(request),
            LoaderLetter::Initialize(batch, reply) => {
                crew.add(self.clone().initialize(batch, reply));
            }
            LoaderLetter::FinishBatch(batch, reply) => {
                crew.add(self.clone().finish_batch(batch, reply));
            }
            LoaderLetter::Finish(tenure, reply) => {
                self.finish(tenure, reply);
                shift = tenure.into();
            }
        }
        Ok(shift)
    }

    fn depart(&self) {
        self.host()
            .report(Event::info(c"FastRestoreLoaderCoreExitRole"));
    }

    fn complain(&self, complaint: Complaint) {
        let event = Event::new(complaint.severity(), c"FastRestoreLoaderError");
        self.host().report(complaint.attach(event));
    }
}

impl<L: Shipping> Clone for Loader<L> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<L: Shipping> Loader<L> {
    pub fn new(loading: L, id: Uid, knobs: Knobs) -> Self {
        Self(Rc::new(Shared {
            role: Rc::new(Role::new(loading, id, Title::Loader, knobs.role)),
            knobs,
            versions: RefCell::default(),
            loading: RefCell::default(),
            sending: RefCell::default(),
            turns: RefCell::default(),
            demand: Watched::new(Demand::Idle),
            traffic: Cell::default(),
            shipping: RefCell::default(),
        }))
    }

    fn host(&self) -> &L::Host {
        self.0.role.host()
    }

    fn surroundings(&self) -> &L {
        &self.0.role.surroundings
    }

    pub async fn serve(
        self,
        mail: impl Mailbox<Letter = LoaderLetter<L::Origin>>,
    ) -> Result<(), Fault> {
        let crew = Crew::default();
        crew.add(self.0.role.clone().refresh_usage());
        crew.add(self.0.role.clone().report_usage());
        crew.add(self.clone().dispatch());
        serve(self, mail, crew).await
    }

    async fn answer_heartbeat(self, reply: Reply<Novelty>) -> Result<(), Fault> {
        answer_heartbeat(self.host(), reply).await
    }

    pub async fn initialize(self, batch: i32, reply: Reply<Novelty>) -> Result<(), Fault> {
        let create = |role: &Role<L, Batch<L>>| {
            role.host().report(
                Event::info(c"FastRestoreLoaderInitVersionBatch")
                    .detail(c"BatchIndex", i64::from(batch)),
            );
            let created = Batch::new(role.surroundings.counters(batch));
            role.host().report(
                unsigned(Severity::Info, c"FastRestoreLoaderMetricsCreated")
                    .detail(c"Node", role.id),
            );
            created
        };
        self.0.role.clone().initialize(batch, create, reply).await
    }

    pub fn finish(&self, tenure: Tenure, reply: Reply<Novelty>) {
        self.0.role.finish(tenure, reply);
    }

    pub fn configure(&self, versions: &[(KeyRange, Version)], reply: Reply<Novelty>) {
        self.host().report(
            Event::info(c"FastRestoreLoader")
                .detail(c"HandleRestoreSysInfoRequest", self.0.role.id),
        );
        let mut known = self.0.versions.borrow_mut();
        if known.is_none() {
            let configured = versions
                .iter()
                .fold(RangeVersions::default(), |known, (range, version)| {
                    known.with(range, *version)
                });
            configured
                .entries()
                .zip(0_i64..)
                .for_each(|((range, version), index)| {
                    self.host().report(
                        Event::info(c"FastRestoreLoader")
                            .detail(c"RangeIndex", index)
                            .detail(c"RangeBegin", range.begin())
                            .detail(c"RangeEnd", range.end())
                            .detail(c"Version", version.0),
                    );
                });
            *known = Some(Rc::new(configured));
        }
        reply(Novelty::New);
    }

    pub fn request_load(&self, request: LoadRequest<L::Origin>) {
        self.demanding(|| {
            let mut loading = self.0.loading.borrow_mut();
            loading.push(request.batch, request);
        });
    }

    pub fn request_send(&self, request: SendRequest) {
        self.demanding(|| {
            let mut sending = self.0.sending.borrow_mut();
            sending.push(request.batch, request);
        });
    }

    fn demanding(&self, enqueue: impl FnOnce()) {
        let was_empty = self.0.loading.borrow().is_empty() && self.0.sending.borrow().is_empty();
        enqueue();
        if was_empty {
            self.0.demand.set(Demand::Waiting);
        }
    }

    pub async fn dispatch(self) -> Result<(), Fault> {
        let crew = Crew::default();
        let failure = crew.failure();
        let scheduled = Box::pin(async {
            self.schedule(&crew).await.inspect_err(|fault| {
                self.host().report(
                    unsigned(Severity::Error, c"FastRestoreLoaderDispatchRequests").because(*fault),
                );
            })
        });
        select(scheduled, failure).await.factor_first().0
    }

    async fn schedule(&self, crew: &Crew) -> Result<(), Fault> {
        let mut round = Round::default();
        loop {
            self.describe_round(round);
            if self.0.knobs.scrutiny == Scrutiny::Strict {
                self.report_overdue();
            }
            self.start_sending(crew);
            let congestion = self.congestion();
            if congestion == Congestion::Light {
                round = self.start_shipping();
                round.loads = self.start_loading(crew)?;
            }
            if congestion == Congestion::Heavy || self.is_busy() {
                self.host()
                    .pause(self.0.knobs.schedule_seconds, Priority::DEFAULT_DELAY)
                    .await?;
            }
            self.0.role.update_usage();
            if congestion == Congestion::Light && self.is_idle() {
                self.host().mention(
                    Event::new(
                        Severity::Verbose,
                        c"FastRestoreLoaderDispatchRequestsWaitOnRequests",
                    ),
                    |event| event.detail(c"HasPendingRequests", self.0.demand.get() as i64),
                );
                self.0.demand.set(Demand::Idle);
                self.0.demand.next_change().await?;
            }
        }
    }

    fn describe_round(&self, round: Round) {
        let (traffic, knobs) = (self.0.traffic.get(), self.0.knobs);
        self.host().mention(
            Event::new(Severity::Verbose, c"FastRestoreLoaderDispatchRequests"),
            |event| {
                event
                    .detail(c"SendingQueue", self.0.sending.borrow().len())
                    .detail(c"LoadingQueue", self.0.loading.borrow().len())
                    .detail(c"SendingLoadParamQueue", self.0.turns.borrow().len())
                    .detail(c"InflightSendingReqs", traffic.sending)
                    .detail(c"InflightSendingReqsThreshold", knobs.sending_batches)
                    .detail(c"InflightLoadingReqs", traffic.loading)
                    .detail(c"InflightLoadingReqsThreshold", knobs.loading_files)
                    .detail(c"LastLoadFileRequests", round.loads)
                    .detail(c"LoadFileRequestsBatchThreshold", knobs.loads_per_round)
                    .detail(c"LastDispatchSendLoadParamReqsForCurrentVB", round.shipping)
                    .detail(
                        c"LastDispatchSendLoadParamReqsForFutureVB",
                        round.early_turns,
                    )
                    .detail(c"CpuUsage", self.0.role.cpu_percent())
                    .detail(c"TargetCpuUsage", knobs.role.target_cpu_percent)
                    .detail(c"MaxCpuUsage", knobs.role.maximum_cpu_percent)
            },
        );
    }

    fn report_overdue(&self) {
        let finished = self.0.role.finished_batch();
        let report = |kind, request: Bytes| {
            self.host().report(
                unsigned(Severity::Error, kind)
                    .detail(c"FinishedBatchIndex", i64::from(finished))
                    .detail(c"PendingRequest", request),
            );
        };
        self.0
            .loading
            .borrow()
            .first()
            .filter(|request| request.batch <= finished)
            .into_iter()
            .for_each(|request| {
                report(
                    c"FastRestoreLoaderSchedulerHasOldLoadFileRequests",
                    request.describe(),
                );
            });
        self.0
            .sending
            .borrow()
            .first()
            .filter(|request| request.batch <= finished)
            .into_iter()
            .for_each(|request| {
                report(
                    c"FastRestoreLoaderSchedulerHasOldSendRequests",
                    request.describe(),
                );
            });
        self.0
            .turns
            .borrow()
            .first_key()
            .filter(|turn| turn.batch <= finished)
            .into_iter()
            .for_each(|turn| {
                report(
                    c"FastRestoreLoaderSchedulerHasOldSendLoadParamRequests",
                    turn.to_string().into(),
                );
            });
    }

    fn is_busy(&self) -> bool {
        self.0.role.cpu_percent() >= self.0.knobs.role.target_cpu_percent
    }

    fn is_idle(&self) -> bool {
        self.0.loading.borrow().is_empty()
            && self.0.sending.borrow().is_empty()
            && self.0.turns.borrow().is_empty()
    }

    fn start_sending(&self, crew: &Crew) {
        let sent = self.0.traffic.get().sent_batch;
        let is_due = |batch: &i32| batch - 1 == sent || !self.is_busy();
        let next = self.0.sending.borrow_mut().pop_if(is_due);
        if let Some(request) = next {
            crew.rely_on(self.clone().send(request));
        }
    }

    fn congestion(&self) -> Congestion {
        let (traffic, knobs) = (self.0.traffic.get(), self.0.knobs);
        let is_overbooked = traffic.sending >= knobs.sending_batches;
        let is_active = traffic.sending > 0 && traffic.loading > 0;
        let is_heavy = is_active
            && (is_overbooked
                || traffic.loading >= knobs.loading_files
                || self.is_busy()
                || self.0.role.cpu_percent() >= knobs.role.maximum_cpu_percent);
        if is_heavy && is_overbooked {
            self.host().report(
                unsigned(
                    Severity::Warning,
                    c"FastRestoreLoaderTooManyInflightRequests",
                )
                .detail(
                    c"VersionBatchesBlockedAtSendingMutationsToAppliers",
                    traffic.sending,
                )
                .detail(c"CpuUsage", self.0.role.cpu_percent())
                .detail(c"InflightSendingReq", traffic.sending)
                .detail(c"InflightSendingReqThreshold", knobs.sending_batches)
                .detail(c"InflightLoadingReq", traffic.loading)
                .detail(c"InflightLoadingReqThreshold", knobs.loading_files),
            );
        }
        match is_heavy {
            true => Congestion::Heavy,
            false => Congestion::Light,
        }
    }

    fn next_turn(&self, is_due: impl FnOnce(&Turn) -> bool) -> Option<Promise<()>> {
        self.0.turns.borrow_mut().pop_if(is_due)
    }

    fn start_shipping(&self) -> Round {
        let sent = self.0.traffic.get().sent_batch;
        std::iter::from_fn(|| {
            let sent = self.0.traffic.get().sent_batch;
            self.next_turn(|turn| turn.batch - 1 <= sent)
        })
        .for_each(|turn| turn.settle(Ok(())));
        let shipping = self.0.shipping.borrow().get(&(sent + 1)).copied();
        let shipping = shipping.unwrap_or(0);
        let allowed = match shipping >= self.0.knobs.sending_files {
            true => 0,
            false => self.0.knobs.future_sends,
        };
        let early_turns = (0..allowed)
            .map_while(|_| self.next_turn(|_| true))
            .map(|turn| turn.settle(Ok(())))
            .count();
        Round {
            loads: 0,
            shipping,
            early_turns,
        }
    }

    fn start_loading(&self, crew: &Crew) -> Result<usize, Fault> {
        let finished = self.0.role.finished_batch();
        (0..self.0.knobs.loads_per_round)
            .map_while(|_| self.0.loading.borrow_mut().pop())
            .try_fold(0, |loads, request| match request.batch <= finished {
                true => {
                    let kind = c"FastRestoreLoaderDispatchRestoreLoadFileRequestTooOld";
                    self.host().report(
                        unsigned(Severity::Error, kind)
                            .detail(c"FinishedBatchIndex", i64::from(finished))
                            .detail(c"RequestBatchIndex", i64::from(request.batch)),
                    );
                    (request.reply)(Novelty::Repeated);
                    Err(Fault::violated("no load is for a finished batch"))
                }
                false => {
                    crew.rely_on(self.clone().load(request));
                    Ok(loads + 1)
                }
            })
    }

    fn adjust(&self, adjustment: impl FnOnce(&mut Traffic)) {
        let mut traffic = self.0.traffic.get();
        adjustment(&mut traffic);
        self.0.traffic.set(traffic);
    }

    async fn load(self, request: LoadRequest<L::Origin>) -> Result<(), Fault> {
        let LoadRequest {
            batch: number,
            file,
            origin,
            reply,
        } = request;
        let batch = self
            .0
            .role
            .batch(number)
            .ok_or_else(|| Fault::violated("a loaded batch is open"))?;
        batch.loads.set(batch.loads.get() + 1);
        let severity = match batch.loads.get() % TRACED_LOADS {
            1 => Severity::Info,
            _ => Severity::Verbose,
        };
        let key = FileKey::from(&file);
        let known = batch.files.borrow().get(&key).cloned();
        self.host().mention(
            Event::new(severity, c"FastRestoreLoaderPhaseLoadFile"),
            |event| {
                let progress = known.as_ref().map(|loaded| loaded.parsing.outcome());
                event
                    .detail(c"BatchIndex", i64::from(number))
                    .detail(c"ProcessLoadParam", file.describe())
                    .detail(c"NotProcessed", i64::from(progress.is_none()))
                    .detail(c"Processed", i64::from(progress.flatten().is_some()))
                    .detail(c"CurrentMemory", self.surroundings().process_memory())
            },
        );
        assert!(self.0.role.finished_batch() < number);
        self.0.role.admit(number).await?;
        let known = batch.files.borrow().get(&key).cloned();
        let (novelty, request) = match known {
            Some(_) => (Novelty::Repeated, c"WaitOnProcessLoadParam"),
            None => (Novelty::New, c"ProcessLoadParam"),
        };
        self.host().mention(
            Event::new(Severity::Verbose, c"FastRestoreLoadFile"),
            |event| {
                event
                    .detail(c"BatchIndex", i64::from(number))
                    .detail(request, file.describe())
            },
        );
        let loaded = known.unwrap_or_else(|| self.start_parsing(&batch, key, file.clone(), origin));
        loaded.parsing.promised().await?;
        self.send_samples(number, &loaded.parsed).await;
        self.adjust(|traffic| traffic.loading -= 1);
        reply(novelty);
        self.host().mention(
            Event::new(severity, c"FastRestoreLoaderPhaseLoadFileDone"),
            |event| {
                event
                    .detail(c"BatchIndex", i64::from(number))
                    .detail(c"ProcessLoadParam", file.describe())
            },
        );
        Ok(())
    }

    fn start_parsing(
        &self,
        batch: &Batch<L>,
        key: FileKey,
        file: File,
        origin: L::Origin,
    ) -> Rc<Loaded<L::Origin>> {
        let parsed = Rc::new(Parsed::default());
        let parser = Parser::new(
            self.surroundings().clone(),
            batch.counters.clone(),
            self.0.versions.borrow().clone().unwrap_or_default(),
            parsed.clone(),
        );
        let loaded = Rc::new(Loaded {
            origin,
            parsed,
            parsing: Actor::launch(parser.parse(file)),
        });
        batch.files.borrow_mut().insert(key, loaded.clone());
        self.adjust(|traffic| traffic.loading += 1);
        loaded
    }

    async fn send_samples(&self, batch: i32, parsed: &Parsed) {
        let messages: Vec<Operation<()>> = {
            let samples = parsed.samples.borrow();
            let mut bytes = 0;
            samples
                .split_inclusive(|sample| {
                    bytes += (sample.key.len() + SAMPLE_OVERHEAD) as i64;
                    let is_full = bytes >= self.0.knobs.sample_bytes;
                    if is_full {
                        bytes = 0;
                    }
                    is_full
                })
                .map(|samples| self.surroundings().send_samples(batch, samples))
                .collect()
        };
        let count = messages.len();
        let tell = |fault: Fault| {
            self.host()
                .report(match UNSTABLE_NETWORK.contains(&fault.code) {
                    true => {
                        let kind = c"FastRestoreLoaderPhaseLoadFileSendSamples";
                        unsigned(Severity::Alarm, kind)
                            .because(fault)
                            .detail(c"SamplesMessages", count)
                    }
                    false => {
                        let kind = c"FastRestoreLoaderPhaseLoadFileSendSamplesUnexpectedError";
                        unsigned(Severity::Error, kind).because(fault)
                    }
                });
        };
        witnessed(tell, try_join_all(messages)).await.ok();
    }

    async fn send(self, request: SendRequest) -> Result<(), Fault> {
        let finished = self.0.role.finished_batch();
        match request.batch <= finished {
            true => {
                let kind = c"FastRestoreLoaderRestoreSendMutationsToAppliersRequestTooOld";
                self.host().report(
                    unsigned(Severity::Warning, kind)
                        .detail(c"FinishedBatchIndex", i64::from(finished))
                        .detail(c"RequestBatchIndex", i64::from(request.batch)),
                );
                (request.reply)(Novelty::Repeated);
                Ok(())
            }
            false => self.send_current(request).await,
        }
    }

    async fn send_current(&self, request: SendRequest) -> Result<(), Fault> {
        let batch = self
            .0
            .role
            .batch(request.batch)
            .ok_or_else(|| Fault::violated("a sent batch is open"))?;
        let event = |severity, kind| {
            Event::new(severity, kind)
                .detail(c"BatchIndex", i64::from(request.batch))
                .detail(c"UseRangeFile", request.cargo.flag())
        };
        let report = |severity, kind| self.host().report(event(severity, kind));
        let report_progress = |kind| {
            let event = event(Severity::Info, kind).detail(c"LoaderSendStatus", batch.progress());
            self.host().report(event);
        };
        report_progress(c"FastRestoreLoaderPhaseSendMutations");
        let shipped = batch.shipped(request.cargo);
        let novelty = match (shipped.get(), request.cargo) {
            (Shipped::Unsent, cargo) => {
                shipped.set(Shipped::Sending);
                report(
                    Severity::Info,
                    match cargo {
                        Cargo::Logs => c"FastRestoreSendMutationsProcessLogRequest",
                        Cargo::Rows => c"FastRestoreSendMutationsProcessRangeRequest",
                    },
                );
                Novelty::New
            }
            (Shipped::Sending, cargo) => {
                report(
                    Severity::Debug,
                    match cargo {
                        Cargo::Logs => c"FastRestoreSendMutationsWaitDuplicateLogRequest",
                        Cargo::Rows => c"FastRestoreSendMutationsWaitDuplicateRangeRequest",
                    },
                );
                Promised::<()>::never().await?;
                Novelty::Repeated
            }
            (Shipped::Sent, cargo) => {
                report(
                    Severity::Debug,
                    match cargo {
                        Cargo::Logs => c"FastRestoreSendMutationsSkipDuplicateLogRequest",
                        Cargo::Rows => c"FastRestoreSendMutationsSkipDuplicateRangeRequest",
                    },
                );
                Novelty::Repeated
            }
        };
        if novelty == Novelty::New {
            self.ship_batch(&batch, &request).await?;
        }
        report_progress(c"FastRestoreLoaderPhaseSendMutationsDone");
        (request.reply)(novelty);
        Ok(())
    }

    async fn ship_batch(&self, batch: &Batch<L>, request: &SendRequest) -> Result<(), Fault> {
        self.adjust(|traffic| traffic.sending += 1);
        let routes = Rc::new(request.routes.clone());
        let files: Vec<(Asset, Rc<Loaded<L::Origin>>)> = batch
            .files
            .borrow()
            .iter()
            .filter(|(key, _)| key.cargo == request.cargo)
            .map(|(key, loaded)| (key.asset.clone(), loaded.clone()))
            .collect();
        let shipping: Vec<Actor<()>> = files
            .into_iter()
            .map(|(asset, loaded)| {
                let shipped = self.clone().ship_file(
                    request.batch,
                    request.cargo,
                    asset,
                    loaded,
                    routes.clone(),
                );
                Actor::launch(shipped)
            })
            .collect();
        try_join_all(shipping).await?;
        self.adjust(|traffic| traffic.sending -= 1);
        batch.shipped(request.cargo).set(Shipped::Sent);
        if batch.is_fully_shipped() {
            self.adjust(|traffic| traffic.sent_batch = traffic.sent_batch.max(request.batch));
        }
        Ok(())
    }

    async fn turn(&self, batch: i32) -> Result<(), Fault> {
        let promise = Promise::default();
        let promised = promise.promised();
        let turn = Turn {
            batch,
            start: self.host().now(),
        };
        self.0.turns.borrow_mut().push(turn, promise);
        promised.await
    }

    fn count_shipping(&self, batch: i32, change: i64) {
        *self.0.shipping.borrow_mut().entry(batch).or_default() += change;
    }

    async fn ship_file(
        self,
        batch: i32,
        cargo: Cargo,
        asset: Asset,
        loaded: Rc<Loaded<L::Origin>>,
        routes: Rc<Routes>,
    ) -> Result<(), Fault> {
        self.turn(batch).await?;
        let finished = self.0.role.finished_batch();
        if finished >= batch {
            self.host().report(
                unsigned(
                    Severity::Error,
                    c"FastRestoreLoaderSendMutationToApplierLateRequest",
                )
                .detail(c"FinishedBatchIndex", i64::from(finished))
                .detail(c"RequestBatchIndex", i64::from(batch)),
            );
        }
        assert!(finished < batch);
        self.count_shipping(batch, 1);
        let shipment = Manifest {
            batch,
            holds_rows: cargo.flag(),
            end: asset.end,
            asset: asset.describe(),
        };
        self.host().report(shipment.started());
        let mut changes = loaded.parsed.changes.take();
        changes.sort_by_key(|dated| dated.at);
        if changes
            .last()
            .is_some_and(|dated| dated.at.version >= asset.end)
        {
            self.host().report(shipment.overrun());
        }
        let mut packing = Packing::new(self.host(), &routes);
        let mut shipments = Vec::new();
        let mut ship = |parcels: Vec<Parcel>| {
            let index = shipments.len() as i64 + 1;
            self.host().report(shipment.message(index, parcels.len()));
            let consignment = Consignment {
                batch,
                index,
                parcels,
            };
            shipments.push(self.surroundings().ship(&loaded.origin, consignment));
        };
        changes.into_iter().for_each(|dated| {
            packing.add(dated);
            if packing.bytes as f64 >= self.0.knobs.message_bytes {
                ship(packing.unload());
            }
        });
        if packing.bytes > 0 {
            ship(packing.unload());
        }
        let count = packing.packed;
        gathered(shipments).await?;
        self.count_shipping(batch, -1);
        let finished = self.0.role.finished_batch();
        self.host().report(shipment.finished(finished, count));
        Ok(())
    }

    pub async fn finish_batch(self, batch: i32, reply: Reply<Novelty>) -> Result<(), Fault> {
        self.host().report(
            Event::info(c"FastRestoreLoaderHandleFinishVersionBatch")
                .detail(
                    c"FinishedBatchIndex",
                    i64::from(self.0.role.finished_batch()),
                )
                .detail(c"RequestedBatchIndex", i64::from(batch)),
        );
        let previous = i64::from(batch) - 1;
        self.0.role.finished().at_least(previous).await?;
        match i64::from(self.0.role.finished_batch()) == previous {
            true => {
                self.abandon_requests(batch);
                self.0.role.complete(batch);
            }
            false => self.0.role.release(),
        }
        reply(Novelty::New);
        Ok(())
    }

    fn abandon_requests(&self, batch: i32) {
        let is_over = |number: &i32| *number <= batch;
        let warn = |kind, request: Bytes| {
            self.host()
                .report(unsigned(Severity::Warning, kind).detail(c"PendingRequest", request));
        };
        std::iter::from_fn(|| self.0.loading.borrow_mut().pop_if(is_over)).for_each(|request| {
            warn(
                c"FastRestoreLoaderHasPendingLoadFileRequests",
                request.describe(),
            );
        });
        std::iter::from_fn(|| self.0.sending.borrow_mut().pop_if(is_over)).for_each(|request| {
            warn(
                c"FastRestoreLoaderHasPendingSendRequests",
                request.describe(),
            );
        });
        std::iter::from_fn(|| {
            let first = self.0.turns.borrow().first_key().copied();
            first.zip(self.next_turn(|turn| is_over(&turn.batch)))
        })
        .for_each(|(turn, promise)| {
            warn(
                c"FastRestoreLoaderHasPendingSendLoadParamRequests",
                turn.to_string().into(),
            );
            promise.settle(Err(Fault::genuine(BROKEN_PROMISE)));
        });
    }
}

struct Manifest {
    batch: i32,
    holds_rows: i64,
    end: Version,
    asset: Bytes,
}

impl Manifest {
    fn event(&self, severity: Severity) -> Event {
        unsigned(severity, c"FastRestoreLoaderSendMutationToApplier")
    }

    fn started(&self) -> Event {
        self.event(Severity::Info)
            .detail(c"IsRangeFile", self.holds_rows)
            .detail(c"EndVersion", self.end.0)
            .detail(c"RestoreAsset", &self.asset)
    }

    fn overrun(&self) -> Event {
        self.event(Severity::Error)
            .detail(c"BatchIndex", i64::from(self.batch))
            .detail(c"RestoreAsset", &self.asset)
            .detail(c"IsRangeFile", self.holds_rows)
            .detail(c"Data loss at version", self.end.0)
    }

    fn message(&self, index: i64, requests: usize) -> Event {
        self.event(Severity::Info)
            .detail(c"MessageIndex", index)
            .detail(c"RestoreAsset", &self.asset)
            .detail(c"Requests", requests)
    }

    fn finished(&self, finished: i32, mutations: i64) -> Event {
        let event = match finished < self.batch {
            true => {
                let kind = c"FastRestoreLoaderSendMutationToApplierDone";
                unsigned(Severity::Info, kind).detail(c"BatchIndex", i64::from(self.batch))
            }
            false => {
                let kind = c"FastRestoreLoaderSendMutationToApplierDoneTooLate";
                unsigned(Severity::Alarm, kind)
                    .detail(c"BatchIndex", i64::from(self.batch))
                    .detail(c"FinishedBatchIndex", i64::from(finished))
            }
        };
        event
            .detail(c"RestoreAsset", &self.asset)
            .detail(c"Mutations", mutations)
    }
}

struct Packing<'a, H: Host> {
    host: &'a H,
    routes: &'a Routes,
    parcels: BTreeMap<Uid, Vec<Dated>>,
    bytes: usize,
    packed: i64,
}

impl<'a, H: Host> Packing<'a, H> {
    fn new(host: &'a H, routes: &'a Routes) -> Self {
        Self {
            host,
            routes,
            parcels: BTreeMap::new(),
            bytes: 0,
            packed: 0,
        }
    }

    fn pack(&mut self, applier: Uid, dated: Dated) {
        self.bytes += dated.change.first.len() + dated.change.second.len();
        self.packed += 1;
        self.parcels.entry(applier).or_default().push(dated);
    }

    fn add(&mut self, dated: Dated) {
        match dated.change.kind {
            Kind::CLEAR_RANGE => {
                self.host.mention(
                    unsigned(Severity::Verbose, c"FastRestoreSplitMutation"),
                    |event| event.detail(c"Mutation", &dated.change),
                );
                let at = dated.at;
                self.routes
                    .split(&dated.change)
                    .into_iter()
                    .for_each(|portion| {
                        self.pack(
                            portion.applier,
                            Dated {
                                at,
                                change: portion.change,
                            },
                        );
                    });
            }
            _ => self.pack(self.routes.applier_of(&dated.change.first), dated),
        }
    }

    fn unload(&mut self) -> Vec<Parcel> {
        self.bytes = 0;
        let mut parcels = std::mem::take(&mut self.parcels);
        self.routes
            .appliers()
            .map(|applier| Parcel {
                applier,
                changes: parcels.remove(&applier).unwrap_or_default(),
            })
            .collect()
    }
}
