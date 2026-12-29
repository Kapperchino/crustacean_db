use std::{
    cell::{Cell, RefCell},
    collections::BTreeSet,
    ffi::CStr,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_core::{key::KeyRange, version::Version};
use crustacean_runtime::{
    crew::Crew,
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Operation, Setting},
    last_first::gathered,
    priority::Priority,
    trigger::Watched,
};
use futures::future::{select, try_join};

use super::{
    asset::{Asset, Rebasing},
    duty::Mailbox,
    loader::Cargo,
    parsing::{Container, File, Source},
    plan::{Backup, BackupFile, Contents, Plan, VersionBatch},
    ranges::RangeVersions,
    role::{Novelty, Reply, Role, RoleKnobs, Stage, Surroundings, Title},
    routes::Routes,
    samples::{Sample, Samples},
};
use crate::{
    actor::Actor,
    database::{Attempt, Database, Dialect, Privilege, Transaction, persevere},
    keys::INVALID,
    trace::{Bounds, blame, unsigned},
    uid::Uid,
    wire::Writer,
};

const PRIVILEGES: [Privilege; 2] = [Privilege::SystemKeys, Privilege::LockAware];
const EMPTY_REQUEST_SECONDS: f64 = 5.0;
const EXIT_SECONDS: f64 = 5.0;
const FIRST_RATE_SECONDS: f64 = 0.2;
const OUT_OF_ORDER_ODDS: f64 = 0.5;
const PERMUTATIONS: i64 = 100;
const DONE: &[u8] = b"\xff\x02/restoreRequestDone";
const TRIGGER: &[u8] = b"\xff\x02/restoreRequestTrigger";
const ORDERS: &[u8] = b"\xff\x02/restoreRequests/";
const DONE_PROTOCOL: u64 = 0x0FDB_00B0_6301_0000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Skyline {
    Uniform,
    FromRows,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum FileUse {
    Ignored,
    Used,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Insertions {
    Summarized,
    Dumped,
}

#[derive(Clone, Copy, Debug, PartialEq)]
#[repr(C)]
pub struct Knobs {
    pub role: RoleKnobs,
    pub batch_bytes: f64,
    pub launch_seconds: f64,
    pub monitor_seconds: f64,
    pub liveness_seconds: f64,
    pub rate_seconds: f64,
    pub write_megabytes: f64,
    pub appliers: i64,
    pub loaders: i64,
    pub row_limit: i32,
    pub skyline: Skyline,
    pub range_files: FileUse,
    pub log_files: FileUse,
    pub insertions: Insertions,
}

impl Knobs {
    fn use_of(&self, contents: Contents) -> FileUse {
        match contents {
            Contents::Rows => self.range_files,
            Contents::Log => self.log_files,
        }
    }
}

pub struct Appointment {
    pub worker: Uid,
    pub title: Title,
    pub position: i32,
}

#[derive(Clone, Copy, Debug)]
#[repr(C)]
pub struct Recruit {
    pub title: Title,
    pub id: Uid,
}

#[derive(Clone, Debug)]
pub struct Brief {
    pub id: Uid,
    pub target: Version,
    pub url: Bytes,
    pub range: KeyRange,
    pub rebasing: Rebasing,
}

pub struct Inventory {
    pub target: Version,
    pub description: Bytes,
    pub files: Vec<BackupFile>,
}

pub struct Load {
    pub loader: Uid,
    pub asset: Asset,
    pub file: BackupFile,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Ending {
    Continuing,
    Terminating,
}

impl Load {
    fn describe(&self, url: &Bytes) -> Bytes {
        let source = match self.file.contents {
            Contents::Rows => Source::Rows {
                version: self.file.version,
            },
            Contents::Log => Source::Log,
        };
        let file = File {
            source,
            block_bytes: self.file.block_bytes,
            container: Container {
                url: url.clone(),
                proxy: Bytes::new(),
            },
            asset: self.asset.clone(),
        };
        file.describe()
    }
}

pub trait Fleet: Surroundings {
    type Order: Clone + 'static;

    fn workers(&self) -> &[Uid];
    fn recruit(&self, appointments: Vec<Appointment>) -> Operation<Vec<Recruit>>;
    fn read_order(&self, stored: &Bytes) -> Result<Self::Order, Fault>;
    fn describe(&self, order: &Self::Order) -> String;
    fn brief(&self, order: &Self::Order) -> Result<Brief, Fault>;
    fn take_inventory(&self, order: &Self::Order) -> Operation<Inventory>;
    fn rows_range(&self, order: &Self::Order, file: &BackupFile) -> Operation<KeyRange>;
    fn share_ranges(&self, ranges: &RangeVersions) -> Operation<()>;
    fn prepare(&self, title: Title, batch: i32) -> Operation<()>;
    fn load(&self, order: &Self::Order, batch: i32, loads: &[Load]) -> Operation<Vec<Novelty>>;
    fn send(&self, batch: i32, cargo: Cargo, routes: &Routes) -> Operation<()>;
    fn apply(&self, batch: i32) -> Operation<Vec<Novelty>>;
    fn adjust_rates(&self, batch: i32, megabytes: &[f64]) -> Operation<Vec<f64>>;
    fn conclude(&self, batch: i32) -> Operation<()>;
    fn finish(&self, title: Title, ending: Ending) -> Operation<()>;
}

#[derive(Clone, Debug, Default)]
struct Roster {
    loaders: BTreeSet<Uid>,
    appliers: BTreeSet<Uid>,
}

impl FromIterator<Recruit> for Roster {
    fn from_iter<I: IntoIterator<Item = Recruit>>(recruits: I) -> Self {
        recruits
            .into_iter()
            .fold(Self::default(), |mut roster, recruit| {
                match recruit.title {
                    Title::Loader => roster.loaders.insert(recruit.id),
                    Title::Applier => roster.appliers.insert(recruit.id),
                    Title::Controller => false,
                };
                roster
            })
    }
}

#[derive(Default)]
pub struct Ledger {
    samples: RefCell<Samples>,
    assets: RefCell<BTreeSet<Asset>>,
}

impl Stage for Ledger {
    fn phase(&self) -> i32 {
        INVALID.0 as i32
    }
}

enum Release {
    InOrder,
    AnyOrder,
}

fn all_orders() -> KeyRange {
    KeyRange::starting_with(Bytes::from_static(ORDERS))
}

fn permuted(mut order: Vec<usize>) -> Vec<usize> {
    match order.windows(2).rposition(|pair| pair[0] < pair[1]) {
        None => order.reverse(),
        Some(pivot) => {
            let successor = order.iter().rposition(|position| *position > order[pivot]);
            order.swap(pivot, successor.expect("a larger position follows"));
            order[pivot + 1..].reverse();
        }
    }
    order
}

struct Queued<F: Fleet> {
    handle: F::Order,
    description: String,
}

struct Ordered<F: Fleet> {
    handle: F::Order,
    brief: Brief,
    description: String,
}

impl<F: Fleet> Clone for Ordered<F> {
    fn clone(&self) -> Self {
        Self {
            handle: self.handle.clone(),
            brief: self.brief.clone(),
            description: self.description.clone(),
        }
    }
}

pub struct Controller<F: Fleet> {
    role: Rc<Role<F, Ledger>>,
    knobs: Knobs,
    running: Watched<i64>,
    roster: RefCell<Roster>,
}

pub struct SampleLetter {
    pub batch: i32,
    pub message: Uid,
    pub samples: Vec<Sample>,
    pub reply: Reply<()>,
}

impl<F: Fleet> Controller<F> {
    pub fn new(fleet: F, id: Uid, knobs: Knobs) -> Self {
        Self {
            role: Rc::new(Role::new(fleet, id, Title::Controller, knobs.role)),
            knobs,
            running: Watched::new(0),
            roster: RefCell::default(),
        }
    }

    fn fleet(&self) -> &F {
        &self.role.surroundings
    }

    fn host(&self) -> &F::Host {
        self.role.host()
    }

    fn report(&self, event: Event) {
        self.host().report(event);
    }

    fn roster(&self) -> Roster {
        self.roster.borrow().clone()
    }

    async fn pause(&self, seconds: f64) -> Result<(), Fault> {
        self.host().pause(seconds, Priority::DEFAULT_DELAY).await
    }

    pub fn sample(
        &self,
        batch: i32,
        message: Uid,
        samples: impl IntoIterator<Item = Sample>,
    ) -> Result<Novelty, Fault> {
        let ledger = self
            .role
            .batch(batch)
            .ok_or_else(|| Fault::violated("a sampled batch is open"))?;
        let mut recorded = ledger.samples.borrow_mut();
        Ok(recorded.record(message, samples))
    }

    pub async fn hear_samples(
        self: Rc<Self>,
        mail: impl Mailbox<Letter = SampleLetter>,
    ) -> Result<(), Fault> {
        let mut heard = Ok(());
        while heard.is_ok() {
            heard = self.hear_sample(&mail).await;
        }
        heard.or_else(|fault| {
            let kind = c"FastRestoreControllerSampleBackupsError";
            blame(self.host(), Event::new(Severity::Warning, kind), fault);
            Ok(())
        })
    }

    async fn hear_sample(&self, mail: &impl Mailbox<Letter = SampleLetter>) -> Result<(), Fault> {
        let letter = mail.next().await?;
        let event = unsigned(Severity::Debug, c"FastRestoreControllerSampleBackups");
        self.host().mention(event, |event| {
            event
                .detail(c"SampleID", letter.message)
                .detail(c"BatchIndex", i64::from(letter.batch))
                .detail(c"Samples", letter.samples.len())
        });
        self.sample(letter.batch, letter.message, letter.samples)?;
        (letter.reply)(());
        Ok(())
    }

    pub async fn serve(self: Rc<Self>) -> Result<(), Fault> {
        if let Err(fault) = self.clone().work().await {
            let event = unsigned(Severity::Error, c"FastRestoreControllerStart")
                .detail(c"Reason", "Unexpected unhandled error");
            blame(self.host(), event, fault);
        }
        Ok(())
    }

    async fn work(self: Rc<Self>) -> Result<(), Fault> {
        self.recruit().await?;
        let crew = Crew::default();
        crew.rely_on(self.clone().check_liveness());
        crew.rely_on(self.role.clone().refresh_usage());
        crew.rely_on(self.role.clone().report_usage());
        let work = Box::pin(self.clone().process_orders(&crew));
        select(work, crew.failure()).await.factor_first().0
    }

    async fn check_liveness(self: Rc<Self>) -> Result<(), Fault> {
        loop {
            self.pause(self.knobs.liveness_seconds).await?;
        }
    }

    async fn recruit(&self) -> Result<(), Fault> {
        let workers = self.fleet().workers();
        let event = || Event::info(c"FastRestoreController");
        self.report(
            event()
                .detail(c"RecruitRestoreRoles", workers.len())
                .detail(c"NumLoaders", self.knobs.loaders)
                .detail(c"NumAppliers", self.knobs.appliers),
        );
        let (appliers, loaders) = (self.knobs.appliers as usize, self.knobs.loaders as usize);
        assert!(appliers > 0 && loaders > 0 && appliers + loaders <= workers.len());
        let titles = std::iter::repeat_n(Title::Applier, appliers)
            .chain(std::iter::repeat_n(Title::Loader, loaders));
        let appointments: Vec<Appointment> = workers
            .iter()
            .zip(titles)
            .zip(0..)
            .map(|((worker, title), position)| Appointment {
                worker: *worker,
                title,
                position,
            })
            .collect();
        appointments.iter().for_each(|appointment| {
            self.report(
                event()
                    .detail(c"WorkerNode", appointment.worker)
                    .detail(c"NodeRole", appointment.title.code())
                    .detail(c"NodeIndex", i64::from(appointment.position)),
            );
        });
        let recruits = self.fleet().recruit(appointments).await?;
        self.report(
            Event::info(c"FastRestoreRecruitRestoreRolesDone")
                .detail(c"Workers", workers.len())
                .detail(c"RecruitedRoles", recruits.len()),
        );
        self.roster.replace(recruits.into_iter().collect());
        Ok(())
    }

    async fn process_orders(self: Rc<Self>, crew: &Crew) -> Result<(), Fault> {
        let _ = self.fleet().unique_id();
        let orders = self.collect_orders().await?;
        self.report(
            Event::info(c"FastRestoreControllerWaitOnRestoreRequests")
                .detail(c"RestoreRequests", orders.len()),
        );
        let position = Cell::new(0);
        if let Err(fault) = self.process_all(&orders, &position, crew).await {
            self.report_failure(&orders, position.get(), fault);
        }
        self.announce_completion().await?;
        self.report(Event::info(c"FastRestoreControllerRestoreCompleted"));
        Ok(())
    }

    fn report_failure(&self, orders: &[Queued<F>], position: usize, fault: Fault) {
        let event = Event::error(c"FastRestoreControllerProcessRestoreRequestsFailed");
        let event = match orders.get(position) {
            Some(order) => event.detail(c"RestoreRequest", order.description.clone()),
            None => event
                .detail(c"RestoreRequests", orders.len())
                .detail(c"RestoreIndex", position),
        };
        blame(self.host(), event, fault);
    }

    async fn process_all(
        self: &Rc<Self>,
        orders: &[Queued<F>],
        position: &Cell<usize>,
        crew: &Crew,
    ) -> Result<(), Fault> {
        for order in orders {
            self.process(order, crew).await?;
            position.set(position.get() + 1);
        }
        Ok(())
    }

    async fn collect_orders(&self) -> Result<Vec<Queued<F>>, Fault> {
        let transaction = self.fleet().database().begin(Dialect::ReadsItsWrites);
        let mut orders = Vec::new();
        while orders.is_empty() {
            match Attempt::on(&transaction)
                .settle(self.read_orders(&transaction))
                .await
            {
                Ok(found) => orders = found,
                Err(fault) => transaction.recover(fault).await?,
            }
        }
        Ok(orders)
    }

    async fn read_orders(&self, transaction: &impl Transaction) -> Result<Vec<Queued<F>>, Fault> {
        self.report(unsigned(
            Severity::Info,
            c"FastRestoreControllerPhaseCollectRestoreRequestsWait",
        ));
        PRIVILEGES
            .iter()
            .try_for_each(|privilege| transaction.claim(*privilege))?;
        let trigger = transaction.get(TRIGGER).await?;
        trigger.ok_or_else(|| Fault::violated("a triggered restore has a trigger"))?;
        let stored = transaction
            .scan(&all_orders(), self.knobs.row_limit as usize)
            .await?
            .complete()?;
        let orders = stored
            .iter()
            .map(|row| {
                let handle = self.fleet().read_order(&row.value)?;
                let description = self.fleet().describe(&handle);
                self.report(
                    unsigned(
                        Severity::Info,
                        c"FastRestoreControllerPhaseCollectRestoreRequests",
                    )
                    .detail(c"RestoreRequest", description.clone()),
                );
                Ok(Queued {
                    handle,
                    description,
                })
            })
            .collect::<Result<Vec<Queued<F>>, Fault>>()?;
        if orders.is_empty() {
            self.report(unsigned(
                Severity::Error,
                c"FastRestoreControllerPhaseCollectRestoreRequestsEmptyRequests",
            ));
            self.pause(EMPTY_REQUEST_SECONDS).await?;
        }
        Ok(orders)
    }

    async fn process(self: &Rc<Self>, queued: &Queued<F>, crew: &Crew) -> Result<(), Fault> {
        let brief = self.fleet().brief(&queued.handle)?;
        let rebase = |key| brief.rebasing.rebase(key);
        let restored = KeyRange::new(rebase(brief.range.begin()), rebase(brief.range.end()))
            .map_err(Fault::genuine)?;
        self.report(
            Event::info(c"FastRestoreControllerProcessRestoreRequests")
                .detail(c"RestoreRequestInfo", queued.description.clone())
                .detail(c"TransformedKeyRange", &restored),
        );
        self.report(
            unsigned(Severity::Info, c"FastRestoreControllerReset")
                .detail(c"OldVersionBatches", self.role.open_batches()),
        );
        self.role.reset();
        let is_idle = self.running.get() == 0;
        is_idle
            .then_some(())
            .ok_or_else(|| Fault::violated("nothing runs when a restore starts"))?;
        persevere(
            &self.fleet().database().begin(Dialect::ReadsItsWrites),
            &PRIVILEGES,
            async |transaction| {
                transaction.clear(&restored)?;
                transaction.commit().await
            },
        )
        .await?;
        let order = Ordered {
            handle: queued.handle.clone(),
            brief,
            description: queued.description.clone(),
        };
        self.restore(&order, crew).await?;
        self.finish(Ending::Continuing).await
    }

    async fn restore(self: &Rc<Self>, order: &Ordered<F>, crew: &Crew) -> Result<(), Fault> {
        let Ordered { handle, brief, .. } = order;
        let inventory = Some(self.fleet().take_inventory(handle).await?)
            .filter(|inventory| inventory.target > Version(0))
            .ok_or_else(|| Fault::violated("a restore has a target version"))?;
        self.mention_files(&inventory.files);
        let (rows, logs): (BTreeSet<BackupFile>, BTreeSet<BackupFile>) = inventory
            .files
            .into_iter()
            .filter(|file| file.bytes > 0 && self.knobs.use_of(file.contents) == FileUse::Used)
            .partition(|file| file.contents == Contents::Rows);
        let oldest_rows = rows.iter().map(|file| file.version).min();
        let bytes = |files: &BTreeSet<BackupFile>| {
            files
                .iter()
                .fold(0.0, |bytes, file| bytes + file.bytes as f64)
        };
        self.report(
            unsigned(
                Severity::Info,
                c"FastRestoreControllerPhaseCollectBackupFilesDone",
            )
            .detail(c"BackupDesc", inventory.description)
            .detail(c"RangeFiles", rows.len())
            .detail(c"LogFiles", logs.len())
            .detail(c"RangeFileBytes", bytes(&rows))
            .detail(c"LogFileBytes", bytes(&logs))
            .detail(c"UseRangeFile", i64::from(self.knobs.range_files as i32))
            .detail(c"UseLogFile", i64::from(self.knobs.log_files as i32)),
        );
        let ranges = RangeVersions::starting_at(oldest_rows.unwrap_or(Version(0)));
        let ranges = self.raise_ranges(handle, ranges, &rows).await?;
        self.share_ranges(&ranges).await?;
        let backup = Backup::new(rows.into_iter().collect(), logs.into_iter().collect());
        let plan = Plan::build(
            self.host(),
            &backup,
            inventory.target,
            self.knobs.batch_bytes,
        );
        plan.describe(self.host());
        let release = self.choose_release();
        let batches = self.arrange(plan, &release);
        crew.rely_on(self.clone().monitor(order.description.clone()));
        let mut launched = Vec::new();
        let total = batches.len();
        for batch in batches {
            if let Release::InOrder = release {
                self.wait_for_capacity().await?;
            }
            self.report(
                self.describe_dispatch(
                    unsigned(
                        Severity::Info,
                        c"FastRestoreControllerDispatchVersionBatches",
                    ),
                    &batch,
                )
                .detail(c"VersionBatches", total),
            );
            self.role.open(batch.index, Ledger::default());
            launched.push(Actor::launch(
                self.clone().restore_batch(order.clone(), batch),
            ));
            self.pause(self.knobs.launch_seconds).await?;
        }
        if let Err(fault) = gathered(launched).await {
            let kind = c"FastRestoreControllerDispatchVersionBatchesUnexpectedError";
            blame(self.host(), unsigned(Severity::Error, kind), fault);
        }
        self.report(
            unsigned(Severity::Info, c"FastRestoreController")
                .detail(c"RestoreToVersion", brief.target.0),
        );
        Ok(())
    }

    async fn raise_ranges(
        &self,
        order: &F::Order,
        ranges: RangeVersions,
        rows: &BTreeSet<BackupFile>,
    ) -> Result<RangeVersions, Fault> {
        match (self.knobs.skyline, self.host().setting()) {
            (Skyline::Uniform, _) => {
                self.describe_ranges(Severity::Debug, c"SingleRangeVersion", &ranges);
                Ok(ranges)
            }
            (Skyline::FromRows, Setting::Simulated) => {
                let skyline = RefCell::new(ranges);
                let raised = rows.iter().map(|file| {
                    self.report(
                        unsigned(Severity::Info, c"FastRestoreControllerDecodeRangeVersion")
                            .detail(c"File", file.to_string()),
                    );
                    self.raise(&skyline, file, self.fleet().rows_range(order, file))
                });
                gathered(raised).await?;
                Ok(skyline.into_inner())
            }
            (Skyline::FromRows, _) => {
                self.report(
                    unsigned(Severity::Error, c"ExpensiveBuildRangeVersions").detail(
                        c"Reason",
                        "Parsing all range files is slow and memory intensive",
                    ),
                );
                Ok(ranges)
            }
        }
    }

    async fn raise(
        &self,
        skyline: &RefCell<RangeVersions>,
        file: &BackupFile,
        range: Operation<KeyRange>,
    ) -> Result<(), Fault> {
        let range = range.await?;
        self.report(
            unsigned(Severity::Info, c"FastRestoreControllerInsertRangeVersion")
                .detail(c"DecodedRangeFile", file.name.clone())
                .detail(c"KeyRange", &range)
                .detail(c"Version", file.version.0),
        );
        skyline.replace_with(|ranges| std::mem::take(ranges).raised(&range, file.version));
        if self.knobs.insertions == Insertions::Dumped {
            self.dump_ranges(&skyline.borrow(), file, &range);
        }
        Ok(())
    }

    fn dump_ranges(&self, ranges: &RangeVersions, file: &BackupFile, covered: &KeyRange) {
        ranges
            .entries()
            .zip(0_i64..)
            .for_each(|((range, version), index)| {
                let event = unsigned(Severity::Debug, c"RangeVersionsAfterUpdate");
                self.host().mention(event, |event| {
                    event
                        .detail(c"File", file.to_string())
                        .detail(c"FileRange", Bounds(covered).to_string())
                        .detail(c"FileVersion", file.version.0)
                        .detail(c"RangeIndex", index)
                        .detail(c"RangeBegin", range.begin())
                        .detail(c"RangeEnd", range.end())
                        .detail(c"RangeVersion", version.0)
                });
            });
    }

    fn mention_files(&self, files: &[BackupFile]) {
        let event = || {
            let kind = c"FastRestoreControllerPhaseCollectBackupFiles";
            unsigned(Severity::Verbose, kind)
        };
        files
            .iter()
            .filter(|file| self.knobs.use_of(file.contents) == FileUse::Used)
            .for_each(|file| {
                let (listed, used) = match file.contents {
                    Contents::Rows => (c"RangeFile", c"RangeFileFR"),
                    Contents::Log => (c"LogFile", c"LogFileFR"),
                };
                self.host()
                    .mention(event(), |event| event.detail(listed, file.listing()));
                if file.bytes > 0 {
                    self.host()
                        .mention(event(), |event| event.detail(used, file.to_string()));
                }
            });
    }

    fn describe_ranges(&self, severity: Severity, kind: &'static CStr, ranges: &RangeVersions) {
        ranges
            .entries()
            .zip(0_i64..)
            .for_each(|((range, version), index)| {
                self.report(
                    unsigned(severity, kind)
                        .detail(c"RangeIndex", index)
                        .detail(c"RangeBegin", range.begin())
                        .detail(c"RangeEnd", range.end())
                        .detail(c"RangeVersion", version.0),
                );
            });
    }

    async fn share_ranges(&self, ranges: &RangeVersions) -> Result<(), Fault> {
        self.describe_ranges(Severity::Info, c"DistributeRangeVersions", ranges);
        let loaders = self.roster.borrow().loaders.len();
        let report = |kind| self.report(Event::info(kind).detail(c"Loaders", loaders));
        report(c"FastRestoreDistributeRestoreSysInfoToLoaders");
        self.fleet().share_ranges(ranges).await?;
        report(c"FastRestoreDistributeRestoreSysInfoToLoadersDone");
        Ok(())
    }

    fn choose_release(&self) -> Release {
        match self.host().setting() {
            Setting::Simulated if self.host().uniform() < OUT_OF_ORDER_ODDS => Release::AnyOrder,
            _ => Release::InOrder,
        }
    }

    fn arrange(&self, plan: Plan, release: &Release) -> Vec<VersionBatch> {
        let batches: Vec<VersionBatch> = plan.0.into_values().collect();
        let steps = match release {
            Release::InOrder => 0,
            Release::AnyOrder => self.host().between(0..PERMUTATIONS),
        };
        let order = (0..steps).fold((0..batches.len()).collect(), |order, _| permuted(order));
        order
            .into_iter()
            .map(|position| batches[position].clone())
            .collect()
    }

    async fn wait_for_capacity(&self) -> Result<(), Fault> {
        while self.running.get() >= self.knobs.role.parallel_batches {
            self.report(
                unsigned(
                    Severity::Info,
                    c"FastRestoreControllerDispatchVersionBatches",
                )
                .detail(c"WaitOnRunningVersionBatches", self.running.get()),
            );
            self.running.next_change().await?;
        }
        Ok(())
    }

    fn describe_dispatch(&self, event: Event, batch: &VersionBatch) -> Event {
        event
            .detail(c"BatchIndex", i64::from(batch.index))
            .detail(c"BatchSize", batch.bytes)
            .detail(c"RunningVersionBatches", self.running.get())
    }

    async fn monitor(self: Rc<Self>, order: String) -> Result<(), Fault> {
        loop {
            self.report(
                Event::info(c"FastRestoreMonitorFinishedVersion")
                    .detail(c"RestoreRequest", order.clone())
                    .detail(c"BatchIndex", i64::from(self.role.finished_batch())),
            );
            self.pause(self.knobs.monitor_seconds).await?;
        }
    }

    async fn restore_batch(
        self: Rc<Self>,
        order: Ordered<F>,
        batch: VersionBatch,
    ) -> Result<(), Fault> {
        let started = self.host().now();
        let index = batch.index;
        let ledger = self.role.batch(index).expect("a launch opens the batch");
        self.report(self.describe_dispatch(
            Event::info(c"FastRestoreControllerDispatchVersionBatchesStart"),
            &batch,
        ));
        self.running.set(self.running.get() + 1);
        self.role.admit(index).await?;
        self.prepare(index).await?;
        assert!(!(batch.logs.is_empty() && batch.rows.is_empty()));
        assert!(ledger.samples.borrow().is_empty());
        try_join(
            self.load(&ledger, &order, &batch, Contents::Log),
            self.load(&ledger, &order, &batch, Contents::Rows),
        )
        .await?;
        let samples = ledger.samples.take();
        let routes = samples.divide(self.host(), index, &self.roster.borrow().appliers);
        drop(samples);
        try_join(
            self.send(index, Cargo::Logs, &routes),
            self.send(index, Cargo::Rows, &routes),
        )
        .await?;
        self.apply(index).await?;
        self.conclude(index).await?;
        self.running.set(self.running.get() - 1);
        self.role.release();
        self.report(
            self.describe_dispatch(
                Event::info(c"FastRestoreControllerDispatchVersionBatchesDone"),
                &batch,
            )
            .detail(c"Latency", self.host().now() - started),
        );
        Ok(())
    }

    async fn prepare(&self, batch: i32) -> Result<(), Fault> {
        let index = i64::from(batch);
        let event = |kind| unsigned(Severity::Info, kind).detail(c"BatchIndex", index);
        let Roster { loaders, appliers } = self.roster();
        self.report(
            event(c"FastRestoreControllerPhaseInitVersionBatchForAppliersStart")
                .detail(c"Appliers", appliers.len()),
        );
        self.fleet().prepare(Title::Applier, batch).await?;
        self.report(
            event(c"FastRestoreControllerPhaseInitVersionBatchForLoaders")
                .detail(c"Loaders", loaders.len()),
        );
        self.fleet().prepare(Title::Loader, batch).await?;
        self.report(event(
            c"FastRestoreControllerPhaseInitVersionBatchForAppliersDone",
        ));
        Ok(())
    }

    fn assign(
        &self,
        ledger: &Ledger,
        brief: &Brief,
        batch: &VersionBatch,
        contents: Contents,
    ) -> Vec<Load> {
        let loaders: Vec<Uid> = self.roster().loaders.into_iter().collect();
        let first = self.host().between(0..loaders.len() as i64) as usize;
        let end = match (contents, brief.target) {
            (Contents::Rows, _) | (_, INVALID) => batch.end,
            (Contents::Log, target) => batch.end.min(Version(target.0 + 1)),
        };
        batch
            .files(contents)
            .iter()
            .zip(loaders.iter().cycle().skip(first))
            .zip(0_i64..)
            .map(|((file, loader), position)| {
                let load = Load {
                    loader: *loader,
                    asset: Asset {
                        id: self.fleet().unique_id(),
                        begin: batch.begin,
                        end,
                        range: brief.range.clone(),
                        file: file.index,
                        partition: file.partition,
                        name: file.name.clone().into(),
                        offset: 0,
                        length: file.bytes,
                        rebasing: brief.rebasing.clone(),
                        batch: batch.index,
                    },
                    file: file.clone(),
                };
                self.report(
                    unsigned(Severity::Info, c"FastRestoreControllerPhaseLoadFiles")
                        .detail(c"BatchIndex", i64::from(batch.index))
                        .detail(c"LoadParamIndex", position)
                        .detail(c"LoaderID", load.loader.to_string())
                        .detail(c"LoadParam", load.describe(&brief.url)),
                );
                if !ledger.assets.borrow_mut().insert(load.asset.clone()) {
                    self.report(
                        unsigned(Severity::Error, c"FastRestoreControllerPhaseLoadFiles")
                            .detail(c"LoadingParam", load.describe(&brief.url))
                            .detail(c"RestoreAssetAlreadyProcessed", 0_i64),
                    );
                }
                load
            })
            .collect()
    }

    async fn load(
        &self,
        ledger: &Ledger,
        order: &Ordered<F>,
        batch: &VersionBatch,
        contents: Contents,
    ) -> Result<(), Fault> {
        let Ordered { handle, brief, .. } = order;
        let index = i64::from(batch.index);
        let files = batch.files(contents).len();
        let describe = |event: Event| {
            event
                .detail(c"BatchIndex", index)
                .detail(c"FileTypeLoadedInVersionBatch", i64::from(contents as i32))
                .detail(c"BeginVersion", batch.begin.0)
                .detail(c"EndVersion", batch.end.0)
        };
        self.report(
            describe(
                unsigned(Severity::Info, c"FastRestoreControllerPhaseLoadFilesStart")
                    .detail(c"RestoreRequestID", brief.id),
            )
            .detail(c"Files", files),
        );
        let loads = self.assign(ledger, brief, batch, contents);
        self.report(
            unsigned(Severity::Info, c"FastRestoreControllerPhaseLoadFiles")
                .detail(c"BatchIndex", index)
                .detail(c"Files", files)
                .detail(c"LoadParams", loads.len()),
        );
        let loaded = self.fleet().load(handle, batch.index, &loads).await?;
        self.report(
            unsigned(Severity::Info, c"FastRestoreControllerPhaseLoadFilesReply")
                .detail(c"BatchIndex", index)
                .detail(c"SamplingReplies", loaded.len()),
        );
        loaded
            .iter()
            .zip(&loads)
            .filter(|(novelty, _)| **novelty == Novelty::Repeated)
            .for_each(|(_, load)| {
                self.report(
                    unsigned(
                        Severity::Warning,
                        c"FastRestoreControllerPhaseLoadFilesReply",
                    )
                    .detail(c"RestoreAsset", load.asset.describe())
                    .detail(
                        c"DuplicateRequestArriveEarly",
                        "RestoreAsset should have been processed",
                    ),
                );
            });
        self.report(describe(unsigned(
            Severity::Info,
            c"FastRestoreControllerPhaseLoadFilesDone",
        )));
        Ok(())
    }

    async fn send(&self, batch: i32, cargo: Cargo, routes: &Routes) -> Result<(), Fault> {
        let loaders = self.roster.borrow().loaders.len();
        let report = |kind| {
            self.report(
                unsigned(Severity::Info, kind)
                    .detail(c"BatchIndex", i64::from(batch))
                    .detail(c"UseRangeFiles", i64::from(cargo == Cargo::Rows))
                    .detail(c"Loaders", loaders),
            );
        };
        report(c"FastRestoreControllerPhaseSendMutationsFromLoadersStart");
        self.fleet().send(batch, cargo, routes).await?;
        report(c"FastRestoreControllerPhaseSendMutationsFromLoadersDone");
        Ok(())
    }

    async fn apply(self: &Rc<Self>, batch: i32) -> Result<(), Fault> {
        let index = i64::from(batch);
        let finished = self.role.finished();
        let report = |kind| {
            self.report(
                unsigned(Severity::Info, kind)
                    .detail(c"BatchIndex", index)
                    .detail(c"FinishedBatch", finished.get()),
            );
        };
        report(c"FastRestoreControllerPhaseApplyToDBStart");
        finished.at_least(index - 1).await?;
        assert!(finished.get() == index - 1);
        let appliers = self.roster().appliers;
        self.report(
            unsigned(
                Severity::Info,
                c"FastRestoreControllerPhaseApplyToDBRunning",
            )
            .detail(c"BatchIndex", index)
            .detail(c"Appliers", appliers.len()),
        );
        let applied = self.fleet().apply(batch);
        let rates = Actor::launch(self.clone().balance_rates(batch));
        let applied = applied.await?;
        applied
            .iter()
            .zip(&appliers)
            .filter(|(novelty, _)| **novelty == Novelty::Repeated)
            .for_each(|(_, applier)| {
                self.report(
                    unsigned(Severity::Warning, c"FastRestoreControllerPhaseApplyToDB")
                        .detail(c"Applier", *applier)
                        .detail(
                            c"DuplicateRequestReturnEarlier",
                            "Apply db request should have been processed",
                        ),
                );
            });
        finished.set(index);
        report(c"FastRestoreControllerPhaseApplyToDBDone");
        drop(rates);
        Ok(())
    }

    async fn balance_rates(self: Rc<Self>, batch: i32) -> Result<(), Fault> {
        let write = self.knobs.write_megabytes;
        let average = write / self.knobs.appliers as f64;
        let appliers = self.roster.borrow().appliers.len();
        let mut remaining = vec![average; appliers];
        let mut total = write;
        let mut seconds = FIRST_RATE_SECONDS;
        loop {
            let rates: Vec<f64> = remaining
                .iter()
                .map(|own| match total > 1.0 {
                    true => own / total * write,
                    false => average,
                })
                .collect();
            remaining = self.fleet().adjust_rates(batch, &rates).await?;
            assert!(remaining.len() == appliers);
            total = remaining.iter().fold(0.0, |total, own| total + own);
            assert!(total >= 0.0);
            self.pause(seconds).await?;
            seconds = self.knobs.rate_seconds;
        }
    }

    async fn conclude(&self, batch: i32) -> Result<(), Fault> {
        let report = |kind| {
            self.report(unsigned(Severity::Info, kind).detail(c"BatchIndex", i64::from(batch)));
        };
        report(c"FastRestoreControllerPhaseNotifyLoadersVersionBatchFinishedStart");
        self.fleet().conclude(batch).await?;
        report(c"FastRestoreControllerPhaseNotifyLoadersVersionBatchFinishedDone");
        Ok(())
    }

    async fn finish(&self, ending: Ending) -> Result<(), Fault> {
        self.report(unsigned(
            Severity::Info,
            c"FastRestoreControllerPhaseNotifyRestoreCompletedStart",
        ));
        let loaders = self.fleet().finish(Title::Loader, ending);
        let appliers = self.fleet().finish(Title::Applier, ending);
        if let Ending::Continuing = ending {
            try_join(loaders, appliers).await?;
        }
        self.report(unsigned(
            Severity::Info,
            c"FastRestoreControllerPhaseNotifyRestoreCompletedDone",
        ));
        Ok(())
    }

    async fn announce_completion(&self) -> Result<(), Fault> {
        let transaction = self.fleet().database().begin(Dialect::ReadsItsWrites);
        self.finish(Ending::Terminating).await?;
        self.pause(EXIT_SECONDS).await?;
        persevere(&transaction, &PRIVILEGES, async |transaction| {
            transaction.clear(&KeyRange::single(Bytes::from_static(TRIGGER)))?;
            transaction.clear(&all_orders())?;
            let version = transaction.read_version().await?;
            let done = Writer::default().u64(DONE_PROTOCOL).version(version);
            transaction.set(DONE, &done.finish())?;
            transaction.commit().await
        })
        .await?;
        self.report(unsigned(
            Severity::Info,
            c"FastRestoreControllerAllRestoreCompleted",
        ));
        Ok(())
    }
}
