use std::{cell::Cell, convert::Infallible, rc::Rc};

use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    calls::next_call,
    fault::Fault,
    host::{Host, Operation, Setting},
    priority::Priority,
    term::{Farewell, attend},
};

use crate::recruitment::{Recruitment, Request};

const UNCROWDED_STORES: usize = 2;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Call {
    DatabaseInfo,
    Reboot,
    FailureInjection,
    Profiler,
    Master,
    DataDistributor,
    Ratekeeper,
    ConsistencyScan,
    BlobManager,
    BlobMigrator,
    Backup,
    EncryptKeyProxy,
    LogServer,
    Storage,
    BlobWorker,
    CommitProxy,
    GrvProxy,
    Resolver,
    LogRouter,
    CoordinationPing,
    LoggingRate,
    EventLog,
    TraceBatch,
    StoresOnDisk,
    Monitoring,
    Snapshot,
    Failure,
    Errors,
}

impl Call {
    const ALL: [Self; 28] = [
        Self::DatabaseInfo,
        Self::Reboot,
        Self::FailureInjection,
        Self::Profiler,
        Self::Master,
        Self::DataDistributor,
        Self::Ratekeeper,
        Self::ConsistencyScan,
        Self::BlobManager,
        Self::BlobMigrator,
        Self::Backup,
        Self::EncryptKeyProxy,
        Self::LogServer,
        Self::Storage,
        Self::BlobWorker,
        Self::CommitProxy,
        Self::GrvProxy,
        Self::Resolver,
        Self::LogRouter,
        Self::CoordinationPing,
        Self::LoggingRate,
        Self::EventLog,
        Self::TraceBatch,
        Self::StoresOnDisk,
        Self::Monitoring,
        Self::Snapshot,
        Self::Failure,
        Self::Errors,
    ];
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MetricsTarget {
    TraceFiles,
    OwnCluster,
    OtherCluster,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Component {
    Unknown,
    Storage,
    Log,
    BlobWorker,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Seat {
    Vacant,
    Taken,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Cache {
    Absent,
    Present,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Singleton {
    DataDistributor,
    Ratekeeper,
    ConsistencyScan,
    BlobManager,
    BlobMigrator,
    EncryptKeyProxy,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Recruit {
    Master,
    CommitProxy,
    GrvProxy,
    Resolver,
    LogRouter,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Incumbent {
    Nobody,
    Known,
    Departed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Chaos {
    Forbidden,
    Allowed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Injection {
    Nothing,
    SlowDisks,
    FlippedBits,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Files {
    Trusted,
    Checked,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Data {
    Kept,
    Deleted,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Ending {
    Unexpected,
    Expected,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProfilePaths {
    pub folder: Vec<u8>,
    pub output: Vec<u8>,
}

impl ProfilePaths {
    fn is_inside(&self) -> bool {
        self.output.len() > self.folder.len() && self.output.starts_with(&self.folder)
    }
}

pub trait WorkerOffice: 'static {
    type Host: Host;

    fn host(&self) -> &Self::Host;
    fn metrics_target(&self) -> MetricsTarget;
    fn log_to_trace_files(&self);
    fn log_to_own_cluster(&self);
    fn log_to_other_cluster(&self) -> Result<(), Fault>;
    fn report_bad_cluster_file(&self, fault: &Fault);
    fn begin(&self);

    fn survey_stores(&self) -> Result<usize, Fault>;
    fn component(&self, store: usize) -> Component;
    fn storage_start_delay(&self) -> f64;
    fn restore_storage(&self, store: usize) -> Result<(), Fault>;
    fn restore_log(&self, store: usize) -> Result<(), Fault>;
    fn restore_blob_worker(&self, store: usize) -> Result<(), Fault>;
    fn stored_blob_seat(&self) -> Seat;
    fn discard_store(&self, store: usize);
    fn cache(&self) -> Cache;
    fn start_cache(&self);
    fn open(&self, cache: Cache) -> Result<(), Fault>;

    fn listen(&self, call: Call) -> Operation<()>;
    fn receive_info(&self) -> Result<(), Fault>;
    fn suspend(&self);
    fn files(&self) -> Files;
    fn open_marker(&self) -> Operation<()>;
    fn sync_marker(&self) -> Operation<()>;
    fn data(&self) -> Data;
    fn report_simulated_reboot(&self);
    fn leave_process(&self) -> Result<(), Fault>;
    fn chaos(&self) -> Chaos;
    fn injection(&self) -> Injection;
    fn slow_disks(&self);
    fn flip_bits(&self);
    fn answer_injection(&self);
    fn refuse_injection(&self);
    fn profile_paths(&self) -> Result<ProfilePaths, Fault>;
    fn profile(&self) -> Result<(), Fault>;
    fn answer_profiler(&self);
    fn refuse_profiler(&self, fault: &Fault);
    fn recruit(&self, recruit: Recruit) -> Result<(), Fault>;
    fn propose(&self, singleton: Singleton);
    fn incumbent(&self, singleton: Singleton) -> Result<Incumbent, Fault>;
    fn install(&self, singleton: Singleton) -> Result<(), Fault>;
    fn defer(&self, singleton: Singleton);
    fn answer_proposal(&self, singleton: Singleton);
    fn backup_request(&self) -> Request;
    fn start_backup(&self) -> Result<(), Fault>;
    fn repeat_backup(&self);
    fn check_log_version(&self);
    fn shared_log(&self) -> Seat;
    fn start_log(&self) -> Result<(), Fault>;
    fn hand_to_log(&self);
    fn consider_storage(&self) -> Recruitment;
    fn start_storage(&self) -> Result<(), Fault>;
    fn repeat_storage(&self);
    fn refuse_storage(&self);
    fn blob_seat(&self) -> Seat;
    fn start_blob_worker(&self) -> Result<(), Fault>;
    fn refuse_blob_worker(&self);
    fn report_ping(&self);
    fn change_logging_rate(&self, current: f64) -> f64;
    fn monitor_now(&self);
    fn monitor_in(&self, seconds: f64);
    fn monitor(&self);
    fn logging_interval(&self) -> f64;
    fn answer_event_log(&self);
    fn dump_trace_batch(&self);
    fn answer_stores(&self);
    fn take_snapshot(&self);

    fn cancel_recoveries(&self);
    fn end_role(&self, ending: Ending, fault: &Fault);
    fn dismiss(&self);
    fn begin_shutdown(&self);
    fn files_closed(&self) -> Operation<()>;
    fn report_shutdown(&self);
}

struct Desk<O> {
    office: Rc<O>,
    logging_interval: Cell<f64>,
}

impl<O: WorkerOffice> Farewell<Infallible> for Desk<O> {
    fn part(&self, outcome: Result<Infallible, Fault>) -> Result<Infallible, Fault> {
        outcome.inspect_err(|fault| {
            self.office.cancel_recoveries();
            self.office.end_role(ending(fault.code), fault);
            self.office.dismiss();
        })
    }
}

fn ending(code: ErrorCode) -> Ending {
    match code {
        ErrorCode::PLEASE_REBOOT
        | ErrorCode::OPERATION_CANCELLED
        | ErrorCode::PLEASE_REBOOT_DELETE
        | ErrorCode::LOCAL_CONFIG_CHANGED
        | ErrorCode::INVALID_CLUSTER_ID => Ending::Expected,
        _ => Ending::Unexpected,
    }
}

pub async fn hold_office(office: impl WorkerOffice) -> Result<Infallible, Fault> {
    start_metrics(&office);
    office.begin();
    let office = Rc::new(office);
    let desk = Rc::new(Desk {
        logging_interval: Cell::new(office.logging_interval()),
        office: office.clone(),
    });
    let Err(fault) = attend(desk.clone(), desk.work()).await;
    match fault.code {
        ErrorCode::OPERATION_CANCELLED => {}
        _ => shut_down(office.as_ref()).await?,
    }
    Err(fault)
}

fn start_metrics(office: &impl WorkerOffice) {
    match office.metrics_target() {
        MetricsTarget::TraceFiles => office.log_to_trace_files(),
        MetricsTarget::OwnCluster => office.log_to_own_cluster(),
        MetricsTarget::OtherCluster => office
            .log_to_other_cluster()
            .unwrap_or_else(|fault| office.report_bad_cluster_file(&fault)),
    }
}

async fn shut_down(office: &impl WorkerOffice) -> Result<(), Fault> {
    office.begin_shutdown();
    office.files_closed().await?;
    office.host().pause(0.0, Priority::DEFAULT_DELAY).await?;
    office.report_shutdown();
    Ok(())
}

impl<O: WorkerOffice> Desk<O> {
    async fn work(&self) -> Result<Infallible, Fault> {
        let office = self.office.as_ref();
        restore_stores(office).await?;
        let cache = office.cache();
        match cache {
            Cache::Absent => {}
            Cache::Present => office.start_cache(),
        }
        office.open(cache)?;
        loop {
            let (call, arrived) = next_call(&Call::ALL, |call| office.listen(call)).await;
            arrived?;
            self.answer(call).await?;
        }
    }

    async fn answer(&self, call: Call) -> Result<(), Fault> {
        let office = self.office.as_ref();
        match call {
            Call::DatabaseInfo => office.receive_info(),
            Call::Reboot => reboot(office).await,
            Call::Master => office.recruit(Recruit::Master),
            Call::CommitProxy => office.recruit(Recruit::CommitProxy),
            Call::GrvProxy => office.recruit(Recruit::GrvProxy),
            Call::Resolver => office.recruit(Recruit::Resolver),
            Call::LogRouter => office.recruit(Recruit::LogRouter),
            Call::DataDistributor => seat(office, Singleton::DataDistributor),
            Call::Ratekeeper => seat(office, Singleton::Ratekeeper),
            Call::ConsistencyScan => seat(office, Singleton::ConsistencyScan),
            Call::BlobManager => seat(office, Singleton::BlobManager),
            Call::BlobMigrator => seat(office, Singleton::BlobMigrator),
            Call::EncryptKeyProxy => seat(office, Singleton::EncryptKeyProxy),
            Call::Backup => recruit_backup(office),
            Call::LogServer => recruit_log(office),
            Call::Storage => recruit_storage(office),
            Call::BlobWorker => recruit_blob_worker(office),
            _ => {
                self.answer_question(call);
                Ok(())
            }
        }
    }

    fn answer_question(&self, call: Call) {
        let office = self.office.as_ref();
        match call {
            Call::FailureInjection => inject_failures(office),
            Call::Profiler => start_profiler(office),
            Call::CoordinationPing => office.report_ping(),
            Call::EventLog => office.answer_event_log(),
            Call::TraceBatch => office.dump_trace_batch(),
            Call::StoresOnDisk => office.answer_stores(),
            Call::Snapshot => office.take_snapshot(),
            Call::LoggingRate => {
                let rate = office.change_logging_rate(self.logging_interval.get());
                if rate != 0.0 {
                    self.logging_interval.set(1.0 / rate);
                    office.monitor_now();
                }
            }
            Call::Monitoring => {
                office.monitor();
                office.monitor_in(self.logging_interval.get());
            }
            _ => {}
        }
    }
}

async fn restore_stores<O: WorkerOffice>(office: &O) -> Result<(), Fault> {
    for store in 0..office.survey_stores()? {
        match office.component(store) {
            Component::Unknown => {}
            Component::Log => office.restore_log(store)?,
            Component::Storage => {
                let delay = office.storage_start_delay();
                if store >= UNCROWDED_STORES && delay > 0.0 {
                    office.host().pause(delay, Priority::DEFAULT_DELAY).await?;
                }
                office.restore_storage(store)?;
            }
            Component::BlobWorker => match office.stored_blob_seat() {
                Seat::Vacant => office.restore_blob_worker(store)?,
                Seat::Taken => office.discard_store(store),
            },
        }
    }
    Ok(())
}

async fn reboot(office: &impl WorkerOffice) -> Result<(), Fault> {
    office.suspend();
    match office.files() {
        Files::Trusted => {}
        Files::Checked => {
            office.open_marker().await?;
            office.sync_marker().await?;
        }
    }
    match office.host().setting() {
        Setting::Real => office.leave_process(),
        Setting::Simulated => {
            office.report_simulated_reboot();
            Err(Fault::genuine(match office.data() {
                Data::Kept => ErrorCode::PLEASE_REBOOT,
                Data::Deleted => ErrorCode::PLEASE_REBOOT_DELETE,
            }))
        }
    }
}

fn inject_failures(office: &impl WorkerOffice) {
    match office.chaos() {
        Chaos::Forbidden => office.refuse_injection(),
        Chaos::Allowed => {
            match office.injection() {
                Injection::Nothing => {}
                Injection::SlowDisks => office.slow_disks(),
                Injection::FlippedBits => office.flip_bits(),
            }
            office.answer_injection();
        }
    }
}

fn start_profiler(office: &impl WorkerOffice) {
    let started = office
        .profile_paths()
        .and_then(|paths| match paths.is_inside() {
            true => office.profile(),
            false => Err(Fault::genuine(ErrorCode::CLIENT_INVALID_OPERATION)),
        });
    match started {
        Ok(()) => office.answer_profiler(),
        Err(fault) => office.refuse_profiler(&fault),
    }
}

fn seat(office: &impl WorkerOffice, singleton: Singleton) -> Result<(), Fault> {
    office.propose(singleton);
    match office.incumbent(singleton)? {
        Incumbent::Nobody => office.install(singleton)?,
        Incumbent::Known => office.defer(singleton),
        Incumbent::Departed => {}
    }
    office.answer_proposal(singleton);
    Ok(())
}

fn recruit_backup(office: &impl WorkerOffice) -> Result<(), Fault> {
    match office.backup_request() {
        Request::New => office.start_backup(),
        Request::Repeated => {
            office.repeat_backup();
            Ok(())
        }
    }
}

fn recruit_log(office: &impl WorkerOffice) -> Result<(), Fault> {
    office.check_log_version();
    match office.shared_log() {
        Seat::Vacant => office.start_log()?,
        Seat::Taken => {}
    }
    office.hand_to_log();
    Ok(())
}

fn recruit_storage(office: &impl WorkerOffice) -> Result<(), Fault> {
    match office.consider_storage() {
        Recruitment::Start => office.start_storage()?,
        Recruitment::Repeat => office.repeat_storage(),
        Recruitment::Refuse => office.refuse_storage(),
    }
    Ok(())
}

fn recruit_blob_worker(office: &impl WorkerOffice) -> Result<(), Fault> {
    match office.blob_seat() {
        Seat::Vacant => office.start_blob_worker()?,
        Seat::Taken => office.refuse_blob_worker(),
    }
    Ok(())
}
