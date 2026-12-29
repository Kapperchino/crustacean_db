use std::ffi::c_void;

use crustacean_cluster_controller::{
    address::Contact,
    class::{Fitness, ProcessClass, Role},
    configuration::{
        Backups, Configuration, Expectations, Extent, Region, Replication, Satellite, SatelliteMode,
    },
    failover::Failover,
    incumbents::{
        Incumbents, Judge, LogPlace, LogSet, MasterStanding, RemoteHealth, Stage, Verdict,
    },
    locality::{Attribute, Label},
    placement::{Placement, Planner, RemoteRequest, Request, Storage},
    policy::Policy,
    refusal::Refusal,
    roles::{Sharing, Vacancy},
    satellites::SatelliteChoice,
    scene::{Cluster, Controller, Lag, Patience, Preferences, Scene},
    selection::Effort,
    singletons::{Cabinet, Chair, Holder, Office},
    storage::{Barrier, Hosts, StorageRequest, Urgency},
    usage::Usage,
    worker::{Candidacy, Disk, Health, Reach, Standing, Tenure, Worker, WorkerId, Workforce},
};
use crustacean_exported::exported;
use crustacean_runtime::fault::Fault;

use crate::{
    flow::Outcome,
    host::FlowHost,
    memory::{Items, amount, flagged},
    warden::RawContact,
};

type Text = Items<u8>;

#[repr(C)]
pub struct RawAttribute {
    name: Text,
    value: Text,
}

#[repr(C)]
pub struct RawWorker {
    process: Text,
    id: [u64; 2],
    locality: Items<RawAttribute>,
    contact: RawContact,
    class: i32,
    reach: i32,
    recovered: i32,
    degraded: i32,
    standing: i32,
    singleton: i32,
    withdrawn: i32,
}

#[repr(C)]
struct RawReplication {
    required: i32,
    wanted: i32,
    policy: Text,
}

#[repr(C)]
struct RawSatellite {
    data_center: Text,
    priority: i32,
    logs: i32,
}

#[repr(C)]
struct RawSatelliteMode {
    replicas: i32,
    data_centers: i32,
    policy: Text,
}

#[repr(C)]
struct RawRegion {
    data_center: Text,
    priority: i32,
    satellite_logs: i32,
    mode: RawSatelliteMode,
    fallback: RawSatelliteMode,
    satellites: Items<RawSatellite>,
}

#[repr(C)]
struct RawConfiguration {
    logs: RawReplication,
    remote_logs: RawReplication,
    storage: Text,
    commit_proxies: i32,
    grv_proxies: i32,
    resolvers: i32,
    log_routers: i32,
    backups: i32,
    usable_regions: i32,
    regions: Items<RawRegion>,
}

#[repr(C)]
struct RawExpectations {
    log: i32,
    log_router: i32,
    commit_proxy: i32,
    grv_proxy: i32,
    resolver: i32,
    selections: i32,
    generations: i32,
}

#[derive(Clone, Copy)]
#[repr(C)]
struct Listener {
    context: *mut c_void,
    prefer: extern "C-unwind" fn(*mut c_void, Items<Text>),
    hire: extern "C-unwind" fn(*mut c_void, Post, usize),
}

#[derive(Clone, Copy)]
#[repr(i32)]
enum Post {
    Storage,
    Log,
    SatelliteLog,
    OldLogRouter,
    CommitProxy,
    GrvProxy,
    Resolver,
    Backup,
    LogRouter,
}

#[repr(C)]
pub struct RawScene {
    id: [u64; 2],
    workers: Items<RawWorker>,
    controller: Text,
    data_center: Text,
    master: Text,
    lag: i32,
    version_difference: i64,
    patient: i32,
    remote_patient: i32,
    configuration: RawConfiguration,
    expectations: RawExpectations,
    listener: Listener,
}

#[repr(C)]
pub struct RawCount {
    process: Text,
    count: i32,
}

#[repr(C)]
pub struct RawVacancy {
    data_center: Text,
    role: i32,
    unacceptable: i32,
    steady: i32,
    used: Items<RawCount>,
    sharing: Items<RawCount>,
}

#[repr(C)]
pub struct RawLead {
    outcome: Outcome,
    fitness: i32,
    used: i32,
}

#[repr(C)]
pub struct RawRequest {
    storage_missing: i32,
    old_log_routers: i32,
}

#[repr(C)]
pub struct RawRemoteRequest {
    data_center: Text,
    log_routers: i32,
    passed_over: Items<[u64; 2]>,
}

#[repr(C)]
pub struct RawStorageRequest {
    excluded_zones: Items<Text>,
    data_centers: Items<Text>,
    barriers: Items<i32>,
    critical: i32,
}

#[repr(C)]
struct RawLogSet {
    place: i32,
    policy: Text,
    logs: Items<Text>,
    routers: Items<Text>,
    backups: Items<Text>,
}

#[repr(C)]
pub struct RawIncumbents {
    stage: i32,
    master: Text,
    master_excluded: i32,
    remote_healthy: i32,
    log_sets: Items<RawLogSet>,
    commit_proxies: Items<Text>,
    grv_proxies: Items<Text>,
    resolvers: Items<Text>,
}

#[repr(C)]
struct RawChair {
    office: i32,
    held: i32,
    recruiting: i32,
    process: Text,
    holder: [u64; 2],
    recruit: [u64; 2],
}

#[repr(C)]
pub struct RawCabinet {
    staff: Items<Text>,
    chairs: Items<RawChair>,
    context: *mut c_void,
    replace: extern "C-unwind" fn(*mut c_void, i32),
}

impl Preferences for Listener {
    fn prefer(&self, data_centers: &[Label]) {
        let texts: Vec<Text> = data_centers
            .iter()
            .map(|data_center| Text::from(*data_center))
            .collect();
        (self.prefer)(self.context, Items::from(texts.as_slice()));
    }
}

impl Listener {
    fn hire(&self, post: Post, workers: &[&Worker]) {
        workers
            .iter()
            .for_each(|worker| (self.hire)(self.context, post, worker.index));
    }

    fn hire_all(&self, placement: &Placement) {
        self.hire(Post::Storage, &placement.storage);
        self.hire(Post::Log, &placement.logs);
        self.hire(Post::SatelliteLog, &placement.satellite_logs);
        self.hire(Post::OldLogRouter, &placement.old_log_routers);
        self.hire(Post::CommitProxy, &placement.frontend.commit_proxies);
        self.hire(Post::GrvProxy, &placement.frontend.grv_proxies);
        self.hire(Post::Resolver, &placement.frontend.resolvers);
        self.hire(Post::Backup, &placement.backups);
    }
}

fn demand(steady: i32) -> Reach {
    flagged(steady, Reach::Steady, Reach::Restarting)
}

fn barrier(code: i32) -> Barrier {
    match code {
        0 => Barrier::Open,
        1 => Barrier::SecondaryAddress,
        2 => Barrier::PrimaryAddress,
        _ => Barrier::BothAddresses,
    }
}

unsafe fn policy_in(text: &Text) -> Option<Policy> {
    let text = unsafe { text.as_label() }?;
    std::str::from_utf8(text).ok().and_then(Policy::parse)
}

unsafe fn labels<'a, C: FromIterator<Label<'a>>>(texts: &'a Items<Text>) -> C {
    let texts = unsafe { texts.as_slice() };
    texts
        .iter()
        .map(|text| unsafe { text.as_label() })
        .collect()
}

unsafe fn workforce(workers: &Items<RawWorker>) -> Workforce<'_> {
    let workers = unsafe { workers.as_slice() }.iter().enumerate();
    workers
        .map(|(index, worker)| unsafe { worker.worker(index) })
        .collect()
}

impl RawWorker {
    unsafe fn worker(&self, index: usize) -> Worker<'_> {
        let attributes = unsafe { self.locality.as_slice() };
        Worker {
            index,
            process: unsafe { self.process.as_label() },
            id: WorkerId(self.id),
            contact: Contact::from(&self.contact),
            class: ProcessClass::from(self.class),
            reach: match self.reach {
                0 => Reach::Unreachable,
                1 => Reach::Restarting,
                _ => Reach::Steady,
            },
            disk: flagged(self.recovered, Disk::Recovered, Disk::Recovering),
            health: flagged(self.degraded, Health::Degraded, Health::Sound),
            standing: match self.standing {
                0 => Standing::Welcome,
                1 => Standing::Quarantined,
                _ => Standing::Excluded,
            },
            tenure: flagged(self.singleton, Tenure::Singleton, Tenure::Free),
            candidacy: flagged(self.withdrawn, Candidacy::Withdrawn, Candidacy::Eligible),
            locality: attributes
                .iter()
                .map(|attribute| Attribute {
                    name: unsafe { attribute.name.as_slice() },
                    value: unsafe { attribute.value.as_label() },
                })
                .collect(),
        }
    }
}

impl RawReplication {
    unsafe fn replication(&self) -> Replication {
        Replication {
            required: amount(self.required),
            wanted: amount(self.wanted),
            policy: unsafe { policy_in(&self.policy) }.unwrap_or(Policy::UNCONSTRAINED),
        }
    }
}

impl RawSatelliteMode {
    unsafe fn mode(&self) -> Option<SatelliteMode> {
        let policy = unsafe { policy_in(&self.policy) };
        policy
            .filter(|_| self.replicas > 0 && self.data_centers > 0)
            .map(|policy| SatelliteMode {
                replicas: amount(self.replicas),
                data_centers: amount(self.data_centers),
                policy,
            })
    }
}

impl RawRegion {
    unsafe fn region(&self) -> Region<'_> {
        let satellites = unsafe { self.satellites.as_slice() };
        Region {
            data_center: unsafe { self.data_center.as_label() },
            priority: self.priority,
            satellite_logs: amount(self.satellite_logs),
            satellites: satellites
                .iter()
                .map(|satellite| Satellite {
                    data_center: unsafe { satellite.data_center.as_label() },
                    priority: satellite.priority,
                    logs: usize::try_from(satellite.logs).ok(),
                })
                .collect(),
            mode: unsafe { self.mode.mode() },
            fallback: unsafe { self.fallback.mode() },
        }
    }
}

impl RawConfiguration {
    unsafe fn configuration(&self) -> Configuration<'_> {
        let regions = unsafe { self.regions.as_slice() };
        Configuration {
            logs: unsafe { self.logs.replication() },
            remote_logs: unsafe { self.remote_logs.replication() },
            storage: unsafe { policy_in(&self.storage) }.unwrap_or(Policy::UNCONSTRAINED),
            commit_proxies: amount(self.commit_proxies),
            grv_proxies: amount(self.grv_proxies),
            resolvers: amount(self.resolvers),
            log_routers: amount(self.log_routers),
            backups: flagged(self.backups, Backups::Enabled, Backups::Disabled),
            extent: match self.usable_regions {
                2.. => Extent::ManyRegions,
                _ => Extent::OneRegion,
            },
            regions: regions
                .iter()
                .map(|region| unsafe { region.region() })
                .collect(),
        }
    }
}

impl RawExpectations {
    fn expectations(&self) -> Expectations {
        Expectations {
            log: Fitness::from(self.log),
            log_router: Fitness::from(self.log_router),
            commit_proxy: Fitness::from(self.commit_proxy),
            grv_proxy: Fitness::from(self.grv_proxy),
            resolver: Fitness::from(self.resolver),
            effort: Effort {
                selections: amount(self.selections),
                generations: amount(self.generations),
            },
        }
    }
}

impl RawScene {
    unsafe fn scene(&self) -> Scene<'_, FlowHost> {
        Scene {
            host: FlowHost { id: self.id },
            cluster: Cluster {
                workforce: unsafe { workforce(&self.workers) },
                controller: Controller {
                    process: unsafe { self.controller.as_label() },
                    data_center: unsafe { self.data_center.as_label() },
                },
                master: unsafe { self.master.as_label() },
                lag: match self.lag {
                    0 => Lag::Unknown,
                    1 => Lag::Acceptable,
                    _ => Lag::Excessive,
                },
                version_difference: self.version_difference,
                patience: flagged(self.patient, Patience::Waiting, Patience::Exhausted),
                remote_patience: flagged(
                    self.remote_patient,
                    Patience::Waiting,
                    Patience::Exhausted,
                ),
            },
            configuration: unsafe { self.configuration.configuration() },
            expectations: self.expectations.expectations(),
            preferences: Box::new(self.listener),
        }
    }
}

impl RawVacancy {
    unsafe fn vacancy(&self) -> Vacancy<'_> {
        Vacancy {
            role: Role::from(self.role),
            data_center: unsafe { self.data_center.as_label() },
            demand: demand(self.steady),
        }
    }

    unsafe fn usage(&self) -> Usage<'_> {
        let mut usage = Usage::default();
        unsafe { self.used.as_slice() }
            .iter()
            .for_each(|used| usage.add(unsafe { used.process.as_label() }, used.count));
        usage
    }

    unsafe fn sharing(&self) -> Sharing<'_> {
        let mut sharing = Sharing::default();
        unsafe { self.sharing.as_slice() }
            .iter()
            .for_each(|rank| sharing.prefer(unsafe { rank.process.as_label() }, rank.count));
        sharing
    }
}

impl RawLogSet {
    unsafe fn log_set(&self) -> LogSet<'_> {
        LogSet {
            place: match self.place {
                0 => LogPlace::Primary,
                1 => LogPlace::Satellite,
                _ => LogPlace::Remote,
            },
            policy: unsafe { policy_in(&self.policy) },
            logs: unsafe { labels(&self.logs) },
            routers: unsafe { labels(&self.routers) },
            backups: unsafe { labels(&self.backups) },
        }
    }
}

impl RawIncumbents {
    unsafe fn incumbents(&self) -> Incumbents<'_> {
        let log_sets = unsafe { self.log_sets.as_slice() };
        Incumbents {
            stage: Stage::from(self.stage),
            master: unsafe { self.master.as_label() },
            master_standing: flagged(
                self.master_excluded,
                MasterStanding::Excluded,
                MasterStanding::Welcome,
            ),
            log_sets: log_sets
                .iter()
                .map(|set| unsafe { set.log_set() })
                .collect(),
            commit_proxies: unsafe { labels(&self.commit_proxies) },
            grv_proxies: unsafe { labels(&self.grv_proxies) },
            resolvers: unsafe { labels(&self.resolvers) },
            remote_health: flagged(
                self.remote_healthy,
                RemoteHealth::Healthy,
                RemoteHealth::Unhealthy,
            ),
        }
    }
}

const OFFICES: [Office; 6] = [
    Office::Ratekeeper,
    Office::DataDistributor,
    Office::ConsistencyScan,
    Office::BlobManager,
    Office::BlobMigrator,
    Office::EncryptKeyProxy,
];

pub fn place(office: Office) -> i32 {
    let place = OFFICES.iter().position(|other| *other == office);
    place.expect("every office has a place") as i32
}

impl RawChair {
    unsafe fn chair(&self) -> Chair<'_> {
        Chair {
            office: OFFICES[self.office as usize],
            holder: (self.held != 0).then(|| Holder {
                process: unsafe { self.process.as_label() },
                id: WorkerId(self.holder),
            }),
            recruit: (self.recruiting != 0).then_some(WorkerId(self.recruit)),
        }
    }
}

fn answered(answer: Result<u64, Refusal>) -> Outcome {
    Outcome::from(answer.map_err(Fault::from))
}

fn index_of(found: Result<&Worker, Refusal>) -> Outcome {
    answered(found.map(|worker| worker.index as u64))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_place(scene: &RawScene, request: RawRequest) -> Outcome {
    let request = Request {
        storage: flagged(request.storage_missing, Storage::Missing, Storage::Existing),
        old_log_routers: amount(request.old_log_routers),
    };
    let known = unsafe { scene.scene() };
    let placement = Planner { scene: &known }.place(request);
    answered(placement.map(|placement| {
        scene.listener.hire_all(&placement);
        match placement.satellite_choice {
            SatelliteChoice::Configured => 0,
            SatelliteChoice::Fallback => 1,
        }
    }))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_place_remote(
    scene: &RawScene,
    request: &RawRemoteRequest,
) -> Outcome {
    let passed_over = unsafe { request.passed_over.as_slice() };
    let request = RemoteRequest {
        data_center: unsafe { request.data_center.as_label() },
        log_routers: amount(request.log_routers),
        passed_over: passed_over.iter().copied().map(WorkerId).collect(),
    };
    let known = unsafe { scene.scene() };
    let placement = Planner { scene: &known }.place_remote(&request);
    answered(placement.map(|placement| {
        scene.listener.hire(Post::Log, &placement.logs);
        scene.listener.hire(Post::LogRouter, &placement.log_routers);
        0
    }))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_recruit(
    scene: &RawScene,
    vacancy: &RawVacancy,
) -> RawLead {
    let known = unsafe { scene.scene() };
    let mut usage = unsafe { vacancy.usage() };
    let lead = known.roles().recruit_lead(
        unsafe { vacancy.vacancy() },
        Fitness::from(vacancy.unacceptable),
        &mut usage,
        &unsafe { vacancy.sharing() },
    );
    RawLead {
        outcome: index_of(lead.map(|lead| lead.worker)),
        fitness: lead.map_or(0, |lead| lead.fitness as i32),
        used: lead.map_or(0, |lead| lead.used),
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_best_fitness(
    workers: Items<RawWorker>,
    role: i32,
    data_center: Text,
) -> i32 {
    let data_center = unsafe { data_center.as_label() };
    unsafe { workforce(&workers) }.best_fitness(Role::from(role), data_center) as i32
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_storage_host(
    workers: Items<RawWorker>,
    request: &RawStorageRequest,
) -> Outcome {
    let barriers = unsafe { request.barriers.as_slice() };
    let request = StorageRequest {
        excluded_zones: unsafe { labels(&request.excluded_zones) },
        data_centers: unsafe { labels(&request.data_centers) },
        barriers: barriers.iter().copied().map(barrier).collect(),
        urgency: flagged(request.critical, Urgency::Critical, Urgency::Ordinary),
    };
    let workforce = unsafe { workforce(&workers) };
    index_of(
        Hosts {
            host: FlowHost { id: [0, 0] },
            workforce: &workforce,
        }
        .storage_host(&request),
    )
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_blob_host(
    workers: Items<RawWorker>,
    data_center: Text,
    barriers: Items<i32>,
) -> Outcome {
    let barriers: Vec<Barrier> = unsafe { barriers.as_slice() }
        .iter()
        .copied()
        .map(barrier)
        .collect();
    let workforce = unsafe { workforce(&workers) };
    let hosts = Hosts {
        host: FlowHost { id: [0, 0] },
        workforce: &workforce,
    };
    index_of(hosts.blob_host(unsafe { data_center.as_label() }, &barriers))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_judge(
    scene: &RawScene,
    incumbents: &RawIncumbents,
    preferred: Items<Text>,
) -> Outcome {
    let known = unsafe { scene.scene() };
    let preferred: Vec<Label> = unsafe { labels(&preferred) };
    let verdict = Judge { scene: &known }.judge(&unsafe { incumbents.incumbents() }, &preferred);
    answered(verdict.map(|verdict| match verdict {
        Verdict::Better => 1,
        Verdict::Worse | Verdict::Equal => 0,
    }))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_relieve_stall(
    scene: &RawScene,
    stage: i32,
    preferred: Items<Text>,
) -> Outcome {
    let known = unsafe { scene.scene() };
    let preferred: Vec<Label> = unsafe { labels(&preferred) };
    let relieved = Failover { scene: &known }.relieve_stall(Stage::from(stage), &preferred);
    answered(relieved.map(|()| 0))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_reshuffle(
    scene: &RawScene,
    cabinet: &RawCabinet,
) -> Outcome {
    let known = unsafe { scene.scene() };
    let chairs = unsafe { cabinet.chairs.as_slice() };
    let replaced = Cabinet {
        scene: &known,
        staff: unsafe { labels(&cabinet.staff) },
        chairs: chairs
            .iter()
            .map(|chair| unsafe { chair.chair() })
            .collect(),
    }
    .reshuffle(|office| {
        let code = OFFICES.iter().position(|other| *other == office);
        code.iter()
            .for_each(|code| (cabinet.replace)(cabinet.context, *code as i32));
    });
    answered(replaced.map(|()| 0))
}

#[exported]
pub extern "C-unwind" fn crustacean_process_fitness(class: i32, role: i32) -> i32 {
    ProcessClass::from(class).fitness(Role::from(role)) as i32
}
