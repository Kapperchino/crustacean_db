use std::ffi::CStr;

use crustacean_core::{error::ErrorCode, tag::Locality, version::Version};
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Odds, Operation, Setting, Site},
};

use crate::{durability::Durable, ending::Recruiter};

const RECOVERY_FAILED: Fault = Fault::genuine(ErrorCode(1203));
const LOG_FAILED: Fault = Fault::genuine(ErrorCode(1205));
const GIVE_UP: Site = Site {
    component: "TagPartitionedLogSystem",
    number: 3274,
};
const LONGEST_REHEARSAL: f64 = 300.0;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Regions {
    One,
    Several,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BackupWorkers {
    Disabled,
    Enabled,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Satellites {
    None,
    Wanted,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Order {
    pub logs: usize,
    pub desired_routers: usize,
    pub regions: Regions,
    pub backups: BackupWorkers,
    pub satellites: Satellites,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Blueprint {
    pub router_tags: usize,
    pub sharing: Vec<Locality>,
    pub log_sets: usize,
}

impl Order {
    pub fn blueprint(&self) -> Blueprint {
        let routers = self.logs * (self.desired_routers / self.logs.max(1)).max(1);
        let (router_tags, sharing) = match (self.regions, self.backups) {
            (Regions::One, BackupWorkers::Disabled) => (0, Vec::new()),
            (Regions::One, BackupWorkers::Enabled) => (routers, vec![Locality::BACKUP]),
            (Regions::Several, BackupWorkers::Disabled) => {
                (routers, vec![Locality::LOG_ROUTER_MAPPED])
            }
            (Regions::Several, BackupWorkers::Enabled) => {
                (routers, vec![Locality::LOG_ROUTER_MAPPED, Locality::BACKUP])
            }
        };
        let remote = usize::from(self.regions == Regions::Several);
        let satellites = usize::from(self.satellites == Satellites::Wanted);
        Blueprint {
            router_tags,
            sharing,
            log_sets: 1 + remote + satellites,
        }
    }

    fn announcement(&self) -> Option<Event> {
        const NAMES: [&CStr; 2] = [c"Locality1", c"Locality2"];
        let event = Event::info(c"AddPseudoLocality");
        let described = |event: Event, (name, sharing): (&'static CStr, Locality)| {
            event.detail(
                name,
                match sharing {
                    Locality::BACKUP => "Backup",
                    _ => "LogRouterMapped",
                },
            )
        };
        let sharing = self.blueprint().sharing;
        match (self.regions, sharing.is_empty()) {
            (_, true) => None,
            (Regions::One, false) => Some(described(event, (c"Locality", Locality::BACKUP))),
            (Regions::Several, false) => {
                Some(NAMES.into_iter().zip(sharing).fold(event, described))
            }
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Horizon {
    pub start: Version,
    pub epoch_end: Version,
    pub locality: Locality,
    pub old_router_tags: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Routes {
    Unneeded,
    Needed,
}

impl Horizon {
    fn routes(&self) -> Routes {
        match self.old_router_tags > 0 || self.start < self.epoch_end {
            true => Routes::Needed,
            false => Routes::Unneeded,
        }
    }

    fn announcement(&self) -> Event {
        Event::info(c"NewEpochStartVersion")
            .detail(c"StartVersion", self.start.0)
            .detail(c"EpochEnd", self.epoch_end.0)
            .detail(c"Locality", i64::from(self.locality.0))
            .detail(c"OldLogRouterTags", self.old_router_tags)
    }
}

pub trait Locks {
    fn durable(&self, lock: usize) -> Option<Durable>;
    fn durable_change(&self, lock: usize) -> Operation<()>;
    fn start_after(&self, lock: usize, known_committed: Version);
}

async fn start_from(locks: &impl Locks, lock: usize) -> Result<(), Fault> {
    let mut durable = locks.durable(lock);
    while durable.is_none() {
        locks.durable_change(lock).await?;
        durable = locks.durable(lock);
    }
    durable
        .into_iter()
        .for_each(|durable| locks.start_after(lock, durable.known_committed));
    Ok(())
}

pub fn recover_points(points: &[Version]) -> Option<Vec<Version>> {
    points
        .iter()
        .all(|point| point.0 > 0)
        .then(|| points.to_vec())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Tempo {
    Usual,
    Hurried,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RemoteLogs {
    CopyLater,
    CopyFirst,
}

pub trait Cradle: Locks {
    type Host: Host;
    type Stall;
    fn host(&self) -> &Self::Host;
    fn create(&self);
    fn order(&self) -> Order;
    fn lay_out(&self, blueprint: &Blueprint) -> Result<(), Fault>;
    fn stale_lock(&self) -> Option<usize>;
    fn expect_stall(&self) -> Self::Stall;
    fn horizon(&self) -> Horizon;
    fn recruit_old_routers(&self);
    fn note_unreachable_region(&self);
    fn announce_change(&self);
    fn old_recover_points(&self) -> Vec<Version>;
    fn choose_primary_tags(&self) -> Result<(), Fault>;
    fn recruit_primary(&self, points: &[Version]);
    fn recruit_satellites(&self, points: &[Version]) -> Result<(), Fault>;
    fn satellites(&self) -> Operation<()>;
    fn seat_satellites(&self) -> Result<(), Fault>;
    fn primary(&self) -> Operation<()>;
    fn seat_primary(&self) -> Result<(), Fault>;
    fn tempo(&self) -> Tempo;
    fn track_primary(&self);
    fn found_remote(&self, points: &[Version]) -> RemoteLogs;
    fn remote_recovery(&self) -> Operation<()>;
    fn stay_alone(&self);
}

pub async fn found_epoch(cradle: &impl Cradle) -> Result<(), Fault> {
    let host = cradle.host();
    let began = host.now();
    cradle.create();
    let order = cradle.order();
    order
        .announcement()
        .into_iter()
        .for_each(|event| host.report(event));
    cradle.lay_out(&order.blueprint())?;
    if let Some(lock) = cradle.stale_lock() {
        let _stall = cradle.expect_stall();
        start_from(cradle, lock).await?;
    }
    connect(cradle);
    cradle.choose_primary_tags()?;
    let points = tracked_points(cradle);
    cradle.recruit_primary(&points);
    match order.satellites {
        Satellites::None => {}
        Satellites::Wanted => {
            cradle.recruit_satellites(&points)?;
            cradle.satellites().await?;
            host.report(Event::info(c"PrimarySatelliteTLogInitializationComplete"));
            cradle.seat_satellites()?;
        }
    }
    cradle.primary().await?;
    host.report(Event::info(c"PrimaryTLogInitializationComplete"));
    cradle.seat_primary()?;
    rehearse_failure(cradle, began)?;
    cradle.track_primary();
    match order.regions {
        Regions::One => {
            cradle.stay_alone();
            Ok(())
        }
        Regions::Several => match cradle.found_remote(&points) {
            RemoteLogs::CopyLater => Ok(()),
            RemoteLogs::CopyFirst => cradle.remote_recovery().await,
        },
    }
}

fn connect(cradle: &impl Cradle) {
    let horizon = cradle.horizon();
    cradle.host().report(horizon.announcement());
    match horizon.routes() {
        Routes::Unneeded => cradle.announce_change(),
        Routes::Needed => {
            cradle.recruit_old_routers();
            cradle.note_unreachable_region();
        }
    }
}

fn tracked_points(cradle: &impl Cradle) -> Vec<Version> {
    recover_points(&cradle.old_recover_points()).unwrap_or_else(|| {
        let event = Event::info(c"DisableTrackingOldGenerationRecovery");
        cradle.host().report(event.unnamed());
        Vec::new()
    })
}

fn rehearse_failure(cradle: &impl Cradle, began: f64) -> Result<(), Fault> {
    let host = cradle.host();
    let gives_up = host.misbehaves(GIVE_UP, Odds::Usual)
        && host.now() - began < LONGEST_REHEARSAL
        && host.setting() == Setting::Simulated
        && cradle.tempo() == Tempo::Hurried;
    match gives_up {
        true => Err(RECOVERY_FAILED),
        false => Ok(()),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Workforce {
    pub logs: usize,
    pub routers: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Bridgehead {
    pub start: Version,
    pub local_start: Version,
    pub router_tags: usize,
}

pub trait Outpost: Locks {
    type Host: Host;
    fn host(&self) -> &Self::Host;
    fn workers(&self) -> Operation<()>;
    fn workforce(&self) -> Workforce;
    fn lay_out(&self);
    fn lock(&self) -> Option<usize>;
    fn recruit(&self) -> Result<(), Fault>;
    fn bridgehead(&self) -> Bridgehead;
    fn recruits(&self) -> Operation<()>;
    fn seat(&self) -> Result<(), Fault>;
}

pub async fn found_remote(outpost: impl Outpost) -> Result<(), Fault> {
    let host = outpost.host();
    let report = |event: Event| host.report(event.unnamed());
    report(Event::info(c"RemoteLogRecruitment_WaitingForWorkers"));
    outpost.workers().await?;
    let Workforce { logs, routers } = outpost.workforce();
    report(
        Event::info(c"RecruitedRemoteLogWorkers")
            .detail(c"TLogs", logs)
            .detail(c"LogRouter", routers),
    );
    outpost.lay_out();
    if let Some(lock) = outpost.lock() {
        start_from(&outpost, lock).await?;
    }
    outpost.recruit()?;
    let bridgehead = outpost.bridgehead();
    report(
        Event::info(c"RemoteLogRecruitment_InitializingRemoteLogs")
            .detail(c"StartVersion", bridgehead.start.0)
            .detail(c"LocalStart", bridgehead.local_start.0)
            .detail(c"LogRouterTags", bridgehead.router_tags),
    );
    outpost.recruits().await?;
    outpost.seat()?;
    report(Event::info(c"RemoteLogRecruitment_CompletingRecovery"));
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Assignment {
    Nothing,
    Routing,
}

pub trait Depot {
    fn recruiter(&self) -> Recruiter;
    fn assignment(&self) -> Assignment;
    fn close(&self) -> Result<(), Fault>;
    fn recruit(&self);
    fn recruits(&self) -> Operation<()>;
    fn seat(&self);
    fn announce_change(&self);
    fn loss(&self) -> Operation<()>;
}

pub async fn route_old_generations(depot: impl Depot) -> Result<(), Fault> {
    match (depot.recruiter(), depot.assignment()) {
        (Recruiter::Primary, Assignment::Nothing) => depot.close(),
        (Recruiter::Primary, Assignment::Routing) => {
            seat_routers(&depot).await?;
            depot.announce_change();
            depot.loss().await?;
            Err(LOG_FAILED)
        }
        (Recruiter::Remote, _) => seat_routers(&depot).await,
    }
}

async fn seat_routers(depot: &impl Depot) -> Result<(), Fault> {
    depot.recruit();
    depot.recruits().await?;
    depot.seat();
    Ok(())
}
