use std::{collections::BTreeSet, ffi::CStr};

use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use futures::{FutureExt, future::Fuse, select_biased};

use crate::{roster::ServerId, tracker::Answer};

const PATIENCE: f64 = 300.0;

#[repr(i32)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Placement {
    Unsuspected,
    Misplaced,
    Corrected,
}

pub trait Inspector: 'static {
    type Host: Host;

    fn host(&self) -> &Self::Host;
    fn delay(&self) -> f64;
    fn survey(&self) -> Operation<()>;
    fn workers(&self) -> usize;
    fn address(&self, worker: usize) -> String;
    fn placement(&self, worker: usize) -> Placement;
    fn pardon(&self, worker: usize);
    fn suspects(&self) -> usize;
    fn suspect(&self, place: usize) -> String;
    fn forget(&self, place: usize);
    fn explain(&self, fault: Fault) -> String;
    fn recruit_again(&self);
}

enum Suspicion {
    Lasting,
    Cleared,
}

struct Inspection<I> {
    inspector: I,
    since: f64,
    corrected: Answer,
}

impl<I: Inspector> Inspection<I> {
    fn note(&self, kind: &'static CStr, address: String) {
        let event = Event::info(kind).unnamed().detail(c"Addr", address);
        self.inspector.host().report(event);
    }

    fn visit(&mut self, worker: usize) -> String {
        let address = self.inspector.address(worker);
        if self.inspector.placement(worker) == Placement::Corrected {
            self.inspector.pardon(worker);
            self.corrected = Answer::Yes;
            self.note(c"InvalidLocalityCorrected", address.clone());
        }
        address
    }

    fn forget_missing(&mut self, present: &BTreeSet<String>) {
        let mut place = 0;
        while place < self.inspector.suspects() {
            let suspect = self.inspector.suspect(place);
            place += match present.contains(&suspect) {
                true => 1,
                false => {
                    self.inspector.forget(place);
                    self.corrected = Answer::Yes;
                    let named = match place < self.inspector.suspects() {
                        true => self.inspector.suspect(place),
                        false => suspect,
                    };
                    self.note(c"InvalidLocalityNoLongerExists", named);
                    0
                }
            };
        }
    }

    async fn inspect(&mut self) -> Result<Suspicion, Fault> {
        let delay = self.inspector.delay();
        let rest = self.inspector.host();
        rest.pause(delay, Priority::DATA_DISTRIBUTION).await?;
        self.inspector.survey().await?;
        let present = (0..self.inspector.workers())
            .map(|worker| self.visit(worker))
            .collect();
        let turn = self.inspector.host().give_way(Priority::DATA_DISTRIBUTION);
        if let Some(turn) = turn {
            turn.await?;
        }
        self.forget_missing(&present);
        if self.corrected == Answer::Yes {
            self.inspector.recruit_again();
            self.corrected = Answer::No;
        }
        Ok(match self.inspector.suspects() {
            0 => Suspicion::Cleared,
            suspects => {
                self.complain(suspects);
                Suspicion::Lasting
            }
        })
    }

    fn complain(&mut self, suspects: usize) {
        let now = self.inspector.host().now();
        if now - self.since > PATIENCE {
            self.inspector.host().report(
                Event::new(Severity::Warning, c"PersistentInvalidLocality")
                    .unnamed()
                    .detail(c"Addresses", suspects),
            );
            self.since = now;
        }
    }

    fn report_retry(&self, fault: Fault) {
        let error = self.inspector.explain(fault);
        self.inspector
            .host()
            .report(Event::info(c"CheckAndRemoveInvalidLocalityAddrRetry").detail(c"Error", error));
    }
}

pub async fn inspect_localities(inspector: impl Inspector) -> Result<(), Fault> {
    let mut inspection = Inspection {
        since: inspector.host().now(),
        inspector,
        corrected: Answer::No,
    };
    let mut suspicion = Suspicion::Lasting;
    while let Suspicion::Lasting = suspicion {
        suspicion = inspection.inspect().await.unwrap_or_else(|fault| {
            inspection.report_retry(fault);
            Suspicion::Lasting
        });
    }
    Ok(())
}

pub trait Rampart: 'static {
    type Host: Host;

    fn host(&self) -> &Self::Host;
    fn delay(&self) -> f64;
    fn most_checked(&self) -> i32;
    fn large_teams(&self) -> usize;
    fn is_abandoned(&self, team: usize) -> Answer;
    fn dismiss(&self, team: usize);
    fn largest_team(&self) -> i32;
    fn expose(&self, limit: usize) -> usize;
    fn exposure(&self, shard: usize) -> Exposure;
    fn relocate(&self, shard: usize);
    fn cover(&self, shard: usize);
}

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Exposure {
    pub moving: Answer,
    pub replicas: i32,
    pub wanted: i32,
}

pub fn dismiss_abandoned(rampart: &impl Rampart) {
    let most = rampart.most_checked().max(0) as usize;
    let mut team = 0;
    while team < rampart.large_teams().min(most) {
        team += match rampart.is_abandoned(team) {
            Answer::No => 1,
            Answer::Yes => {
                rampart.dismiss(team);
                0
            }
        };
    }
}

enum Repair {
    Unneeded,
    Cover,
    Relocate(Exposure),
}

fn repair(exposure: Exposure, largest: i32) -> Repair {
    match exposure {
        Exposure {
            moving: Answer::Yes,
            ..
        } => Repair::Unneeded,
        Exposure {
            replicas, wanted, ..
        } if replicas >= wanted => Repair::Cover,
        Exposure { replicas, .. } if largest > replicas => Repair::Relocate(exposure),
        _ => Repair::Unneeded,
    }
}

fn mend(rampart: &impl Rampart) {
    let largest = rampart.largest_team();
    let shards = rampart.expose(rampart.most_checked().max(0) as usize);
    let needed = (0..shards)
        .map(|shard| (shard, repair(rampart.exposure(shard), largest)))
        .find(|(_, repair)| !matches!(repair, Repair::Unneeded));
    match needed {
        None | Some((_, Repair::Unneeded)) => {}
        Some((shard, Repair::Cover)) => rampart.cover(shard),
        Some((shard, Repair::Relocate(exposure))) => {
            rampart.host().report(
                Event::info(c"FixUnderReplication")
                    .once_per_second()
                    .detail(c"MaxTeamSize", i64::from(largest))
                    .detail(c"Current", i64::from(exposure.replicas))
                    .detail(c"Desired", i64::from(exposure.wanted)),
            );
            rampart.relocate(shard);
            rampart.cover(shard);
        }
    }
}

pub async fn mend_replication(rampart: impl Rampart) -> Result<(), Fault> {
    loop {
        rampart
            .host()
            .pause(rampart.delay(), Priority::DEFAULT_DELAY)
            .await?;
        dismiss_abandoned(&rampart);
        mend(&rampart);
    }
}

#[repr(i32)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Residence {
    Foreign,
    Sound,
    Unplaced,
}

pub trait Settlement: 'static {
    type Host: Host;

    fn host(&self) -> &Self::Host;
    fn servers(&self) -> usize;
    fn residence(&self, place: usize) -> Residence;
    fn server(&self, place: usize) -> ServerId;
    fn locality(&self, place: usize) -> String;
    fn suspect(&self, place: usize);
    fn is_inspected(&self) -> Answer;
    fn inspect(&self);
    fn admit(&self, place: usize);
    fn teams(&self) -> usize;
    fn add_team(&self, place: usize);
}

fn settle_server(settlement: &impl Settlement, place: usize) {
    let residence = settlement.residence(place);
    if residence == Residence::Unplaced {
        settlement.host().report(
            Event::new(Severity::Alarm, c"MissingLocality")
                .unnamed()
                .detail(c"Server", settlement.server(place).short())
                .detail(c"Locality", settlement.locality(place)),
        );
        settlement.suspect(place);
        if settlement.is_inspected() == Answer::No {
            settlement.inspect();
        }
    }
    if residence != Residence::Foreign {
        settlement.admit(place);
    }
}

pub async fn settle(settlement: impl Settlement) -> Result<(), Fault> {
    (0..settlement.servers()).for_each(|place| settle_server(&settlement, place));
    for team in 0..settlement.teams() {
        settlement.add_team(team);
        if let Some(turn) = settlement.host().give_way(Priority::DEFAULT_YIELD) {
            turn.await?;
        }
    }
    Ok(())
}

#[repr(i32)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Watch {
    Requests,
    DiscardedTeams,
    SpareMachineTeams,
    SpareServerTeams,
    Replication,
    WrongStores,
    ReplicaCount,
    Recruiter,
    Recruitment,
    ServerList,
    HealthyTeams,
    Exclusions,
    Maintenance,
    Wiggle,
}

const FIRST_WATCHES: [Watch; 5] = [
    Watch::DiscardedTeams,
    Watch::SpareMachineTeams,
    Watch::SpareServerTeams,
    Watch::Replication,
    Watch::WrongStores,
];

const LAST_WATCHES: [Watch; 8] = [
    Watch::ReplicaCount,
    Watch::Recruiter,
    Watch::Recruitment,
    Watch::ServerList,
    Watch::HealthyTeams,
    Watch::Exclusions,
    Watch::Maintenance,
    Watch::Wiggle,
];

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Freight {
    pub bytes: i64,
    pub unhealthy_servers: i64,
    pub servers: usize,
    pub standing_servers: usize,
    pub teams: usize,
    pub team_size: i32,
    pub lacks_optimal_teams: Answer,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Rank {
    pub priority: i32,
    pub teams: i32,
}

pub trait Helm: 'static {
    type Host: Host;

    fn host(&self) -> &Self::Host;
    fn settled(&self) -> Operation<()>;
    fn forget_origin(&self);
    fn primary(&self) -> Answer;
    fn failure(&self) -> Operation<()>;
    fn tracking_failure(&self) -> Operation<()>;
    fn ready(&self) -> Operation<()>;
    fn is_due(&self, watch: Watch) -> Answer;
    fn begin(&self, watch: Watch);
    fn report_teams(&self);
    fn removed_server(&self) -> Operation<()>;
    fn remove_server(&self);
    fn removed_twin(&self) -> Operation<()>;
    fn remove_twin(&self);
    fn announce_removal(&self);
    fn recruit_again(&self);
    fn health_changed(&self) -> Operation<()>;
    fn lacks_healthy_teams(&self) -> Answer;
    fn freight(&self) -> Freight;
    fn ranks(&self) -> Vec<Rank>;
    fn log_interval(&self) -> f64;
}

enum Turn {
    ServerRemoved,
    TwinRemoved,
    HealthChanged,
    LogDue,
    Idle,
}

struct Pilot<H> {
    helm: H,
    log_due: Fuse<Operation<()>>,
}

impl<H: Helm> Pilot<H> {
    fn begin(&self, watches: &[Watch]) {
        let due = |watch: &&Watch| self.helm.is_due(**watch) == Answer::Yes;
        watches
            .iter()
            .filter(due)
            .for_each(|watch| self.helm.begin(*watch));
    }

    fn announce(&self, kind: &'static CStr) {
        let event = Event::info(kind).detail(c"Primary", self.helm.primary() as i64);
        self.helm.host().report(event);
    }

    async fn launch(&self) -> Result<(), Fault> {
        self.helm.settled().await?;
        self.helm.forget_origin();
        self.helm.begin(Watch::Requests);
        self.announce(c"DDTeamCollectionBegin");
        let mut ready = self.helm.ready().fuse();
        let mut failure = self.helm.failure().fuse();
        select_biased! {
            ready = ready => ready?,
            failure = failure => failure?,
        }
        drop((ready, failure));
        self.announce(c"DDTeamCollectionReadyToStart");
        self.begin(&FIRST_WATCHES);
        self.helm.report_teams();
        self.begin(&LAST_WATCHES);
        Ok(())
    }

    async fn turn(&mut self) -> Result<Turn, Fault> {
        let helm = &self.helm;
        let mut server = async { helm.removed_server().await }.boxed_local().fuse();
        let mut twin = async { helm.removed_twin().await }.boxed_local().fuse();
        let mut health = helm.health_changed().fuse();
        let mut tracking = helm.tracking_failure().fuse();
        let mut failure = helm.failure().fuse();
        select_biased! {
            removed = server => removed.map(|()| Turn::ServerRemoved),
            removed = twin => removed.map(|()| Turn::TwinRemoved),
            changed = health => changed.map(|()| Turn::HealthChanged),
            due = &mut self.log_due => due.map(|()| Turn::LogDue),
            failed = tracking => failed.map(|()| Turn::Idle),
            failed = failure => failed.map(|()| Turn::Idle),
        }
    }

    fn lament(&self) {
        let freight = self.helm.freight();
        self.helm.recruit_again();
        self.helm.host().report(
            Event::new(Severity::Warning, c"NoHealthyTeams")
                .detail(c"CurrentServerTeamCount", freight.teams)
                .detail(c"ServerCount", freight.servers)
                .detail(c"NonFailedServerCount", freight.standing_servers),
        );
    }

    fn log(&mut self) {
        let host = self.helm.host();
        let freight = self.helm.freight();
        let ranks = self.helm.ranks().into_iter();
        let busy = ranks.filter(|rank| rank.teams > 0);
        let highest = busy.fold(0, |highest, rank| highest.max(rank.priority));
        let topic = match self.helm.primary() {
            Answer::Yes => "TotalDataInFlight",
            Answer::No => "TotalDataInFlightRemote",
        };
        host.report(
            Event::info(c"TotalDataInFlight")
                .detail(c"Primary", self.helm.primary() as i64)
                .detail(c"TotalBytes", freight.bytes)
                .detail(c"UnhealthyServers", freight.unhealthy_servers)
                .detail(c"ServerCount", freight.servers)
                .detail(c"StorageTeamSize", i64::from(freight.team_size))
                .detail(c"ZeroHealthy", freight.lacks_optimal_teams as i64)
                .detail(c"HighestPriority", i64::from(highest))
                .tracked(topic.to_owned()),
        );
        let interval = self.helm.log_interval();
        self.log_due = host.pause(interval, Priority::FLUSH_TRACE).fuse();
    }

    fn act(&mut self, turn: Turn) {
        match turn {
            Turn::ServerRemoved => {
                self.helm.remove_server();
                self.helm.announce_removal();
                self.helm.recruit_again();
            }
            Turn::TwinRemoved => {
                self.helm.remove_twin();
                self.helm.announce_removal();
                self.helm.recruit_again();
            }
            Turn::HealthChanged => match self.helm.lacks_healthy_teams() {
                Answer::Yes => self.lament(),
                Answer::No => {}
            },
            Turn::LogDue => self.log(),
            Turn::Idle => {}
        }
    }

    async fn sail(&mut self) -> Result<(), Fault> {
        self.launch().await?;
        loop {
            let turn = self.turn().await?;
            self.act(turn);
        }
    }
}

pub async fn steer(helm: impl Helm) -> Result<(), Fault> {
    let mut pilot = Pilot {
        helm,
        log_due: futures::future::ready(Ok(())).boxed_local().fuse(),
    };
    let ended = pilot.sail().await;
    ended.inspect_err(|fault| match fault.code {
        ErrorCode::MOVE_KEYS_CONFLICT | ErrorCode::OPERATION_CANCELLED => {}
        _ => {
            let event = Event::error(c"DataDistributionTeamCollectionError").because(*fault);
            pilot.helm.host().report(event);
        }
    })
}
