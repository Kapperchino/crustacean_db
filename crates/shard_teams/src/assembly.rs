use std::ffi::CStr;

use crustacean_runtime::{
    event::{Event, Reporter, Severity},
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use futures::{FutureExt, select_biased};

use crate::{
    roster::ServerId,
    tracker::Answer,
    upkeep::{BuildPlan, Need},
};

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Quotas {
    pub team_size: i32,
    pub relief: i32,
    pub desired_per_member: i32,
    pub most_per_member: i32,
    pub absence_limit: f64,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Holdings {
    pub servers: usize,
    pub teams: usize,
    pub bad_teams: usize,
    pub machines: usize,
    pub machine_teams: usize,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Spread {
    pub least: i64,
    pub most: i64,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Tally {
    pub healthy_servers: i32,
    pub healthy_machines: i32,
    pub healthy_machine_teams: i32,
    pub per_server: Spread,
    pub per_machine: Spread,
    pub awaits_building: Answer,
}

#[repr(i32)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Achievement {
    Succeeded,
    Failed,
}

pub trait Workshop: 'static {
    type Host: Host;

    fn host(&self) -> &Self::Host;
    fn primary(&self) -> Answer;
    fn quotas(&self) -> Quotas;
    fn topic(&self) -> String;
    fn holdings(&self) -> Holdings;
    fn tally(&self) -> Tally;
    fn is_rescued(&self) -> Answer;
    fn gather(&self) -> usize;
    fn able_members(&self, team: usize) -> Vec<ServerId>;
    fn teams_of(&self, server: ServerId) -> usize;
    fn members(&self, server: ServerId, team: usize) -> Vec<ServerId>;
    fn satisfies(&self, servers: &[ServerId]) -> Answer;
    fn select(&self, servers: &[ServerId]) -> Vec<ServerId>;
    fn adopt(&self, servers: &[ServerId]);
    fn end_rescue(&self);
    fn restarted(&self) -> Operation<()>;
    fn awaits_recruit(&self) -> Answer;
    fn absence_changed(&self) -> Operation<()>;
    fn plan(&self) -> BuildPlan;
    fn mark(&self, achievement: Achievement);
    fn lacks_teams(&self) -> Answer;
    fn build(&self, wanted: i64, desired: i64, most: i64) -> i32;
    fn judge_quality(&self);
}

enum Remedy {
    Unneeded,
    Adopt(Vec<ServerId>),
    Select(Vec<ServerId>),
    Impossible(Vec<ServerId>),
}

fn is_covered(workshop: &impl Workshop, able: &[ServerId], size: usize) -> bool {
    able.iter()
        .take(able.len() - size + 1)
        .flat_map(|server| (0..workshop.teams_of(*server)).map(move |team| (*server, team)))
        .any(|(server, team)| {
            let members = workshop.members(server, team);
            members.iter().all(|member| able.contains(member))
        })
}

fn remedy(workshop: &impl Workshop, mut able: Vec<ServerId>) -> Remedy {
    let size = workshop.quotas().team_size as usize;
    let satisfied = |servers: &[ServerId]| workshop.satisfies(servers) == Answer::Yes;
    match &able[..] {
        servers if servers.len() < size => Remedy::Unneeded,
        servers if is_covered(workshop, servers, size) => Remedy::Unneeded,
        servers if !satisfied(servers) => Remedy::Impossible(able),
        servers if servers.len() == size || satisfied(&servers[..size]) => {
            able.truncate(size);
            Remedy::Adopt(able)
        }
        _ => Remedy::Select(able),
    }
}

fn listed(servers: &[ServerId]) -> String {
    match servers {
        [] => "[no items]".to_owned(),
        _ => {
            let names: Vec<_> = servers.iter().map(|server| server.short()).collect();
            names.join(",")
        }
    }
}

fn rescue(workshop: &impl Workshop, team: usize) -> Result<(), Fault> {
    match remedy(workshop, workshop.able_members(team)) {
        Remedy::Unneeded => Ok(()),
        Remedy::Adopt(servers) => {
            workshop.adopt(&servers);
            Ok(())
        }
        Remedy::Select(servers) => {
            let mut chosen = workshop.select(&servers);
            match chosen.len() == workshop.quotas().team_size as usize {
                true => {
                    chosen.sort();
                    workshop.adopt(&chosen);
                    Ok(())
                }
                false => Err(Fault::violated("a satisfied policy selects a team")),
            }
        }
        Remedy::Impossible(servers) => {
            workshop.host().report(
                Event::new(Severity::Alarm, c"CannotAddSubset")
                    .detail(c"Servers", listed(&servers)),
            );
            Ok(())
        }
    }
}

pub async fn rescue_teams(workshop: &impl Workshop) -> Result<(), Fault> {
    let teams = workshop.gather();
    for team in 0..teams {
        rescue(workshop, team)?;
        if let Some(turn) = workshop.host().give_way(Priority::DEFAULT_YIELD) {
            turn.await?;
        }
    }
    report_teams(workshop);
    Ok(())
}

pub fn report_teams(workshop: &impl Workshop) {
    let (quotas, tally) = (workshop.quotas(), workshop.tally());
    let summary = Summary {
        wanted: 0,
        servers: Vec::new(),
        desired: i64::from(quotas.desired_per_member * tally.healthy_servers),
        most: i64::from(quotas.most_per_member * tally.healthy_servers),
        per_machine: tally.per_machine,
        tally,
    };
    summary.report(workshop);
}

struct Summary {
    wanted: i64,
    servers: Vec<(&'static CStr, usize)>,
    desired: i64,
    most: i64,
    per_machine: Spread,
    tally: Tally,
}

impl Summary {
    fn report(self, workshop: &impl Workshop) {
        let (quotas, holdings, tally) = (workshop.quotas(), workshop.holdings(), self.tally);
        let opening = Event::info(c"TeamCollectionInfo")
            .detail(c"Primary", workshop.primary() as i64)
            .detail(c"AddedTeams", 0i64)
            .detail(c"TeamsToBuild", self.wanted)
            .detail(c"CurrentServerTeams", holdings.teams);
        let servers = self.servers.into_iter();
        let event = servers.fold(opening, |event, (name, count)| event.detail(name, count));
        let machines = i64::from(tally.healthy_machines);
        workshop.host().report(
            event
                .detail(c"DesiredTeams", self.desired)
                .detail(c"MaxTeams", self.most)
                .detail(c"StorageTeamSize", i64::from(quotas.team_size))
                .detail(c"CurrentMachineTeams", holdings.machine_teams)
                .detail(
                    c"CurrentHealthyMachineTeams",
                    i64::from(tally.healthy_machine_teams),
                )
                .detail(
                    c"DesiredMachineTeams",
                    i64::from(quotas.desired_per_member) * machines,
                )
                .detail(
                    c"MaxMachineTeams",
                    i64::from(quotas.most_per_member) * machines,
                )
                .detail(c"TotalHealthyMachines", machines)
                .detail(c"MinTeamsOnServer", tally.per_server.least)
                .detail(c"MaxTeamsOnServer", tally.per_server.most)
                .detail(c"MinMachineTeamsOnMachine", self.per_machine.least)
                .detail(c"MaxMachineTeamsOnMachine", self.per_machine.most)
                .detail(c"DoBuildTeams", tally.awaits_building as i64)
                .tracked(workshop.topic()),
        );
    }
}

enum Absence {
    Awaited,
    Over,
}

async fn await_recruit(workshop: &impl Workshop) -> Result<(), Fault> {
    let host = workshop.host();
    let mut absence = Absence::Awaited;
    while let (Absence::Awaited, Answer::Yes) = (&absence, workshop.awaits_recruit()) {
        let mut changed = workshop.absence_changed().fuse();
        let limit = workshop.quotas().absence_limit;
        let mut expired = host.pause(limit, host.priority()).fuse();
        absence = select_biased! {
            changed = changed => changed.map(|()| Absence::Awaited),
            expired = expired => expired.map(|()| Absence::Over),
        }?;
    }
    Ok(())
}

fn report_plan(workshop: &impl Workshop, plan: &BuildPlan) {
    let (quotas, holdings) = (workshop.quotas(), workshop.holdings());
    if plan.need == Need::Relief {
        workshop.host().report(
            Event::new(
                Severity::Alarm,
                c"BuildServerTeamsHaveTooManyUnhealthyTeams",
            )
            .unnamed()
            .detail(
                c"Hint",
                "Build teams may stuck and prevent DD from relocating data",
            )
            .detail(c"BuildExtraServerTeamsOverride", i64::from(quotas.relief)),
        );
    }
    workshop.host().report(
        Event::info(c"BuildTeamsBegin")
            .detail(c"TeamsToBuild", plan.wanted)
            .detail(c"DesiredTeams", plan.desired)
            .detail(c"MaxTeams", plan.most)
            .detail(c"BadServerTeams", holdings.bad_teams)
            .detail(c"PerpetualWigglingTeams", plan.wiggling_teams)
            .detail(c"UniqueMachines", plan.zones)
            .detail(c"TeamSize", i64::from(quotas.team_size))
            .detail(c"Servers", holdings.servers)
            .detail(c"HealthyServers", plan.healthy_servers)
            .detail(c"CurrentTrackedServerTeams", holdings.teams)
            .detail(c"HealthyTeamCount", plan.healthy_teams)
            .detail(c"TotalTeamCount", plan.usable_teams)
            .detail(c"MachineTeamCount", holdings.machine_teams)
            .detail(c"MachineCount", holdings.machines)
            .detail(
                c"DesiredTeamsPerServer",
                i64::from(quotas.desired_per_member),
            ),
    );
}

fn fulfil(workshop: &impl Workshop, plan: &BuildPlan) {
    report_plan(workshop, plan);
    workshop.mark(Achievement::Succeeded);
    match plan.wanted > 0 || workshop.lacks_teams() == Answer::Yes {
        true => {
            let added = workshop.build(plan.wanted, plan.desired, plan.most);
            if let (..=0, 0) = (added, workshop.holdings().teams) {
                workshop.host().report(
                    Event::new(Severity::Warning, c"NoTeamAfterBuildTeam")
                        .detail(c"ServerTeamNum", 0i64)
                        .detail(c"Debug", "Check information below"),
                );
            }
        }
        false => {
            let tally = workshop.tally();
            let summary = Summary {
                wanted: plan.wanted,
                servers: vec![
                    (c"Servers", workshop.holdings().servers),
                    (c"HealthyServers", plan.healthy_servers),
                ],
                desired: plan.desired,
                most: plan.most,
                per_machine: Spread {
                    least: tally.per_machine.most,
                    most: tally.per_machine.least,
                },
                tally,
            };
            summary.report(workshop);
        }
    }
}

pub async fn build_teams(workshop: &impl Workshop) -> Result<(), Fault> {
    let host = workshop.host();
    host.pause(0.0, host.priority()).await?;
    await_recruit(workshop).await?;
    let plan = workshop.plan();
    let size = i64::from(workshop.quotas().team_size);
    host.report(
        Event::info(c"BuildTeams")
            .detail(c"ServerCount", workshop.holdings().servers)
            .detail(c"UniqueMachines", plan.zones)
            .detail(c"Primary", workshop.primary() as i64)
            .detail(c"StorageTeamSize", size),
    );
    match plan.zones as i64 >= size {
        true => fulfil(workshop, &plan),
        false => {
            workshop.mark(Achievement::Failed);
            host.report(
                Event::new(Severity::Alarm, c"BuildTeamsLastBuildTeamsFailed")
                    .detail(c"Reason", "Do not have enough unique machines")
                    .detail(c"Primary", workshop.primary() as i64)
                    .detail(c"UniqueMachines", plan.zones)
                    .detail(c"Replication", size),
            );
        }
    }
    workshop.judge_quality();
    host.pause(0.0, Priority::DATA_DISTRIBUTION_LAUNCH).await
}

enum Construction {
    Restarted,
    Complete,
}

pub async fn assemble(workshop: impl Workshop) -> Result<(), Fault> {
    if workshop.is_rescued() == Answer::No {
        rescue_teams(&workshop).await?;
        workshop.end_rescue();
    }
    let mut construction = Construction::Restarted;
    while let Construction::Restarted = construction {
        let mut built = build_teams(&workshop).boxed_local().fuse();
        let mut restarted = workshop.restarted().fuse();
        construction = select_biased! {
            built = built => built.map(|()| Construction::Complete),
            restarted = restarted => restarted.map(|()| Construction::Restarted),
        }?;
    }
    Ok(())
}

pub trait Foreman: 'static {
    fn rested(&self) -> Operation<()>;
    fn is_building(&self) -> Answer;
    fn built(&self) -> Operation<()>;
    fn takes_order(&self) -> Answer;
    fn start(&self);
}

pub async fn check_teams(foreman: impl Foreman) -> Result<(), Fault> {
    foreman.rested().await?;
    while foreman.is_building() == Answer::Yes {
        foreman.built().await?;
    }
    match foreman.takes_order() {
        Answer::Yes => {
            foreman.start();
            foreman.built().await
        }
        Answer::No => Ok(()),
    }
}

pub trait Herald: 'static {
    type Host: Host;

    fn host(&self) -> &Self::Host;
    fn delay(&self) -> f64;
    fn signalled(&self) -> Operation<()>;
    fn announces(&self) -> Answer;
    fn distributor(&self) -> ServerId;
    fn topic(&self) -> String;
}

pub async fn announce_tracking(herald: impl Herald) -> Result<(), Fault> {
    herald.signalled().await?;
    let host = herald.host();
    host.pause(herald.delay(), Priority::DATA_DISTRIBUTION)
        .await?;
    if herald.announces() == Answer::Yes {
        let ServerId { high, low } = herald.distributor();
        host.report(
            Event::info(c"DDTrackerStarting")
                .by(Reporter::Entity([high, low]))
                .detail(c"State", "Active")
                .tracked(herald.topic()),
        );
    }
    Ok(())
}
