use std::{cell::RefCell, collections::HashMap, ffi::CStr};

use crustacean_runtime::{
    event::{Detail, Event, Repetition, Severity},
    host::{Host, Setting},
};

use crate::{
    placement::{Atlas, Entry},
    roster::{Goals, MachineId, Roster, ServerId},
};

const MOST_ATTEMPTS: usize = 100;
const FLOOD_CHANCE: f64 = 0.1;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Side {
    Remote,
    Primary,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Shortage {
    MachineTeams,
    ServerTeams,
}

pub trait Yard {
    fn raise_machine_team(&self, machines: &[MachineId]);
    fn raise_team(&self, servers: &[ServerId]);
    fn survey_machines(&self);
    fn found_no_server(&self);
    fn fell_short(&self, shortage: Shortage);
}

struct Announcement<'a, H: Host> {
    host: &'a H,
    event: Event,
}

impl<H: Host> Drop for Announcement<'_, H> {
    fn drop(&mut self) {
        self.host.report(self.event.clone());
    }
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Built {
    pub teams: usize,
    pub desired_machine_teams: usize,
    pub most_machine_teams: usize,
    pub healthy_machines: usize,
}

enum Attempt<T> {
    Candidate(Candidate<T>),
    Repeated,
    Failed,
    Hopeless,
}

struct Candidate<T> {
    team: T,
    score: i64,
}

enum Search<T> {
    Found(T),
    Exhausted,
    Hopeless,
}

fn search<T>(attempts: usize, mut attempt: impl FnMut(i64) -> Attempt<T>) -> Search<T> {
    let mut allowed = attempts;
    let mut made = 0;
    let mut best: Option<Candidate<T>> = None;
    let mut result = None;
    while result.is_none() && made < allowed.min(MOST_ATTEMPTS) {
        let score = best.as_ref().map_or(i64::from(i32::MAX), |it| it.score);
        match attempt(score) {
            Attempt::Candidate(candidate) => {
                best = best
                    .filter(|held| held.score <= candidate.score)
                    .or(Some(candidate));
            }
            Attempt::Repeated => allowed += 1,
            Attempt::Failed => {}
            Attempt::Hopeless => result = Some(Search::Hopeless),
        }
        made += 1;
    }
    let found = best.map_or(Search::Exhausted, |it| Search::Found(it.team));
    result.unwrap_or(found)
}

#[derive(Default)]
struct Surveyed {
    atlas: Atlas,
    representatives: Vec<ServerId>,
    entries: HashMap<MachineId, Entry>,
}

pub struct Builder<'a, H, Y> {
    pub roster: &'a RefCell<Roster>,
    pub goals: Goals,
    pub side: Side,
    pub host: &'a H,
    pub yard: &'a Y,
}

impl<H: Host, Y: Yard> Builder<'_, H, Y> {
    pub fn raise_machine_teams(&self, wanted: usize) -> usize {
        assert!(self.roster.borrow().machines().len() >= self.goals.team_size);
        self.yard.survey_machines();
        let mut surveyed = self.survey();
        let mut raised = 0;
        let mut finished = false;
        while !finished
            && (raised < wanted || self.roster.borrow().lacks_machine_teams(&self.goals))
        {
            let idlest = self.idlest_machines();
            let found = search(self.goals.attempts, |_| {
                self.propose_machine_team(&mut surveyed, &idlest)
            });
            match found {
                Search::Found(machines) => {
                    self.yard.raise_machine_team(&machines);
                    raised += 1;
                }
                Search::Exhausted => {
                    self.yard.fell_short(Shortage::MachineTeams);
                    finished = true;
                }
                Search::Hopeless => finished = true,
            }
        }
        raised
    }

    pub fn raise_teams(&self, wanted: usize) -> Built {
        let plan = self.raise_needed_machine_teams();
        let mut teams = 0;
        let mut finished = false;
        while !finished && (teams < wanted || self.roster.borrow().lacks_teams(&self.goals)) {
            match search(self.goals.attempts, |best| self.propose_team(best)) {
                Search::Found(servers) => {
                    self.yard.raise_team(&servers);
                    teams += 1;
                }
                Search::Exhausted => {
                    self.yard.fell_short(Shortage::ServerTeams);
                    finished = true;
                }
                Search::Hopeless => finished = true,
            }
        }
        Built { teams, ..plan }
    }

    fn raise_needed_machine_teams(&self) -> Built {
        let census = self.roster.borrow().census();
        let machines = self.roster.borrow().machines().len();
        let standing = self.roster.borrow().machine_team_count();
        let healthy = self.roster.borrow().healthy_machine_teams(&self.goals);
        let desired = self.goals.desired_per_server * census.healthy_machines;
        let most = self.goals.most_per_server * census.healthy_machines;
        let missing = desired
            .saturating_sub(healthy)
            .min(most.saturating_sub(standing));
        let wanted = self.flooded(machines, self.unstuck(healthy, missing));
        let event = self
            .note(Severity::Info, c"BuildMachineTeams")
            .detail(c"TotalMachines", machines)
            .detail(c"TotalHealthyMachine", census.healthy_machines)
            .detail(c"HealthyMachineTeamCount", healthy)
            .detail(c"DesiredMachineTeams", desired)
            .detail(c"MaxMachineTeams", most)
            .detail(c"TotalMachineTeams", standing)
            .detail(c"MachineTeamsToBuild", wanted);
        let mut announcement = Announcement {
            host: self.host,
            event,
        };
        if wanted > 0 || self.roster.borrow().lacks_machine_teams(&self.goals) {
            let added = self.raise_machine_teams(wanted);
            announcement.event.details.push(Detail {
                name: c"MachineTeamsAdded".into(),
                value: added.into(),
            });
        }
        Built {
            teams: 0,
            desired_machine_teams: desired,
            most_machine_teams: most,
            healthy_machines: census.healthy_machines,
        }
    }

    fn unstuck(&self, healthy: usize, missing: usize) -> usize {
        let extra = self.goals.extra_when_stuck;
        let stuck = healthy == 0 && missing == 0 && extra > 0;
        if stuck {
            self.host.report(
                Event::new(
                    Severity::Alarm,
                    c"BuildMachineTeamsHaveTooManyUnhealthyMachineTeams",
                )
                .detail(
                    c"Hint",
                    "Build teams may stuck and prevent DD from relocating data",
                )
                .detail(c"BuildExtraMachineTeamsOverride", extra),
            );
        }
        if stuck { extra } else { missing }
    }

    fn flooded(&self, machines: usize, missing: usize) -> usize {
        let flood = match self.host.setting() {
            Setting::Simulated => self.host.uniform() < FLOOD_CHANCE,
            Setting::Real => false,
        };
        let everything = combinations(machines, self.goals.team_size);
        if flood {
            self.host.report(
                self.note(Severity::Info, c"BuildMachineTeams")
                    .detail(c"CalculatedMachineTeamsToBuild", missing)
                    .detail(c"OverwriteMachineTeamsToBuildForTesting", everything),
            );
        }
        if flood { everything } else { missing }
    }

    fn survey(&self) -> Surveyed {
        let roster = self.roster.borrow();
        let mut surveyed = Surveyed::default();
        let healthy = roster.machines().iter();
        let healthy = healthy.filter(|(id, _)| roster.is_machine_healthy(id));
        for (id, machine) in healthy {
            if let Some(server) = roster.acceptable(&self.goals, &machine.servers) {
                let entry = surveyed.atlas.add(&roster.server(*server).locality);
                surveyed.representatives.push(*server);
                surveyed.entries.insert(id.clone(), entry);
            }
        }
        surveyed
    }

    fn idlest_machines(&self) -> Vec<MachineId> {
        let roster = self.roster.borrow();
        let usable = roster.machines().iter().filter(|(id, machine)| {
            roster.is_machine_healthy(id)
                && roster.acceptable(&self.goals, &machine.servers).is_some()
        });
        fewest(usable.map(|(id, machine)| (machine.teams.len(), id.clone())))
    }

    fn propose_machine_team(
        &self,
        surveyed: &mut Surveyed,
        idlest: &[MachineId],
    ) -> Attempt<Vec<MachineId>> {
        match self.pick(idlest) {
            None => Attempt::Hopeless,
            Some(machine) => {
                self.host.report(
                    Event::info(c"ChosenMachine")
                        .repeated(Repetition::OncePerThirtySeconds)
                        .detail(c"MachineInfo", &machine.0)
                        .detail(c"LeaseUsedMachinesSize", idlest.len())
                        .detail(c"ForcedAttributesSize", 1usize),
                );
                let forced = surveyed.entries[machine];
                let selected = surveyed
                    .atlas
                    .select(&self.goals.policy, self.host, &[forced]);
                selected.map_or(Attempt::Failed, |added| {
                    let team = added.iter().chain([&forced]);
                    let servers = team.map(|entry| surveyed.representatives[entry.0]);
                    self.judge_machine_team(servers.collect())
                })
            }
        }
    }

    fn judge_machine_team(&self, servers: Vec<ServerId>) -> Attempt<Vec<MachineId>> {
        assert_eq!(servers.len(), self.goals.team_size);
        let roster = self.roster.borrow();
        let machines = servers.iter().map(|id| roster.server(*id).zone());
        let machines: Vec<_> = machines.collect();
        let mut sorted = machines.clone();
        sorted.sort();
        let overlap = roster.machine_overlap(&sorted);
        let load: usize = machines
            .iter()
            .map(|id| roster.machines()[id].teams.len())
            .sum();
        match overlap == machines.len() {
            true => Attempt::Repeated,
            false => Attempt::Candidate(Candidate {
                score: load as i64 + self.goals.overlap_penalty * overlap as i64,
                team: machines,
            }),
        }
    }

    fn propose_team(&self, best: i64) -> Attempt<Vec<ServerId>> {
        match self.idlest_server() {
            None => {
                self.host
                    .report(self.note(Severity::Warning, c"NoValidServer"));
                Attempt::Hopeless
            }
            Some(server) => match self.random_machine_team(server) {
                None => {
                    self.host.report(
                        self.note(Severity::Warning, c"MachineTeamNotFound")
                            .detail(c"MachineTeams", self.roster.borrow().machine_team_count()),
                    );
                    Attempt::Failed
                }
                Some(machines) => self.judge_team(self.staff(server, &machines), best),
            },
        }
    }

    fn judge_team(&self, servers: Vec<ServerId>, best: i64) -> Attempt<Vec<ServerId>> {
        assert_eq!(servers.len(), self.goals.team_size);
        let roster = self.roster.borrow();
        let overlap = roster.overlap(&servers);
        let load: usize = servers
            .iter()
            .map(|id| roster.server(*id).teams.len())
            .sum();
        match overlap == servers.len() {
            true => Attempt::Repeated,
            false => {
                let score = self.goals.overlap_penalty * overlap as i64 + load as i64;
                self.host
                    .mention(Event::new(Severity::Debug, c"BuildServerTeams"), |event| {
                        event
                            .detail(c"Score", score)
                            .detail(c"BestScore", best)
                            .detail(c"TeamSize", servers.len())
                            .detail(c"StorageTeamSize", self.goals.team_size)
                    });
                Attempt::Candidate(Candidate {
                    team: servers,
                    score,
                })
            }
        }
    }

    fn idlest_server(&self) -> Option<ServerId> {
        let idlest = {
            let roster = self.roster.borrow();
            let usable = roster.servers().iter().filter(|(id, _)| {
                let alone = [**id];
                roster.is_healthy(id) && roster.acceptable(&self.goals, &alone).is_some()
            });
            fewest(usable.map(|(id, server)| (server.teams.len(), *id)))
        };
        let picked = self.pick(&idlest).copied();
        if picked.is_none() {
            self.yard.found_no_server();
        }
        picked
    }

    fn random_machine_team(&self, id: ServerId) -> Option<Vec<MachineId>> {
        let roster = self.roster.borrow();
        let machine = roster.server(id).machine.as_ref()?;
        let teams = &roster.machines()[machine].teams;
        let healthy: Vec<_> = teams
            .iter()
            .map(|key| roster.machine_team(*key))
            .filter(|team| team.machines.len() == self.goals.team_size)
            .filter(|team| roster.is_team_of_healthy(team))
            .collect();
        let picked = self.pick(&healthy).map(|team| team.machines.clone());
        if picked.is_none() {
            self.host.report(
                Event::info(c"NoHealthyMachineTeamForServer")
                    .detail(c"ServerID", id.to_string())
                    .detail(c"MachineTeams", teams.len()),
            );
        }
        picked
    }

    fn staff(&self, chosen: ServerId, machines: &[MachineId]) -> Vec<ServerId> {
        let roster = self.roster.borrow();
        let home = roster.server(chosen).machine.as_ref();
        assert_eq!(machines.iter().filter(|id| Some(*id) == home).count(), 1);
        let mut servers: Vec<_> = machines
            .iter()
            .map(|id| match Some(id) == home {
                true => chosen,
                false => {
                    let servers = roster.machines()[id].servers.iter();
                    let healthy: Vec<_> = servers.filter(|id| roster.is_healthy(id)).collect();
                    let picked = self.pick(&healthy);
                    **picked.expect("a healthy machine has a healthy server")
                }
            })
            .collect();
        servers.sort();
        servers
    }

    fn pick<'a, T>(&self, items: &'a [T]) -> Option<&'a T> {
        match items.len() {
            0 => None,
            count => items.get(self.host.between(0..count as i64) as usize),
        }
    }

    fn note(&self, severity: Severity, kind: &'static CStr) -> Event {
        Event::new(severity, kind).detail(c"Primary", self.side as i64)
    }
}

fn fewest<T>(counted: impl Iterator<Item = (usize, T)>) -> Vec<T> {
    let start = (usize::MAX, Vec::new());
    let (_, idlest) = counted.fold(start, |(least, mut held), (count, item)| {
        if count < least {
            held.clear();
        }
        if count <= least {
            held.push(item);
        }
        (least.min(count), held)
    });
    idlest
}

fn combinations(total: usize, chosen: usize) -> usize {
    let chosen = chosen.min(total.saturating_sub(chosen));
    (1..=chosen).fold(1, |ways, step| ways * (total + 1 - step) / step)
}
