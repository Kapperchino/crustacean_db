use std::collections::BTreeSet;

use crate::{
    figures::{Metrics, Space},
    locality::ZONE,
    roster::{Configuration, Goals, Pause, Roster, ServerId, Standing},
};

#[repr(i32)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Need {
    Usual,
    Relief,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BuildPlan {
    pub healthy_servers: usize,
    pub zones: usize,
    pub desired: i64,
    pub most: i64,
    pub healthy_teams: usize,
    pub usable_teams: usize,
    pub wiggling_teams: usize,
    pub wanted: i64,
    pub need: Need,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Loads {
    pub total: f64,
    pub average: f64,
    pub least: f64,
    pub servers: usize,
    pub light: usize,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Balance {
    Unmeasured(ServerId),
    Idle(Loads),
    Loaded(Loads),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Room {
    Everywhere,
    Unmeasured(ServerId),
    Lacking(ServerId),
}

pub struct Upkeep<'a>(pub &'a Roster);

impl Upkeep<'_> {
    pub fn plan(&self, goals: &Goals, relief: i64, wiggling: i32) -> BuildPlan {
        let healthy = || {
            let servers = self.0.servers().values();
            servers.filter(|server| server.standing == Standing::Healthy)
        };
        let usable = || {
            let teams = self.0.teams();
            teams.filter(|team| team.condition.configuration() == Configuration::Right)
        };
        let zones: BTreeSet<_> = healthy().map(|it| it.locality.get(ZONE)).collect();
        let healthy_servers = healthy().count();
        let desired = (goals.desired_per_server * healthy_servers) as i64;
        let most = (goals.most_per_server * healthy_servers) as i64;
        let healthy_teams = usable()
            .filter(|team| team.condition.standing() == Standing::Healthy)
            .count();
        let usable_teams = usable().count();
        let missing = (desired - healthy_teams as i64).min(most - usable_teams as i64);
        let need = match (healthy_teams, missing, relief) {
            (0, ..=0, 1..) => Need::Relief,
            _ => Need::Usual,
        };
        BuildPlan {
            healthy_servers,
            zones: zones.len(),
            desired,
            most,
            healthy_teams,
            usable_teams,
            wiggling_teams: self
                .0
                .teams()
                .filter(|it| it.condition.priority() == wiggling)
                .count(),
            wanted: match need {
                Need::Usual => missing.max(0),
                Need::Relief => relief,
            },
            need,
        }
    }

    pub fn first_exposed(&self, excluded: &[ServerId], replicas: usize) -> Option<usize> {
        let excluded: BTreeSet<_> = excluded.iter().collect();
        self.0.teams().position(|team| {
            let left = team.servers.iter().filter(|id| !excluded.contains(id));
            left.count() < replicas
        })
    }

    pub fn balance(&self, small: i64, lightest: f64) -> Balance {
        match self.healthy_metrics() {
            Err(id) => Balance::Unmeasured(id),
            Ok(metrics) => {
                let loads = || metrics.iter().map(|metrics| metrics.load as f64);
                let total: f64 = loads().sum();
                let average = total / metrics.len() as f64;
                let loads = Loads {
                    total,
                    average,
                    least: loads().fold(f64::MAX, f64::min),
                    servers: metrics.len(),
                    light: loads().filter(|load| load / average < lightest).count(),
                };
                match total == 0.0 || average < small as f64 {
                    true => Balance::Idle(loads),
                    false => Balance::Loaded(loads),
                }
            }
        }
    }

    pub fn room(&self, ratio: f64) -> Room {
        let judged = self.0.servers().iter().map(|(id, server)| {
            let metrics = server.figures.metrics;
            let metrics = metrics.filter(|_| server.standing == Standing::Healthy);
            match metrics.map(|metrics| Space::of(&metrics).ratio() >= ratio) {
                None => Room::Unmeasured(*id),
                Some(false) => Room::Lacking(*id),
                Some(true) => Room::Everywhere,
            }
        });
        judged
            .into_iter()
            .find(|room| *room != Room::Everywhere)
            .unwrap_or(Room::Everywhere)
    }

    fn healthy_metrics(&self) -> Result<Vec<Metrics>, ServerId> {
        let servers = self.0.servers().iter();
        servers
            .map(|(id, server)| {
                let metrics = server.figures.metrics;
                let healthy = metrics.filter(|_| server.standing == Standing::Healthy);
                healthy.ok_or(*id)
            })
            .collect()
    }
}

#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct Strain {
    pub relocations: i32,
    pub healthy_teams: i32,
    pub stuck: i32,
    pub teams: i32,
}

#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct Tolerance {
    pub relocations: i32,
    pub stuck: i32,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Caution {
    pub reserve: i32,
    pub penalty: i32,
}

impl Caution {
    pub fn judge(&mut self, strain: Strain, tolerance: Tolerance, current: Pause) -> Pause {
        let scarce = strain.healthy_teams <= self.reserve;
        let calm = strain.relocations < tolerance.relocations;
        let pause = match calm && !scarce && strain.stuck <= tolerance.stuck {
            true => Pause::Running,
            false => Pause::Paused,
        };
        let ailing = scarce || strain.stuck > tolerance.relocations;
        if let (Pause::Paused, Pause::Running, true) = (pause, current, ailing) {
            self.reserve = strain.teams.min(self.reserve + self.penalty);
            self.penalty = strain.teams.min(self.penalty * 2);
        }
        pause
    }
}
