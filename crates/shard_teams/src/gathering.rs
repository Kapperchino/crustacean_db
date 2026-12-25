use std::collections::{BTreeMap, BTreeSet};

use crustacean_runtime::host::Host;

use crate::{
    placement::Atlas,
    roster::{Goals, Roster, ServerId, Standing},
};

#[derive(Clone, Debug)]
pub struct LargeTeam {
    pub servers: Vec<ServerId>,
    pub standing: Standing,
    pub shards: usize,
}

#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct Limits {
    pub team_size: usize,
    pub shards: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Placement {
    Satisfied,
    Violated,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Gathering {
    Crowded(usize),
    TooFew {
        servers: usize,
        placement: Placement,
    },
    Gathered(BTreeSet<ServerId>),
}

#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct Burden {
    healthy_shards: usize,
    unhealthy_shards: usize,
    load: i64,
}

pub struct Gatherer<'a, H> {
    pub roster: &'a mut Roster,
    pub goals: &'a Goals,
    pub host: &'a H,
}

impl<H: Host> Gatherer<'_, H> {
    pub fn gather(&mut self, limits: Limits, teams: &[LargeTeam]) -> Gathering {
        let shards = teams.iter().map(|team| team.shards).sum();
        match shards >= limits.shards {
            true => Gathering::Crowded(shards),
            false => self.enlist(limits.team_size, &self.volunteers(teams)),
        }
    }

    fn volunteers(&self, teams: &[LargeTeam]) -> Vec<ServerId> {
        let healthy = self.roster.servers().iter();
        let healthy = healthy.filter(|(_, server)| server.standing == Standing::Healthy);
        let mut burdens: BTreeMap<ServerId, Burden> = healthy
            .map(|(id, server)| {
                let burden = Burden {
                    healthy_shards: 0,
                    unhealthy_shards: 0,
                    load: server.figures.metrics.map_or(i64::MAX, |it| it.load),
                };
                (*id, burden)
            })
            .collect();
        for team in teams {
            for id in &team.servers {
                if let Some(burden) = burdens.get_mut(id) {
                    match team.standing {
                        Standing::Healthy => burden.healthy_shards += team.shards,
                        Standing::Unhealthy => burden.unhealthy_shards += team.shards,
                    }
                }
            }
        }
        let mut volunteers: Vec<_> = burdens.into_iter().map(|(id, it)| (it, id)).collect();
        volunteers.sort();
        volunteers.into_iter().map(|(_, id)| id).collect()
    }

    fn enlist(&mut self, team_size: usize, volunteers: &[ServerId]) -> Gathering {
        let mut count = team_size.min(volunteers.len());
        while count < volunteers.len()
            && self.placement(&volunteers[..count]) == Placement::Violated
        {
            count += 1;
        }
        let enlisted = &volunteers[..count];
        let large = count > self.goals.team_size;
        match large && self.placement(enlisted) == Placement::Satisfied {
            false => Gathering::TooFew {
                servers: count,
                placement: self.placement(enlisted),
            },
            true if count > team_size => {
                Gathering::Gathered(self.condense(team_size, enlisted, volunteers))
            }
            true => Gathering::Gathered(enlisted.iter().copied().collect()),
        }
    }

    fn condense(
        &self,
        team_size: usize,
        enlisted: &[ServerId],
        volunteers: &[ServerId],
    ) -> BTreeSet<ServerId> {
        let mut atlas = Atlas::default();
        for id in enlisted {
            atlas.add(&self.roster.server(*id).locality);
        }
        let core = atlas.select(&self.goals.policy, self.host, &[]);
        let core = core.expect("the enlisted servers satisfy the policy");
        assert_eq!(core.len(), self.goals.team_size);
        let mut servers: BTreeSet<_> = core.iter().map(|entry| enlisted[entry.0]).collect();
        for id in volunteers {
            if servers.len() < team_size {
                servers.insert(*id);
            }
        }
        servers
    }

    fn placement(&mut self, servers: &[ServerId]) -> Placement {
        match self.roster.satisfies(self.goals, self.host, servers) {
            true => Placement::Satisfied,
            false => Placement::Violated,
        }
    }
}
