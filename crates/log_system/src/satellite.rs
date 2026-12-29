use std::collections::BTreeSet;

use crustacean_core::tag::Tag;
use crustacean_runtime::{
    event::{Event, Severity},
    host::{Host, Setting},
};
use itertools::Itertools;

use crate::{
    policy::Policy,
    roster::{Attributes, Draw, Roster},
};

#[derive(Clone, Copy, Debug)]
pub struct TagCounts {
    pub routers: usize,
    pub old_routers: usize,
    pub transaction_state: usize,
    pub old_transaction_state: usize,
}

impl TagCounts {
    fn teams(&self) -> usize {
        let Self {
            routers,
            old_routers,
            transaction_state,
            old_transaction_state,
        } = *self;
        1 + routers
            .max(old_routers)
            .max(transaction_state)
            .max(old_transaction_state)
    }

    fn filling_order(&self) -> impl Iterator<Item = usize> + use<> {
        (1..=self.routers)
            .chain([0])
            .chain(self.routers + 1..self.teams())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Usage {
    uses: usize,
    server: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Spread {
    pub least: usize,
    pub most: usize,
}

impl Spread {
    fn of(uses: &[usize], teams: usize) -> Self {
        Self {
            least: uses.iter().copied().fold(teams, usize::min),
            most: uses.iter().copied().fold(0, usize::max),
        }
    }

    fn is_even(self) -> bool {
        self.most <= self.least + 1
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Zones {
    Distinct,
    Repeated,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Variety {
    pub zones: Zones,
    pub datacenters: usize,
}

impl Variety {
    pub fn before_a_repeated_zone(servers: &[Attributes]) -> Self {
        let distinct: Vec<&Attributes> = servers
            .iter()
            .scan(BTreeSet::new(), |zones, server| {
                zones.insert(server.get(Attributes::ZONE)).then_some(server)
            })
            .collect();
        let datacenters = distinct
            .iter()
            .map(|server| server.get(Attributes::DATACENTER));
        Self {
            zones: match distinct.len() == servers.len() {
                true => Zones::Distinct,
                false => Zones::Repeated,
            },
            datacenters: datacenters.unique().count(),
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SatelliteTeams(Vec<Vec<usize>>);

impl From<Vec<Vec<usize>>> for SatelliteTeams {
    fn from(teams: Vec<Vec<usize>>) -> Self {
        Self(teams)
    }
}

impl SatelliteTeams {
    pub fn balanced(
        policy: &Policy,
        servers: &[Attributes],
        tags: TagCounts,
        draw: &mut Draw,
    ) -> Self {
        let mut ranking: BTreeSet<Usage> = (0..servers.len())
            .map(|server| Usage { uses: 0, server })
            .collect();
        let mut leading = vec![0; servers.len()];
        let mut teams = vec![Vec::new(); tags.teams()];
        tags.filling_order().for_each(|slot| {
            let team = lightest_team(policy, servers, &ranking, draw);
            let team = led_by_least_leading(team, &leading);
            leading[team[0].server] += 1;
            team.iter().for_each(|member| {
                ranking.remove(member);
                ranking.insert(Usage {
                    uses: member.uses + 1,
                    ..*member
                });
            });
            teams[slot] = team.iter().map(|member| member.server).collect();
        });
        Self(teams)
    }

    pub fn for_tag(&self, tag: Tag) -> &[usize] {
        match tag {
            Tag::TRANSACTION_STATE => &self.0[0],
            _ => &self.0[usize::from(tag.id) + 1],
        }
    }

    pub fn iter(&self) -> impl Iterator<Item = &[usize]> {
        self.0.iter().map(Vec::as_slice)
    }

    pub fn leading(&self, servers: usize) -> Spread {
        self.spread(servers, self.0.iter().map(|team| team[0]))
    }

    pub fn serving(&self, servers: usize) -> Spread {
        self.spread(servers, self.0.iter().flatten().copied())
    }

    fn spread(&self, servers: usize, uses: impl Iterator<Item = usize>) -> Spread {
        let counts = uses.fold(vec![0; servers], |mut counts, server| {
            counts[server] += 1;
            counts
        });
        Spread::of(&counts, self.0.len())
    }

    pub fn report_balance(&self, servers: &[Attributes], host: &impl Host) {
        let (serving, leading) = (self.serving(servers.len()), self.leading(servers.len()));
        let Variety { zones, datacenters } = Variety::before_a_repeated_zone(servers);
        let even = serving.is_even() && leading.is_even();
        let severity = match (even, host.setting(), zones, datacenters) {
            (true, ..) => Severity::Info,
            (false, Setting::Simulated, Zones::Distinct, 0 | 1) => Severity::Error,
            (false, ..) => Severity::Alarm,
        };
        host.report(
            Event::new(severity, c"CheckSatelliteTagLocations")
                .detail(c"MinUsed", serving.least)
                .detail(c"MaxUsed", serving.most)
                .detail(c"MinUsedBest", leading.least)
                .detail(c"MaxUsedBest", leading.most)
                .detail(c"DuplicateZones", i64::from(zones == Zones::Repeated))
                .detail(c"NumOfDCs", datacenters),
        );
    }
}

impl FromIterator<Vec<usize>> for SatelliteTeams {
    fn from_iter<I: IntoIterator<Item = Vec<usize>>>(teams: I) -> Self {
        Self(teams.into_iter().collect())
    }
}

fn lightest_team(
    policy: &Policy,
    servers: &[Attributes],
    ranking: &BTreeSet<Usage>,
    draw: &mut Draw,
) -> Vec<Usage> {
    let mut roster = Roster::new(policy.clone(), []);
    let mut admitted = Vec::new();
    ranking
        .iter()
        .find_map(|usage| {
            roster.admit(&servers[usage.server]);
            admitted.push(*usage);
            let missing = roster.missing(&[0], draw)?;
            Some(
                [0].into_iter()
                    .chain(missing)
                    .map(|entry| admitted[entry])
                    .collect(),
            )
        })
        .expect("the satellite logs can satisfy their policy")
}

fn led_by_least_leading(mut team: Vec<Usage>, leading: &[usize]) -> Vec<Usage> {
    (1..team.len()).for_each(|candidate| {
        if leading[team[candidate].server] < leading[team[0].server] {
            team.swap(0, candidate);
        }
    });
    team
}
