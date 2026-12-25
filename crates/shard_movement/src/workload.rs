use std::collections::BTreeMap;

use crate::{
    identity::Id,
    relocation::Relocation,
    tuning::Tuning,
    urgency::{Motive, Priorities, Urgency},
};

const FULL: i32 = 10_000;
const LEVELS: usize = 10;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Busyness([i32; LEVELS]);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BusynessFlaw {
    Ascending { level: usize, value: i32, next: i32 },
    Negative { level: usize, value: i32 },
}

impl Busyness {
    pub fn has_room(&self, urgency: Urgency, work: i32) -> bool {
        self.0[urgency.level()] <= FULL - work
    }

    pub fn shift(&mut self, urgency: Urgency, work: i32) {
        self.0[..=urgency.level()]
            .iter_mut()
            .for_each(|level| *level += work);
    }

    pub fn is_idle(&self) -> bool {
        self.0.iter().all(|level| *level == 0)
    }

    pub fn flaws(&self) -> impl Iterator<Item = BusynessFlaw> {
        self.0.windows(2).enumerate().flat_map(|(level, pair)| {
            let (value, next) = (pair[0], pair[1]);
            [
                (value < next).then_some(BusynessFlaw::Ascending { level, value, next }),
                (value < 0).then_some(BusynessFlaw::Negative { level, value }),
            ]
            .into_iter()
            .flatten()
        })
    }
}

#[derive(Clone, Debug, Default)]
pub struct Workload(BTreeMap<Id, Busyness>);

impl Workload {
    pub fn of(&self, server: Id) -> Busyness {
        self.0.get(&server).copied().unwrap_or_default()
    }

    pub fn knows(&self, server: Id) -> bool {
        self.0.contains_key(&server)
    }

    pub fn shift(&mut self, servers: &[Id], urgency: Urgency, work: i32) {
        servers
            .iter()
            .for_each(|server| self.0.entry(*server).or_default().shift(urgency, work));
    }

    pub fn ledgers(&self) -> impl Iterator<Item = &Busyness> {
        self.0.values()
    }
}

#[derive(Clone, Debug)]
pub struct Effort {
    pub cramped_source: i32,
    pub pair_source: i32,
    pub wiggling_source: i32,
    pub merging_source: i32,
    pub full_source: i32,
    pub destination: Option<i32>,
    pub spare_servers: SpareServers,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SpareServers {
    BeyondRegion(usize),
    BeyondTeam(usize),
}

impl SpareServers {
    fn needed(self, sources: usize) -> usize {
        match self {
            Self::BeyondRegion(spare) => sources.min(spare + 1),
            Self::BeyondTeam(team) => (sources + 1).saturating_sub(team).max(1),
        }
    }
}

fn shared(work: i32, moves: f64) -> i32 {
    (f64::from(work) / moves) as i32
}

impl Effort {
    pub fn new(tuning: &Tuning) -> Self {
        let (team, region) = (tuning.team_size, tuning.region_team_size);
        assert!(team >= region, "a team spans whole regions");
        Self {
            cramped_source: shared(FULL, tuning.moves_per_source),
            pair_source: shared(FULL / 2, tuning.moves_per_source),
            wiggling_source: shared(FULL, tuning.wiggles_per_source),
            merging_source: shared(FULL, tuning.merges_per_team),
            full_source: shared(FULL / region, tuning.moves_per_source),
            destination: (tuning.moves_per_destination > 0.0)
                .then(|| shared(FULL, tuning.moves_per_destination)),
            spare_servers: match tuning.total_needed_servers.is_on() {
                true => SpareServers::BeyondTeam(team as usize),
                false => SpareServers::BeyondRegion((team - region) as usize),
            },
        }
    }

    pub fn of_source(&self, relocation: &Relocation, priorities: &Priorities) -> i32 {
        match (
            priorities.motive(relocation.claims.health),
            priorities.motive(relocation.urgency),
        ) {
            (Some(Motive::TeamOneLeft | Motive::TeamNoneLeft), _) => self.cramped_source,
            (Some(Motive::TeamTwoLeft), _) => self.pair_source,
            (Some(Motive::PerpetualWiggle), _) => self.wiggling_source,
            (_, Some(Motive::MergeShard)) => self.merging_source,
            _ => self.full_source,
        }
    }
}

#[derive(Debug, Default)]
pub struct Labour {
    pub sources: Workload,
    pub destinations: Workload,
}

impl Labour {
    pub fn can_leave(
        &self,
        relocation: &Relocation,
        work: i32,
        spare: SpareServers,
        superseded: &[Relocation],
    ) -> bool {
        assert_eq!(relocation.work, 0, "a queued relocation has no work");
        assert!(
            !relocation.sources.is_empty(),
            "a queued relocation has sources"
        );
        let ready = relocation
            .sources
            .iter()
            .filter(|server| {
                superseded
                    .iter()
                    .filter(|other| other.sources.contains(server))
                    .fold(self.sources.of(**server), |mut busyness, other| {
                        busyness.shift(other.urgency, -other.work);
                        busyness
                    })
                    .has_room(relocation.urgency, work)
            })
            .count();
        relocation.reads_from_archive() || ready >= spare.needed(relocation.sources.len())
    }

    pub fn can_arrive(&self, servers: &[Id], urgency: Urgency, effort: &Effort) -> bool {
        effort.destination.is_none_or(|work| {
            servers
                .iter()
                .all(|server| self.destinations.of(*server).has_room(urgency, work))
        })
    }

    pub fn depart(&mut self, relocation: &mut Relocation, work: i32) {
        relocation.work = work;
        self.sources
            .shift(&relocation.sources, relocation.urgency, work);
    }

    pub fn approach(&mut self, relocation: &mut Relocation, servers: Vec<Id>, effort: &Effort) {
        assert!(
            relocation.destinations.is_empty(),
            "a relocation has one destination at a time"
        );
        relocation.destinations = servers;
        self.destinations.shift(
            &relocation.destinations,
            relocation.urgency,
            effort.destination.unwrap_or_default(),
        );
    }

    pub fn retreat(&mut self, relocation: &Relocation, effort: &Effort) {
        self.destinations.shift(
            &relocation.destinations,
            relocation.urgency,
            -effort.destination.unwrap_or_default(),
        );
    }

    pub fn finish(&mut self, relocation: &Relocation, effort: &Effort) {
        assert!(relocation.work > 0, "a launched relocation has work");
        self.sources
            .shift(&relocation.sources, relocation.urgency, -relocation.work);
        self.retreat(relocation, effort);
    }
}
