use std::{cell::RefCell, rc::Rc};

use crustacean_core::key::KeyRange;
use crustacean_runtime::{
    event::{Event, Severity},
    host::Host,
};
use crustacean_shard_movement::team::Team;
use crustacean_shard_teams::{
    gathering::{Gatherer, Gathering, LargeTeam, Limits, Placement},
    roster::{ServerId, Standing},
    steering::{Exposure, Rampart, dismiss_abandoned},
    tracker::Answer,
};

use super::{collection::Collection, squad::Squad};
use crate::voice::Voice;

struct Exposed {
    keys: KeyRange,
    moving: Answer,
    replicas: i32,
}

pub struct Wall {
    collection: Rc<Collection>,
    exposed: RefCell<Vec<Exposed>>,
}

impl Wall {
    pub fn new(collection: &Rc<Collection>) -> Self {
        Self {
            collection: collection.clone(),
            exposed: RefCell::default(),
        }
    }

    fn shards(&self, squad: &Squad) -> usize {
        let team = Team::assembled(&squad.moved_ids(), self.collection.ground());
        self.collection.ownership.borrow().shard_count(&team)
    }

    fn healthy(&self) -> Vec<ServerId> {
        let residents = self.collection.residents.borrow();
        let healthy = residents.values();
        let healthy = healthy.filter(|resident| resident.standing() == Standing::Healthy);
        healthy.map(|resident| resident.id).collect()
    }

    pub fn gather(&self, size: i32) -> Option<Rc<Squad>> {
        let collection = &self.collection;
        dismiss_abandoned(self);
        let known: Vec<LargeTeam> = {
            let giants = collection.giants.borrow();
            let known = giants.iter().map(|squad| LargeTeam {
                servers: squad.servers.to_vec(),
                standing: squad.condition.standing(),
                shards: self.shards(squad),
            });
            known.collect()
        };
        let limits = Limits {
            team_size: size as usize,
            shards: collection.settings.realm.shards_on_large_teams.max(0) as usize,
        };
        let gathering = Gatherer {
            roster: &mut collection.roster.borrow_mut(),
            goals: &collection.charter.goals(),
            host: &collection.voice,
        }
        .gather(limits, &known);
        let refused = |event: Event| {
            collection.voice.report(event.once_per_second());
            None
        };
        match gathering {
            Gathering::Crowded(shards) => refused(
                Event::new(Severity::Alarm, c"TooManyShardsOnLargeTeams")
                    .detail(c"TeamCount", known.len())
                    .detail(c"ShardCount", shards),
            ),
            Gathering::TooFew { servers, placement } => refused(
                Event::new(Severity::Alarm, c"TooFewServersForLargeTeam")
                    .detail(c"TeamSize", servers)
                    .detail(c"Desired", i64::from(size))
                    .detail(
                        c"SatisfiesPolicy",
                        Answer::from(placement == Placement::Satisfied),
                    ),
            ),
            Gathering::Gathered(members) => {
                let members: Vec<ServerId> = members.into_iter().collect();
                Some(collection.large_team(&members))
            }
        }
    }
}

impl Rampart for Wall {
    type Host = Voice;

    fn host(&self) -> &Voice {
        &self.collection.voice
    }

    fn delay(&self) -> f64 {
        self.collection.settings.delays.wrong_replicas
    }

    fn most_checked(&self) -> i32 {
        self.collection.settings.cleaned_large_teams
    }

    fn large_teams(&self) -> usize {
        self.collection.giants.borrow().len()
    }

    fn is_abandoned(&self, team: usize) -> Answer {
        let squad = self.collection.giants.borrow()[team].clone();
        Answer::from(self.shards(&squad) == 0)
    }

    fn dismiss(&self, team: usize) {
        let squad = self.collection.giants.borrow_mut().swap_remove(team);
        squad.dismiss();
    }

    fn largest_team(&self) -> i32 {
        let healthy = self.healthy();
        match self.collection.satisfies(&healthy) {
            Answer::Yes => healthy.len() as i32,
            Answer::No => -1,
        }
    }

    fn expose(&self, limit: usize) -> usize {
        let short = self.collection.short.borrow();
        let ownership = self.collection.ownership.borrow();
        let ground = self.collection.ground();
        let short = short
            .segments()
            .filter(|segment| *segment.value == Answer::Yes);
        let ranges: Vec<KeyRange> = short.map(|segment| segment.range()).collect();
        let shards = ranges.iter().flat_map(|keys| ownership.intersecting(keys));
        let exposed = shards.take(limit).map(|shard| {
            let mut owners = shard.value.owners.iter();
            let own = owners.rfind(|team| team.side() == ground);
            Exposed {
                keys: shard.range(),
                moving: Answer::from(!shard.value.previous.is_empty()),
                replicas: own.map_or(0, |team| team.servers().len() as i32),
            }
        });
        let exposed: Vec<Exposed> = exposed.collect();
        let found = exposed.len();
        self.exposed.replace(exposed);
        found
    }

    fn exposure(&self, shard: usize) -> Exposure {
        let exposed = &self.exposed.borrow()[shard];
        Exposure {
            moving: exposed.moving,
            replicas: exposed.replicas,
            wanted: self.collection.wanted_replicas(&exposed.keys),
        }
    }

    fn relocate(&self, shard: usize) {
        let keys = self.exposed.borrow()[shard].keys.clone();
        let settings = &self.collection.settings;
        self.collection
            .orders
            .put(settings.ranking.repair(keys, settings.priorities.unhealthy));
    }

    fn cover(&self, shard: usize) {
        let keys = self.exposed.borrow()[shard].keys.clone();
        self.collection.short.borrow_mut().assign(&keys, Answer::No);
    }
}
