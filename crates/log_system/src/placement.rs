use crustacean_core::tag::{Locality, Tag};
use itertools::Itertools;

use crate::{
    policy::Policy,
    roster::{Attributes, Draw, Roster},
    satellite::SatelliteTeams,
};

#[derive(Clone, Debug)]
pub enum Realm {
    Satellite(SatelliteTeams),
    Everywhere,
    Region(Locality),
}

impl Realm {
    pub fn new(locality: Locality, teams: SatelliteTeams) -> Self {
        match locality {
            Locality::SATELLITE => Self::Satellite(teams),
            Locality::SPECIAL => Self::Everywhere,
            region => Self::Region(region),
        }
    }

    fn holds(&self, tag: Tag) -> bool {
        match self {
            Self::Satellite(_) => {
                matches!(
                    tag.locality,
                    Locality::TRANSACTION_STATE | Locality::LOG_ROUTER
                ) || tag == Tag::TRANSACTION_STATE
            }
            Self::Everywhere => true,
            Self::Region(region) => tag.locality == *region || tag.locality.0 < 0,
        }
    }
}

#[derive(Debug)]
pub struct Placement {
    realm: Realm,
    roster: Roster,
}

impl Placement {
    pub fn new<'a>(
        realm: Realm,
        policy: Policy,
        servers: impl IntoIterator<Item = &'a Attributes>,
    ) -> Self {
        Self {
            realm,
            roster: Roster::new(policy, servers),
        }
    }

    pub fn roster(&self) -> &Roster {
        &self.roster
    }

    pub fn preferred(&self, tag: Tag) -> usize {
        match &self.realm {
            Realm::Satellite(teams) => teams.for_tag(tag)[0],
            Realm::Everywhere | Realm::Region(_) => self.home(tag),
        }
    }

    pub fn servers_for(
        &mut self,
        tags: impl IntoIterator<Item = Tag>,
        draw: &mut Draw,
    ) -> Vec<usize> {
        let held_tags = tags.into_iter().filter(|tag| self.realm.holds(*tag));
        match &self.realm {
            Realm::Satellite(teams) => held_tags
                .flat_map(|tag| teams.for_tag(tag).iter().copied())
                .sorted_unstable()
                .dedup()
                .collect(),
            Realm::Everywhere | Realm::Region(_) => {
                let preferred = held_tags
                    .map(|tag| self.home(tag))
                    .sorted_unstable()
                    .dedup()
                    .collect();
                self.replicated(preferred, draw)
            }
        }
    }

    pub fn is_enough(&mut self, servers: &[usize], draw: &mut Draw) -> bool {
        self.missing(servers, draw).is_empty()
    }

    fn home(&self, tag: Tag) -> usize {
        let number = match tag {
            Tag::TRANSACTION_STATE => usize::MAX,
            _ => usize::from(tag.id),
        };
        number % self.roster.len()
    }

    fn replicated(&mut self, mut servers: Vec<usize>, draw: &mut Draw) -> Vec<usize> {
        let missing = self.missing(&servers, draw);
        servers.extend(missing);
        servers
    }

    fn missing(&mut self, held: &[usize], draw: &mut Draw) -> Vec<usize> {
        self.roster
            .missing(held, draw)
            .expect("the log servers can satisfy their policy")
    }
}
