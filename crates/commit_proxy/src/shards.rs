use std::{cell::RefCell, collections::BTreeSet, rc::Rc};

use bytes::Bytes;
use crustacean_core::{error::ErrorCode, interval::Interval, key::KeyRange, tag::Tag};
use crustacean_runtime::fault::Fault;

use crate::{
    fields::{Fields, Protocol},
    regions::{Region, Regions},
    server::{Renown, Roster, Server, Servers},
    system::DATABASE_END,
    uid::Uid,
    world::World,
};

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Holders {
    pub sources: Vec<Uid>,
    pub destinations: Vec<Uid>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HolderTags {
    pub sources: Vec<Tag>,
    pub destinations: Vec<Tag>,
}

impl Holders {
    pub fn decode<'r>(
        value: &[u8],
        roster: impl FnOnce() -> &'r Roster,
    ) -> Result<Self, HolderTags> {
        match value.is_empty() {
            true => Ok(Self::default()),
            false => Self::decode_fields(Fields::versioned(value), roster),
        }
    }

    fn decode_fields<'r>(
        mut fields: Fields,
        roster: impl FnOnce() -> &'r Roster,
    ) -> Result<Self, HolderTags> {
        let tagged = Protocol::TAGGED_SHARDS..Protocol::IDENTIFIED_SHARDS;
        match tagged.contains(&fields.protocol()) {
            false => Ok(Self {
                sources: fields.list(),
                destinations: fields.list(),
            }),
            true => HolderTags {
                sources: fields.list(),
                destinations: fields.list(),
            }
            .owners(roster()),
        }
    }
}

impl HolderTags {
    fn owners(self, roster: &Roster) -> Result<Holders, Self> {
        let owners = |tags: &[Tag]| {
            let servers: BTreeSet<Uid> = tags
                .iter()
                .filter_map(|tag| roster.get(tag))
                .copied()
                .collect();
            Some(Vec::from_iter(servers)).filter(|servers| servers.len() == tags.len())
        };
        match (owners(&self.sources), owners(&self.destinations)) {
            (Some(sources), Some(destinations)) => Ok(Holders {
                sources,
                destinations,
            }),
            _ => Err(self),
        }
    }
}

pub trait Placement {
    fn assign(&mut self, begin: &[u8], holders: Holders) -> Result<(), ErrorCode>;
    fn merge(&mut self, range: &KeyRange);
    fn tags_within(&self, interval: Interval) -> BTreeSet<Tag>;
    fn retag(&mut self, server: Uid, tag: Tag) -> Result<(), ErrorCode>;
    fn relist(&mut self, server: Uid, listing: &[u8]) -> Result<(), ErrorCode>;
    fn forget(&mut self, server: Uid);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Tagging(u64);

struct Labels {
    tagging: Tagging,
    tags: Rc<[Tag]>,
}

pub struct Team<C> {
    pub sources: Vec<Rc<Server<C>>>,
    pub destinations: Vec<Rc<Server<C>>>,
    labels: RefCell<Labels>,
}

impl<C: Clone> Team<C> {
    fn new(
        sources: Vec<Rc<Server<C>>>,
        destinations: Vec<Rc<Server<C>>>,
        tagging: Tagging,
    ) -> Self {
        let tags = Self::label(&sources, &destinations);
        Self {
            sources,
            destinations,
            labels: RefCell::new(Labels { tagging, tags }),
        }
    }

    fn label(sources: &[Rc<Server<C>>], destinations: &[Rc<Server<C>>]) -> Rc<[Tag]> {
        let tags: BTreeSet<Tag> = sources
            .iter()
            .chain(destinations)
            .map(|server| server.tag())
            .collect();
        tags.into_iter().collect()
    }

    fn tags(&self, tagging: Tagging) -> Rc<[Tag]> {
        let mut labels = self.labels.borrow_mut();
        if labels.tagging != tagging {
            *labels = Labels {
                tagging,
                tags: Self::label(&self.sources, &self.destinations),
            };
        }
        labels.tags.clone()
    }
}

pub struct Shards<W: World> {
    pub servers: Servers<W>,
    teams: Regions<Rc<Team<W::Contact>>>,
    tagging: Tagging,
}

impl<W: World> Shards<W> {
    pub fn new(world: W) -> Self {
        let tagging = Tagging(0);
        Self {
            servers: Servers::new(world),
            teams: Regions::everywhere(Rc::new(Team::new(Vec::new(), Vec::new(), tagging))),
            tagging,
        }
    }

    pub fn tags_at(&self, key: &[u8]) -> Rc<[Tag]> {
        self.teams.at(key).tags(self.tagging)
    }

    pub fn between(
        &self,
        begin: &[u8],
        end: &[u8],
    ) -> impl DoubleEndedIterator<Item = Region<'_, Rc<Team<W::Contact>>>> {
        self.teams.between(begin, end)
    }

    pub fn at(&self, key: &[u8]) -> Region<'_, Rc<Team<W::Contact>>> {
        self.teams.containing(key)
    }

    pub fn before(&self, key: &[u8]) -> Region<'_, Rc<Team<W::Contact>>> {
        self.teams.before(key)
    }

    fn servers_of(&mut self, ids: &[Uid]) -> Result<Vec<Rc<Server<W::Contact>>>, ErrorCode> {
        ids.iter()
            .map(|id| {
                let server = self.servers.require(*id)?;
                Some(server)
                    .filter(|server| server.tag() != Tag::INVALID)
                    .ok_or_else(|| Fault::violated("a server of a team has a valid tag").code)
            })
            .collect()
    }
}

impl<W: World> Placement for Shards<W> {
    fn assign(&mut self, begin: &[u8], holders: Holders) -> Result<(), ErrorCode> {
        if begin != DATABASE_END {
            let sources = self.servers_of(&holders.sources)?;
            let destinations = self.servers_of(&holders.destinations)?;
            let team = Rc::new(Team::new(sources, destinations, self.tagging));
            self.teams.start(Bytes::copy_from_slice(begin), team);
        }
        Ok(())
    }

    fn merge(&mut self, range: &KeyRange) {
        let team = match range.begin().is_empty() {
            true => Rc::new(Team::new(Vec::new(), Vec::new(), self.tagging)),
            false => self.teams.before(range.begin()).value.clone(),
        };
        self.teams.insert(range, team);
    }

    fn tags_within(&self, interval: Interval) -> BTreeSet<Tag> {
        self.teams
            .within(interval)
            .flat_map(|team| team.tags(self.tagging).to_vec())
            .collect()
    }

    fn retag(&mut self, server: Uid, tag: Tag) -> Result<(), ErrorCode> {
        match self.servers.retag(server, tag)? {
            Renown::New => {}
            Renown::Known => self.tagging = Tagging(self.tagging.0 + 1),
        }
        Ok(())
    }

    fn relist(&mut self, server: Uid, listing: &[u8]) -> Result<(), ErrorCode> {
        self.servers.relist(server, listing)
    }

    fn forget(&mut self, server: Uid) {
        self.servers.forget(server);
    }
}
