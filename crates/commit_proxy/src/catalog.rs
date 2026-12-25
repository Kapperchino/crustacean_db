use std::{
    collections::{HashMap, HashSet},
    rc::Rc,
};

use bytes::Bytes;
use crustacean_core::tag::Tag;

use crate::{
    backups::Backups,
    change::{Change, Touched},
    fields::Fields,
    regions::{Region, Regions},
    server::Server,
    shards::{Placement, Shards, Team},
    tenants::Tenants,
    uid::Uid,
    world::World,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Caching {
    Uncached,
    Cached,
}

impl Caching {
    pub fn decode(servers: &[u8]) -> Self {
        let servers = match servers.is_empty() {
            true => 0,
            false => Fields::versioned(servers).count(),
        };
        match servers {
            0 => Self::Uncached,
            _ => Self::Cached,
        }
    }

    fn tag(self) -> Option<Tag> {
        match self {
            Self::Uncached => None,
            Self::Cached => Some(Tag::CACHE),
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub enum Search<'a> {
    Containing(&'a [u8]),
    Before(&'a [u8]),
    Upwards {
        begin: &'a [u8],
        end: &'a [u8],
        limit: usize,
    },
    Downwards {
        begin: &'a [u8],
        end: &'a [u8],
        limit: usize,
    },
}

pub struct Host<C> {
    pub contact: C,
    pub tag: Tag,
    pub twin: Option<C>,
}

pub struct Location<C> {
    pub begin: Bytes,
    pub end: Bytes,
    pub hosts: Vec<Host<C>>,
}

pub struct Catalog<W: World> {
    pub shards: Shards<W>,
    pub cached: Regions<Caching>,
    pub backups: Backups,
    pub tenants: Tenants,
    pub twins: HashMap<Uid, W::Contact>,
}

impl<W: World> Catalog<W> {
    pub fn new(world: W) -> Self {
        Self {
            shards: Shards::new(world),
            cached: Regions::everywhere(Caching::Uncached),
            backups: Backups::default(),
            tenants: Tenants::default(),
            twins: HashMap::new(),
        }
    }

    pub fn audience(&self, change: Change) -> Vec<Tag> {
        match change.touched() {
            Touched::Key(key) => {
                let tags = self.shards.tags_at(key);
                let cache = self.cached.at(key).tag();
                tags.iter().copied().chain(cache).collect()
            }
            Touched::Keys(interval) => {
                let tags = self.shards.tags_within(interval);
                let cache = self
                    .cached
                    .within(interval)
                    .find_map(|caching| caching.tag());
                tags.into_iter().chain(cache).collect()
            }
            Touched::Nothing => Vec::new(),
        }
    }

    pub fn sources(&self, change: Change) -> Vec<Vec<Uid>> {
        let ids = |team: &Rc<Team<W::Contact>>| {
            let sources = team.sources.iter();
            sources.map(|server| server.id).collect()
        };
        match change.touched() {
            Touched::Key(key) => {
                vec![ids(self.shards.at(key).value)]
            }
            Touched::Keys(interval) => {
                let shards = self.shards.between(interval.begin(), interval.end());
                shards.map(|shard| ids(shard.value)).collect()
            }
            Touched::Nothing => Vec::new(),
        }
    }

    pub fn locate(&self, search: Search) -> Vec<Location<W::Contact>> {
        let mut paired = HashSet::new();
        let mut location = |region| self.location(region, &mut paired);
        match search {
            Search::Containing(key) => vec![location(self.shards.at(key))],
            Search::Before(key) => vec![location(self.shards.before(key))],
            Search::Upwards { begin, end, limit } => {
                let regions = self.shards.between(begin, end);
                regions.take(limit).map(location).collect()
            }
            Search::Downwards { begin, end, limit } => {
                let regions = self.shards.between(begin, end).rev();
                regions.take(limit).map(location).collect()
            }
        }
    }

    fn location(
        &self,
        shard: Region<Rc<Team<W::Contact>>>,
        paired: &mut HashSet<Uid>,
    ) -> Location<W::Contact> {
        let host = |server: &Rc<Server<W::Contact>>| Host {
            contact: server.contact(),
            tag: server.tag(),
            twin: Some(server.id)
                .filter(|id| paired.insert(*id))
                .and_then(|id| self.twins.get(&id).cloned()),
        };
        Location {
            begin: shard.begin.clone(),
            end: shard.end.clone(),
            hosts: shard.value.sources.iter().map(host).collect(),
        }
    }
}
