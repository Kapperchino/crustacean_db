use std::{cell::RefCell, rc::Rc};

use bytes::Bytes;
use crustacean_balancing::team::Delivery;
use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_native_client::{
    chart::{Direction, Located, Side},
    locating::{Locating, Reach, locate},
};
use crustacean_native_network::station::Native;
use crustacean_runtime::{
    event::{Event, Repetition, Severity},
    fault::Fault,
    host::{Host, Hosted, Operation},
    priority::Priority,
};
use crustacean_wire::{
    domain::Flag,
    interface::proxy::{KeyLocationsReply, KeyLocationsRequest},
};
use futures::{FutureExt, future::pending};

use crate::{
    atlas::Keepers,
    database::NativeDatabase,
    knobs::SHARDS_PER_KEY,
    message::NO_SPAN,
    proxies::{Generation, commit},
    tenant::Domain,
    trail::{TRANSACTION, Trail},
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Sought {
    Key {
        key: Bytes,
        side: Side,
    },
    Range {
        begin: Bytes,
        end: Bytes,
        direction: Direction,
        limit: i32,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Bearing {
    pub channel: u32,
    pub version: Version,
    pub generation: Generation,
    pub domain: Domain,
    pub trail: Trail,
}

struct Desk {
    database: NativeDatabase,
    sought: Sought,
    bearing: Bearing,
    reply: RefCell<Option<Rc<KeyLocationsReply>>>,
    found: RefCell<Vec<Located<Keepers>>>,
}

#[derive(Clone)]
struct Search(Rc<Desk>);

impl Sought {
    fn reach(&self) -> Reach {
        match self {
            Self::Key { .. } => Reach::Key,
            Self::Range { .. } => Reach::Range,
        }
    }

    fn clipped(&self, begin: Bytes, end: Bytes) -> (Bytes, Bytes) {
        match self {
            Self::Key { .. } => (begin, end),
            Self::Range {
                begin: from,
                end: to,
                ..
            } => (begin.max(from.clone()), end.min(to.clone())),
        }
    }

    fn begun(&self) -> &'static str {
        match self {
            Self::Key { .. } => "NativeAPI.getKeyLocation.Before",
            Self::Range { .. } => "NativeAPI.getKeyLocations.Before",
        }
    }

    fn passed(&self) -> &'static str {
        match self {
            Self::Key { .. } => "NativeAPI.getKeyLocation.After",
            Self::Range { .. } => "NativeAPI.getKeyLocations.After",
        }
    }

    fn overload(&self) -> &'static std::ffi::CStr {
        match self {
            Self::Key { .. } => c"CommitProxyOverloadedForKeyLocation",
            Self::Range { .. } => c"CommitProxyOverloadedForRangeLocation",
        }
    }
}

impl Search {
    fn request(
        &self,
    ) -> impl Fn(crustacean_wire::reply::ReplyPromise<KeyLocationsReply>) -> KeyLocationsRequest + 'static
    {
        let version = self.0.bearing.version;
        let tenant = self.0.bearing.domain.info();
        let (begin, end, limit, reverse) = match &self.0.sought {
            Sought::Key { key, side } => (
                key.clone(),
                None,
                SHARDS_PER_KEY,
                Flag::from(*side == Side::Before),
            ),
            Sought::Range {
                begin,
                end,
                direction,
                limit,
            } => {
                let reverse = Flag::from(*direction == Direction::Backward);
                (begin.clone(), Some(end.clone()), *limit, reverse)
            }
        };
        move |reply| KeyLocationsRequest {
            begin: begin.clone(),
            end: end.clone(),
            limit,
            reverse,
            reply,
            span: NO_SPAN,
            tenant: tenant.clone(),
            minimum_tenant_version: version,
        }
    }
}

impl Hosted for Search {
    type Host = Native;

    fn host(&self) -> &Native {
        self.0.database.host()
    }
}

impl Locating for Search {
    fn back_off(&self) -> Operation<()> {
        let delay = self.0.database.backoff().delay();
        match delay > 0.0 {
            true => self.pause(delay, Priority::DEFAULT_DELAY),
            false => async { Ok(()) }.boxed_local(),
        }
    }

    fn count_request(&self) {}

    fn proxies_changed(&self) -> Operation<()> {
        self.0.database.proxies_changed().boxed_local()
    }

    fn ask(&self) -> Operation<()> {
        let desk = self.0.clone();
        let proxies = desk.database.proxies(desk.bearing.generation);
        let request = self.request();
        async move {
            let proxies = match proxies {
                Some(proxies) => proxies,
                None => pending().await,
            };
            let (host, trail) = (desk.database.host(), desk.bearing.trail);
            let asked = proxies
                .commit
                .ask(commit::LOCATIONS, Delivery::AtLeastOnce, request);
            let reply = asked.await?;
            trail.mark(host, TRANSACTION, desk.sought.passed());
            desk.reply.replace(Some(reply));
            Ok(())
        }
        .boxed_local()
    }

    fn accept(&self) -> Result<usize, Fault> {
        self.0.found.borrow_mut().clear();
        let reply = self.0.reply.borrow();
        let shards = reply.as_ref().map_or(0, |reply| reply.shards.len());
        (shards > 0)
            .then_some(shards)
            .ok_or_else(|| Fault::violated("a proxy knows every shard"))
    }

    fn remember(&self, shard: usize) -> Result<(), Fault> {
        let reply = self.0.reply.borrow().clone();
        let shard = reply
            .as_ref()
            .and_then(|reply| reply.shards.get(shard))
            .ok_or(Fault::INTERNAL)?;
        let (begin, end) = (shard.range.begin(), shard.range.end());
        let atlas = self.0.database.atlas();
        let place = atlas.learn(begin, end, &shard.servers);
        let domain = &self.0.bearing.domain;
        let begin = domain.first_within(begin.clone());
        let end = domain.end_within(end.clone());
        let (begin, end) = self.0.sought.clipped(begin, end);
        self.0
            .found
            .borrow_mut()
            .push(Located { begin, end, place });
        Ok(())
    }

    fn conclude(&self) {
        self.0.database.relax();
    }

    fn lament_overload(&self, _: Fault) {
        let overloaded = Event::new(Severity::Alarm, self.0.sought.overload()).unnamed();
        self.report(overloaded.repeated(Repetition::OncePerFiveSeconds));
        self.0.database.slow_down();
    }
}

async fn asked(
    database: &NativeDatabase,
    sought: Sought,
    bearing: Bearing,
) -> Result<Vec<Located<Keepers>>, Fault> {
    let reach = sought.reach();
    bearing
        .trail
        .mark(database.host(), TRANSACTION, sought.begun());
    let search = Search(Rc::new(Desk {
        database: database.clone(),
        sought,
        bearing,
        reply: RefCell::default(),
        found: RefCell::default(),
    }));
    locate(search.clone(), reach).await?;
    Ok(search.0.found.take())
}

fn relative(domain: &Domain, located: Located<Keepers>) -> Located<Keepers> {
    Located {
        begin: domain.first_within(located.begin),
        end: domain.end_within(located.end),
        place: located.place,
    }
}

pub async fn keepers_of_key(
    database: &NativeDatabase,
    key: &Bytes,
    side: Side,
    bearing: Bearing,
) -> Result<Located<Keepers>, Fault> {
    let atlas = database.atlas();
    let inside = bearing.domain.key(key);
    let known = atlas.find(&inside, side).filter(|known| {
        let is_stale = atlas.wants_refresh(&known.place, bearing.channel);
        if is_stale {
            atlas.forget(&inside, side);
        }
        !is_stale
    });
    match known {
        Some(known) => Ok(relative(&bearing.domain, known)),
        None => {
            let key = key.clone();
            let found = asked(database, Sought::Key { key, side }, bearing).await?;
            let first = found.into_iter().next();
            first.ok_or(Fault::genuine(ErrorCode::INTERNAL_ERROR))
        }
    }
}

pub async fn keepers_of_range(
    database: &NativeDatabase,
    begin: &Bytes,
    end: &Bytes,
    direction: Direction,
    limit: i32,
    bearing: Bearing,
) -> Result<Vec<Located<Keepers>>, Fault> {
    let atlas = database.atlas();
    let (first, last) = (bearing.domain.key(begin), bearing.domain.key(end));
    let known = atlas
        .between(&first, &last, direction, limit)
        .filter(|known| !known.is_empty())
        .filter(|known| {
            let stale = known
                .iter()
                .filter(|known| atlas.wants_refresh(&known.place, bearing.channel));
            let stale: Vec<_> = stale.collect();
            stale
                .iter()
                .for_each(|known| atlas.forget(&known.begin, Side::Containing));
            stale.is_empty()
        });
    match known {
        Some(known) => {
            let known = known.into_iter();
            Ok(known
                .map(|known| relative(&bearing.domain, known))
                .collect())
        }
        None => {
            let sought = Sought::Range {
                begin: begin.clone(),
                end: end.clone(),
                direction,
                limit,
            };
            asked(database, sought, bearing).await
        }
    }
}
