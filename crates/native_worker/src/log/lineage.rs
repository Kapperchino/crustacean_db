use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use bytes::BytesMut;
use crustacean_core::{tag::Tag, version::Version};
use crustacean_log::{
    following::{Commits, Follower, Lineage, Recruitment, Sighting, View},
    pull::{Arrival, Cursor, Source},
    rejoining::{Introduction, Life, Listing, Phase, Primacy, Rejoiner, Roll},
};
use crustacean_log_cursor::{cursor::Shared, message::Message};
use crustacean_native_network::service::Place;
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
    promise::Promised,
};
use crustacean_wire::{
    domain::Flag,
    interface::{
        database_info::{RecoveryState, ServerDbInfo},
        log_system::{LogSystemConfig, TLogSet},
        master::LifetimeToken,
        worker::TLogRejoinRequest,
    },
    uid::Uid,
};
use futures::{
    FutureExt,
    future::{pending, select},
};

use crate::{
    insistence::{insist, unless_gone},
    sequencer::spelled,
    voice::Voice,
};

use super::{
    era::{Era, House},
    keeper::Sheet,
    realm::{Realm, Scope},
};

const LONGEST_LAG: f64 = 30.0;

pub fn news_of(house: &House) -> Option<Rc<ServerDbInfo>> {
    house.household.news.get().map(|news| news.0)
}

fn lists(sets: &[TLogSet], log: Uid) -> bool {
    let mut logs = sets.iter().flat_map(|set| &set.logs);
    logs.any(|known| known.id == log)
}

pub fn is_current(config: &LogSystemConfig, log: Uid) -> bool {
    lists(&config.log_sets, log)
}

fn is_known(config: &LogSystemConfig, log: Uid) -> bool {
    let old = config.old_logs.iter();
    is_current(config, log) || old.into_iter().any(|old| lists(&old.log_sets, log))
}

fn are_alike(ours: &TLogSet, theirs: &TLogSet) -> bool {
    let shape = |set: &TLogSet| {
        (
            set.write_anti_quorum,
            set.replication_factor,
            set.is_local,
            set.satellite_tag_locations.clone(),
            set.start_version,
            set.locality,
        )
    };
    let ids = |set: &TLogSet| set.logs.iter().map(|log| log.id).collect::<Vec<Uid>>();
    shape(ours) == shape(theirs) && ours.policy == theirs.policy && ids(ours) == ids(theirs)
}

fn share_a_set(ours: &[TLogSet], theirs: &[TLogSet]) -> bool {
    let mut pairs = theirs
        .iter()
        .flat_map(|their| ours.iter().map(move |our| (our, their)));
    pairs.any(|(our, their)| are_alike(our, their))
}

pub struct Returner {
    pub house: Rc<House>,
    pub era: Rc<Era>,
    pub permission: Promised<()>,
    primacy: Primacy,
    voice: Voice,
    introduced_to: Rc<RefCell<Option<LifetimeToken>>>,
}

impl Returner {
    pub fn new(
        house: &Rc<House>,
        era: &Rc<Era>,
        permission: Promised<()>,
        primacy: Primacy,
    ) -> Self {
        Self {
            voice: era.berth.voice(),
            house: house.clone(),
            era: era.clone(),
            permission,
            primacy,
            introduced_to: Rc::default(),
        }
    }

    fn recovery_count(&self) -> u64 {
        self.era.generation.marks.recovery_count.get()
    }
}

impl Rejoiner for Returner {
    type Host = Voice;

    fn host(&self) -> &Voice {
        &self.voice
    }

    fn roll(&self) -> Roll {
        let id = self.era.berth.id;
        let news = news_of(&self.house);
        let primacy = self.primacy;
        let recruited = self.recovery_count();
        match news {
            None => Roll {
                primacy,
                listing: Listing::Missing,
                phase: Phase::Uninitialized,
                recruited,
                published: 0,
            },
            Some(news) => {
                let is_listed =
                    news.prior_committed_logs.contains(&id) || is_known(&news.log_system, id);
                Roll {
                    primacy,
                    listing: match is_listed {
                        true => Listing::Listed,
                        false => Listing::Missing,
                    },
                    phase: match news.recovery_state {
                        RecoveryState::Uninitialized => Phase::Uninitialized,
                        RecoveryState::FullyRecovered => Phase::Recovered,
                        _ => Phase::Recovering,
                    },
                    recruited,
                    published: news.recovery_count,
                }
            }
        }
    }

    fn report_displaced(&self) {
        let published = news_of(&self.house).map_or(0, |news| news.recovery_count);
        self.voice.report(
            Event::info(c"TLogDisplaced")
                .detail(c"Reason", "DBInfoDoesNotContain")
                .detail(c"RecoveryCount", self.recovery_count() as i64)
                .detail(c"InfRecoveryCount", published as i64),
        );
    }

    fn longest_lag(&self) -> f64 {
        LONGEST_LAG
    }

    fn stop(&self) {
        let generation = &self.era.generation;
        if !generation.stopped.is_settled() {
            let published = news_of(&self.house).map_or(0, |news| news.recovery_count);
            self.house.voice().report(
                Event::info(c"StoppingTLog")
                    .detail(c"LogId", generation.settings.id)
                    .detail(c"NewRecoveryCount", published as i64)
                    .detail(c"MyRecoveryCount", self.recovery_count() as i64),
            );
            generation.stopped.settle(Ok(()));
        }
    }

    fn life(&self) -> Life {
        match self.house.shared.terminated.get() {
            true => Life::Terminated,
            false => Life::Running,
        }
    }

    fn introduction(&self) -> Introduction {
        let lifetime = news_of(&self.house).map(|news| news.master_lifetime.clone());
        let is_made = lifetime.is_none() || *self.introduced_to.borrow() == lifetime;
        match (self.permission.outcome().is_some(), is_made) {
            (false, _) => Introduction::Premature,
            (true, false) => Introduction::Due,
            (true, true) => Introduction::Made,
        }
    }

    fn report_rejoining(&self) {
        let lifetime = news_of(&self.house).map(|news| spelled(news.master_lifetime.clone()));
        self.voice.report(
            Event::info(c"TLogRejoining")
                .detail(c"DbInfoMasterLifeTime", lifetime.unwrap_or_default()),
        );
    }

    fn introduce(&self) -> Operation<()> {
        let news = news_of(&self.house);
        let place = news.map(|news| Place::from(&news.controller.rejoin_log));
        let network = self.house.household.network.clone();
        let interface = self.era.interface.clone();
        let (house, introduced_to) = (self.house.clone(), self.introduced_to.clone());
        async move {
            let place = match place {
                Some(place) => place,
                None => pending().await,
            };
            let rejoin = |reply| TLogRejoinRequest {
                log: interface.clone(),
                reply,
            };
            let reply = unless_gone(insist(network, place, rejoin).await).await?;
            if reply.master_is_recovered == Flag::On {
                let latest = news_of(&house).map(|news| news.master_lifetime.clone());
                introduced_to.replace(latest);
            }
            Ok(())
        }
        .boxed_local()
    }

    fn news(&self) -> Operation<()> {
        self.house.household.news.next_change().boxed_local()
    }

    fn permission_or_news(&self) -> Operation<()> {
        let news = self.house.household.news.next_change();
        select(self.permission.clone(), news)
            .map(|ended| ended.factor_first().0)
            .boxed_local()
    }
}

pub struct Descendant {
    pub house: Rc<House>,
    pub era: Rc<Era>,
    pub source: LogSystemConfig,
}

impl Descendant {
    fn realm(&self, view: View) -> Result<Option<Realm>, Fault> {
        let rails = self.era.berth.rails();
        let news = news_of(&self.house);
        let seen = news.as_ref().map(|news| &news.log_system);
        match (view, seen) {
            (View::Nothing, _) | (_, None) => Ok(None),
            (View::OldGenerations, Some(config)) => Realm::former(rails, config).map(Some),
            (View::SourceGeneration, Some(config)) => {
                Realm::current(rails, config, Scope::Source).map(Some)
            }
            (View::CurrentGeneration, Some(config)) => {
                Realm::current(rails, config, Scope::LocalOnly).map(Some)
            }
        }
    }
}

impl Follower for Descendant {
    fn sighting(&self) -> Sighting {
        let recruitment = self.era.berth.terms.recruitment;
        let seen = news_of(&self.house);
        let config = seen.as_ref().map(|news| &news.log_system);
        let is_ours = config.is_some_and(|config| config.recruitment == recruitment);
        let is_next = config.is_some_and(|config| {
            let latest = config.old_logs.first();
            latest.is_some_and(|old| share_a_set(&old.log_sets, &self.source.log_sets))
        });
        let is_same =
            config.is_some_and(|config| share_a_set(&config.log_sets, &self.source.log_sets));
        let accepts = seen.as_ref().is_some_and(|news| {
            news.recovery_state as i32 >= RecoveryState::AcceptingCommits as i32
        });
        Sighting {
            recruitment: match is_ours {
                true => Recruitment::Ours,
                false => Recruitment::Another,
            },
            lineage: match (is_next, is_same) {
                (true, _) => Lineage::Next,
                (false, true) => Lineage::Same,
                (false, false) => Lineage::Distant,
            },
            commits: match accepts {
                true => Commits::Accepted,
                false => Commits::Awaited,
            },
        }
    }

    fn adopt(&self, view: View) {
        let berth = &self.era.berth;
        let realm = self.realm(view).unwrap_or_else(|fault| {
            let unreadable = Event::error(c"TLogLogSystemUnreadable").because(fault);
            self.house.voice().report(unreadable);
            None
        });
        let is_found = realm.is_some();
        berth.outlook.set(realm);
        if is_found {
            let known = self.era.generation.marks.durable_known_committed.get();
            berth.pop_routers_now(berth.routers_popped.get(), known);
        }
        self.house.voice().report(
            Event::info(c"TLogUpdate")
                .detail(c"LogId", self.era.generation.settings.id)
                .detail(c"RecruitmentID", berth.terms.recruitment.abbreviated())
                .detail(c"Found", i64::from(is_found))
                .detail(c"LogSystem", i64::from(is_found)),
        );
    }

    fn news(&self) -> Operation<()> {
        self.house.household.news.next_change().boxed_local()
    }
}

struct Pulled {
    cursor: Shared<Sheet>,
    latest: Cell<Version>,
}

impl Cursor for Pulled {
    fn more(&self) -> Operation<()> {
        self.cursor
            .more(Priority::TLOG_COMMIT)
            .into_future()
            .boxed_local()
    }

    fn next_arrival(&self) -> Result<Option<Arrival>, Fault> {
        let next = self.cursor.message();
        next.map(|_| {
            let version = self.cursor.position().version().version;
            match version > self.latest.replace(version) {
                false => Err(Fault::violated("pulled versions rise")),
                true => Ok(Arrival {
                    version,
                    messages: self.messages_of(version),
                }),
            }
        })
        .transpose()
    }

    fn version(&self) -> Version {
        self.cursor.position().version().version
    }

    fn popped(&self) -> Version {
        self.cursor.popped()
    }

    fn least_known_committed(&self) -> Version {
        self.cursor.known().committed
    }
}

impl Pulled {
    fn messages_of(&self, version: Version) -> bytes::Bytes {
        let mut messages = BytesMut::new();
        let mut next = self.message_at(version);
        while let Some(message) = next {
            messages.extend_from_slice(message.raw());
            self.cursor.advance();
            next = self.message_at(version);
        }
        messages.freeze()
    }

    fn message_at(&self, version: Version) -> Option<Message<Sheet>> {
        let is_same = self.cursor.position().version().version == version;
        self.cursor.message().filter(|_| is_same)
    }
}

pub struct Predecessors {
    era: Rc<Era>,
    tags: Vec<Tag>,
    change: RefCell<Promised<()>>,
}

impl Predecessors {
    pub fn new(era: &Rc<Era>, tags: Vec<Tag>) -> Self {
        Self {
            era: era.clone(),
            tags,
            change: RefCell::new(Promised::settled(Ok(()))),
        }
    }
}

impl Source for Predecessors {
    fn changed(&self) -> Operation<()> {
        self.change.borrow().clone().boxed_local()
    }

    fn peek(&self, begin: Version, end: Option<Version>) -> Result<Option<Box<dyn Cursor>>, Fault> {
        let outlook = &self.era.berth.outlook;
        let cursor = outlook.get().map(|realm| {
            Box::new(Pulled {
                cursor: realm.peek(&self.tags, begin, end),
                latest: Cell::new(Version(0)),
            }) as Box<dyn Cursor>
        });
        self.change.replace(outlook.next_change());
        Ok(cursor)
    }
}
