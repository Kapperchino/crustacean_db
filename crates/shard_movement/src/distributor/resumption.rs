use std::rc::Rc;

use crustacean_core::key::KeyRange;
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::Host,
    priority::Priority,
};
use futures::FutureExt;

use crate::{
    database::{Blank, Database, Dialect, Privilege, Transaction, persist},
    distributor::realm::{Condition, Custom, Realm, RealmRules, Relic, Scale, Survey},
    identity::{Id, describe},
    inventory::{Home, Split},
    keyspace::{DATA_MOVES, owned_by},
    mover::Mover,
    partition::span,
    scrub::errand::is_cancelled,
    team::{Side, Team},
    territory::Wish,
    urgency::{Cause, Motive},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Narration {
    Silent,
    Spoken,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Health {
    Sound,
    Unhealthy,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Portion {
    First,
    Later,
}

#[derive(Default)]
struct LargeTeams(i32);

fn custom_at<'a>(customs: &'a [Custom], keys: &KeyRange) -> Option<&'a Custom> {
    let after = customs.partition_point(|custom| custom.keys.begin() <= keys.begin());
    after.checked_sub(1).map(|index| &customs[index])
}

pub fn pieces(keys: &KeyRange, customs: &[Custom]) -> Vec<KeyRange> {
    let first = customs.partition_point(|custom| custom.keys.begin() <= keys.begin());
    let cuts = customs[first..]
        .iter()
        .map(|custom| custom.keys.begin())
        .take_while(|cut| *cut < keys.end());
    let (mut pieces, begin) = cuts.fold((Vec::new(), keys.begin()), |(mut pieces, begin), cut| {
        pieces.push(span(begin, cut));
        (pieces, cut)
    });
    pieces.push(span(begin, keys.end()));
    pieces
}

fn teams(split: &Split, scale: Scale) -> Vec<Team> {
    let remote = scale
        .is_remote()
        .then(|| Team::new(&split.remote, Side::Remote));
    [Team::new(&split.primary, Side::Primary)]
        .into_iter()
        .chain(remote)
        .collect()
}

impl LargeTeams {
    fn judge(&mut self, home: &Home, scale: Scale, replicas: i32, rules: &RealmRules) -> Health {
        let Split { primary, remote } = &home.sources;
        let (primary, remote) = (primary.len() as i32, remote.len() as i32);
        let replicated = primary == replicas && (!scale.is_remote() || remote == replicas);
        let large = replicated && primary > scale.team_size;
        self.0 += i32::from(large);
        let tolerated = !large || self.0 <= rules.shards_on_large_teams;
        match replicated && tolerated {
            true => Health::Sound,
            false => Health::Unhealthy,
        }
    }
}

fn motive(home: &Home, health: Health, portion: Portion, rules: &RealmRules) -> Option<Motive> {
    let stranded = home.destinations.is_some() && home.destination_move == Id::ANONYMOUS_MOVE;
    let wanted = match (health, portion) {
        (Health::Unhealthy, _) => Motive::TeamUnhealthy,
        (Health::Sound, Portion::Later) => Motive::SplitShard,
        (Health::Sound, Portion::First) => Motive::RecoverMove,
    };
    let improvable = rules.large_teams.is_on() && wanted != Motive::RecoverMove;
    (improvable || stranded).then_some(wanted)
}

struct Resumption<R: Realm> {
    realm: R,
    survey: Rc<Survey>,
    scale: Scale,
    narration: Narration,
    large_teams: LargeTeams,
}

impl<R: Realm> Resumption<R> {
    fn shards(&self) -> impl Iterator<Item = usize> + use<R> {
        0..self.survey.homes.saturating_sub(1)
    }

    fn keys(&self, index: usize, home: &Home) -> KeyRange {
        span(&home.begin, &self.realm.home(index + 1).begin)
    }

    fn found_physical(&self) {
        let rules = self.realm.rules();
        let physical = rules.encoded_locations.is_on() && rules.physical_shards.is_on();
        self.shards().filter(|_| physical).for_each(|index| {
            let home = self.realm.home(index);
            let teams = teams(&home.sources, self.scale);
            let shard = home.source_move.first();
            self.realm
                .found_physical(&self.keys(index, &home), &teams, shard);
        });
    }

    fn describe(&self, home: &Home, keys: &KeyRange, replicas: i32, health: Health) -> Event {
        let destinations = home.destinations.clone().unwrap_or_default();
        Event::new(Severity::Debug, c"DDInitShard")
            .detail(c"Keys", keys)
            .detail(c"PrimarySrc", describe(&home.sources.primary))
            .detail(c"RemoteSrc", describe(&home.sources.remote))
            .detail(c"PrimaryDest", describe(&destinations.primary))
            .detail(c"RemoteDest", describe(&destinations.remote))
            .detail(c"SrcID", home.source_move)
            .detail(c"DestID", home.destination_move)
            .detail(c"CustomReplicas", i64::from(replicas))
            .detail(c"StorageTeamSize", i64::from(self.scale.team_size))
            .detail(c"Unhealthy", i64::from(health == Health::Unhealthy))
            .detail(c"Overreplicated", i64::from(self.large_teams.0))
    }

    fn settle(&mut self, home: &Home, keys: &KeyRange, portion: Portion, teams: &[Team]) {
        let realm = self.realm.clone();
        realm.define(keys);
        let custom = custom_at(&self.survey.customs, keys).map_or(0, |custom| custom.replicas);
        let replicas = custom.max(self.scale.team_size);
        let health = self
            .large_teams
            .judge(home, self.scale, replicas, realm.rules());
        if self.narration == Narration::Spoken {
            realm.report(self.describe(home, keys, replicas, health));
        }
        realm.assign(keys, teams);
        if let Some(motive) = motive(home, health, portion, realm.rules()) {
            realm.relocate(Wish {
                keys,
                motive,
                cause: Cause::Other,
            });
        }
    }

    async fn run(mut self) -> Result<(), Fault> {
        self.found_physical();
        self.survey.customs.iter().for_each(|custom| {
            self.realm.report(
                Event::new(Severity::Debug, c"DDInitCustomRangeConfig")
                    .detail(c"Range", &custom.keys)
                    .detail(c"Config", custom.description.clone()),
            );
        });
        for index in self.shards() {
            let home = self.realm.home(index);
            let teams = teams(&home.sources, self.scale);
            let pieces = pieces(&self.keys(index, &home), &self.survey.customs);
            let later = std::iter::repeat(Portion::Later);
            pieces
                .iter()
                .zip(std::iter::once(Portion::First).chain(later))
                .for_each(|(keys, portion)| self.settle(&home, keys, portion, &teams));
            make_way(&self.realm).await?;
        }
        Ok(())
    }
}

async fn make_way<R: Realm>(realm: &R) -> Result<(), Fault> {
    if let Some(turn) = realm.give_way(Priority::DATA_DISTRIBUTION) {
        turn.await?;
    }
    Ok(())
}

pub async fn resume_shards<R: Realm>(
    realm: R,
    survey: Rc<Survey>,
    scale: Scale,
    narration: Narration,
) -> Result<(), Fault> {
    let resumption = Resumption {
        realm,
        survey,
        scale,
        narration,
        large_teams: LargeTeams::default(),
    };
    resumption.run().await
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Fate {
    Ignored,
    Empty,
    Abandoned,
    Resumed(KeyRange),
}

impl Fate {
    fn of(relic: &Relic, rules: &RealmRules) -> Self {
        match (&relic.covered, relic.condition) {
            (None, _) => Self::Empty,
            (Some(_), Condition::Cancelled) => Self::Abandoned,
            (Some(_), Condition::Vacant) => Self::Ignored,
            (Some(covered), Condition::Underway) => match rules.encoded_locations.is_on() {
                true => Self::Resumed(covered.clone()),
                false => Self::Abandoned,
            },
        }
    }
}

fn restore<R: Realm>(realm: &R, index: usize, relic: &Relic, keys: &KeyRange) {
    assert_eq!(*keys, relic.keys, "a data move covers its range");
    let Split { primary, remote } = &relic.destinations;
    let remote = (!remote.is_empty()).then(|| Team::new(remote, Side::Remote));
    let teams: Vec<Team> = [Team::new(primary, Side::Primary)]
        .into_iter()
        .chain(remote)
        .collect();
    realm.track_again(keys);
    realm.define(keys);
    realm.assign(keys, &teams);
    realm.restore(index);
}

pub async fn resume_moves<R: Realm>(realm: &R, survey: &Survey) -> Result<(), Fault> {
    for index in 0..survey.moves {
        let relic = realm.relic(index);
        let event = |severity, kind, name| {
            Event::new(severity, kind).detail(name, relic.description.clone())
        };
        match Fate::of(&relic, realm.rules()) {
            Fate::Ignored => {}
            Fate::Empty => realm.report(event(
                Severity::Info,
                c"EmptyDataMoveRange",
                c"DataMoveMetaData",
            )),
            Fate::Abandoned => {
                realm.abandon(index);
                let kind = c"DDInitScheduledCancelDataMove";
                realm.report(event(Severity::Info, kind, c"DataMove"));
            }
            Fate::Resumed(keys) => {
                realm.report(event(Severity::Debug, c"DDInitFoundDataMove", c"DataMove"));
                restore(realm, index, &relic, &keys);
                make_way(realm).await?;
            }
        }
    }
    let tombstones = clear_tombstones(realm.clone(), survey.tombstones.clone());
    realm.enlist(tombstones.boxed_local());
    Ok(())
}

async fn clear_tombstones<R: Realm>(realm: R, tombstones: Vec<Id>) -> Result<(), Fault> {
    realm.mover().database().spend(Blank::Transaction);
    let database = realm.open_database();
    let transaction = database.begin_untraced(Dialect::Native);
    let cleared = persist(&transaction, async |transaction| {
        transaction.claim(Privilege::ChangeSystemKeys);
        transaction.claim(Privilege::FirstInLine);
        tombstones.iter().for_each(|tombstone| {
            let key = owned_by(DATA_MOVES, *tombstone);
            transaction.clear(&KeyRange::single(key));
            realm.report(
                Event::new(Severity::Debug, c"RemoveDataMoveTombstone")
                    .detail(c"DataMoveID", *tombstone),
            );
        });
        transaction.commit().await
    });
    match cleared.await {
        Err(fault) if !is_cancelled(fault) => {
            let last = tombstones.last().copied().unwrap_or(Id::NONE);
            realm.report(
                Event::new(Severity::Warning, c"RemoveDataMoveTombstoneError")
                    .because(fault)
                    .detail(c"CurrentDataMoveID", last),
            );
            Ok(())
        }
        outcome => outcome,
    }
}
