use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;
use crustacean_core::key::KeyRange;
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Operation, Setting},
};
use futures::try_join;

use crate::{
    database::{Database, Dialect, Isolation, Privilege, Transaction, persist},
    identity::{Id, describe},
    keyspace::{DATA_MOVES, DISTRIBUTION_MODE, HEALTHY_ZONE, SERVER_LIST},
    lease::{Intent, Lease},
    mover::{Mover, everything, report_failure, tag_book},
    partition::span,
    placement::Placement,
    queue::whole,
    reading::Reading,
    records::{MoveRecord, Phase},
    region_map::{RegionMap, Rows},
    wire::Reader,
};

const IGNORED_FAILURES_ZONE: &[u8] = b"IgnoreSSFailures";
const ENABLED_MODE: i32 = 1;

type TransactionOf<M> = <<M as Mover>::Database as Database>::Transaction;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum ModeCheck {
    Respected,
    Skipped,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Duty {
    Storage,
    Twin,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Listing {
    pub id: Id,
    pub datacenter: Option<Bytes>,
    pub duty: Duty,
}

#[derive(Default)]
struct Enlistment {
    workers: Reading<()>,
    servers: Reading<Rows>,
}

pub trait Stock<T> {
    fn load_ranges(&self) -> Operation<()>;
    fn load_workers(&self, transaction: &T) -> Operation<()>;
    fn admit(&self, listing: &Bytes) -> Result<Listing, Fault>;
}

pub struct Request {
    pub lease: Lease,
    pub remote_datacenters: Vec<Option<Bytes>>,
    pub mode_check: ModeCheck,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Split {
    pub primary: Vec<Id>,
    pub remote: Vec<Id>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Home {
    pub begin: Bytes,
    pub sources: Split,
    pub destinations: Option<Split>,
    pub source_move: Id,
    pub destination_move: Id,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Standing {
    Underway,
    Cancelled,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Restored {
    pub record: MoveRecord,
    pub value: Bytes,
    pub sources: Split,
    pub destinations: Split,
    pub standing: Standing,
}

#[derive(Debug, Default)]
pub struct Inventory {
    pub healthy_zone: Option<Bytes>,
    pub mode: i32,
    pub primary_teams: BTreeSet<Vec<Id>>,
    pub remote_teams: BTreeSet<Vec<Id>>,
    pub homes: Vec<Home>,
    pub tombstones: Vec<Id>,
    pub moves: BTreeMap<Bytes, Restored>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Side {
    Primary,
    Remote,
}

struct Map {
    sides: BTreeMap<Id, Side>,
    unlisted: Side,
    remotes: usize,
}

impl Map {
    fn new(listings: &[Listing], remotes: &[Option<Bytes>]) -> Self {
        let side = |datacenter: &Option<Bytes>| match remotes.contains(datacenter) {
            true => Side::Remote,
            false => Side::Primary,
        };
        let stores = listings.iter().filter(|known| known.duty == Duty::Storage);
        Self {
            sides: stores
                .map(|known| (known.id, side(&known.datacenter)))
                .collect(),
            unlisted: side(&None),
            remotes: remotes.len(),
        }
    }

    fn side(&self, server: &Id) -> Side {
        self.sides.get(server).copied().unwrap_or(self.unlisted)
    }

    fn split<'a>(&self, servers: impl IntoIterator<Item = &'a Id>) -> Split {
        let (primary, remote) = servers
            .into_iter()
            .partition(|server| self.side(server) == Side::Primary);
        Split { primary, remote }
    }
}

enum Outline {
    Disabled(Inventory),
    Enabled(Inventory, Map),
}

impl Inventory {
    fn note_team(&mut self, team: &Split, map: &Map) {
        self.primary_teams.insert(team.primary.clone());
        if map.remotes > 0 {
            self.remote_teams.insert(team.remote.clone());
        }
    }

    fn settle(&mut self, begin: &Bytes, placement: &Placement, map: &Map) {
        let moving = !placement.destinations.is_empty();
        let home = Home {
            begin: begin.clone(),
            sources: map.split(&placement.sources),
            destinations: moving.then(|| map.split(&placement.destinations)),
            source_move: placement.source_move,
            destination_move: placement.destination_move,
        };
        self.note_team(&home.sources, map);
        home.destinations
            .iter()
            .for_each(|team| self.note_team(team, map));
        self.homes.push(home);
    }

    fn restore(&mut self, record: MoveRecord, value: &Bytes, map: &Map) {
        match record.ranges.is_empty() {
            true => {
                assert_eq!(record.phase, Phase::Deleting, "a tombstone is deleted");
                self.tombstones.push(record.id);
            }
            false => {
                let range = record.range().clone();
                let mut earlier = self.moves.range(..range.end().clone());
                assert!(
                    earlier
                        .next_back()
                        .is_none_or(|(_, other)| other.record.range().end() <= range.begin()),
                    "data moves do not overlap"
                );
                let restored = Restored {
                    sources: map.split(&record.sources),
                    destinations: map.split(&record.destinations),
                    standing: match record.phase {
                        Phase::Deleting => Standing::Cancelled,
                        _ => Standing::Underway,
                    },
                    value: value.clone(),
                    record,
                };
                self.moves.insert(range.begin().clone(), restored);
            }
        }
    }

    fn check_moves<M: Mover>(&mut self, mover: &M) {
        let Self { homes, moves, .. } = self;
        homes.windows(2).for_each(|pair| {
            let keys = span(&pair[0].begin, &pair[1].begin);
            let covering = moves
                .range_mut(..=keys.begin().clone())
                .next_back()
                .filter(|(_, restored)| restored.record.range().contains(keys.begin()));
            match covering {
                Some((_, restored)) => restored.check(mover, &keys, &pair[0]),
                None => check_stray(mover, &keys, &pair[0]),
            }
        });
    }
}

fn check_stray<M: Mover>(mover: &M, keys: &KeyRange, home: &Home) {
    if let Some(destinations) = &home.destinations
        && home.destination_move != Id::ANONYMOUS_MOVE
    {
        mover.report(
            Event::new(Severity::Error, c"DataMoveValidationError")
                .unnamed()
                .detail(c"Range", keys)
                .detail(c"Reason", "DataMoveMissing")
                .detail(c"DestID", home.destination_move)
                .detail(c"ShardPrimaryDest", describe(&destinations.primary))
                .detail(c"ShardRemoteDest", describe(&destinations.remote)),
        );
    }
}

impl Restored {
    fn flaw(&self, severity: Severity, keys: &KeyRange, reason: &'static str) -> Event {
        Event::new(severity, c"DataMoveValidationError")
            .unnamed()
            .detail(c"Range", keys)
            .detail(c"Reason", reason)
            .detail(c"DataMoveMetaData", self.record.to_string())
    }

    fn with_destinations(&self, flaw: Event) -> Event {
        flaw.detail(c"DataMovePrimaryDest", describe(&self.destinations.primary))
            .detail(c"DataMoveRemoteDest", describe(&self.destinations.remote))
    }

    fn check<M: Mover>(&mut self, mover: &M, keys: &KeyRange, home: &Home) {
        let range = self.record.range();
        assert!(
            range.begin() <= keys.begin() && keys.end() <= range.end(),
            "a data move covers whole shards"
        );
        let flaw = match &home.destinations {
            None => {
                let flaw = self.flaw(Severity::Alarm, keys, "ShardMissingDest");
                Some(self.with_destinations(flaw))
            }
            Some(_) if home.destination_move != self.record.id => Some(
                self.flaw(Severity::Alarm, keys, "DataMoveIDMissMatch")
                    .detail(c"ShardMoveID", home.destination_move),
            ),
            Some(destinations) if *destinations != self.destinations => {
                let severity = match mover.setting() {
                    Setting::Simulated => Severity::Warning,
                    Setting::Real => Severity::Error,
                };
                let flaw = self.flaw(severity, keys, "DataMoveDestMissMatch");
                Some(
                    self.with_destinations(flaw)
                        .detail(c"ShardPrimaryDest", describe(&destinations.primary))
                        .detail(c"ShardRemoteDest", describe(&destinations.remote)),
                )
            }
            Some(_) => None,
        };
        if let Some(flaw) = flaw {
            mover.report(flaw);
            self.standing = Standing::Cancelled;
        }
    }
}

struct Surveyor<M: Mover, S> {
    mover: M,
    stock: S,
    request: Request,
}

pub fn start_reading(transaction: &impl Transaction) {
    transaction.claim(Privilege::ReadSystemKeys);
    transaction.claim(Privilege::ReadLockedDatabase);
    transaction.claim(Privilege::FirstInLine);
}

pub async fn distribution_mode(transaction: &impl Transaction) -> Result<Option<i32>, Fault> {
    let mode = transaction
        .get(&Bytes::from_static(DISTRIBUTION_MODE))
        .await?;
    Ok(mode.map(|value| Reader::new(&value).number()))
}

impl<M: Mover, S: Stock<TransactionOf<M>>> Surveyor<M, S> {
    async fn healthy_zone(&self, transaction: &TransactionOf<M>) -> Result<Option<Bytes>, Fault> {
        let zone = transaction.get(&Bytes::from_static(HEALTHY_ZONE)).await?;
        let now = transaction.read_version().await?;
        let zone = zone.map(|value| {
            let mut reader = Reader::new(&value);
            reader.release()?;
            let (zone, until) = (reader.text(), reader.version());
            Ok((until > now || zone == IGNORED_FAILURES_ZONE).then_some(zone))
        });
        zone.transpose().map(Option::flatten)
    }

    async fn outline(
        &self,
        transaction: &TransactionOf<M>,
        enlistment: &mut Enlistment,
    ) -> Result<Outline, Fault> {
        start_reading(transaction);
        let healthy_zone = self.healthy_zone(transaction).await?;
        let mode = distribution_mode(transaction).await?;
        let inventory = Inventory {
            healthy_zone,
            mode: mode.unwrap_or(ENABLED_MODE),
            ..Inventory::default()
        };
        let switched_on = match self.request.mode_check {
            ModeCheck::Respected => inventory.mode != 0,
            ModeCheck::Skipped => true,
        };
        match switched_on && self.mover.is_enabled() {
            true => self.enlist(transaction, enlistment, inventory).await,
            false => {
                let kind = c"GetInitialDataDistribution_DisabledDD";
                self.mover
                    .report(Event::new(Severity::Debug, kind).unnamed());
                Ok(Outline::Disabled(inventory))
            }
        }
    }

    async fn enlist(
        &self,
        transaction: &TransactionOf<M>,
        enlistment: &mut Enlistment,
        mut inventory: Inventory,
    ) -> Result<Outline, Fault> {
        let workers = self.stock.load_workers(transaction);
        let workers = enlistment.workers.renew(workers);
        let servers = transaction.select(&everything(SERVER_LIST, Isolation::Serializable));
        let servers = enlistment.servers.renew(servers);
        let ((), servers) = try_join!(workers, servers)?;
        let listings: Vec<Listing> = servers
            .complete()
            .iter()
            .map(|row| self.stock.admit(&row.value))
            .collect::<Result<_, _>>()?;
        let map = Map::new(&listings, &self.request.remote_datacenters);
        let moves: Rows = transaction
            .select(&everything(DATA_MOVES, Isolation::Serializable))
            .await?;
        moves.complete().iter().try_for_each(|row| {
            let record = self.mover.decode_move(&row.value)?;
            inventory.restore(record, &row.value, &map);
            Ok(())
        })?;
        Ok(Outline::Enabled(inventory, map))
    }

    async fn next_homes(
        &self,
        transaction: &TransactionOf<M>,
        begin: &Bytes,
    ) -> Result<Vec<(KeyRange, Placement)>, Fault> {
        let mover = &self.mover;
        start_reading(transaction);
        let lease = self.request.lease;
        lease.hold(mover, transaction, Intent::Observe).await?;
        let book = tag_book(mover, transaction).await?;
        let rest = span(begin, whole().end());
        let regions = RegionMap::key_servers()
            .read(transaction, &rest, mover.rules().portion())
            .await?;
        let homes = regions.into_iter().map(|region| {
            let placement = book.decode(&region.value)?;
            Ok((region.keys, placement))
        });
        homes.collect()
    }

    async fn survey(self) -> Result<Inventory, Fault> {
        let mover = &self.mover;
        let transaction = mover.database().begin(Dialect::Native);
        self.stock.load_ranges().await?;
        let mut enlistment = Enlistment::default();
        let outline = persist(&transaction, async |transaction| {
            let outline = self.outline(transaction, &mut enlistment).await;
            outline.inspect_err(|fault| {
                report_failure(mover, Event::info(c"GetInitialTeamsRetry"), *fault);
            })
        });
        match outline.await? {
            Outline::Disabled(inventory) => Ok(inventory),
            Outline::Enabled(mut inventory, map) => {
                let end = whole().end().clone();
                let mut begin = Bytes::new();
                while begin < end {
                    let homes = persist(&transaction, async |transaction| {
                        let homes = self.next_homes(transaction, &begin).await;
                        homes.inspect_err(|fault| {
                            let event = Event::info(c"GetInitialTeamsKeyServersRetry");
                            report_failure(mover, event, *fault);
                        })
                    })
                    .await?;
                    homes.iter().for_each(|(keys, placement)| {
                        inventory.settle(keys.begin(), placement, &map);
                    });
                    let (last, _) = homes.last().expect("some shards are read");
                    begin = last.end().clone();
                    transaction.reset();
                }
                inventory.homes.push(Home {
                    begin: end,
                    ..Home::default()
                });
                if mover.rules().encoded_locations.is_on() && !inventory.moves.is_empty() {
                    inventory.check_moves(mover);
                }
                Ok(inventory)
            }
        }
    }
}

pub async fn take_inventory<M: Mover>(
    mover: M,
    stock: impl Stock<TransactionOf<M>>,
    request: Request,
) -> Result<Inventory, Fault> {
    let surveyor = Surveyor {
        mover,
        stock,
        request,
    };
    surveyor.survey().await
}
