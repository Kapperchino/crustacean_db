use std::{collections::BTreeSet, pin::pin, task::Poll};

use bytes::Bytes;
use crustacean_core::key::KeyRange;
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::Host,
};
use futures::{future::try_join_all, poll};

use crate::{
    arrivals::Arrivals,
    database::{Blank, Database, Dialect, Transaction},
    identity::{Id, describe},
    lease::Intent,
    mover::{
        Interval, Mover, Shipment, Stage, listings, narrated, start_attempt, tag_book,
        warn_when_slow,
    },
    placement::{Holding, Placement, TagBook},
    region_map::{Region, RegionMap, covered, spell_boundaries, uniform},
    reports::range_event,
    transfer::holding,
};

const TWIN_ROUNDS: u32 = 2;

struct Handover {
    destinations: Vec<Id>,
    complete_sources: Vec<Id>,
    servers: BTreeSet<Id>,
}

enum Inspection {
    AlreadyMoved,
    Moving(Handover),
}

enum Progress {
    Settled(Bytes),
    Unready,
}

struct TwinPatience {
    rounds: u32,
    ignored: BTreeSet<Id>,
}

impl TwinPatience {
    fn awaits(&self, twin: Id) -> bool {
        self.rounds > 0 && !self.ignored.contains(&twin)
    }

    fn judge<S: Clone + 'static>(&mut self, arrivals: &Arrivals<S>) {
        let arrived = arrivals.servers.iter().all(|server| server.is_ready());
        let late: Vec<Id> = arrivals
            .twins
            .iter()
            .filter(|twin| !twin.is_ready())
            .map(|twin| twin.id)
            .collect();
        let lacks_twins = arrived && !late.is_empty();
        self.rounds -= u32::from(lacks_twins);
        if lacks_twins && self.rounds == 0 {
            self.ignored.extend(late);
        }
    }
}

pub fn complete_sources(placements: &[Placement]) -> Vec<Id> {
    let (first, rest) = placements.split_first().expect("a range has shards");
    let sources = first.sources.iter().copied();
    sources
        .filter(|source| rest.iter().all(|other| other.sources.contains(source)))
        .collect()
}

type TransactionOf<M> = <<M as Mover>::Database as Database>::Transaction;

struct Settlement<M: Mover> {
    arrivals: Arrivals<M::Server>,
    latest: Option<TransactionOf<M>>,
    permit: Option<M::Permit>,
    mover: M,
    order: Shipment,
    twins: TwinPatience,
    retries: u32,
    reached: Bytes,
}

impl<M: Mover> Settlement<M> {
    fn inspect(&self, regions: &[Region], placements: &[Placement], begin: &Bytes) -> Inspection {
        let mut team: BTreeSet<Id> = self.order.team.iter().copied().collect();
        let has_moved = |placement: &Placement, team: &BTreeSet<Id>| {
            placement.destinations.is_empty()
                && placement.sources.iter().all(|source| team.contains(source))
        };
        let moving = placements
            .iter()
            .position(|placement| !has_moved(placement, &team));
        match moving {
            None => Inspection::AlreadyMoved,
            Some(moving) => {
                let destinations = placements[moving].destinations.clone();
                let actual: BTreeSet<Id> = destinations.iter().copied().collect();
                if actual != team {
                    self.report_other_team(regions, &placements[moving], begin);
                    assert!(!actual.is_empty(), "a moving range has destinations");
                    team = actual;
                }
                placements[moving + 1..]
                    .iter()
                    .filter(|placement| !has_moved(placement, &team))
                    .for_each(|placement| self.compare(&destinations, &placement.destinations));
                let sources = placements.iter().flat_map(|placement| &placement.sources);
                Inspection::Moving(Handover {
                    servers: sources.chain(&destinations).copied().collect(),
                    complete_sources: complete_sources(placements),
                    destinations,
                })
            }
        }
    }

    fn report_other_team(&self, regions: &[Region], placement: &Placement, begin: &Bytes) {
        let event = Event::new(Severity::Warning, c"MoveKeysDestTeamNotIntended");
        self.mover.report(
            range_event(event, &self.order.keys)
                .detail(c"IterationBegin", begin)
                .detail(c"IterationEnd", &self.reached)
                .detail(c"SrcSet", describe_set(&placement.sources))
                .detail(c"DestSet", describe_set(&placement.destinations))
                .detail(c"IntendedTeam", describe_set(&self.order.team))
                .detail(c"KeyServers", spell_boundaries(regions)),
        );
    }

    fn compare(&self, expected: &[Id], found: &[Id]) {
        if expected != found {
            self.mover.report(
                Event::error(c"FinishMoveKeysError")
                    .detail(c"Reason", "dest mismatch")
                    .detail(c"Dest", describe(expected))
                    .detail(c"Dest2", describe(found)),
            );
        }
        assert_eq!(expected, found, "every shard of a move has one destination");
    }

    async fn attempt(
        &mut self,
        transaction: &<M::Database as Database>::Transaction,
        begin: &Bytes,
    ) -> Result<Progress, Fault> {
        let mover = self.mover.clone();
        start_attempt(transaction);
        self.permit = None;
        self.permit = Some(mover.permit(Stage::Finishing).await?);
        let lease = self.order.lease;
        lease.hold(&mover, transaction, Intent::Change).await?;
        let book = tag_book(&mover, transaction).await?;
        let rest = self.order.keys.since(begin);
        let regions = RegionMap::key_servers()
            .read(transaction, &rest, mover.rules().portion())
            .await?;
        let keys = covered(&regions);
        self.reached = keys.end().clone();
        let placements = regions.iter().map(|region| book.decode(&region.value));
        let placements: Vec<Placement> = placements.collect::<Result<_, _>>()?;
        match self.inspect(&regions, &placements, begin) {
            Inspection::AlreadyMoved => {
                let event = Event::info(c"FinishMoveKeysNothingToDo");
                mover.report(
                    range_event(event, &self.order.keys)
                        .detail(c"IterationBegin", begin)
                        .detail(c"IterationEnd", &self.reached),
                );
                Ok(Progress::Settled(self.reached.clone()))
            }
            Inspection::Moving(handover) => {
                self.hand_over(transaction, &book, &keys, &handover).await
            }
        }
    }

    async fn hand_over(
        &mut self,
        transaction: &<M::Database as Database>::Transaction,
        book: &TagBook,
        keys: &KeyRange,
        handover: &Handover,
    ) -> Result<Progress, Fault> {
        let mover = self.mover.clone();
        let interval = Interval::open(
            &mover,
            c"RelocateShard_FinishMoveKeysWaitDurable",
            |event| range_event(event, &self.order.keys),
        );
        self.arrivals = Arrivals::default();
        let awaited = newcomers(
            &handover.destinations,
            &handover.complete_sources,
            &self.order,
        );
        let listed = listings(transaction, awaited.iter().copied()).await?;
        self.permit = None;
        let servers = listed
            .iter()
            .map(|listing| mover.server(listing.as_ref().expect("placed servers are listed")))
            .collect::<Result<_, _>>()?;
        let version = transaction.read_version().await?;
        self.arrivals = Arrivals::expect(&mover, servers, &self.order.keys, version, |twin| {
            self.twins.awaits(twin)
        });
        self.arrivals.settle(&mover).await?;
        self.twins.judge(&self.arrivals);
        let arrived = Arrivals::ready(&self.arrivals.servers).len();
        let present = handover.destinations.len() - awaited.len();
        let ending = interval
            .ending()
            .detail(c"ReadyServers", present + arrived)
            .detail(c"Dests", handover.destinations.len());
        let ending = match self.arrivals.twins.as_slice() {
            [] => ending,
            twins => ending.detail(c"ReadyTSS", Arrivals::ready(twins).len()),
        };
        match arrived == awaited.len() {
            true => {
                let mut recording = pin!(self.record(transaction, book, keys, handover));
                let at_once = poll!(&mut recording);
                mover.report(ending);
                match at_once {
                    Poll::Ready(recorded) => recorded,
                    Poll::Pending => recording.await,
                }?;
                Ok(Progress::Settled(keys.end().clone()))
            }
            false => {
                mover.report(ending);
                Ok(Progress::Unready)
            }
        }
    }

    async fn record(
        &self,
        transaction: &<M::Database as Database>::Transaction,
        book: &TagBook,
        keys: &KeyRange,
        handover: &Handover,
    ) -> Result<(), Fault> {
        let placement = book.encode(&handover.destinations, &[])?;
        RegionMap::key_servers()
            .assign(
                transaction.clone(),
                keys.clone(),
                self.order.keys.clone(),
                uniform(keys, placement),
            )
            .await?;
        let holdings = handover.servers.iter().map(|server| {
            let held = match handover.destinations.contains(server) {
                true => Holding::Assigned,
                false => Holding::Nothing,
            };
            holding(transaction, *server, keys, held)
        });
        try_join_all(holdings).await?;
        transaction.commit().await
    }

    async fn persevere(&mut self, begin: &Bytes) -> Result<Bytes, Fault> {
        let transaction = self.mover.database().begin_untraced(Dialect::Native);
        self.latest = Some(transaction.clone());
        let mut reached = None;
        while reached.is_none() {
            reached = match self.attempt(&transaction, begin).await {
                Ok(Progress::Settled(reached)) => Some(reached),
                Ok(Progress::Unready) => {
                    transaction.reset();
                    None
                }
                Err(fault) => {
                    transaction.recover(fault).await?;
                    self.retries += 1;
                    self.complain(fault, begin);
                    None
                }
            };
        }
        Ok(reached.expect("the range was settled"))
    }

    fn complain(&self, fault: Fault, begin: &Bytes) {
        let severity = match self.retries {
            20 => Some(Severity::Alarm),
            retries if retries % 10 == 0 => Some(Severity::Warning),
            _ => None,
        };
        severity.into_iter().for_each(|severity| {
            let event = Event::new(severity, c"RelocateShard_FinishMoveKeysRetrying");
            self.mover.report(
                range_event(event.because(fault), &self.order.keys)
                    .detail(c"IterationBegin", begin)
                    .detail(c"IterationEnd", &self.reached),
            );
        });
    }

    async fn run(&mut self) -> Result<(), Fault> {
        let mut begin = self.order.keys.begin().clone();
        while begin < *self.order.keys.end() {
            begin = self.persevere(&begin).await?;
        }
        Ok(())
    }
}

fn describe_set(servers: &[Id]) -> String {
    let servers: BTreeSet<Id> = servers.iter().copied().collect();
    describe(&servers.into_iter().collect::<Vec<_>>())
}

pub fn newcomers(destinations: &[Id], complete_sources: &[Id], order: &Shipment) -> Vec<Id> {
    let arrived = |id: &Id| order.remote.is_on() && complete_sources.contains(id);
    let newcomers = destinations.iter().copied();
    newcomers.filter(|id| !arrived(id)).collect()
}

pub async fn settle<M: Mover>(mover: M, order: Shipment) -> Result<(), Fault> {
    let _warning = warn_when_slow(&mover, c"FinishMoveKeysTooLong", &order.team);
    mover.database().spend(Blank::Transaction);
    assert!(!order.team.is_empty(), "a move has destinations");
    let interval = Interval::open(&mover, c"RelocateShard_FinishMoveKeys", |event| {
        range_event(event, &order.keys)
    });
    let failure = |fault| Some(interval.ending().then_because(fault));
    let mut settlement = Settlement {
        arrivals: Arrivals::default(),
        latest: None,
        permit: None,
        twins: TwinPatience {
            rounds: TWIN_ROUNDS,
            ignored: BTreeSet::new(),
        },
        retries: 0,
        reached: Bytes::new(),
        mover: mover.clone(),
        order,
    };
    narrated(&mover, failure, settlement.run()).await?;
    mover.report(interval.ending());
    Ok(())
}
