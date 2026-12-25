use std::{
    collections::BTreeSet,
    future::poll_fn,
    rc::Rc,
    task::{Context, Poll},
};

use crustacean_core::{error::ErrorCode, key::KeyRange};
use crustacean_runtime::{
    assertion::asserting,
    event::{Event, Severity},
    fault::Fault,
    host::Operation,
    priority::Priority,
};
use futures::future::try_join_all;

use crate::{
    census::Part,
    destinations::{Choice, Relay, Scout, Wishes},
    identity::{Id, describe},
    jobs::Job,
    metrics::Metrics,
    moves::new_move_id,
    queue::RelocationQueue,
    reasons::{DESTINATION_NOT_FOUND, MOVE_CANCELLED, SERVER_REMOVED},
    relocation::Relocation,
    reports::range_event,
    team::{Side, Team},
    tuning::Switch,
    world::{Party, Transfer, Transferring, World},
};

const TOO_LONG: f64 = 600.0;
const KEY_SERVERS: &[u8] = b"\xff/keyServers/";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Signal {
    Awaited,
    Given,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stage {
    Underway,
    Concluded,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Leg {
    Stranded,
    Landed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Sighting {
    Moved,
    Checkup,
    Copied,
}

struct Route {
    healthy: Vec<Id>,
    extras: Vec<Id>,
    teams: Vec<Team>,
    total: usize,
}

struct Burden<W: World> {
    queue: Rc<RelocationQueue<W>>,
    carriers: Vec<W::Party>,
    bytes: i64,
    reads: i64,
}

impl<W: World> Burden<W> {
    fn shoulder(queue: Rc<RelocationQueue<W>>, carriers: Vec<W::Party>, metrics: Metrics) -> Self {
        let bytes = metrics.bytes;
        let reads = metrics.read_load(queue.world.tuning().empty_read_penalty);
        carriers
            .iter()
            .for_each(|party| party.add_data_in_flight(bytes));
        carriers
            .iter()
            .for_each(|party| party.add_reads_in_flight(reads));
        Self {
            queue,
            carriers,
            bytes,
            reads,
        }
    }

    async fn refresh(&self) -> Result<(), Fault> {
        try_join_all(self.carriers.iter().map(Party::refresh))
            .await
            .map(|_| ())
    }
}

impl<W: World> Drop for Burden<W> {
    fn drop(&mut self) {
        let (bytes, reads) = (self.bytes, self.reads);
        let carriers = std::mem::take(&mut self.carriers);
        carriers
            .iter()
            .for_each(|party| party.add_data_in_flight(-bytes));
        let world = &self.queue.world;
        let settled = world.pause(world.tuning().metrics_interval, Priority::DEFAULT_DELAY);
        self.queue.crew.start(async move {
            settled.await?;
            carriers
                .iter()
                .for_each(|party| party.add_reads_in_flight(-reads));
            Ok(())
        });
    }
}

struct Voyage<W: World> {
    queue: Rc<RelocationQueue<W>>,
    relocation: Relocation,
    wishes: Wishes,
    severity: Severity,
    began: f64,
    destinations: Vec<Id>,
    fleet: Vec<W::Party>,
    signal: Signal,
    stage: Stage,
    moving: Option<Operation<()>>,
}

pub async fn relocate<W: World>(
    queue: Rc<RelocationQueue<W>>,
    relocation: Relocation,
    cleared: Job,
) -> Result<(), Fault> {
    let mut voyage = Voyage::embark(queue, relocation);
    let outcome = asserting(voyage.sail(&cleared)).await;
    match outcome {
        Ok(()) => Ok(()),
        Err(fault) => {
            voyage.abort(fault);
            voyage.answer_for(fault).await?;
            Err(fault)
        }
    }
}

impl<W: World> Voyage<W> {
    fn embark(queue: Rc<RelocationQueue<W>>, relocation: Relocation) -> Self {
        let began = queue.world.now();
        let wishes = Wishes::new(&queue, &relocation);
        let announcement = queue.pace.announce(began);
        queue.world.report(
            range_event(
                Event::new(announcement.severity, c"RelocateShard")
                    .detail(c"BeginPair", relocation.trace),
                &relocation.keys,
            )
            .detail(c"Priority", i64::from(relocation.urgency.0))
            .detail(c"WantTrueBestIfMoveout", wishes.best_if_moved_out)
            .detail(c"SuppressedEventCount", announcement.muted),
        );
        Self {
            queue,
            relocation,
            wishes,
            severity: announcement.severity,
            began,
            destinations: Vec::new(),
            fleet: Vec::new(),
            signal: Signal::Awaited,
            stage: Stage::Underway,
            moving: None,
        }
    }

    fn record_early(&self, physical_shards: Switch) {
        if self.relocation.restored.is_some() || physical_shards == Switch::Off {
            self.queue
                .moves
                .record(&self.relocation.keys, self.relocation.mover);
        }
    }

    async fn sail(&mut self, cleared: &Job) -> Result<(), Fault> {
        let queue = self.queue.clone();
        let tuning = queue.world.tuning();
        if tuning.encoded_locations.is_on() {
            queue.flights.borrow_mut().commit(&self.relocation);
            cleared.outcome().await?;
            self.report_conflicts(c"DDRelocatorConflictingDataMove");
            self.record_early(tuning.physical_shards);
        }
        let metrics = queue.world.metrics(&self.relocation.keys).await?;
        assert!(
            !self.relocation.sources.is_empty(),
            "a relocation leaves some server"
        );
        let mut excluded = BTreeSet::new();
        let mut leg = Leg::Stranded;
        while leg == Leg::Stranded {
            let choice = Scout::new(&queue, &self.relocation, &self.wishes, &metrics)
                .choose(&mut excluded)
                .await?;
            leg = self.cross(choice, metrics).await?;
        }
        Ok(())
    }

    async fn cross(&mut self, choice: Choice<W::Party>, metrics: Metrics) -> Result<Leg, Fault> {
        let queue = self.queue.clone();
        let tuning = queue.world.tuning();
        if tuning.physical_shards.is_on() {
            self.adopt_shard(choice.shard);
        }
        queue.flights.borrow_mut().commit(&self.relocation);
        let mut route = self.route(&choice);
        self.check_size(&route);
        if self.relocation.restored.is_none() {
            queue.world.reassign(&self.relocation.keys, &route.teams);
        }
        let burden = Burden::shoulder(queue.clone(), self.fleet.clone(), metrics);
        let arrivals = choice
            .destinations
            .iter()
            .flat_map(|destination| destination.party.servers().to_vec())
            .collect();
        queue
            .labour
            .borrow_mut()
            .approach(&mut self.relocation, arrivals, &queue.effort);
        self.report_decision(&route, &metrics);
        self.count_launch(&route);
        let Transferring { moved, copied } = self.transfer(&route);
        self.moving = Some(moved);
        let crossed = asserting(self.ferry(&mut route, copied)).await;
        match crossed {
            Err(fault) if fault.code == SERVER_REMOVED => {
                drop(burden);
                if self.signal == Signal::Awaited {
                    queue
                        .labour
                        .borrow_mut()
                        .retreat(&self.relocation, &queue.effort);
                }
                self.relocation.destinations.clear();
                queue
                    .world
                    .pause(tuning.retry_pause, Priority::DATA_DISTRIBUTION_LAUNCH)
                    .await?;
                Ok(Leg::Stranded)
            }
            Err(fault) => Err(fault),
            Ok(()) => {
                burden.refresh().await?;
                drop(burden);
                self.land(&choice, &metrics);
                Ok(Leg::Landed)
            }
        }
    }

    fn adopt_shard(&mut self, shard: u64) {
        let queue = self.queue.clone();
        let keys = self.relocation.keys.clone();
        if self.relocation.restored.is_none() {
            assert!(shard != 0, "the primary team chose a physical shard");
            let origin = match queue.world.has_physical_shard(shard) {
                true => &queue.reused_shards,
                false => &queue.created_shards,
            };
            origin.set(origin.get() + 1);
            let mover = new_move_id(&queue.world, shard);
            self.relocation.mover = mover;
            queue.world.report(
                Event::info(c"NewDataMoveWithPhysicalShard")
                    .unnamed()
                    .detail(c"DataMoveID", mover.to_string())
                    .detail(c"Reason", self.relocation.cause.name())
                    .detail(c"DataMoveReason", self.relocation.motive as i64),
            );
            queue.flights.borrow_mut().flight(&keys).mover = mover;
            self.report_conflicts(c"DDRelocatorConflictingDataMoveAfterGetTeam");
            queue.moves.record(&keys, mover);
        }
        assert!(
            queue.moves.holder(&keys) == Some(self.relocation.mover),
            "a relocation holds the data move of its range"
        );
    }

    fn route(&mut self, choice: &Choice<W::Party>) -> Route {
        let mut route = Route {
            healthy: Vec::new(),
            extras: Vec::new(),
            teams: Vec::new(),
            total: 0,
        };
        self.destinations.clear();
        for (index, destination) in choice.destinations.iter().enumerate() {
            let party = &destination.party;
            let servers = party.servers();
            route.teams.push(Team::assembled(&servers, side(index)));
            route.total += servers.len();
            match (destination.relay, party.is_healthy()) {
                (Relay::ThroughOne, _) => {
                    let first = self.queue.world.between(0..servers.len() as i64) as usize;
                    self.destinations.push(servers[first]);
                    route.healthy.push(servers[first]);
                    route
                        .extras
                        .extend(servers[..first].iter().chain(&servers[first + 1..]));
                    self.fleet.push(party.clone());
                }
                (Relay::Direct, true) => {
                    self.destinations.extend(servers.iter());
                    route.healthy.extend(servers.iter());
                    self.fleet.push(party.clone());
                }
                (Relay::Direct, false) => self.destinations.extend(servers.iter()),
            }
        }
        route
    }

    fn check_size(&self, route: &Route) {
        let expected = self.queue.world.tuning().team_size;
        if route.total < expected as usize {
            self.queue.world.report(
                Event::new(Severity::Warning, c"IncorrectDestTeamSize")
                    .unnamed()
                    .once_per_second()
                    .detail(c"ExpectedTeamSize", i64::from(expected))
                    .detail(c"DestTeamSize", route.total),
            );
        }
    }

    fn report_decision(&self, route: &Route, metrics: &Metrics) {
        let world = &self.queue.world;
        let keys = &self.relocation.keys;
        let identified = |event: Event| {
            event
                .detail(c"PairId", self.relocation.trace)
                .detail(c"Priority", i64::from(self.relocation.urgency.0))
        };
        let disposed = |event: Event| {
            event
                .detail(c"WantTrueBestIfMoveout", self.wishes.best_if_moved_out)
                .detail(c"IsRestore", i64::from(self.relocation.restored.is_some()))
        };
        let event = match world.tuning().verbose {
            Switch::On => {
                let event = identified(Event::info(c"RelocateShardDecision"));
                disposed(range_event(event, keys)).detail(c"StorageMetrics", metrics.to_string())
            }
            Switch::Off => {
                let event = Event::new(self.severity, c"RelocateShardHasDestination");
                range_event(disposed(identified(event)), keys)
            }
        };
        world.report(
            event
                .detail(c"SourceServers", describe(&self.relocation.sources))
                .detail(c"DestinationTeam", describe(&self.destinations))
                .detail(c"ExtraIds", describe(&route.extras)),
        );
    }

    fn count_launch(&self, route: &Route) {
        let cause = self.relocation.cause;
        let mut census = self.queue.census.borrow_mut();
        census.count(&self.relocation.sources, cause, Part::LaunchedSource);
        census.count(&self.destinations, cause, Part::LaunchedDestination);
        census.count(&route.extras, cause, Part::LaunchedDestination);
    }

    fn transfer(&self, route: &Route) -> Transferring {
        self.queue.world.move_keys(Transfer {
            mover: self.relocation.mover,
            trace: self.relocation.trace,
            keys: &self.relocation.keys,
            destinations: &self.destinations,
            healthy: &route.healthy,
        })
    }

    async fn ferry(&mut self, route: &mut Route, mut copied: Operation<()>) -> Result<(), Fault> {
        let mut checkup = self.next_checkup();
        let mut stage = Stage::Underway;
        while stage == Stage::Underway {
            let sighting =
                poll_fn(|context| self.poll_sighting(&mut checkup, &mut copied, context)).await?;
            match sighting {
                Sighting::Moved if route.extras.is_empty() => {
                    self.mark_copied();
                    stage = Stage::Concluded;
                }
                Sighting::Moved => self.spread(route),
                Sighting::Checkup => {
                    if !self.fleet.iter().all(Party::is_healthy) {
                        self.signal_transferred();
                    }
                    checkup = self.next_checkup();
                }
                Sighting::Copied => {
                    self.mark_copied();
                    self.signal_transferred();
                }
            }
        }
        Ok(())
    }

    fn poll_sighting(
        &mut self,
        checkup: &mut Option<Operation<()>>,
        copied: &mut Operation<()>,
        context: &mut Context<'_>,
    ) -> Poll<Result<Sighting, Fault>> {
        let awaited = Some(copied).filter(|_| self.signal == Signal::Awaited);
        [
            (self.moving.as_mut(), Sighting::Moved),
            (checkup.as_mut(), Sighting::Checkup),
            (awaited, Sighting::Copied),
        ]
        .into_iter()
        .filter_map(|(operation, sighting)| {
            operation.map(|operation| operation.as_mut().poll(context).map_ok(|()| sighting))
        })
        .find(Poll::is_ready)
        .unwrap_or(Poll::Pending)
    }

    fn next_checkup(&self) -> Option<Operation<()>> {
        let world = &self.queue.world;
        (self.signal == Signal::Awaited).then(|| {
            world.pause(
                world.tuning().checkup_interval,
                Priority::DATA_DISTRIBUTION_LAUNCH,
            )
        })
    }

    fn spread(&mut self, route: &mut Route) {
        self.destinations.extend(&route.extras);
        route.healthy.append(&mut route.extras);
        assert_eq!(
            route.total,
            self.destinations.len(),
            "a spread shard reaches every destination"
        );
        self.moving = Some(self.transfer(route).moved);
    }

    fn mark_copied(&self) {
        self.queue
            .flights
            .borrow_mut()
            .copied
            .add(self.relocation.clone());
    }

    fn signal_transferred(&mut self) {
        if self.signal == Signal::Awaited {
            self.signal = Signal::Given;
            self.queue.mailbox.transferred.send(self.relocation.clone());
        }
    }

    fn land(&mut self, choice: &Choice<W::Party>, metrics: &Metrics) {
        let queue = self.queue.clone();
        let world = &queue.world;
        let elapsed = world.now() - self.began;
        world.report(
            self.closing_event()
                .detail(c"Duration", elapsed)
                .detail(c"Result", "Success"),
        );
        world.report(
            Event::info(c"DataMoveStats")
                .detail(c"Duration", elapsed)
                .detail(c"Bytes", metrics.bytes)
                .detail(c"Rate", metrics.bytes as f64 / elapsed)
                .detail(c"Reason", self.relocation.cause.name())
                .detail(c"DataMoveReason", self.relocation.motive as i64)
                .detail(c"DataMoveID", self.relocation.mover)
                .detail(c"DataMoveType", self.relocation.mover.move_type()),
        );
        self.report_slowness(elapsed)
            .into_iter()
            .for_each(|event| world.report(event));
        if self.relocation.keys.begin() == KEY_SERVERS {
            world.report(
                Event::info(c"MovedKeyServerKeys")
                    .unnamed()
                    .detail(c"Dest", describe(&self.destinations))
                    .tracked("MovedKeyServers".to_owned()),
            );
        }
        self.stage = Stage::Concluded;
        self.signal_transferred();
        queue.rate.borrow_mut().add(world.now(), metrics.bytes);
        world.settle(&self.relocation.keys);
        queue.mailbox.landed.send(self.relocation.clone());
        if world.tuning().physical_shards.is_on() {
            let teams: Vec<Team> = choice
                .destinations
                .iter()
                .enumerate()
                .map(|(index, chosen)| Team::assembled(&chosen.party.servers(), side(index)))
                .collect();
            world.place_in_physical_shard(
                &self.relocation.keys,
                match self.relocation.restored {
                    Some(_) => Switch::On,
                    None => Switch::Off,
                },
                &teams,
                self.relocation.mover.first(),
                metrics,
                self.wishes.debug,
            );
        }
    }

    fn abort(&mut self, fault: Fault) {
        let elapsed = self.queue.world.now() - self.began;
        self.queue.world.report(
            self.closing_event()
                .then_because(fault)
                .detail(c"Duration", elapsed),
        );
        self.report_slowness(elapsed)
            .into_iter()
            .for_each(|event| self.queue.world.report(event.because(fault)));
        self.stage = Stage::Concluded;
        self.signal_transferred();
        self.queue.mailbox.landed.send(self.relocation.clone());
    }

    async fn answer_for(&self, fault: Fault) -> Result<(), Fault> {
        match fault.code {
            DESTINATION_NOT_FOUND => {
                let keys: KeyRange = self.relocation.keys.clone();
                self.queue.moves.clone().clear(keys).await?;
                let description = self
                    .relocation
                    .restored
                    .as_ref()
                    .map_or("Empty", |restored| restored.description.as_str());
                self.queue.world.report(
                    Event::new(Severity::Alarm, c"RelocateShardCancelDataMoveTeamNotFound")
                        .unnamed()
                        .detail(c"Src", describe(&self.relocation.sources))
                        .detail(c"DataMoveMetaData", description.to_owned()),
                );
            }
            ErrorCode::OPERATION_CANCELLED | MOVE_CANCELLED => {}
            _ => self.queue.mailbox.failure.settle(Err(fault)),
        }
        Ok(())
    }

    fn closing_event(&self) -> Event {
        Event::new(self.severity, c"RelocateShard").detail(c"EndPair", self.relocation.trace)
    }

    fn report_slowness(&self, elapsed: f64) -> Option<Event> {
        (elapsed > TOO_LONG).then(|| {
            Event::new(Severity::Alarm, c"RelocateShardTooLong")
                .unnamed()
                .detail(c"Duration", elapsed)
                .detail(c"Dest", describe(&self.destinations))
                .detail(c"Src", describe(&self.relocation.sources))
        })
    }

    fn report_conflicts(&self, kind: &'static std::ffi::CStr) {
        let Relocation { keys, mover, .. } = &self.relocation;
        self.queue
            .moves
            .conflicts(keys, *mover)
            .into_iter()
            .for_each(|conflict| {
                self.queue.world.report(
                    Event::info(kind)
                        .detail(c"CurrentDataMoveID", *mover)
                        .detail(c"DataMoveID", conflict.id)
                        .detail(c"Range", &conflict.keys),
                );
            });
    }
}

impl<W: World> Drop for Voyage<W> {
    fn drop(&mut self) {
        if self.stage == Stage::Underway {
            self.abort(Fault::CANCELLED);
        }
    }
}

fn side(collection: usize) -> Side {
    match collection {
        0 => Side::Primary,
        _ => Side::Remote,
    }
}
