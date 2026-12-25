use std::collections::VecDeque;

use crustacean_blob::{
    amplification::{Adjustment, Tuning},
    selection::Placed,
    updater::{
        Ancestry, Arrival, Cargo, Feed, Finished, FirstSnapshot, Flush, Handoff, Kind, Origin,
        Permission, Progress, Rewind, Tenure, Trigger, Updater,
    },
};
use crustacean_core::version::Version;

use crate::granule::Dice;

const START: i64 = 100;
const TUNING: Tuning = Tuning {
    compaction_bytes: 200,
    snapshot_bytes: 400,
    least_share: 0.5,
    decrease: 0.8,
    adjustment: Adjustment::Dynamic,
};

struct Log {
    arrivals: Vec<Arrival>,
    own_feed_since: i64,
}

#[derive(Clone, Copy)]
struct Span {
    to: i64,
    from: i64,
}

impl Log {
    fn grown(dice: &Dice, own_feed_since: i64) -> Self {
        let mut arrivals: Vec<Arrival> = Vec::new();
        let mut version = START;
        let mut floor = START;
        (0..120).for_each(|_| {
            version += 1 + dice.below(4) as i64;
            let crossing = version >= own_feed_since;
            let least = match crossing {
                true => floor.max(own_feed_since),
                false => floor,
            };
            let cargo = match dice.below(12) {
                0 if least < version && version != own_feed_since - 1 => {
                    let to = least + dice.below((version - least) as usize) as i64;
                    floor = version;
                    Cargo::Rollback(Version(to))
                }
                1 => Cargo::Nothing,
                _ => Cargo::Changes(1 + dice.below(15) as u64),
            };
            arrivals.push(Arrival {
                version: Version(version),
                cargo,
            });
        });
        Self {
            arrivals,
            own_feed_since,
        }
    }

    fn rollbacks(&self) -> impl Iterator<Item = Span> + '_ {
        self.arrivals
            .iter()
            .filter_map(|arrival| match arrival.cargo {
                Cargo::Rollback(to) => Some(Span {
                    to: to.0,
                    from: arrival.version.0,
                }),
                _ => None,
            })
    }

    fn lasting(&self) -> Vec<i64> {
        self.arrivals
            .iter()
            .filter(|arrival| matches!(arrival.cargo, Cargo::Changes(_)))
            .map(|arrival| arrival.version.0)
            .filter(|version| {
                self.rollbacks()
                    .all(|span| *version <= span.to || *version > span.from)
            })
            .collect()
    }

    fn read(&self, after: i64, feed: Feed, view: View) -> Vec<Arrival> {
        self.arrivals
            .iter()
            .filter(|arrival| arrival.version.0 > after)
            .filter(|arrival| match feed {
                Feed::Parent => arrival.version.0 < self.own_feed_since,
                Feed::Own => arrival.version.0 >= self.own_feed_since,
            })
            .filter(|arrival| match (view, arrival.cargo) {
                (View::Cleaned, Cargo::Changes(_)) => self
                    .rollbacks()
                    .all(|span| arrival.version.0 <= span.to || arrival.version.0 > span.from),
                _ => true,
            })
            .copied()
            .collect()
    }

    fn known_discarded(&self, version: i64, furthest: i64) -> bool {
        self.rollbacks()
            .any(|span| span.to < version && version < span.from && span.from <= furthest)
    }

    fn may_vanish(&self, version: i64, reached: i64) -> bool {
        self.rollbacks()
            .any(|span| span.to < version && span.from > reached)
    }
}

#[derive(Clone, Copy)]
enum View {
    Everything,
    Cleaned,
}

#[derive(Clone, Debug)]
struct File {
    until: i64,
    kind: Kind,
    changes: Vec<i64>,
    bytes: u64,
    handoff: Handoff,
}

struct Worker<'a> {
    log: &'a Log,
    dice: &'a Dice,
    updater: Updater,
    progress: Progress,
    feed: VecDeque<Arrival>,
    reached: i64,
    furthest: i64,
    buffer: Vec<Arrival>,
    flights: VecDeque<File>,
    durable: Vec<File>,
    snapshots: Vec<i64>,
    compactions: usize,
}

impl<'a> Worker<'a> {
    fn new(log: &'a Log, dice: &'a Dice) -> Self {
        let ancestry = match log.own_feed_since > START + 1 {
            true => Ancestry::Split,
            false => Ancestry::Fresh,
        };
        let first_snapshot = [FirstSnapshot::Durable, FirstSnapshot::InFlight][dice.below(2)];
        let origin = Origin {
            first_snapshot,
            reached: Version(START),
            durable_snapshot: Version(START - dice.below(2) as i64),
            pending_snapshot: Version(START),
            own_feed_since: Version(log.own_feed_since),
            ancestry,
            tenure: Tenure::New,
            landed: Vec::new(),
            snapshot_bytes: None,
        };
        let flights = (first_snapshot == FirstSnapshot::InFlight)
            .then_some(File {
                until: START,
                kind: Kind::Snapshot,
                changes: Vec::new(),
                bytes: 0,
                handoff: Handoff::Unchanged,
            })
            .into_iter()
            .collect();
        let mut progress = Progress {
            compact_after: Version(-1),
            ..Progress::default()
        };
        let updater = Updater::new(origin, TUNING, &mut progress);
        let feed = log.read(START, updater.feed(), View::Everything).into();
        Self {
            log,
            dice,
            updater,
            progress,
            feed,
            reached: START,
            furthest: START,
            buffer: Vec::new(),
            flights,
            durable: Vec::new(),
            snapshots: Vec::new(),
            compactions: 0,
        }
    }

    fn may_finish(&self) -> bool {
        self.flights.front().is_some_and(|file| {
            file.kind == Kind::Snapshot
                || (file.until <= self.reached && !self.log.may_vanish(file.until, self.reached))
        })
    }

    fn finish(&mut self) {
        let file = self.flights.pop_front().unwrap();
        let finished = self
            .updater
            .finish(
                Placed {
                    version: Version(file.until),
                    length: file.bytes as i64,
                },
                300,
            )
            .unwrap();
        let expected = match (file.kind, file.until > self.log.own_feed_since) {
            (Kind::Snapshot, _) => Finished::Snapshot,
            (_, true) => Finished::OwnDelta,
            (_, false) => Finished::ParentDelta,
        };
        assert_eq!(finished, expected);
        match file.kind {
            Kind::Snapshot => self.snapshots.push(file.until),
            Kind::Delta | Kind::Extension => {
                self.progress.committed = self.progress.committed.max(Version(file.until));
                self.durable.push(file);
            }
        }
    }

    fn receive(&mut self) {
        let count = (1 + self.dice.below(3)).min(self.feed.len());
        let batch: Vec<Arrival> = self.feed.drain(..count).collect();
        self.reached = batch.last().unwrap().version.0;
        self.furthest = self.furthest.max(self.reached);
        let receipt = self.updater.receive(&mut self.progress, &batch).unwrap();
        self.buffer
            .extend(receipt.accepted.iter().map(|index| batch[*index]));
        receipt
            .rewind
            .into_iter()
            .for_each(|rewind| self.rewind(rewind));
    }

    fn rewind(&mut self, rewind: Rewind) {
        self.flights.truncate(self.flights.len() - rewind.cancelled);
        self.buffer.truncate(rewind.buffered);
        self.reached = rewind.reread_after.0;
        let view = [View::Everything, View::Cleaned][self.dice.below(2)];
        self.feed = self.log.read(self.reached, rewind.feed, view).into();
    }

    fn advance_feed(&mut self) {
        match (self.feed.is_empty(), self.updater.feed()) {
            (false, _) => self.receive(),
            (true, Feed::Parent) => {
                let boundary = self.log.own_feed_since - 1;
                self.updater
                    .leave_parent(&mut self.progress, Version(boundary))
                    .unwrap();
                self.reached = boundary;
                self.feed = self.log.read(boundary, Feed::Own, View::Everything).into();
            }
            (true, Feed::Own) => {}
        }
    }

    fn write(&mut self, trigger: Trigger) {
        let pending = self.progress.pending_delta;
        let flushed = self.updater.flush(&mut self.progress, trigger).unwrap();
        flushed.into_iter().for_each(|flush| {
            assert_eq!(flush.since, pending);
            self.launch(flush);
        });
        let compacted = self
            .updater
            .compact(&mut self.progress, trigger, i64::from(i32::MAX))
            .unwrap();
        compacted.into_iter().for_each(|compaction| {
            let own = self.progress.pending_delta.0 >= self.log.own_feed_since;
            assert_eq!(compaction.permission == Permission::FromManager, own);
            assert_ne!(
                self.flights.back().map(|last| last.kind),
                Some(Kind::Snapshot)
            );
            self.compactions += 1;
            self.flights.push_back(File {
                until: self.progress.pending_delta.0,
                kind: Kind::Snapshot,
                changes: Vec::new(),
                bytes: 0,
                handoff: Handoff::Unchanged,
            });
            (0..compaction.blocking).for_each(|_| {
                assert!(self.may_finish(), "a blocking file can always finish");
                self.finish();
            });
        });
    }

    fn launch(&mut self, flush: Flush) {
        let changes: Vec<i64> = self
            .buffer
            .drain(..)
            .map(|change| change.version.0)
            .collect();
        assert_eq!(flush.kind == Kind::Extension, {
            let earlier = self
                .durable
                .iter()
                .chain(&self.flights)
                .filter(|file| file.until > self.progress.pending_snapshot.0);
            changes.is_empty() && earlier.map(|file| file.bytes).sum::<u64>() > 0
        });
        self.flights.push_back(File {
            until: flush.until.0,
            kind: flush.kind,
            changes,
            bytes: flush.bytes,
            handoff: flush.handoff,
        });
    }

    fn check(&self) {
        let buffered: u64 = self
            .buffer
            .iter()
            .map(|change| match change.cargo {
                Cargo::Changes(bytes) => bytes,
                _ => unreachable!(),
            })
            .sum();
        assert_eq!(self.progress.buffered_bytes, buffered);
        let recent: Vec<&File> = self
            .durable
            .iter()
            .chain(&self.flights)
            .filter(|file| file.kind != Kind::Snapshot)
            .filter(|file| file.until > self.progress.pending_snapshot.0)
            .collect();
        assert_eq!(
            self.progress.new_file_bytes,
            recent.iter().map(|file| file.bytes).sum::<u64>()
        );
        let durable = self.durable.last().map_or(START, |file| file.until);
        let written: Vec<i64> = self
            .durable
            .iter()
            .flat_map(|file| file.changes.clone())
            .collect();
        let mut lasting = self.log.lasting();
        lasting.retain(|version| *version <= durable);
        assert_eq!(written, lasting, "durable files hold exactly what lasted");
        assert!(self.snapshots.iter().all(|snapshot| *snapshot <= durable));
    }

    fn step(&mut self) {
        let trigger = match self.dice.below(12) {
            0..5 => {
                self.advance_feed();
                Trigger::Idle
            }
            5..9 => {
                if self.may_finish() {
                    self.finish();
                }
                Trigger::Idle
            }
            9 => {
                if !self.log.known_discarded(self.reached, self.furthest) {
                    self.updater.demand(Version(self.reached));
                }
                Trigger::Idle
            }
            10 => {
                self.progress.compact_after = Version(self.reached);
                Trigger::Idle
            }
            _ if self.progress.new_file_bytes + self.progress.buffered_bytes > 0 => {
                Trigger::ReadDriven
            }
            _ => Trigger::Idle,
        };
        self.write(trigger);
        self.check();
    }

    fn drain(&mut self) {
        while !self.feed.is_empty() || self.updater.feed() == Feed::Parent {
            self.advance_feed();
            self.write(Trigger::Idle);
            self.check();
        }
        self.updater.demand(Version(self.reached + 1));
        self.reached += 1;
        self.write(Trigger::Idle);
        while !self.flights.is_empty() {
            assert!(self.may_finish());
            self.finish();
            self.check();
        }
    }
}

#[test]
fn durable_files_hold_every_lasting_change_once() {
    let compactions: usize = (0..300)
        .map(|seed| {
            let dice = Dice::seeded(seed);
            let own_feed_since = [START + 1, START + 40, START + 150][dice.below(3)];
            let log = Log::grown(&dice, own_feed_since);
            let mut worker = Worker::new(&log, &dice);
            (0..200).for_each(|_| worker.step());
            worker.drain();
            let written: Vec<i64> = worker
                .durable
                .iter()
                .flat_map(|file| file.changes.clone())
                .collect();
            assert_eq!(written, log.lasting(), "seed {seed}");
            let handoffs = worker
                .durable
                .iter()
                .filter(|file| file.handoff == Handoff::Completed)
                .count();
            assert_eq!(handoffs, usize::from(own_feed_since > START + 1));
            worker.compactions
        })
        .sum();
    assert!(compactions > 300);
}

#[test]
fn an_unexpected_version_is_refused() {
    let dice = Dice::seeded(1);
    let log = Log {
        arrivals: Vec::new(),
        own_feed_since: START + 1,
    };
    let mut worker = Worker::new(&log, &dice);
    let mut receive = |version| {
        let arrival = Arrival {
            version: Version(version),
            cargo: Cargo::Changes(1),
        };
        worker
            .updater
            .receive(&mut worker.progress, &[arrival])
            .is_ok()
    };
    assert!(!receive(START));
    assert!(receive(START + 1));
    assert!(!receive(START + 1));
    assert!(receive(START + 2));
}

#[test]
fn an_opened_granule_counts_the_deltas_after_its_snapshot() {
    let file = |version, length| Placed {
        version: Version(version),
        length,
    };
    let deltas = [file(10, 100), file(20, 200), file(30, 300), file(40, 400)];
    let mut progress = Progress::default();
    progress.inherit(Version(20), &deltas);
    assert_eq!((progress.new_file_bytes, progress.new_files), (700, 2));
    progress.inherit(Version(40), &deltas);
    assert_eq!((progress.new_file_bytes, progress.new_files), (0, 0));
}

#[test]
fn empty_versions_are_only_compared_with_what_is_buffered() {
    let dice = Dice::seeded(1);
    let log = Log {
        arrivals: Vec::new(),
        own_feed_since: START + 1,
    };
    let receive = |batch: &[(i64, Cargo)]| {
        let mut worker = Worker::new(&log, &dice);
        let arrivals: Vec<Arrival> = batch
            .iter()
            .map(|(offset, cargo)| Arrival {
                version: Version(START + offset),
                cargo: *cargo,
            })
            .collect();
        let received = worker.updater.receive(&mut worker.progress, &arrivals);
        received.map(|receipt| (receipt.accepted, worker.progress.buffered.0 - START))
    };
    let (empty, changes) = (Cargo::Nothing, Cargo::Changes(1));
    let rollback = Cargo::Rollback(Version(START + 1));
    assert_eq!(
        receive(&[
            (9, empty),
            (9, empty),
            (3, changes),
            (7, empty),
            (5, changes)
        ]),
        Ok((vec![2, 4], 5))
    );
    assert_eq!(receive(&[(9, empty), (4, empty)]), Ok((vec![], 0)));
    assert!(receive(&[(9, empty), (0, empty)]).is_err());
    assert!(receive(&[(5, changes), (5, changes)]).is_err());
    assert!(receive(&[(5, changes), (4, empty)]).is_err());
    assert_eq!(
        receive(&[(5, changes), (6, rollback), (2, changes)]),
        Ok((vec![0], 1))
    );
}

#[test]
fn a_forced_flush_names_what_was_gathered_before_it() {
    let dice = Dice::seeded(1);
    let log = Log {
        arrivals: Vec::new(),
        own_feed_since: START + 1,
    };
    let mut worker = Worker::new(&log, &dice);
    let mut flush = |demanded, arrival: Option<Arrival>| {
        arrival.into_iter().for_each(|arrival| {
            let received = worker.updater.receive(&mut worker.progress, &[arrival]);
            assert!(received.is_ok());
        });
        worker.updater.demand(Version(START + demanded));
        let flushed = worker.updater.flush(&mut worker.progress, Trigger::Idle);
        flushed.map(|flush| flush.map(|flush| (flush.gathered, flush.until)))
    };
    let change = Arrival {
        version: Version(START + 12),
        cargo: Cargo::Changes(1),
    };
    assert_eq!(flush(10, None), Ok(Some((None, Version(START + 10)))));
    assert_eq!(
        flush(15, Some(change)),
        Ok(Some((Some(Version(START + 12)), Version(START + 15))))
    );
}
