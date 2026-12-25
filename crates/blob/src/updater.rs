use std::collections::VecDeque;

use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_runtime::fault::Fault;

use crate::{
    amplification::{Amplification, Tuning},
    rollbacks::{Meeting, Rollback, Rollbacks},
    selection::Placed,
};

const MOST_DELTA_FILES: u16 = 20;
const SNAPSHOTS_IN_FLIGHT_ON_OWN_FEED: usize = 1;
const SNAPSHOTS_IN_FLIGHT_ON_PARENT_FEED: usize = 3;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[repr(C)]
pub struct Progress {
    pub new_file_bytes: u64,
    pub buffered_bytes: u64,
    pub buffered: Version,
    pub pending_delta: Version,
    pub pending_snapshot: Version,
    pub committed: Version,
    pub compact_after: Version,
    pub new_files: u16,
}

impl Progress {
    pub fn inherit(&mut self, snapshot: Version, deltas: &[Placed]) {
        self.start_cycle();
        deltas
            .iter()
            .filter(|file| file.version > snapshot)
            .for_each(|file| self.count_file(file.length as u64));
    }

    fn begin(&mut self, origin: &Origin) {
        self.inherit(origin.pending_snapshot, &origin.landed);
        self.buffered = origin.reached;
        self.pending_delta = origin.reached;
        self.pending_snapshot = origin.pending_snapshot;
        self.committed = origin.reached;
    }

    fn urgency(&self, trigger: Trigger) -> Urgency {
        let demanded =
            self.compact_after <= self.pending_delta && self.compact_after > self.pending_snapshot;
        match (trigger, demanded) {
            (Trigger::Idle, false) => Urgency::Usual,
            _ => Urgency::Compacting,
        }
    }

    fn start_cycle(&mut self) {
        self.new_file_bytes = 0;
        self.new_files = 0;
    }

    fn count_file(&mut self, bytes: u64) {
        self.new_file_bytes += bytes;
        self.new_files = self.new_files.wrapping_add(1);
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Trigger {
    Idle,
    ReadDriven,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Urgency {
    Usual,
    Compacting,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Feed {
    Parent,
    Own,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ancestry {
    Fresh,
    Split,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Tenure {
    New,
    Inherited,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FirstSnapshot {
    Durable,
    InFlight,
}

#[derive(Clone, Debug)]
pub struct Origin {
    pub first_snapshot: FirstSnapshot,
    pub reached: Version,
    pub durable_snapshot: Version,
    pub pending_snapshot: Version,
    pub own_feed_since: Version,
    pub ancestry: Ancestry,
    pub tenure: Tenure,
    pub landed: Vec<Placed>,
    pub snapshot_bytes: Option<i32>,
}

impl Origin {
    fn feed(&self) -> Feed {
        match self.ancestry {
            Ancestry::Split if after(self.reached) < self.own_feed_since => Feed::Parent,
            _ => Feed::Own,
        }
    }

    fn flights(&self) -> VecDeque<Flight> {
        (self.first_snapshot == FirstSnapshot::InFlight)
            .then_some(Flight {
                version: self.pending_snapshot,
                bytes: 0,
                kind: Kind::Snapshot,
            })
            .into_iter()
            .collect()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Kind {
    Snapshot,
    Delta,
    Extension,
}

#[derive(Clone, Copy, Debug)]
struct Flight {
    version: Version,
    bytes: u64,
    kind: Kind,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Arrival {
    pub version: Version,
    pub cargo: Cargo,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Cargo {
    Nothing,
    Changes(u64),
    Rollback(Version),
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Receipt {
    pub accepted: Vec<usize>,
    pub rewind: Option<Rewind>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Rewind {
    pub reread_after: Version,
    pub feed: Feed,
    pub cancelled: usize,
    pub buffered: usize,
    pub snapshot: SnapshotFate,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum SnapshotFate {
    Kept,
    Cancelled,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Flush {
    pub gathered: Option<Version>,
    pub since: Version,
    pub until: Version,
    pub bytes: u64,
    pub kind: Kind,
    pub handoff: Handoff,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Handoff {
    Unchanged,
    Completed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Compaction {
    pub versions: i64,
    pub bytes: u64,
    pub permission: Permission,
    pub blocking: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Permission {
    FromManager,
    Unneeded,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Finished {
    Snapshot,
    ParentDelta,
    OwnDelta,
}

#[derive(Clone, Copy, Debug, Default)]
struct Intake {
    until: Option<Version>,
    accepted: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Eligibility {
    Ineligible,
    Eligible,
}

pub struct Updater {
    feed: Feed,
    own_feed_since: Version,
    ancestry: Ancestry,
    durable_delta: Version,
    durable_snapshot: Version,
    landed: Vec<Placed>,
    flights: VecDeque<Flight>,
    snapshots_unfinished: usize,
    buffer: Vec<Placed>,
    intake: Intake,
    rollbacks: Rollbacks,
    demands: VecDeque<Version>,
    demanded: Version,
    amplification: Amplification,
    eligibility: Eligibility,
}

fn after(version: Version) -> Version {
    Version(version.0 + 1)
}

#[track_caller]
fn held<T>(value: Option<T>, expectation: &str) -> Result<T, ErrorCode> {
    match value {
        Some(value) => Ok(value),
        None => Err(Fault::violated(expectation).code),
    }
}

impl Updater {
    pub fn new(origin: Origin, tuning: Tuning, progress: &mut Progress) -> Self {
        progress.begin(&origin);
        let flights = origin.flights();
        let mut amplification = Amplification::new(tuning);
        origin
            .snapshot_bytes
            .into_iter()
            .for_each(|bytes| amplification.note_snapshot(bytes));
        Self {
            feed: origin.feed(),
            own_feed_since: origin.own_feed_since,
            ancestry: origin.ancestry,
            durable_delta: origin.reached,
            durable_snapshot: origin.durable_snapshot,
            landed: origin.landed,
            snapshots_unfinished: flights.len(),
            flights,
            buffer: Vec::new(),
            intake: Intake::default(),
            rollbacks: Rollbacks::default(),
            demands: VecDeque::new(),
            demanded: Version(0),
            amplification,
            eligibility: match origin.tenure {
                Tenure::New => Eligibility::Ineligible,
                Tenure::Inherited => Eligibility::Eligible,
            },
        }
    }

    pub fn feed(&self) -> Feed {
        self.feed
    }

    pub fn finish(&mut self, file: Placed, stored_bytes: i32) -> Result<Finished, ErrorCode> {
        let flight = self
            .flights
            .pop_front()
            .ok_or_else(|| Fault::violated("a file is in flight").code)?;
        match flight.kind {
            Kind::Snapshot => {
                self.durable_snapshot = held(
                    (file.version == self.durable_delta).then_some(file.version),
                    "a snapshot follows the durable delta files",
                )?;
                self.landed.clear();
                self.amplification.note_snapshot(stored_bytes);
                self.snapshots_unfinished -= 1;
                Ok(Finished::Snapshot)
            }
            Kind::Delta => {
                self.landed.push(file);
                self.advance(file.version)
            }
            Kind::Extension => {
                let last = self
                    .landed
                    .last_mut()
                    .ok_or_else(|| Fault::violated("an extension follows a delta file").code)?;
                last.version = file.version;
                self.advance(file.version)
            }
        }
    }

    fn advance(&mut self, version: Version) -> Result<Finished, ErrorCode> {
        self.durable_delta = held(
            (self.durable_delta < version).then_some(version),
            "durable delta files advance",
        )?;
        self.rollbacks.settle(version);
        Ok(match version > self.own_feed_since {
            true => Finished::OwnDelta,
            false => Finished::ParentDelta,
        })
    }

    pub fn demand(&mut self, version: Version) -> Version {
        let demand = self.rollbacks.clear_of(version);
        if self.demands.back() < Some(&demand) {
            self.demands.push_back(demand);
        }
        self.demanded = self.demanded.max(demand);
        after(self.demanded)
    }

    pub fn leave_parent(
        &mut self,
        progress: &mut Progress,
        reached: Version,
    ) -> Result<(), ErrorCode> {
        let orderly = self.feed == Feed::Parent && progress.buffered <= reached;
        progress.buffered = held(
            orderly.then_some(reached),
            "the parent feed is read up to its end",
        )?;
        self.feed = Feed::Own;
        self.amplification.reset();
        Ok(())
    }

    pub fn receive(
        &mut self,
        progress: &mut Progress,
        arrivals: &[Arrival],
    ) -> Result<Receipt, ErrorCode> {
        held(
            self.reads_from(arrivals).then_some(()),
            "arrivals belong to the feed being read",
        )?;
        let mut receipt = Receipt::default();
        let mut coming = arrivals.iter().enumerate();
        while let (None, Some((index, arrival))) = (receipt.rewind, coming.next()) {
            let known = receipt
                .accepted
                .last()
                .map_or(progress.buffered, |last| arrivals[*last].version);
            held((arrival.version > known).then_some(()), "arrivals ascend")?;
            match arrival.cargo {
                Cargo::Rollback(to) => {
                    let rollback = Rollback {
                        to,
                        from: arrival.version,
                    };
                    receipt.rewind = self.roll_back(progress, rollback)?;
                }
                Cargo::Changes(bytes) if !self.rollbacks.discards(arrival.version) => {
                    self.buffer(progress, arrival.version, bytes);
                    receipt.accepted.push(index);
                }
                Cargo::Nothing | Cargo::Changes(_) => {}
            }
        }
        match (receipt.rewind, self.intake.until) {
            (None, Some(until)) => progress.buffered = until,
            (Some(rewind), _) => self.intake.until = Some(rewind.reread_after),
            (None, None) => {}
        }
        Ok(receipt)
    }

    fn reads_from(&self, arrivals: &[Arrival]) -> bool {
        let ends = arrivals.first().zip(arrivals.last());
        ends.is_some_and(|(first, last)| match self.feed {
            Feed::Parent => last.version < self.own_feed_since,
            Feed::Own => first.version >= self.own_feed_since,
        })
    }

    fn buffer(&mut self, progress: &mut Progress, version: Version, bytes: u64) {
        self.buffer.push(Placed {
            version,
            length: bytes as i64,
        });
        progress.buffered_bytes += bytes;
        self.intake.until = Some(version);
        self.intake.accepted += 1;
    }

    fn roll_back(
        &mut self,
        progress: &mut Progress,
        rollback: Rollback,
    ) -> Result<Option<Rewind>, ErrorCode> {
        held(
            (rollback.to >= self.durable_delta).then_some(()),
            "durable delta files are never rolled back",
        )?;
        let reached = self
            .buffer
            .last()
            .map_or(progress.pending_delta, |last| last.version);
        match self.rollbacks.meet(rollback)? {
            Meeting::Repeated => Ok(None),
            Meeting::New if reached.max(progress.pending_delta) <= rollback.to => {
                self.rollbacks.pass(rollback);
                Ok(None)
            }
            Meeting::New => self.rewind(progress, rollback).map(Some),
        }
    }

    fn rewind(&mut self, progress: &mut Progress, rollback: Rollback) -> Result<Rewind, ErrorCode> {
        let pending_snapshot = progress.pending_snapshot;
        let flights = self.flights.len();
        let reread_after = match progress.pending_delta > rollback.to {
            true => self.cancel_flights(progress, rollback)?,
            false => self.discard_buffer(progress, rollback),
        };
        self.demands.clear();
        self.demanded = Version(0);
        self.feed = match after(reread_after) < self.own_feed_since {
            true => held(
                (self.ancestry == Ancestry::Split).then_some(Feed::Parent),
                "only a split granule rereads its parent",
            )?,
            false => held(
                (self.feed == Feed::Own).then_some(Feed::Own),
                "a granule rereads the feed it was reading",
            )?,
        };
        Ok(Rewind {
            reread_after,
            feed: self.feed,
            cancelled: flights - self.flights.len(),
            buffered: self.buffer.len(),
            snapshot: match pending_snapshot > progress.pending_snapshot {
                true => SnapshotFate::Cancelled,
                false => SnapshotFate::Kept,
            },
        })
    }

    fn cancel_flights(
        &mut self,
        progress: &mut Progress,
        rollback: Rollback,
    ) -> Result<Version, ErrorCode> {
        let kept = self
            .flights
            .partition_point(|flight| flight.version <= rollback.to);
        self.flights.truncate(held(
            (kept < self.flights.len()).then_some(kept),
            "a rolled back file is in flight",
        )?);
        progress.pending_snapshot = self.durable_snapshot;
        progress.pending_delta = self.durable_delta;
        progress.start_cycle();
        for flight in &self.flights {
            match flight.kind {
                Kind::Snapshot => {
                    progress.pending_snapshot = flight.version;
                    progress.start_cycle();
                }
                Kind::Delta | Kind::Extension => {
                    progress.pending_delta = flight.version;
                    progress.count_file(flight.bytes);
                }
            }
        }
        let pending_snapshot = progress.pending_snapshot;
        self.landed
            .iter()
            .filter(|file| file.version > pending_snapshot)
            .for_each(|file| progress.count_file(file.length as u64));
        self.buffer.clear();
        progress.buffered_bytes = 0;
        progress.buffered = progress.pending_delta;
        self.rollbacks
            .expect_again(rollback, progress.pending_delta);
        Ok(progress.pending_delta)
    }

    fn discard_buffer(&mut self, progress: &mut Progress, rollback: Rollback) -> Version {
        let kept = self
            .buffer
            .partition_point(|buffered| buffered.version <= rollback.to);
        let discarded: i64 = self.buffer.drain(kept..).map(|entry| entry.length).sum();
        progress.buffered_bytes -= discarded as u64;
        progress.buffered = rollback.to;
        self.rollbacks.pass(rollback);
        rollback.from
    }

    pub fn flush(
        &mut self,
        progress: &mut Progress,
        trigger: Trigger,
    ) -> Result<Option<Flush>, ErrorCode> {
        let intake = std::mem::take(&mut self.intake);
        let urgency = progress.urgency(trigger);
        let demand = self.demands.back().copied();
        let filled =
            intake.accepted > 0 && progress.buffered_bytes >= self.amplification.delta_file_bytes();
        let demanded = demand > Some(progress.pending_delta);
        let hurried = urgency == Urgency::Compacting && !self.buffer.is_empty();
        if urgency == Urgency::Compacting {
            self.eligibility = Eligibility::Eligible;
        }
        let until = match (filled, demanded || hurried) {
            (_, true) => Some(
                intake
                    .until
                    .unwrap_or(progress.buffered)
                    .max(demand.unwrap_or_default()),
            ),
            (true, false) => intake.until,
            (false, false) => None,
        };
        until
            .map(|until| self.launch_flush(progress, intake.until, until))
            .transpose()
    }

    fn launch_flush(
        &mut self,
        progress: &mut Progress,
        gathered: Option<Version>,
        until: Version,
    ) -> Result<Flush, ErrorCode> {
        let since = progress.pending_delta;
        let ends = self.buffer.first().zip(self.buffer.last());
        let enclosed =
            ends.is_none_or(|(first, last)| since < first.version && last.version <= until);
        held(
            (enclosed && since < until && progress.buffered <= until).then_some(()),
            "a delta file encloses its mutations",
        )?;
        let kind = match progress.new_file_bytes > 0 && self.buffer.is_empty() {
            true => Kind::Extension,
            false => Kind::Delta,
        };
        let crosses = after(since) < self.own_feed_since && after(until) >= self.own_feed_since;
        let handoff = match (self.ancestry, crosses) {
            (Ancestry::Split, true) => Handoff::Completed,
            _ => Handoff::Unchanged,
        };
        let bytes = std::mem::take(&mut progress.buffered_bytes);
        self.flights.push_back(Flight {
            version: until,
            bytes,
            kind,
        });
        progress.pending_delta = until;
        progress.buffered = until;
        progress.count_file(bytes);
        self.buffer.clear();
        self.demands.retain(|demand| *demand > until);
        self.eligibility = Eligibility::Eligible;
        Ok(Flush {
            gathered,
            since,
            until,
            bytes,
            kind,
            handoff,
        })
    }

    pub fn compact(
        &mut self,
        progress: &mut Progress,
        trigger: Trigger,
        rollback_horizon: i64,
    ) -> Result<Option<Compaction>, ErrorCode> {
        let eligibility = std::mem::replace(&mut self.eligibility, Eligibility::Ineligible);
        let due = progress.urgency(trigger) == Urgency::Compacting
            || progress.new_file_bytes >= self.amplification.compaction_bytes()
            || progress.new_files >= MOST_DELTA_FILES;
        match (eligibility, due) {
            (Eligibility::Eligible, true) => {
                self.launch_compaction(progress, rollback_horizon).map(Some)
            }
            _ => Ok(None),
        }
    }

    fn launch_compaction(
        &mut self,
        progress: &mut Progress,
        rollback_horizon: i64,
    ) -> Result<Compaction, ErrorCode> {
        let follows_deltas = self
            .flights
            .back()
            .is_none_or(|flight| flight.kind != Kind::Snapshot);
        held(
            follows_deltas.then_some(()),
            "a snapshot follows delta files",
        )?;
        let bytes = progress.new_file_bytes;
        let versions = progress.pending_delta.0 - progress.pending_snapshot.0;
        let permission = match progress.pending_delta >= self.own_feed_since {
            true => Permission::FromManager,
            false => {
                self.amplification.fall_behind(bytes as i32);
                Permission::Unneeded
            }
        };
        self.flights.push_back(Flight {
            version: progress.pending_delta,
            bytes: 0,
            kind: Kind::Snapshot,
        });
        self.snapshots_unfinished += 1;
        progress.pending_snapshot = progress.pending_delta;
        progress.start_cycle();
        Ok(Compaction {
            versions,
            bytes,
            permission,
            blocking: self.blocking(progress, permission, rollback_horizon),
        })
    }

    fn blocking(
        &self,
        progress: &Progress,
        permission: Permission,
        rollback_horizon: i64,
    ) -> usize {
        let allowed = match permission {
            Permission::FromManager => SNAPSHOTS_IN_FLIGHT_ON_OWN_FEED,
            Permission::Unneeded => SNAPSHOTS_IN_FLIGHT_ON_PARENT_FEED,
        };
        let lasting = Version(progress.buffered.0 - rollback_horizon).max(progress.committed);
        self.flights
            .iter()
            .rposition(|flight| {
                flight.kind == Kind::Snapshot
                    && flight.version < progress.pending_snapshot
                    && flight.version <= lasting
            })
            .filter(|_| self.snapshots_unfinished > allowed)
            .map_or(0, |last| last + 1)
    }
}
