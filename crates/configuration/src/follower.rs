use std::{collections::BTreeMap, rc::Rc};

use bytes::Bytes;
use crustacean_coordination::{ask::Ask, codec::Coded};
use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Odds, Setting, Site},
    priority::Priority,
};

use crate::{
    archive::{Archive, Enrolment},
    generation::Generation,
    key::ConfigKey,
    mutation::{Change, Changes, Knob},
    recorder::Recorder,
    setback::{Setback, deliver},
    span::Span,
    station::{Station, Tally},
};

const COMPACTED: Setback = Setback::refused(ErrorCode::VERSION_ALREADY_COMPACTED);
const BEHIND: Setback = Setback::refused(ErrorCode::PROCESS_BEHIND);
const OUTDATED: Setback = Setback::refused(ErrorCode::TRANSACTION_TOO_OLD);
const NOBODY: u64 = 0;
const SLOW_CHANGES: Site = Site {
    component: "ConfigNode",
    number: 1,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Wanted {
    pub seen: Version,
    pub until: Version,
}

impl Coded for Wanted {
    fn write(&self, output: &mut Vec<u8>) {
        self.seen.0.write(output);
        self.until.0.write(output);
    }

    fn read(input: &mut Bytes) -> Result<Self, Fault> {
        Ok(Self {
            seen: Version(i64::read(input)?),
            until: Version(i64::read(input)?),
        })
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Snapshot(pub BTreeMap<ConfigKey, Knob>);

impl Coded for Snapshot {
    fn write(&self, output: &mut Vec<u8>) {
        (self.0.len() as i32).write(output);
        self.0.iter().for_each(|(key, knob)| {
            key.write(output);
            knob.write(output);
        });
    }

    fn read(input: &mut Bytes) -> Result<Self, Fault> {
        let count = i32::read(input)?;
        (0..count)
            .map(|_| ConfigKey::read(input).and_then(|key| Ok((key, Knob::read(input)?))))
            .collect::<Result<_, _>>()
            .map(Self)
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Contents {
    pub version: Version,
    pub snapshot: Snapshot,
    pub changes: Changes,
}

impl Coded for Contents {
    fn write(&self, output: &mut Vec<u8>) {
        self.version.0.write(output);
        self.snapshot.write(output);
        self.changes.write(output);
    }

    fn read(input: &mut Bytes) -> Result<Self, Fault> {
        Ok(Self {
            version: Version(i64::read(input)?),
            snapshot: Snapshot::read(input)?,
            changes: Changes::read(input)?,
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Quorum {
    Usual,
    SpecialZero,
}

impl Coded for Quorum {
    fn write(&self, output: &mut Vec<u8>) {
        (*self == Self::SpecialZero).write(output);
    }

    fn read(input: &mut Bytes) -> Result<Self, Fault> {
        bool::read(input).map(|special| match special {
            true => Self::SpecialZero,
            false => Self::Usual,
        })
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Rollforward {
    pub rollback: Option<Version>,
    pub known: Version,
    pub target: Version,
    pub changes: Changes,
    pub quorum: Quorum,
}

impl Coded for Rollforward {
    fn write(&self, output: &mut Vec<u8>) {
        self.rollback.map(|rollback| rollback.0).write(output);
        self.known.0.write(output);
        self.target.0.write(output);
        self.changes.write(output);
        self.quorum.write(output);
    }

    fn read(input: &mut Bytes) -> Result<Self, Fault> {
        Ok(Self {
            rollback: Option::read(input)?.map(Version),
            known: Version(i64::read(input)?),
            target: Version(i64::read(input)?),
            changes: Changes::read(input)?,
            quorum: Quorum::read(input)?,
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Standing {
    pub enrolment: Enrolment,
    pub compacted: Version,
    pub generation: Generation,
}

impl Coded for Standing {
    fn write(&self, output: &mut Vec<u8>) {
        self.enrolment.write(output);
        self.compacted.0.write(output);
        self.generation.live.0.write(output);
        self.generation.committed.0.write(output);
    }

    fn read(input: &mut Bytes) -> Result<Self, Fault> {
        Ok(Self {
            enrolment: Enrolment::read(input)?,
            compacted: Version(i64::read(input)?),
            generation: Generation {
                live: Version(i64::read(input)?),
                committed: Version(i64::read(input)?),
            },
        })
    }
}

pub enum FollowerRequest {
    Contents(Ask<i64, Contents>),
    Changes(Ask<Wanted, Changes>),
    Rollforward(Ask<Rollforward, ()>),
    Standing(Ask<(), Standing>),
    Lock(Ask<u64, ()>),
}

pub struct Follower<T: Station> {
    station: Rc<T>,
    archive: Archive<T>,
    recorder: Rc<Recorder<T>>,
}

impl<T: Station> Follower<T> {
    pub fn new(station: Rc<T>, recorder: Rc<Recorder<T>>) -> Self {
        Self {
            archive: Archive::new(station.clone()),
            station,
            recorder,
        }
    }

    pub async fn handle(&self, request: FollowerRequest) -> Result<(), Fault> {
        match request {
            FollowerRequest::Contents(ask) => {
                self.station.count(Tally::SnapshotRequests);
                deliver(ask.reply, self.contents(Version(ask.question)).await)
            }
            FollowerRequest::Changes(ask) => {
                let _turn = self.recorder.turn().await?;
                deliver(ask.reply, self.changes(ask.question).await)
            }
            FollowerRequest::Rollforward(ask) => {
                self.station.count(Tally::RollforwardRequests);
                deliver(ask.reply, self.roll_forward(ask.question).await)
            }
            FollowerRequest::Standing(ask) => {
                self.station.count(Tally::GetCommittedVersionRequests);
                deliver(ask.reply, self.standing().await)
            }
            FollowerRequest::Lock(ask) => {
                self.station.count(Tally::LockRequests);
                deliver(ask.reply, self.lock(ask.question).await)
            }
        }
    }

    pub async fn compact(&self, ask: Ask<i64, ()>) -> Result<(), Fault> {
        self.station.count(Tally::CompactRequests);
        deliver(ask.reply, self.compact_to(Version(ask.question)).await)
    }

    async fn contents(&self, until: Version) -> Result<Contents, Setback> {
        let snapshot = Snapshot(self.archive.knobs().await?);
        let version = self.archive.compacted().await?;
        (version <= until).then_some(()).ok_or(COMPACTED)?;
        let changes = self
            .archive
            .changes(Span::new(version, until, self.station.host())?)
            .await?;
        self.station.host().report(
            Event::info(c"ConfigNodeGettingSnapshot")
                .detail(c"SnapshotVersion", version.0)
                .detail(c"SnapshotSize", snapshot.0.len())
                .detail(c"ChangesSize", changes.mutations.len())
                .detail(c"AnnotationsSize", changes.annotations.len()),
        );
        Ok(Contents {
            version,
            snapshot,
            changes,
        })
    }

    async fn changes(&self, wanted: Wanted) -> Result<Changes, Setback> {
        let host = self.station.host();
        let compacted = self.archive.compacted().await?;
        (compacted <= wanted.seen)
            .then_some(())
            .ok_or(COMPACTED)
            .inspect_err(|_| self.station.count(Tally::FailedChangeRequests))?;
        let committed = self.archive.generation().await?.committed;
        (wanted.until <= committed).then_some(()).ok_or(BEHIND)?;
        if host.misbehaves(SLOW_CHANGES, Odds::Usual) {
            host.pause(host.uniform() * 2.0, Priority::DEFAULT_DELAY)
                .await?;
        }
        let span = Span::new(wanted.seen, wanted.until, host)?;
        let changes = self.archive.changes(span).await?;
        host.report(
            Event::info(c"ConfigNodeSendingChanges")
                .detail(c"ReqLastSeenVersion", wanted.seen.0)
                .detail(c"ReqMostRecentVersion", wanted.until.0)
                .detail(c"CommittedVersion", committed.0)
                .detail(c"NumMutations", changes.mutations.len())
                .detail(c"NumCommits", changes.annotations.len()),
        );
        self.station.count(Tally::SuccessfulChangeRequests);
        Ok(changes)
    }

    async fn roll_forward(&self, request: Rollforward) -> Result<(), Setback> {
        let compacted = self.archive.compacted().await?;
        (compacted <= request.known)
            .then_some(())
            .ok_or(COMPACTED)?;
        let current = self.archive.generation().await?;
        (request.known == current.committed)
            .then_some(())
            .ok_or(OUTDATED)?;
        self.station.host().report(
            Event::info(c"ConfigNodeRollforward")
                .detail(c"RollbackTo", request.rollback.map(|to| to.0))
                .detail(c"Target", request.target.0)
                .detail(c"LastKnownCommitted", request.known.0)
                .detail(c"Committed", current.committed.0)
                .detail(c"CurrentGeneration", current.to_string())
                .detail(c"LastCompactedVersion", compacted.0)
                .detail(c"SpecialZeroQuorum", request.quorum as i64),
        );
        let committed = match request.rollback.filter(|to| *to < current.committed) {
            Some(to) => self.roll_back(to, current.committed, compacted).await?,
            None => current.committed,
        };
        if let Some(first) = request.changes.mutations.first() {
            (first.version > committed)
                .then_some(())
                .ok_or_else(|| Fault::violated("new mutations follow the committed version"))?;
            let generation = Generation {
                committed: request.target,
                live: match request.quorum {
                    Quorum::SpecialZero => current.live,
                    Quorum::Usual => request.target,
                },
            };
            self.recorder.record(&request.changes, generation).await?;
        }
        Ok(())
    }

    async fn roll_back(
        &self,
        to: Version,
        committed: Version,
        compacted: Version,
    ) -> Result<Version, Fault> {
        let undone = Span::new(to, committed, self.station.host())?;
        match self.station.host().setting() {
            Setting::Simulated => drop(self.archive.changes(undone).await?),
            Setting::Real => {}
        }
        self.archive.forget(undone)?;
        if to < compacted {
            self.archive.keep_compacted(to)?;
        }
        Ok(to)
    }

    async fn standing(&self) -> Result<Standing, Setback> {
        let compacted = self.archive.compacted().await?;
        let generation = self.archive.generation().await?;
        Ok(Standing {
            enrolment: self.archive.enrolment().await?,
            compacted,
            generation,
        })
    }

    async fn lock(&self, coordinators: u64) -> Result<(), Setback> {
        let current = self.archive.coordinators().await?;
        if [NOBODY, coordinators].contains(&current) {
            self.station
                .host()
                .report(Event::info(c"ConfigNodeLocking"));
            self.archive.keep_enrolment(Enrolment::Unregistered)?;
            self.archive.keep_lock(Some(coordinators))?;
            self.archive.commit().await?;
        }
        Ok(())
    }

    async fn compact_to(&self, target: Version) -> Result<(), Setback> {
        let compacted = self.archive.compacted().await?;
        self.station.host().report(
            Event::info(c"ConfigNodeCompacting")
                .detail(c"Version", target.0)
                .detail(c"LastCompacted", compacted.0),
        );
        if target > compacted {
            self.fold_history(compacted, target).await?;
        }
        Ok(())
    }

    async fn fold_history(&self, compacted: Version, target: Version) -> Result<(), Fault> {
        let span = Span::new(compacted, target, self.station.host())?;
        let mutations = self.archive.mutations(span).await?;
        self.archive.forget(span)?;
        let reached = mutations.iter().try_fold(compacted, |reached, mutation| {
            let is_set = matches!(mutation.content.change, Change::Set(_));
            self.station.host().report(
                Event::new(Severity::Debug, c"ConfigNodeCompactionApplyingMutation")
                    .detail(c"IsSet", i64::from(is_set))
                    .detail(c"MutationVersion", mutation.version.0)
                    .detail(c"LastCompactedVersion", reached.0)
                    .detail(c"ReqVersion", target.0),
            );
            self.archive
                .apply(&mutation.content)
                .map(|()| mutation.version)
        })?;
        self.archive.keep_compacted(reached)?;
        self.archive.commit().await
    }
}
