use std::{
    cell::{Cell, RefCell},
    ops::Range,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_core::{
    error::ErrorCode,
    key::{KeyRange, successor},
    version::Version,
};
use crustacean_runtime::{
    crew::Crew,
    event::Severity,
    fault::Fault,
    host::{Host, Odds, Site},
    permits::Permits,
    priority::Priority,
};

use crate::{
    actor::Actor,
    applying::{
        decoding::{Decoding, MISSING, Prefixes, Replay, TenantMap},
        station::{Commit, Station},
        versions::{NEVER, Versions},
    },
    change::{Change, Kind, METADATA_VERSION},
    file::{
        logs::{Blocks, hashed_key},
        reading::Extent,
    },
    replica::grouping::{Group, GroupedReading, Groups},
    trace::{blame, unsigned},
};

const APPLIED_LOGS: &[u8] = b"\xff\x02/alog/";
const BEGINS: &[u8] = b"\xff/applyMutationsBegin/";
const VERSION_MAPS: &[u8] = b"\xff/applyMutationsKeyVersionMap/";
const VERSION_COUNTS: &[u8] = b"\xff\x02/applyMutationsKeyVersionCount/";
const REST_SECONDS: f64 = 2.0;
const RESTING: Site = Site {
    component: "BackupAgentBase",
    number: 5,
};

pub struct Applier<S: Station> {
    pub station: S,
    pub name: Bytes,
    pub prefixes: Prefixes,
    pub goal: Rc<Cell<Version>>,
    pub versions: Rc<RefCell<Versions>>,
    pub permits: Rc<Permits<S::Host>>,
    pub crew: Crew,
}

struct Source<S: Station> {
    permits: Rc<Permits<S::Host>>,
    groups: Rc<Groups>,
    begin: Bytes,
    _reading: Actor<()>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Filling {
    Open,
    Full,
    Final,
}

struct Batch<S: Station> {
    draft: S::Draft,
    replay: Replay,
    reached: Version,
    sent: i64,
    filling: Filling,
}

impl<S: Station> Batch<S> {
    fn start(station: &S) -> Self {
        Self {
            draft: station.draft(),
            replay: Replay::default(),
            reached: NEVER,
            sent: 0,
            filling: Filling::Open,
        }
    }
}

impl<S: Station> Applier<S> {
    pub async fn run(self, begin: Version) -> Result<(), Fault> {
        let marker = KeyRange::single(Bytes::from_static(METADATA_VERSION));
        self.versions.borrow_mut().cover(&marker, Version(0));
        self.apply(begin).await.inspect_err(|fault| {
            let severity = match fault.code {
                MISSING => Severity::Alarm,
                _ => Severity::Error,
            };
            let event = unsigned(severity, c"ApplyMutationsError");
            blame(self.station.host(), event, *fault);
        })
    }

    async fn apply(&self, mut begin: Version) -> Result<(), Fault> {
        let knobs = *self.station.knobs();
        let mut budget = knobs.least_read_bytes;
        while self.left_from(begin).await? == Extent::Part {
            let count = (knobs.most_read_bytes / budget).max(1);
            let limit = (begin.0 / knobs.versions_per_block + count) * knobs.versions_per_block;
            let end = self.goal.get().min(Version(limit));
            let sources = self.open_sources(begin..end)?;
            budget = ((budget as f64 * knobs.decay) as i64).max(knobs.least_read_bytes);
            let last = sources.len() - 1;
            for (index, source) in sources.iter().enumerate() {
                let until = Some(end).filter(|_| index == last);
                let bytes = self.replay(source, until).await?;
                budget = budget.max((knobs.growth * bytes as f64) as i64);
                self.crew.failure().outcome().transpose()?;
            }
            self.coalesce(end).await?;
            begin = end;
            if self.station.host().misbehaves(RESTING, Odds::Usual) {
                let host = self.station.host();
                host.pause(REST_SECONDS, Priority::DEFAULT_DELAY).await?;
            }
        }
        Ok(())
    }

    async fn left_from(&self, begin: Version) -> Result<Extent, Fault> {
        if begin >= self.goal.get() {
            let everything = self.station.knobs().lock_bytes;
            let permits = self.permits.clone();
            drop(permits.take(everything, Priority::DEFAULT_YIELD).await?);
        }
        Ok(match begin >= self.goal.get() {
            true => Extent::Everything,
            false => Extent::Part,
        })
    }

    fn open_sources(&self, versions: Range<Version>) -> Result<Vec<Source<S>>, Fault> {
        let knobs = self.station.knobs();
        let blocks = Blocks {
            versions: knobs.versions_per_block,
            versions_per_hash: knobs.versions_per_hash,
        };
        let ranges = blocks.ranges(&[APPLIED_LOGS, &self.name].concat(), &versions)?;
        let share = knobs.most_read_bytes / ranges.len() as i64;
        let share = share.max(knobs.least_read_bytes);
        Ok(ranges
            .into_iter()
            .map(|range| self.open_source(range, share))
            .collect())
    }

    fn open_source(&self, range: KeyRange, share: i64) -> Source<S> {
        let permits = Permits::new(self.station.host().clone(), share);
        let groups = Rc::<Groups>::default();
        let begin = range.begin().clone();
        let reading = GroupedReading {
            keeper: self.station.clone(),
            database: self.station.database(),
            permits: permits.clone(),
            groups: groups.clone(),
            range,
        };
        Source {
            permits,
            groups,
            begin,
            _reading: Actor::launch(reading.run()),
        }
    }

    async fn replay(&self, source: &Source<S>, until: Option<Version>) -> Result<i64, Fault> {
        let mut total = 0;
        let mut filling = Filling::Full;
        self.discard_draft();
        self.discard_draft();
        while filling != Filling::Final {
            let mut batch = Batch::start(&self.station);
            while batch.filling == Filling::Open {
                batch = self.fill(source, batch, until).await?;
            }
            filling = batch.filling;
            total += batch.sent;
            if batch.reached != NEVER {
                total += batch.replay.bytes;
                self.send(batch, &source.begin).await?;
            }
        }
        Ok(total)
    }

    fn discard_draft(&self) {
        drop(self.station.draft());
    }

    async fn fill(
        &self,
        source: &Source<S>,
        batch: Batch<S>,
        until: Option<Version>,
    ) -> Result<Batch<S>, Fault> {
        match source.groups.next().await {
            Ok(group) => {
                self.discard_draft();
                source.permits.release(group.bytes());
                self.add(source, batch, group).await
            }
            Err(fault) if fault.code == ErrorCode::END_OF_STREAM => Ok(Batch {
                reached: until.unwrap_or(NEVER).max(batch.reached),
                filling: Filling::Final,
                ..batch
            }),
            Err(fault) => Err(fault),
        }
    }

    async fn add(
        &self,
        source: &Source<S>,
        batch: Batch<S>,
        group: Group,
    ) -> Result<Batch<S>, Fault> {
        let values: Vec<&[u8]> = group.rows.iter().map(|row| row.value.as_ref()).collect();
        let decoding = Decoding {
            station: &self.station,
            prefixes: &self.prefixes,
            version: group.version,
        };
        let value = Bytes::from(values.concat());
        let replay = decoding.replay(&value, &self.versions).await?;
        let tenant_map = replay.tenant_map;
        let mut batch = match (tenant_map, batch.replay.changes.is_empty()) {
            (TenantMap::Changed, false) => {
                self.station.host().report(
                    unsigned(Severity::Info, c"MutationLogRestoreTenantMapChanging")
                        .detail(c"BeginVersion", batch.reached.0),
                );
                let sent = batch.sent + batch.replay.bytes;
                self.send(batch, &source.begin).await?;
                Batch {
                    sent,
                    ..Batch::start(&self.station)
                }
            }
            _ => batch,
        };
        batch.replay.absorb(replay);
        batch.reached = Version(group.version.0 + 1);
        let is_full = batch.replay.bytes >= self.station.knobs().batch_bytes;
        if tenant_map == TenantMap::Changed || is_full {
            batch.filling = Filling::Full;
        }
        Ok(batch)
    }

    async fn send(&self, batch: Batch<S>, begin: &Bytes) -> Result<(), Fault> {
        let Batch {
            draft,
            replay,
            reached,
            ..
        } = batch;
        let progress = Bytes::from([BEGINS, &self.name].concat());
        let prefix = [APPLIED_LOGS, &self.name].concat();
        let end = hashed_key(&prefix, reached, self.station.knobs().versions_per_hash);
        let bookkeeping = [
            Change {
                kind: Kind::SET,
                first: progress.clone(),
                second: Bytes::copy_from_slice(&reached.0.to_le_bytes()),
            },
            Change {
                kind: Kind::CLEAR_RANGE,
                first: begin.clone(),
                second: end,
            },
        ];
        let commit = Commit {
            changes: replay.changes.into_iter().chain(bookkeeping).collect(),
            sealed: replay.sealed.into_iter().chain([None, None]).collect(),
            conflicts: [progress, begin.clone()].map(KeyRange::single).into(),
            snapshot: self.station.committed(),
        };
        self.commit(draft, commit, replay.bytes).await
    }

    async fn commit(&self, draft: S::Draft, commit: Commit, bytes: i64) -> Result<(), Fault> {
        let taking = self.permits.clone().take(bytes, Priority::DEFAULT_YIELD);
        taking.await?.leave(bytes)?;
        let committing = self.station.commit(draft, &commit);
        let permits = self.permits.clone();
        self.crew.add(async move {
            committing.await?;
            permits.release(bytes);
            Ok(())
        });
        Ok(())
    }

    async fn coalesce(&self, end: Version) -> Result<(), Fault> {
        self.discard_draft();
        let draft = self.station.draft();
        let superseded = self.superseded(end);
        match superseded.is_empty() {
            true => Ok(()),
            false => {
                let count = Bytes::from([VERSION_COUNTS, &self.name].concat());
                let bytes = superseded
                    .iter()
                    .map(|change| (change.first.len() + change.second.len()) as i64)
                    .sum();
                let removed = -(superseded.len() as i64);
                let counting = Change {
                    kind: Kind::ADD,
                    first: count.clone(),
                    second: Bytes::copy_from_slice(&removed.to_le_bytes()),
                };
                let commit = Commit {
                    changes: superseded.into_iter().chain([counting]).collect(),
                    sealed: Vec::new(),
                    conflicts: vec![KeyRange::single(count)],
                    snapshot: self.station.committed(),
                };
                self.commit(draft, commit, bytes).await
            }
        }
    }

    fn superseded(&self, end: Version) -> Vec<Change> {
        let is_past = |version: Version| version < end && version != NEVER;
        let versions = self.versions.borrow();
        let mut previous = None;
        versions
            .stretches()
            .filter(|stretch| {
                let joins = previous.is_some_and(is_past) && is_past(stretch.version);
                if !joins {
                    previous = Some(stretch.version);
                }
                joins
            })
            .map(|stretch| {
                let first = Bytes::from([VERSION_MAPS, &self.name, &stretch.begin].concat());
                Change {
                    kind: Kind::CLEAR_RANGE,
                    second: successor(&first),
                    first,
                }
            })
            .collect()
    }
}
