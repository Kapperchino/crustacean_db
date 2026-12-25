use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;
use crustacean_core::{
    tag::{Locality, Tag},
    version::Version,
};
use crustacean_runtime::{event::Event, fault::Fault, host::Host};

use crate::{
    database::{Database, Dialect, Privilege, Transaction, persevere},
    keys::{self, WorkerStatus},
    slot::Slot,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[repr(transparent)]
pub struct Epoch(pub u64);

pub type Saved = BTreeMap<Tag, Version>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Span {
    pub router_tags: i32,
    pub begin: Version,
    pub end: Version,
}

impl Span {
    fn tags(&self) -> BTreeSet<Tag> {
        (0..self.router_tags)
            .map(|id| Tag {
                locality: Locality::LOG_ROUTER,
                id: id as u16,
            })
            .collect()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Unfinished {
    pub epoch: Epoch,
    pub span: Span,
    pub starts: Saved,
}

struct Search {
    epoch: Epoch,
    span: Span,
    begin: Version,
    missing: BTreeSet<Tag>,
    starts: Saved,
}

impl Search {
    fn describe(&self, tag: Tag, begin: Version, adjusted: Version) -> Event {
        Event::info(c"BackupVersionRange")
            .detail(c"OldEpoch", self.epoch.0 as i64)
            .detail(c"Tag", tag.to_string())
            .detail(c"BeginVersion", begin.0)
            .detail(c"AdjustedBeginVersion", adjusted.0)
            .detail(c"EndVersion", self.span.end.0)
    }

    fn resume(&mut self, host: &impl Host, saved: &Saved) {
        saved.iter().for_each(|(tag, saved)| {
            let next = Version(saved.0 + 1);
            if self.missing.remove(tag) && next < self.span.end {
                let start = next.max(self.begin);
                self.starts.insert(*tag, start);
                host.report(self.describe(*tag, next, start));
            }
        });
    }

    fn finish(mut self, host: &impl Host) -> Option<Unfinished> {
        std::mem::take(&mut self.missing)
            .into_iter()
            .for_each(|tag| {
                self.starts.insert(tag, self.begin);
                host.report(self.describe(tag, self.span.begin, self.begin));
            });
        (!self.starts.is_empty()).then_some(Unfinished {
            epoch: self.epoch,
            span: self.span,
            starts: self.starts,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Tracked {
    total_tags: i32,
    saved: Saved,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Progress(BTreeMap<Epoch, Tracked>);

impl Progress {
    pub fn recorded(mut self, status: &WorkerStatus) -> Result<Self, Fault> {
        let tracked = self.0.entry(status.epoch).or_insert_with(|| Tracked {
            total_tags: status.total_tags,
            saved: Saved::new(),
        });
        tracked
            .saved
            .entry(status.tag)
            .and_modify(|saved| *saved = status.version.max(*saved))
            .or_insert(status.version);
        (tracked.total_tags == status.total_tags)
            .then_some(self)
            .ok_or_else(|| Fault::violated("every worker of an epoch counts the same tags"))
    }

    pub fn at(&self, epoch: Epoch) -> Saved {
        self.0
            .get(&epoch)
            .map(|tracked| tracked.saved.clone())
            .unwrap_or_default()
    }

    pub fn unfinished(
        &mut self,
        host: &impl Host,
        epochs: impl IntoIterator<Item = (Epoch, Span)>,
    ) -> Vec<Unfinished> {
        epochs
            .into_iter()
            .scan(Version(-1), |covered, (epoch, span)| {
                let begin = span.begin.max(*covered);
                *covered = span.end;
                Some(Search {
                    epoch,
                    span,
                    begin,
                    missing: span.tags(),
                    starts: Saved::new(),
                })
            })
            .filter_map(|search| self.complete(host, search))
            .collect()
    }

    fn complete(&mut self, host: &impl Host, mut search: Search) -> Option<Unfinished> {
        let span = search.span;
        self.consolidate(&search);
        match self.0.get(&search.epoch) {
            Some(tracked) => search.resume(host, &tracked.saved),
            None => self
                .0
                .range(..search.epoch)
                .rev()
                .map(|(_, tracked)| &tracked.saved)
                .filter(|saved| saved.values().any(|saved| *saved >= span.begin))
                .for_each(|saved| search.resume(host, saved)),
        }
        search.finish(host)
    }

    fn consolidate(&mut self, search: &Search) {
        let earlier: Saved = search
            .missing
            .iter()
            .filter_map(|tag| {
                self.0
                    .range(..search.epoch)
                    .rev()
                    .find_map(|(_, tracked)| tracked.saved.get(tag))
                    .map(|version| (*tag, *version))
            })
            .collect();
        if let Some(own) = self.0.get_mut(&search.epoch) {
            earlier.into_iter().for_each(|(tag, version)| {
                let saved = own.saved.entry(tag).or_default();
                *saved = version.max(*saved);
            });
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Publicity {
    Reported,
    Silent,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Findings {
    pub jobs: Option<Bytes>,
    pub statuses: Vec<WorkerStatus>,
}

impl Findings {
    pub async fn gather(
        host: &impl Host,
        database: &impl Database,
        row_limit: usize,
        publicity: Publicity,
    ) -> Result<Self, Fault> {
        const PRIVILEGES: [Privilege; 3] = [
            Privilege::SystemKeys,
            Privilege::FirstInLine,
            Privilege::LockAware,
        ];
        let started = Slot::default();
        persevere(
            &database.begin(Dialect::Native),
            &PRIVILEGES,
            async |transaction| {
                let jobs = started.fill(transaction.get(keys::STARTED));
                let rows = transaction.scan(&keys::all_progress(), row_limit);
                let rows = rows.await?.complete()?;
                let jobs = jobs.await?;
                let statuses = rows
                    .iter()
                    .map(|row| {
                        let worker = keys::worker_of(&row.key)?;
                        let status = WorkerStatus::try_from(&row.value)?;
                        match publicity {
                            Publicity::Silent => {}
                            Publicity::Reported => host.report(
                                Event::info(c"GotBackupProgress")
                                    .detail(c"BackupWorker", worker)
                                    .detail(c"Epoch", status.epoch.0 as i64)
                                    .detail(c"Version", status.version.0)
                                    .detail(c"Tag", status.tag.to_string())
                                    .detail(c"TotalTags", i64::from(status.total_tags)),
                            ),
                        }
                        Ok(status)
                    })
                    .collect::<Result<_, Fault>>()?;
                Ok(Self { jobs, statuses })
            },
        )
        .await
    }

    pub fn progress(&self) -> Result<Progress, Fault> {
        self.statuses
            .iter()
            .try_fold(Progress::default(), Progress::recorded)
    }
}
