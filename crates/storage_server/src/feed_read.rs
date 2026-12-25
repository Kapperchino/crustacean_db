use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};

use crate::feed_copy::{Custody, Extent};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Place {
    Behind,
    Latest,
}

#[repr(u32)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    Starting,
    Normal,
    CatchingUp,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Popped {
    Refused,
    Allowed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Query {
    pub extent: Extent,
    pub place: Place,
    pub mode: Mode,
    pub popped: Popped,
    pub limit: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Stamp {
    pub version: Version,
    pub known_committed: Version,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Snapshot {
    pub latest: Stamp,
    pub emptied: Version,
    pub stored: Version,
    pub fetched: Version,
    pub durably_fetched: Version,
    pub durable: Version,
}

impl Snapshot {
    fn validated(&self) -> Version {
        self.durable.min(self.durably_fetched)
    }

    fn source(&self, query: &Query) -> Source {
        let begin = query.extent.begin;
        let wanted = query.extent.end > self.emptied.next();
        let stored = self.stored != Version::NONE && begin <= self.stored;
        let fetched =
            query.place == Place::Behind && begin <= self.fetched.max(self.durably_fetched);
        let unsettled = fetched && begin <= self.fetched;
        match (wanted, unsettled, stored || fetched) {
            (true, true, _) => Source::UnsettledDisk,
            (true, false, true) => Source::Disk,
            (false, _, _) | (true, false, false) => Source::Memory,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Source {
    Memory,
    Disk,
    UnsettledDisk,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Recorded {
    pub version: Version,
    pub bytes: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Relevance {
    Kept,
    Filtered,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Row {
    pub stamp: Stamp,
    pub bytes: i64,
    pub relevance: Relevance,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ciphers {
    Present,
    Missing,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Scrutiny {
    Off,
    On,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Completeness {
    Partial,
    Complete,
}

pub struct Answer {
    pub completeness: Completeness,
    pub mode: Mode,
}

pub trait Reading: 'static {
    type Host: Host;

    fn host(&self) -> &Self::Host;
    fn query(&self) -> Query;
    fn version(&self) -> Version;
    fn reached(&self, version: Version) -> Operation<()>;
    fn check(&self) -> Result<Custody, Fault>;
    fn snapshot(&self) -> Snapshot;
    fn scrutiny(&self) -> Scrutiny;
    fn first_recorded(&self) -> usize;
    fn recorded(&self, index: usize) -> Option<Recorded>;
    fn remember(&self, index: usize) -> Stamp;
    fn remembered(&self, index: usize) -> Option<Version>;
    fn durably_fetched(&self, version: Version) -> Operation<()>;
    fn lock(&self) -> Operation<()>;
    fn read_disk(&self, extent: Extent) -> Operation<()>;
    fn count_disk_read(&self) -> Result<(), Fault>;
    fn decode(&self) -> Result<Ciphers, Fault>;
    fn fetch_ciphers(&self) -> Operation<()>;
    fn rows(&self) -> usize;
    fn row_version(&self, index: usize) -> Version;
    fn answer_row(&self, index: usize) -> Row;
    fn emptied(&self) -> Version;
    fn is_forced_to_catch_up(&self) -> bool;
    fn answered(&self) -> Option<Version>;
    fn answer_remembered(&self, from: usize);
    fn answer_nothing_new(&self, stamp: Stamp);
    fn report_popped(&self);
    fn finish(&self);
}

pub async fn read_feed(feed: impl Reading) -> Result<Answer, Fault> {
    let query = feed.query();
    let started = feed.version();
    if started < query.extent.begin {
        feed.reached(query.extent.begin).await?;
        feed.host().pause(0.0, Priority::DEFAULT_DELAY).await?;
    }
    match feed.check()? {
        Custody::Kept => Ok(()),
        Custody::Leaving => Err(Fault::genuine(ErrorCode::UNKNOWN_CHANGE_FEED)),
    }?;

    let snapshot = feed.snapshot();
    let scrutiny = feed.scrutiny();
    let recent = remember(&feed, &query, &snapshot);
    let source = snapshot.source(&query);
    let (disk, mode) = match source {
        Source::Memory => {
            feed.answer_remembered(0);
            answer_memory(&feed, &recent);
            (Budget::new(query.limit), Mode::Normal)
        }
        Source::Disk | Source::UnsettledDisk => {
            let stored = Stored {
                feed: &feed,
                query,
                snapshot,
                source,
                scrutiny,
            };
            stored.answer(&recent).await?
        }
    };
    let completeness = answer_latest(&feed, &query, &snapshot, started, &recent, &disk);
    if let (Popped::Refused, true) = (query.popped, query.extent.begin <= feed.emptied()) {
        feed.report_popped();
    }
    feed.finish();
    Ok(Answer { completeness, mode })
}

#[derive(Clone, Copy, Debug)]
struct Budget {
    left: i64,
    last: Option<Stamp>,
}

impl Budget {
    fn new(limit: i64) -> Self {
        Self {
            left: limit,
            last: None,
        }
    }

    fn is_exhausted(&self) -> bool {
        self.left <= 0
    }
}

enum Step {
    Take(Recorded),
    Skip,
    Stop,
}

fn remember(feed: &impl Reading, query: &Query, snapshot: &Snapshot) -> Budget {
    let mut budget = Budget::new(query.limit);
    if query.extent.end > snapshot.emptied.next() {
        let mut index = feed.first_recorded();
        let mut step = next_step(feed, query, snapshot, &budget, index);
        while let Step::Take(recorded) = step {
            budget.left -= recorded.bytes;
            budget.last = Some(feed.remember(index));
            index += 1;
            step = next_step(feed, query, snapshot, &budget, index);
        }
        if let Step::Skip = step {
            budget.left = -1;
        }
    }
    budget
}

fn next_step(
    feed: &impl Reading,
    query: &Query,
    snapshot: &Snapshot,
    budget: &Budget,
    index: usize,
) -> Step {
    let next = feed
        .recorded(index)
        .filter(|next| next.version < query.extent.end)
        .filter(|next| next.version <= snapshot.latest.version)
        .filter(|_| !budget.is_exhausted());
    match (next, query.mode) {
        (None, _) => Step::Stop,
        (Some(_), Mode::CatchingUp) if feed.remembered(0).is_some() => Step::Skip,
        (Some(recorded), _) => Step::Take(recorded),
    }
}

fn answer_memory(feed: &impl Reading, recent: &Budget) {
    if let (Some(last), true) = (recent.last, recent.is_exhausted()) {
        answer_up_to(feed, last);
    }
}

fn answer_up_to(feed: &impl Reading, last: Stamp) {
    if feed
        .answered()
        .is_none_or(|answered| answered < last.version)
    {
        feed.answer_nothing_new(last);
    }
}

fn answer_latest(
    feed: &impl Reading,
    query: &Query,
    snapshot: &Snapshot,
    started: Version,
    recent: &Budget,
    disk: &Budget,
) -> Completeness {
    let latest = snapshot.latest;
    let last = query.extent.end.previous().min(latest.version);
    match (recent.is_exhausted() || disk.is_exhausted(), feed.version()) {
        (false, version) => {
            answer_up_to(
                feed,
                Stamp {
                    version: last,
                    known_committed: match last == latest.version {
                        true => latest.known_committed,
                        false => Version(0),
                    },
                },
            );
            match version == started {
                true => Completeness::Complete,
                false => Completeness::Partial,
            }
        }
        (true, _) => Completeness::Partial,
    }
}

struct Stored<'a, F: Reading> {
    feed: &'a F,
    query: Query,
    snapshot: Snapshot,
    source: Source,
    scrutiny: Scrutiny,
}

impl<F: Reading> Stored<'_, F> {
    async fn answer(&self, recent: &Budget) -> Result<(Budget, Mode), Fault> {
        self.load().await?;
        let disk = self.answer_rows()?;
        let mode = self.next_mode(&disk);
        self.merge(recent, &disk);
        Ok((disk, mode))
    }

    async fn yield_turn(&self) -> Result<(), Fault> {
        self.feed.host().pause(0.0, Priority::DEFAULT_DELAY).await
    }

    async fn load(&self) -> Result<(), Fault> {
        let feed = self.feed;
        if let Source::UnsettledDisk = self.source {
            feed.durably_fetched(self.snapshot.fetched).await?;
            self.yield_turn().await?;
        }
        feed.lock().await?;
        self.yield_turn().await?;
        feed.read_disk(Extent {
            begin: self.query.extent.begin.max(self.snapshot.emptied),
            end: self.query.extent.end,
        })
        .await?;
        feed.count_disk_read()?;
        match feed.decode()? {
            Ciphers::Present => Ok(()),
            Ciphers::Missing => feed.fetch_ciphers().await,
        }
    }

    fn answer_rows(&self) -> Result<Budget, Fault> {
        let feed = self.feed;
        let mut disk = Budget::new(self.query.limit);
        let mut checked = 0;
        for index in 0..feed.rows() {
            checked = self.check_gap(checked, feed.row_version(index))?;
            let row = feed.answer_row(index);
            checked = self.check_row(checked, &row)?;
            disk = Budget {
                left: disk.left - row.bytes,
                last: Some(row.stamp),
            };
        }
        Ok(disk)
    }

    fn unchecked(&self, checked: usize) -> Option<Version> {
        match self.scrutiny {
            Scrutiny::On => self.feed.remembered(checked),
            Scrutiny::Off => None,
        }
    }

    fn check_gap(&self, checked: usize, version: Version) -> Result<usize, Fault> {
        let mut checked = checked;
        while let Some(missed) = self
            .unchecked(checked)
            .filter(|&remembered| remembered < version)
        {
            let emptied = self.feed.emptied();
            let popped_meanwhile = self.source == Source::UnsettledDisk
                && emptied > self.snapshot.emptied
                && missed <= emptied;
            checked = match (self.query.popped, popped_meanwhile) {
                (Popped::Allowed, _) | (Popped::Refused, true) => Ok(checked + 1),
                (Popped::Refused, false) => {
                    Err(Fault::violated("a feed mutation in memory is also on disk"))
                }
            }?;
        }
        Ok(checked)
    }

    fn check_row(&self, checked: usize, row: &Row) -> Result<usize, Fault> {
        let version = row.stamp.version;
        match (self.unchecked(checked) == Some(version), row.relevance) {
            (false, _) => Ok(checked),
            (true, Relevance::Filtered) if version <= self.snapshot.validated() => Err(
                Fault::violated("a feed mutation in memory is not filtered out on disk"),
            ),
            (true, _) => Ok(checked + 1),
        }
    }

    fn next_mode(&self, disk: &Budget) -> Mode {
        let feed = self.feed;
        let far_behind = feed
            .answered()
            .zip(feed.remembered(0))
            .is_some_and(|(answered, remembered)| answered < remembered);
        match (self.query.mode, far_behind && disk.is_exhausted()) {
            (Mode::Normal, _) => Mode::Normal,
            (Mode::Starting | Mode::CatchingUp, true) => Mode::CatchingUp,
            (Mode::Starting, false) if feed.is_forced_to_catch_up() => Mode::CatchingUp,
            (Mode::Starting | Mode::CatchingUp, false) => Mode::Normal,
        }
    }

    fn merge(&self, recent: &Budget, disk: &Budget) {
        let feed = self.feed;
        let last = disk
            .last
            .map_or(self.query.extent.begin.previous(), |last| last.version);
        match (disk.is_exhausted(), disk.last) {
            (true, Some(last)) => answer_up_to(feed, last),
            (true, None) => {}
            (false, stored) => {
                let newer = (0..)
                    .find(|&index| feed.remembered(index).is_none_or(|version| version > last))
                    .unwrap_or_default();
                feed.answer_remembered(newer);
                let skipped = stored.or(recent.last.filter(|_| recent.is_exhausted()));
                if let (None, Some(skipped)) = (feed.answered(), skipped) {
                    feed.answer_nothing_new(skipped);
                }
            }
        }
    }
}
