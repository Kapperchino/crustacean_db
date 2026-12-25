use std::{collections::VecDeque, convert::Infallible, ffi::CStr, future::poll_fn, task::Poll};

use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};

const LONG_COMMIT: f64 = 60.0;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Sharing {
    Shared,
    Separate,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reporting {
    On,
    Off,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Tuning {
    pub commit_bytes: i64,
    pub remembered_commits: usize,
    pub budget: Sharing,
    pub late_commits: Reporting,
    pub late_engine_work: Reporting,
    pub commit_reports: f64,
    pub engine_reports: f64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Budget {
    Left,
    Used,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Errand {
    Checkpoint,
    Removal,
    Addition,
}

impl Errand {
    fn satisfied(self) -> Event {
        Event::new(
            Severity::Debug,
            match self {
                Self::Checkpoint => c"CheckpointVersionSatisfied",
                Self::Removal => c"RemoveRangeVersionSatisfied",
                Self::Addition => c"AddRangeVersionSatisfied",
            },
        )
    }

    fn version_name(self) -> &'static CStr {
        match self {
            Self::Checkpoint => c"CheckPointVersion",
            Self::Removal => c"RemoveRangeVersion",
            Self::Addition => c"AddRangeVersion",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Due {
    Now,
    Later,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Amount {
    Limited,
    Unlimited,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Progress {
    Partial,
    Complete,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Written {
    pub reached: Version,
    pub left: i64,
    pub progress: Progress,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Custody {
    Kept,
    Leaving,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Feed {
    pub fetched: Option<Version>,
    pub durably_fetched: Version,
    pub stored: Version,
    pub custody: Custody,
    pub cleaned_at: Option<Version>,
}

impl Feed {
    fn already_fetched(&self) -> Version {
        self.fetched.unwrap_or(NOTHING).max(self.durably_fetched)
    }

    fn is_cleaned_by(&self, version: Version) -> bool {
        self.custody == Custody::Leaving
            && self.cleaned_at.is_some_and(|cleaned| cleaned <= version)
    }
}

const NOTHING: Version = Version(-1);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Rest {
    UntilNextCommit,
    None,
}

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Commit {
    pub sequence: i64,
    pub incomplete_seconds: f64,
    pub commit_seconds: f64,
    pub seconds: f64,
    pub writing_since: f64,
    pub closing_since: f64,
    pub committing_since: f64,
    pub mutation_bytes: i64,
    pub fetched_bytes: i64,
}

impl Commit {
    fn describe(&self, reason: &'static str) -> Event {
        Event::info(c"UpdateStorageCommitStats")
            .detail(c"LogReason", reason)
            .detail(c"SequenceID", self.sequence)
            .detail(c"IncompleteCommitDuration", self.incomplete_seconds)
            .detail(c"CommitDuration", self.commit_seconds)
            .detail(c"Duration", self.seconds)
            .detail(c"BeforeStorageUpdates", self.writing_since)
            .detail(c"BeforeStorageCommit", self.closing_since)
            .detail(c"WhenCommit", self.committing_since)
            .detail(c"MutationBytes", self.mutation_bytes)
            .detail(c"FetchKeyBytes", self.fetched_bytes)
    }
}

pub trait Store {
    type Host: Host;
    fn host(&self) -> &Self::Host;
    fn tuning(&self) -> Tuning;
    fn oldest(&self) -> Version;
    fn durable(&self) -> Version;
    fn desired(&self) -> Version;
    fn reboots_after(&self) -> Version;
    fn disabled_until(&self) -> f64;
    fn budget(&self) -> Budget;
    fn grant(&self, bytes: i64);
    fn renew_budget(&self);
    fn needed(&self, version: Version) -> Operation<()>;
    fn rested(&self) -> Operation<()>;
    fn rest(&self, rest: Rest);

    fn open_round(&self);
    fn close_round(&self, outcome: Result<(), Fault>);

    fn drop_stale_checkpoints(&self, version: Version);
    fn next(&self, errand: Errand) -> Option<Version>;
    fn add_ranges(&self) -> Operation<()>;
    fn map_added_ranges(&self);
    fn unmap_removed_ranges(&self);
    fn remove_ranges(&self);
    fn create_checkpoints(&self) -> Operation<()>;
    fn forget_checkpoints(&self);

    fn write(&self, after: Version, until: Version, left: i64, amount: Amount) -> Written;
    fn forget(&self, version: Version) -> Operation<()>;
    fn write_moved(&self, after: Version, until: Version);
    fn record(&self, version: Version);

    fn changed_feeds(&self, version: Version) -> usize;
    fn feed(&self, index: usize) -> Option<Feed>;
    fn write_feed(&self, index: usize, after: Version, until: Version) -> usize;
    fn feed_reached(&self, index: usize, version: Version);
    fn fetch_continues(&self, index: usize);
    fn trim_feed(&self, index: usize, version: Version);
    fn feed_durably_fetched(&self, index: usize, version: Version);
    fn feed_fetch_ended(&self, index: usize);
    fn drop_cleaned_feeds(&self, version: Version);
    fn count_feed_mutations(&self, count: usize);

    fn written(&self, seconds: f64, version: Version) -> i64;
    fn can_commit(&self) -> Operation<()>;
    fn commit(&self) -> i64;
    fn committed(&self) -> Operation<()>;
    fn fetched_bytes(&self) -> i64;
    fn engine_reports_its_work(&self) -> Reporting;
    fn report_engine_work(&self, reason: &'static CStr);
    fn commit_took(&self, seconds: f64);

    fn lock(&self) -> Operation<()>;
    fn unlock(&self);
    fn release_log(&self);
    fn advance(&self, version: Version) -> Progress;
    fn advancing_took(&self, seconds: f64);
}

struct Fetch {
    feed: usize,
    version: Version,
}

struct Round {
    started: Version,
    reached: Version,
    desired: Version,
    left: i64,
    amount: Amount,
    checkpoint: Due,
    removal: Due,
    addition: Due,
    fetches: Vec<Fetch>,
    feeds: usize,
    feed_mutations: usize,
}

pub async fn make_durable(store: impl Store) -> Result<Infallible, Fault> {
    let mut commits = VecDeque::new();
    loop {
        let spare = commits
            .len()
            .saturating_sub(store.tuning().remembered_commits);
        commits.drain(..spare);
        run_round(&store, &mut commits).await?;
    }
}

fn holds(condition: bool, expectation: &'static str) -> Result<(), Fault> {
    condition
        .then_some(())
        .ok_or_else(|| Fault::violated(expectation))
}

async fn run_round<S: Store>(store: &S, commits: &mut VecDeque<Commit>) -> Result<(), Fault> {
    wait_for_work(store).await?;
    let mut round = Round::plan(store).await?;
    let mut commit = Commit {
        writing_since: store.host().now(),
        ..Commit::default()
    };
    round.write_mutations(store).await?;
    commit.mutation_bytes = store.tuning().commit_bytes - round.left;
    round.share_budget(store).await?;
    round.map_ranges(store)?;
    round.write_moved(store);
    round.write_feeds(store).await?;
    round.finish_writing(store, &mut commit);
    store.can_commit().await?;
    round.commit(store, &mut commit);
    commits.push_back(commit);
    let outcome = committed(store, round.left).await;
    report_failure(store, commits, &outcome);
    outcome?;
    if let Some(commit) = commits.back_mut() {
        report_commit(store, commit);
    }
    round.finish_ranges(store)?;
    round.create_checkpoints(store).await?;
    round.reboot(store)?;
    round.trim_feeds(store).await?;
    round.settle_fetches(store);
    store.drop_cleaned_feeds(round.reached);
    store.count_feed_mutations(round.feed_mutations);
    store.close_round(Ok(()));
    store.host().pause(0.0, Priority::UPDATE_STORAGE).await?;
    advance(store, round.reached).await?;
    store.renew_budget();
    rest_within_budget(store).await
}

async fn wait_for_work(store: &impl Store) -> Result<(), Fault> {
    holds(
        store.durable() == store.oldest(),
        "the oldest version is the durable one between rounds",
    )?;
    let host = store.host();
    let disabled = store.disabled_until() - host.now();
    if disabled > 0.0 {
        host.pause(disabled, Priority::UPDATE_STORAGE).await?;
    }
    if store.budget() == Budget::Left {
        store.needed(Version(store.oldest().0 + 1)).await?;
    }
    host.pause(0.0, Priority::UPDATE_STORAGE).await
}

async fn rest_within_budget(store: &impl Store) -> Result<(), Fault> {
    match store.budget() {
        Budget::Left => store.rested().await,
        Budget::Used => Ok(()),
    }
}

impl Round {
    async fn plan(store: &impl Store) -> Result<Self, Fault> {
        store.open_round();
        let started = store.oldest();
        let mut round = Self {
            started,
            reached: started,
            desired: store.desired(),
            left: store.tuning().commit_bytes,
            amount: Amount::Limited,
            checkpoint: Due::Later,
            removal: Due::Later,
            addition: Due::Later,
            fetches: Vec::new(),
            feeds: 0,
            feed_mutations: 0,
        };
        store.drop_stale_checkpoints(started);
        round.checkpoint = round.accept(store, Errand::Checkpoint);
        round.removal = round.accept(store, Errand::Removal);
        round.addition = round.accept(store, Errand::Addition);
        if round.addition == Due::Now {
            store.add_ranges().await?;
            store.host().mention(
                Event::new(Severity::Verbose, c"SSAddKVSRangeEnd"),
                |event| {
                    event
                        .detail(c"Version", version_of(store, Errand::Addition))
                        .detail(c"DurableVersion", store.durable().0)
                },
            );
            round.amount = Amount::Unlimited;
        }
        Ok(round)
    }

    fn accept(&mut self, store: &impl Store, errand: Errand) -> Due {
        match store.next(errand).filter(|next| *next <= self.desired) {
            None => Due::Later,
            Some(next) => {
                store.host().report(
                    errand
                        .satisfied()
                        .detail(c"DesiredVersion", self.desired.0)
                        .detail(c"DurableVersion", store.durable().0)
                        .detail(errand.version_name(), next.0),
                );
                self.desired = next;
                Due::Now
            }
        }
    }

    async fn write_mutations(&mut self, store: &impl Store) -> Result<(), Fault> {
        let mut progress = Progress::Partial;
        while progress == Progress::Partial {
            let written = store.write(self.reached, self.desired, self.left, self.amount);
            self.reached = written.reached;
            self.left = written.left;
            store.forget(self.reached).await?;
            if let Some(turn) = store.host().give_way(Priority::UPDATE_STORAGE) {
                turn.await?;
            }
            progress = written.progress;
        }
        Ok(())
    }

    async fn share_budget(&self, store: &impl Store) -> Result<(), Fault> {
        match (store.tuning().budget, self.left) {
            (Sharing::Shared, 1..) => {
                store.grant(self.left);
                rest_within_budget(store).await
            }
            _ => Ok(()),
        }
    }

    fn map_ranges(&self, store: &impl Store) -> Result<(), Fault> {
        if self.removal == Due::Now {
            self.reports(store, c"RemoveKVSRangesVersionDurable", Errand::Removal)?
                .then(|| store.unmap_removed_ranges());
        }
        if self.addition == Due::Now {
            let next = version_of(store, Errand::Addition);
            store.host().mention(
                Event::new(Severity::Verbose, c"SSAddKVSRangeMetaData"),
                |event| {
                    event
                        .detail(c"NewDurableVersion", self.reached.0)
                        .detail(c"DesiredVersion", self.desired.0)
                        .detail(c"OldestRemoveKVSRangesVersion", next)
                },
            );
            holds(
                self.reached.0 == next && self.reached == self.desired,
                "ranges are added at the version that becomes durable",
            )?;
            store.map_added_ranges();
        }
        Ok(())
    }

    fn reports(
        &self,
        store: &impl Store,
        kind: &'static CStr,
        errand: Errand,
    ) -> Result<bool, Fault> {
        let next = version_of(store, errand);
        store.host().report(
            Event::new(Severity::Debug, kind)
                .detail(c"NewDurableVersion", self.reached.0)
                .detail(c"DesiredVersion", self.desired.0)
                .detail(
                    match errand {
                        Errand::Checkpoint => c"SmallestCheckPointVersion",
                        Errand::Removal | Errand::Addition => c"OldestRemoveKVSRangesVersion",
                    },
                    next,
                ),
        );
        holds(
            self.reached.0 <= next,
            "a round stops at the first version with an errand",
        )?;
        Ok(self.reached.0 == next)
    }

    fn write_moved(&self, store: &impl Store) {
        store.host().report(
            Event::new(Severity::Debug, c"MoveInUpdatesPrePersist")
                .detail(c"NewOldestVersion", self.reached.0)
                .detail(c"StartOldestVersion", self.started.0),
        );
        store.write_moved(self.started, self.reached);
    }

    async fn write_feeds(&mut self, store: &impl Store) -> Result<(), Fault> {
        self.feeds = store.changed_feeds(self.reached);
        for index in 0..self.feeds {
            if let Some(feed) = store
                .feed(index)
                .filter(|feed| !feed.is_cleaned_by(self.reached))
            {
                self.write_feed(store, index, feed)?;
                if let Some(turn) = store.host().give_way(Priority::UPDATE_STORAGE) {
                    turn.await?;
                }
            }
        }
        Ok(())
    }

    fn write_feed(&mut self, store: &impl Store, index: usize, feed: Feed) -> Result<(), Fault> {
        let fetched = feed.already_fetched();
        self.feed_mutations += store.write_feed(index, fetched, self.reached);
        let feed = store
            .feed(index)
            .ok_or_else(|| Fault::violated("a feed stays while it is written"))?;
        if let (Some(version), Custody::Kept) = (feed.fetched, feed.custody) {
            self.fetches.push(Fetch {
                feed: index,
                version,
            });
        }
        if fetched > feed.stored {
            store.feed_reached(index, fetched.min(self.reached));
            if fetched > self.reached {
                store.fetch_continues(index);
            }
        }
        Ok(())
    }

    fn finish_writing(&self, store: &impl Store, commit: &mut Commit) {
        if self.started != self.reached {
            store.record(self.reached);
        }
        let seconds = store.host().now() - commit.writing_since;
        commit.fetched_bytes = store.written(seconds, self.reached);
        commit.closing_since = store.host().now();
    }

    fn commit(&self, store: &impl Store, commit: &mut Commit) {
        commit.sequence = store.commit();
        store.rest(match self.left > 0 {
            true => Rest::UntilNextCommit,
            false => Rest::None,
        });
        commit.committing_since = store.host().now();
    }

    fn finish_ranges(&self, store: &impl Store) -> Result<(), Fault> {
        if self.removal == Due::Now {
            self.reports(store, c"RemoveKVSRangesComitted", Errand::Removal)?
                .then(|| store.remove_ranges());
        }
        Ok(())
    }

    async fn create_checkpoints(&self, store: &impl Store) -> Result<(), Fault> {
        if self.checkpoint == Due::Now
            && self.reports(store, c"CheckpointVersionDurable", Errand::Checkpoint)?
        {
            store.create_checkpoints().await?;
            holds(
                store.next(Errand::Checkpoint) == Some(self.reached),
                "a checkpoint is created at its version",
            )?;
            store.forget_checkpoints();
        }
        Ok(())
    }

    fn reboot(&self, store: &impl Store) -> Result<(), Fault> {
        let awaited = store.reboots_after();
        if self.reached > awaited {
            store.host().report(
                Event::info(c"RebootWhenDurableTriggered")
                    .detail(c"NewOldestVersion", self.reached.0)
                    .detail(c"RebootAfterDurableVersion", awaited.0),
            );
            let reboot = Fault::genuine(ErrorCode::PLEASE_REBOOT);
            store.close_round(Err(reboot));
            Err(reboot)?;
        }
        Ok(())
    }

    async fn trim_feeds(&self, store: &impl Store) -> Result<(), Fault> {
        for index in 0..self.feeds {
            if store.feed(index).is_some() {
                store.trim_feed(index, self.reached);
                if let Some(turn) = store.host().give_way(Priority::UPDATE_STORAGE) {
                    turn.await?;
                }
            }
        }
        Ok(())
    }

    fn settle_fetches(&self, store: &impl Store) {
        self.fetches
            .iter()
            .filter(|fetch| {
                store
                    .feed(fetch.feed)
                    .is_some_and(|feed| feed.cleaned_at.is_none())
            })
            .for_each(|fetch| settle_fetch(store, fetch));
    }
}

async fn committed(store: &impl Store, left: i64) -> Result<(), Fault> {
    let mut progress = Progress::Partial;
    while progress == Progress::Partial {
        progress = commit_or_delay(store).await?;
        if progress == Progress::Partial {
            store.host().report(
                Event::new(Severity::Warning, c"CommitTooLong")
                    .detail(c"FetchBytes", store.fetched_bytes())
                    .detail(c"CommitBytes", store.tuning().commit_bytes - left),
            );
            report_late_engine_work(store, c"CommitTooLong");
        }
    }
    Ok(())
}

async fn commit_or_delay(store: &impl Store) -> Result<Progress, Fault> {
    let mut committed = store.committed();
    let mut delay = None;
    poll_fn(|context| match committed.as_mut().poll(context) {
        Poll::Ready(outcome) => Poll::Ready(outcome.map(|()| Progress::Complete)),
        Poll::Pending => delay
            .get_or_insert_with(|| store.host().pause(LONG_COMMIT, Priority::DEFAULT_DELAY))
            .as_mut()
            .poll(context)
            .map_ok(|()| Progress::Partial),
    })
    .await
}

fn report_late_engine_work(store: &impl Store, reason: &'static CStr) {
    if let (Reporting::On, Reporting::On) = (
        store.engine_reports_its_work(),
        store.tuning().late_engine_work,
    ) {
        store.report_engine_work(reason);
    }
}

fn report_failure(store: &impl Store, commits: &mut VecDeque<Commit>, outcome: &Result<(), Fault>) {
    if outcome.is_err_and(|fault| fault.code == ErrorCode::IO_TIMEOUT) {
        if let (Reporting::On, Some(commit)) = (store.tuning().late_commits, commits.back_mut()) {
            commit.incomplete_seconds = store.host().now() - commit.committing_since;
            commits
                .iter()
                .for_each(|commit| store.host().report(commit.describe("I/O timeout error")));
        }
        report_late_engine_work(store, c"I/O timeout error");
    }
}

fn is_drawn(store: &impl Store, odds: f64) -> bool {
    odds > 0.0 && store.host().uniform() < odds
}

fn report_commit(store: &impl Store, commit: &mut Commit) {
    let now = store.host().now();
    commit.commit_seconds = now - commit.committing_since;
    commit.seconds = now - commit.closing_since;
    let tuning = store.tuning();
    if is_drawn(store, tuning.commit_reports) {
        store.host().report(commit.describe("normal"));
    }
    if store.engine_reports_its_work() == Reporting::On && is_drawn(store, tuning.engine_reports) {
        store.report_engine_work(c"normal");
    }
    store.commit_took(commit.seconds);
}

async fn advance(store: &impl Store, version: Version) -> Result<(), Fault> {
    let host = store.host();
    let since = host.now();
    store.lock().await?;
    store.release_log();
    while store.advance(version) == Progress::Partial {
        if host.is_pressed(Priority::UPDATE_STORAGE) {
            store.unlock();
            host.pause(0.0, Priority::UPDATE_STORAGE).await?;
            store.lock().await?;
        }
    }
    store.unlock();
    store.advancing_took(host.now() - since);
    Ok(())
}

fn settle_fetch(store: &impl Store, fetch: &Fetch) {
    let is_news = |feed: &Feed| fetch.version > feed.durably_fetched;
    if store.feed(fetch.feed).as_ref().is_some_and(is_news) {
        store.feed_durably_fetched(fetch.feed, fetch.version);
    }
    if store
        .feed(fetch.feed)
        .is_some_and(|feed| feed.fetched == Some(fetch.version))
    {
        store.feed_fetch_ended(fetch.feed);
    }
}

fn version_of(store: &impl Store, errand: Errand) -> i64 {
    store.next(errand).unwrap_or(NOTHING).0
}
