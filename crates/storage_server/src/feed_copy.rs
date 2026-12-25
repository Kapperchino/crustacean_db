use std::convert::Infallible;

use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use futures::future::{Either, select};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Extent {
    pub begin: Version,
    pub end: Version,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Custody {
    Kept,
    Leaving,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Budget {
    Left,
    Used,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Local {
    pub emptied: Version,
    pub fetched: Version,
    pub durably_fetched: Version,
    pub custody: Custody,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Copied {
    pub first: Version,
    pub last: Version,
    pub versions: i64,
}

impl Copied {
    const NOTHING: Self = Self {
        first: Version::NONE,
        last: Version::NONE,
        versions: 0,
    };

    fn with(self, version: Version) -> Self {
        Self {
            first: match self.first {
                Version::NONE => version,
                first => first,
            },
            last: version,
            versions: self.versions + 1,
        }
    }

    fn written(&self) -> Option<Extent> {
        (self.versions > 0).then_some(Extent {
            begin: self.first,
            end: self.last.next(),
        })
    }

    fn popped(&self, start: Version, emptied: Version) -> Option<Extent> {
        self.written()
            .filter(|_| start < emptied)
            .map(|written| Extent {
                begin: written.begin,
                end: written.end.min(emptied),
            })
            .filter(|popped| popped.begin < popped.end)
    }
}

pub trait Copying: 'static {
    type Host: Host;

    fn host(&self) -> &Self::Host;
    fn wanted(&self) -> Extent;
    fn local(&self) -> Local;
    fn lock(&self) -> Operation<()>;
    fn hold_lock(&self);
    fn durably_fetched(&self, version: Version) -> Operation<()>;
    fn report_nothing(&self, start: Version);
    fn open(&self, start: Version);
    fn reached(&self, version: Version) -> Operation<()>;
    fn budget(&self) -> Budget;
    fn budget_changed(&self) -> Operation<()>;
    fn next_batch(&self) -> Operation<usize>;
    fn batch_version(&self, index: usize) -> Version;
    fn popped(&self) -> Version;
    fn pop(&self);
    fn write(&self, index: usize);
    fn skip(&self, index: usize);
    fn clear_written(&self, extent: Extent);
    fn clear_logged(&self, extent: Extent);
    fn count_batch(&self);
    fn report_failure(&self, fault: &Fault);
    fn report(&self, start: Version, copied: Copied);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Turn {
    Ours,
    Unneeded,
}

pub async fn copy_feed(feed: impl Copying) -> Result<Version, Fault> {
    let wanted = feed.wanted();
    match take_turn(&feed, wanted).await? {
        Turn::Ours => {
            feed.hold_lock();
            copy_missing(&feed, wanted).await
        }
        Turn::Unneeded => Ok(Version::NONE),
    }
}

async fn take_turn(feed: &impl Copying, wanted: Extent) -> Result<Turn, Fault> {
    let fetched = Box::pin(async { feed.durably_fetched(wanted.end).await });
    match select(feed.lock(), fetched).await {
        Either::Left((locked, _)) => locked.map(|()| Turn::Ours),
        Either::Right((fetched, _)) => fetched.map(|()| Turn::Unneeded),
    }
}

async fn copy_missing(feed: &impl Copying, wanted: Extent) -> Result<Version, Fault> {
    let local = feed.local();
    let start = wanted
        .begin
        .max(local.fetched.next())
        .max(local.durably_fetched.next());
    match local.custody {
        Custody::Kept if start < wanted.end => copy_from(feed, start).await,
        _ => {
            feed.report_nothing(start);
            Ok(Version::NONE)
        }
    }
}

async fn copy_from(feed: &impl Copying, start: Version) -> Result<Version, Fault> {
    feed.open(start);
    feed.reached(start).await?;
    let mut copied = Copied::NOTHING;
    let copying = Interruptible(Some(feed));
    let Err(fault) = copy_batches(feed, &mut copied).await;
    copying.conclude();
    match fault.code {
        ErrorCode::END_OF_STREAM => {
            follow_pops(feed);
            if let Some(popped) = copied.popped(start, feed.local().emptied) {
                feed.clear_logged(popped);
            }
            feed.report(start, copied);
            Ok(copied.last)
        }
        _ => {
            feed.report_failure(&fault);
            Err(fault)
        }
    }
}

struct Interruptible<'a, F: Copying>(Option<&'a F>);

impl<F: Copying> Interruptible<'_, F> {
    fn conclude(mut self) {
        self.0 = None;
    }
}

impl<F: Copying> Drop for Interruptible<'_, F> {
    fn drop(&mut self) {
        if let Some(feed) = self.0 {
            feed.report_failure(&Fault::CANCELLED);
        }
    }
}

async fn copy_batches(feed: &impl Copying, copied: &mut Copied) -> Result<Infallible, Fault> {
    loop {
        while let Budget::Used = feed.budget() {
            feed.budget_changed().await?;
        }
        let count = feed.next_batch().await?;
        if let Some(last) = count.checked_sub(1) {
            feed.reached(feed.batch_version(last)).await?;
        }
        *copied = (0..count).fold(*copied, |copied, index| copy_version(feed, copied, index));
        feed.count_batch();
        if let Some(turn) = feed.host().give_way(Priority::DEFAULT_YIELD) {
            turn.await?;
        }
    }
}

fn follow_pops(feed: &impl Copying) {
    if feed.popped() > feed.local().emptied.next() {
        feed.pop();
    }
}

fn copy_version(feed: &impl Copying, copied: Copied, index: usize) -> Copied {
    follow_pops(feed);
    let version = feed.batch_version(index);
    match version > feed.local().emptied {
        true => {
            feed.write(index);
            copied.with(version)
        }
        false => {
            feed.skip(index);
            if let Some(written) = copied.written() {
                feed.clear_written(written);
            }
            Copied::NOTHING
        }
    }
}

pub trait Pursuit: 'static {
    type Host: Host;

    fn host(&self) -> &Self::Host;
    fn wanted(&self) -> Extent;
    fn announce(&self);
    fn cleanup(&self) -> Option<Version>;
    fn report_cleanup(&self, version: Version);
    fn report_interruption(&self);
    fn made_durable(&self, version: Version) -> Operation<()>;
    fn committed(&self) -> Version;
    fn reached_commit(&self, version: Version) -> Operation<()>;
    fn copy(&self) -> Operation<Version>;
    fn note_fetch(&self);
    fn destroy(&self);
}

pub async fn pursue_feed(feed: impl Pursuit) -> Result<Version, Fault> {
    feed.host().pause(0.0, Priority::DEFAULT_DELAY).await?;
    feed.announce();
    match settle_cleanup(&feed).await? {
        Some(cleanup) => {
            feed.report_interruption();
            match cleanup >= feed.wanted().end {
                true => Ok(Version::NONE),
                false => Err(Fault::violated("cleanup covers the fetched versions")),
            }
        }
        None => pursue_registered(&feed).await,
    }
}

async fn settle_cleanup(feed: &impl Pursuit) -> Result<Option<Version>, Fault> {
    match feed.cleanup() {
        Some(cleanup) => {
            feed.report_cleanup(cleanup);
            feed.made_durable(cleanup.next()).await?;
            feed.host().pause(0.0, Priority::DEFAULT_DELAY).await?;
            Ok(feed.cleanup())
        }
        None => Ok(None),
    }
}

async fn pursue_registered(feed: &impl Pursuit) -> Result<Version, Fault> {
    let wanted = feed.wanted();
    let first = try_copy(feed).await?;
    let may_be_uncommitted = wanted.begin == Version(0) && wanted.end > feed.committed();
    let copied = match first {
        None if may_be_uncommitted => {
            feed.reached_commit(wanted.end).await?;
            try_copy(feed).await?
        }
        settled => settled,
    };
    Ok(copied.unwrap_or_else(|| {
        feed.destroy();
        Version::NONE
    }))
}

async fn try_copy(feed: &impl Pursuit) -> Result<Option<Version>, Fault> {
    match feed.copy().await {
        Err(fault) if fault.code == ErrorCode::CHANGE_FEED_NOT_REGISTERED => Ok(None),
        settled => {
            let version = settled?;
            feed.note_fetch();
            Ok(Some(version))
        }
    }
}
