use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};

use crate::{feed_copy::Custody, feed_survey::Existence};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Described {
    pub created: Version,
    pub stopped: Version,
    pub described: Version,
    pub custody: Custody,
    pub existence: Existence,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Listing {
    Listed { stopped: Version, after: Version },
    Destroyed { after: Version },
    Omitted,
}

impl Listing {
    fn new(feed: Described, wanted: Version) -> Self {
        match (feed.custody, feed.existence) {
            (Custody::Kept, _) if feed.stopped != Version::LAST && wanted > feed.stopped => {
                Self::Listed {
                    stopped: feed.stopped,
                    after: feed.created.max(feed.stopped),
                }
            }
            (Custody::Kept, _) => Self::Listed {
                stopped: Version::LAST,
                after: feed.created,
            },
            (Custody::Leaving, Existence::Destroyed) => Self::Destroyed {
                after: feed.described,
            },
            (Custody::Leaving, Existence::Alive) => Self::Omitted,
        }
    }

    fn after(&self) -> Version {
        match self {
            Self::Listed { after, .. } | Self::Destroyed { after } => *after,
            Self::Omitted => Version::NONE,
        }
    }
}

pub trait Overlap: 'static {
    type Host: Host;

    fn host(&self) -> &Self::Host;
    fn wanted(&self) -> Version;
    fn available(&self, version: Version) -> Operation<()>;
    fn check(&self) -> Result<(), Fault>;
    fn feed(&self, index: usize) -> Option<Described>;
    fn list(&self, index: usize, stopped: Version);
    fn prepare(&self);
    fn safe(&self) -> Version;
    fn made_safe(&self, version: Version) -> Operation<()>;
    fn send(&self);
    fn reply_error(&self, fault: &Fault) -> Result<(), Fault>;
}

pub async fn list_overlapping(request: impl Overlap) -> Result<(), Fault> {
    request.host().pause(0.0, Priority::DEFAULT_DELAY).await?;
    let wanted = request.wanted();
    let admitted = request
        .available(wanted)
        .await
        .and_then(|()| request.check());
    match admitted {
        Err(fault) => request.reply_error(&fault),
        Ok(()) => {
            let after = (0..)
                .map_while(|index| Some((index, request.feed(index)?)))
                .map(|(index, feed)| (index, Listing::new(feed, wanted)))
                .inspect(|&(index, listing)| {
                    if let Listing::Listed { stopped, .. } = listing {
                        request.list(index, stopped);
                    }
                })
                .fold(Version::NONE, |after, (_, listing)| {
                    after.max(listing.after())
                });
            request.prepare();
            if after != Version::NONE && after > request.safe() {
                request.made_safe(after).await?;
            }
            request.send();
            Ok(())
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Poppable {
    pub emptied: Version,
    pub stored: Version,
    pub existence: Existence,
}

pub trait Popping: 'static {
    type Host: Host;

    fn host(&self) -> &Self::Host;
    fn version(&self) -> Version;
    fn reached(&self, version: Version) -> Operation<()>;
    fn check(&self) -> Result<(), Fault>;
    fn feed(&self) -> Option<Poppable>;
    fn report(&self);
    fn pop(&self);
    fn record(&self) -> Version;
    fn clear_stored(&self);
    fn forget_stored(&self);
    fn made_durable(&self, version: Version) -> Operation<()>;
    fn send(&self);
    fn fail(&self, fault: &Fault);
}

pub async fn pop_feed(request: impl Popping) -> Result<(), Fault> {
    let version = request.version();
    request.reached(version).await?;
    request.host().pause(0.0, Priority::DEFAULT_DELAY).await?;
    let found = request.check().and_then(|()| {
        request
            .feed()
            .ok_or(Fault::genuine(ErrorCode::UNKNOWN_CHANGE_FEED))
    });
    match found {
        Err(fault) => {
            request.fail(&fault);
            Ok(())
        }
        Ok(feed) => {
            request.report();
            if version > feed.emptied.next() {
                request.pop();
                if let Existence::Alive = feed.existence {
                    let recorded = record_pop(&request, version, feed.stored);
                    request.made_durable(recorded).await?;
                }
            }
            request.send();
            Ok(())
        }
    }
}

fn record_pop(request: &impl Popping, version: Version, stored: Version) -> Version {
    let recorded = request.record();
    if stored != Version::NONE {
        request.clear_stored();
    }
    if stored != Version::NONE && version > stored {
        request.forget_stored();
    }
    recorded
}

pub trait Watch: 'static {
    fn start(&self) -> bool;
    fn moved(&self) -> Operation<()>;
    fn stop(&self);
    fn fail(&self, code: ErrorCode);
}

struct Watching<W: Watch> {
    feed: W,
    phase: Phase,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    Idle,
    Armed,
}

pub async fn watch_moves(feed: impl Watch) -> Result<(), Fault> {
    match feed.start() {
        true => {
            let mut watching = Watching {
                feed,
                phase: Phase::Armed,
            };
            let moved = watching.feed.moved().await;
            moved.map_err(|_| Fault::violated("a move is only announced"))?;
            watching.phase = Phase::Idle;
            watching.feed.fail(ErrorCode::WRONG_SHARD_SERVER);
        }
        false => feed.fail(ErrorCode::UNKNOWN_CHANGE_FEED),
    }
    Ok(())
}

impl<W: Watch> Drop for Watching<W> {
    fn drop(&mut self) {
        if let Phase::Armed = self.phase {
            self.feed.stop();
        }
    }
}

pub trait VersionUpdate: 'static {
    type Host: Host;

    fn host(&self) -> &Self::Host;
    fn count(&self);
    fn reached(&self) -> Operation<()>;
    fn send(&self);
}

pub async fn update_version(request: impl VersionUpdate) -> Result<(), Fault> {
    request.count();
    request.reached().await?;
    request.host().pause(0.0, Priority::DEFAULT_DELAY).await?;
    request.send();
    Ok(())
}
