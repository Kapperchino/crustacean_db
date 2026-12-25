use crustacean_core::version::Version;
use crustacean_runtime::fault::Fault;

use crate::feed_copy::Custody;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Scope {
    Key,
    Range,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Phase {
    AwaitsPrevious,
    Fetching,
    FetchingFeeds,
    Waiting,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Arrival {
    Loading,
    Replaying,
    Served,
    Abandoned,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Origin {
    Log,
    Fetch,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Recipient {
    Unassigned,
    Arriving { phase: Phase, fetched: Version },
    MovingIn(Arrival),
    Readable,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Delivery {
    Skip,
    Discard,
    Save,
    Defer,
    DeferInMemory,
    Apply,
}

impl Recipient {
    pub fn accept(self, scope: Scope, origin: Origin, version: Version) -> Result<Delivery, Fault> {
        match self {
            Self::Readable => Ok(Delivery::Apply),
            Self::MovingIn(arrival) => Ok(match (origin, arrival) {
                (Origin::Fetch, _) | (Origin::Log, Arrival::Served) => Delivery::Apply,
                (Origin::Log, Arrival::Loading) => Delivery::Defer,
                (Origin::Log, Arrival::Replaying) => Delivery::DeferInMemory,
                (Origin::Log, Arrival::Abandoned) => Delivery::Discard,
            }),
            Self::Arriving { fetched, .. } if version <= fetched => Ok(Delivery::Skip),
            Self::Arriving { phase, .. } => Ok(match phase {
                Phase::AwaitsPrevious => Delivery::Discard,
                Phase::Fetching => Delivery::Save,
                Phase::FetchingFeeds | Phase::Waiting => Delivery::Apply,
            }),
            Self::Unassigned => match scope {
                Scope::Range => Ok(Delivery::Skip),
                Scope::Key => Err(Fault::violated("a set reaches an assigned shard")),
            },
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Reader {
    pub emptied: Version,
    pub stopped: Version,
    pub custody: Custody,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Interest {
    Wanted,
    Unwanted,
}

impl Reader {
    pub fn interest(&self, version: Version) -> Interest {
        match self.custody {
            Custody::Kept if self.emptied < version && version < self.stopped => Interest::Wanted,
            Custody::Kept | Custody::Leaving => Interest::Unwanted,
        }
    }
}
