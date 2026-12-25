use crustacean_core::version::Version;
use crustacean_runtime::fault::Fault;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Status {
    Created,
    Stopped,
    Destroyed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FeedOrder {
    pub popped: Option<Version>,
    pub status: Status,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Standing {
    Present,
    Removing,
    Destroyed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Known {
    pub emptied: Version,
    pub stored: Option<Version>,
    pub stopped: Version,
    pub standing: Standing,
}

pub trait FeedKeeper {
    fn feed_order(&self, version: Version) -> Result<FeedOrder, Fault>;
    fn feed(&self) -> Option<Known>;
    fn create_feed(&self, emptied: Version, version: Version);
    fn revive_feed(&self, version: Version);
    fn date_feed(&self, version: Version);
    fn pop_feed(&self, popped: Version);
    fn forget_stored_feed(&self);
    fn report_created_feed(&self, version: Version);
    fn stop_feed(&self, version: Version);
    fn destroy_feed(&self, version: Version);
    fn announce_destroyed_feed(&self);
    fn record_feed(&self, cleared: Option<Version>);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Arrival {
    Created,
    Revived,
    Unchanged,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Record {
    Current,
    Outdated,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Popping {
    record: Record,
    cleared: Option<Version>,
}

impl Popping {
    const NOTHING: Self = Self {
        record: Record::Current,
        cleared: None,
    };
}

pub fn change_feed(keeper: &(impl FeedKeeper + ?Sized), version: Version) -> Result<(), Fault> {
    let order = keeper.feed_order(version)?;
    match order.status {
        Status::Destroyed => {
            destroy(keeper, version);
            Ok(())
        }
        Status::Created | Status::Stopped => update(keeper, order, version),
    }
}

fn destroy(keeper: &(impl FeedKeeper + ?Sized), version: Version) {
    if keeper.feed().is_some() {
        keeper.date_feed(version);
        keeper.destroy_feed(version);
    }
    keeper.announce_destroyed_feed();
}

fn update(
    keeper: &(impl FeedKeeper + ?Sized),
    order: FeedOrder,
    version: Version,
) -> Result<(), Fault> {
    let arrival = welcome(keeper, order, version);
    let feed = keeper
        .feed()
        .ok_or_else(|| Fault::violated("a changed feed is known"))?;
    keeper.date_feed(version);
    let popping = order
        .popped
        .map_or(Popping::NOTHING, |popped| pop(keeper, &feed, popped));
    let creation = match (order, arrival) {
        (
            FeedOrder {
                popped: None,
                status: Status::Created,
            },
            Arrival::Created,
        ) => {
            keeper.report_created_feed(version);
            Record::Outdated
        }
        _ => Record::Current,
    };
    let stop = match order.status {
        Status::Stopped if version < feed.stopped => {
            keeper.stop_feed(version);
            Record::Outdated
        }
        _ => Record::Current,
    };
    let revival = match arrival {
        Arrival::Revived => Record::Outdated,
        Arrival::Created | Arrival::Unchanged => Record::Current,
    };
    if [popping.record, creation, stop, revival].contains(&Record::Outdated) {
        keeper.record_feed(popping.cleared);
    }
    Ok(())
}

fn welcome(keeper: &(impl FeedKeeper + ?Sized), order: FeedOrder, version: Version) -> Arrival {
    match (keeper.feed(), order) {
        (
            None,
            FeedOrder {
                popped: None,
                status: Status::Created,
            },
        ) => {
            keeper.create_feed(Version(version.0 - 1), version);
            Arrival::Created
        }
        (None, _) => {
            keeper.create_feed(Version::NONE, version);
            Arrival::Created
        }
        (
            Some(Known {
                standing: Standing::Removing,
                ..
            }),
            _,
        ) => {
            keeper.revive_feed(version);
            Arrival::Revived
        }
        (Some(_), _) => Arrival::Unchanged,
    }
}

fn pop(keeper: &(impl FeedKeeper + ?Sized), feed: &Known, popped: Version) -> Popping {
    match popped.0 - 1 > feed.emptied.0 {
        false => Popping::NOTHING,
        true => {
            keeper.pop_feed(popped);
            if feed.stored.is_some_and(|stored| popped > stored) {
                keeper.forget_stored_feed();
            }
            Popping {
                record: match feed.standing {
                    Standing::Destroyed => Record::Current,
                    Standing::Present | Standing::Removing => Record::Outdated,
                },
                cleared: feed.stored.map(|_| popped),
            }
        }
    }
}
