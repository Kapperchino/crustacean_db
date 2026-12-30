use std::{
    cell::RefCell,
    convert::Infallible,
    rc::{Rc, Weak},
};

use crustacean_core::{error::ErrorCode, key::KeyRange, version::Version};
use crustacean_runtime::{
    event::{Event, Severity},
    eventual::Eventual,
    fault::Fault,
    host::Host,
};
use crustacean_storage_server::{
    arriving::{Arriving, Surveyor},
    clock::LATEST,
    estate::{Deed, Kinship, Layout, Tenancy},
    feed_copy::Custody,
    foresight::Effect,
    frontier::Frontier,
    shard_assignment::{
        Availability, Cause, Difference, Fetching, Holding, Reassignment, Shards, Stretch,
        Territory, reassign,
    },
};

use super::{
    feed_store::Feed,
    ledger::Count,
    rows::{Book, Flag},
    state::{Arrival, State, Update, every_key},
};

pub trait Fetcher<H: Host> {
    fn fetch(
        self: Rc<Self>,
        state: &Rc<State<H>>,
        range: &KeyRange,
        landing: Weak<Arriving<Update>>,
    ) -> Eventual<()>;
}

#[derive(Clone)]
pub struct Reeve<H: Host> {
    pub state: Rc<State<H>>,
    pub fetcher: Rc<dyn Fetcher<H>>,
}

impl<H: Host> Reeve<H> {
    pub fn reassign(&self, range: &KeyRange, change: &Reassignment) -> Result<(), Fault> {
        let realm = Realm {
            reeve: self.clone(),
            frontier: Frontier::around(range.clone()),
            change: *change,
            feeds: RefCell::default(),
        };
        reassign(&realm, change)
    }

    fn place(&self, range: &KeyRange, holding: Holding) -> Result<(), Fault> {
        let tenancy = match holding {
            Holding::Unassigned => Ok(Tenancy::Unassigned),
            Holding::Arriving => Ok(Tenancy::Arriving(self.arrive(range.clone()))),
            Holding::Readable => Ok(Tenancy::Readable),
            Holding::MovingIn => Err(Fault::violated("no shard moves in physically")),
        }?;
        let ground = &self.state.ground;
        ground.place(Layout::Logical, range.clone(), tenancy, Deed::default())
    }
}

impl<H: Host> Surveyor for Reeve<H> {
    type Contents = Update;

    fn layout(&self) -> Layout {
        Layout::Logical
    }

    fn arrive(&self, range: KeyRange) -> Arrival {
        Arriving::begin(range.clone(), |landing| {
            let fetcher = self.fetcher.clone();
            fetcher.fetch(&self.state, &range, landing)
        })
    }

    fn announce(&self, _: &KeyRange, _: Holding, _: Deed) {}

    fn offer(&self, range: &KeyRange) {
        self.state.available.set(range, LATEST);
    }
}

struct Realm<H: Host> {
    reeve: Reeve<H>,
    frontier: Frontier<Arrival, Infallible>,
    change: Reassignment,
    feeds: RefCell<Vec<Rc<Feed<H>>>>,
}

impl<H: Host> Realm<H> {
    fn state(&self) -> &State<H> {
        &self.reeve.state
    }
}

impl<H: Host> Territory for Realm<H> {
    fn validate(&self) -> Result<(), Fault> {
        Ok(())
    }

    fn count(&self) {
        self.state().vault.ledger.count(match self.change.custody {
            Custody::Kept => Count::ChangeServerKeysAssigned,
            Custody::Leaving => Count::ChangeServerKeysUnassigned,
        });
    }

    fn pieces(&self) -> usize {
        self.frontier.survey(&self.state().ground)
    }

    fn piece(&self, index: usize) -> Option<Holding> {
        let shard = self.frontier.piece_shard(index);
        shard.map(|shard| shard.holding())
    }

    fn check_removal(&self, range: &KeyRange) -> Result<(), Fault> {
        let state = self.state();
        let is_newest = state.available.at(range.begin()) == LATEST;
        let is_later = state.vault.memory.latest() > self.change.version;
        match is_newest && (is_later || self.change.cause == Cause::Restore) {
            true => Ok(()),
            false => Err(Fault::violated("only newest data is given away")),
        }
    }

    fn offer(&self, range: &KeyRange, newest: Version) {
        self.state().available.set(range, newest);
    }

    fn deny_metrics(&self) {
        let denied = Fault::genuine(ErrorCode::WRONG_SHARD_SERVER);
        self.state()
            .vault
            .gauges
            .deny(self.frontier.range(), denied);
    }

    fn merge(&self) -> Result<(), Fault> {
        let ground = &self.state().ground;
        self.frontier
            .merge(ground, Layout::Logical, Kinship::Tenure)
    }

    fn release(&self) {
        self.frontier.release();
    }

    fn remove(&self, range: &KeyRange) -> Result<(), Fault> {
        self.state().remove(range)
    }

    fn mark(&self, range: &KeyRange, availability: Availability) -> Result<(), Fault> {
        self.state().mark(
            Book::Available,
            range,
            match availability {
                Availability::Present => Flag::Set,
                Availability::Absent => Flag::Unset,
            },
        );
        Ok(())
    }

    fn clear(&self, range: &KeyRange) -> Result<(), Fault> {
        let state = self.state();
        let effect = Effect::Clear {
            requested: range.clone(),
            widened: range.clone(),
        };
        state.apply(state.vault.memory.latest(), effect);
        state.vault.ledger.count(Count::KvSystemClearRanges);
        Ok(())
    }

    fn feeds(&self) -> usize {
        let found = self.state().feeds.within(self.frontier.range());
        self.feeds.replace(found);
        self.feeds.borrow().len()
    }

    fn feed_custody(&self, index: usize) -> Custody {
        let feed = &self.feeds.borrow()[index];
        let plots = self.state().ground.within(&feed.range);
        let is_assigned = plots.iter().any(|plot| plot.shard.is_assigned());
        match is_assigned {
            true => Custody::Kept,
            false => Custody::Leaving,
        }
    }

    fn remove_feed(&self, index: usize) {
        let feed = self.feeds.borrow()[index].clone();
        let version = self.change.version;
        let durable = self.state().forget_feed(&feed.id, version);
        self.state().host.report(
            Event::new(Severity::Debug, c"ChangeFeedCleanup")
                .detail(c"FeedID", &feed.id)
                .detail(c"Version", version.0)
                .detail(c"DurableVersion", durable.0),
        );
        self.state().feeds.clean_up_at(&feed.id, durable);
        feed.leave(version);
    }

    fn move_feed(&self, index: usize) {
        let feed = self.feeds.borrow()[index].clone();
        let known = self.state().feeds.find(&feed.id);
        known
            .into_iter()
            .for_each(|feed| feed.moved(self.frontier.range()));
    }

    fn tracked_from(&self) -> Option<Version> {
        self.state().assignments.tracked_from()
    }

    fn remember(&self) {
        let range = self.frontier.range();
        self.state().assignments.add(self.change.version, range);
        self.state().host.report(
            Event::new(Severity::Verbose, c"ShardAssignmentHistoryAdd")
                .detail(c"Version", self.change.version.0)
                .detail(c"Keys", range)
                .detail(c"SSVersion", self.state().versions.current.get().0),
        );
    }

    fn forget_history(&self) {
        self.state().assignments.clear();
        let cleared = Event::new(Severity::Verbose, c"ShardAssignmentHistoryClear");
        self.state().host.report(cleared);
    }
}

impl<H: Host> Shards for Realm<H> {
    fn difference(&self) -> Difference {
        let ground = &self.state().ground;
        match self.frontier.first_different(ground, self.change.custody) {
            None => Difference::Same,
            Some(lot) => {
                self.state().host.report(
                    Event::info(c"CSKRangeDifferent")
                        .detail(c"KeyBegin", lot.range.begin())
                        .detail(c"KeyEnd", lot.range.end()),
                );
                Difference::Different
            }
        }
    }

    fn check_piece(&self, index: usize) -> Result<(), Fault> {
        self.frontier.check_piece(index)
    }

    fn split(&self, index: usize, holding: Holding) -> Result<(), Fault> {
        self.reeve
            .place(&self.frontier.piece_range(index)?, holding)
    }

    fn stretches(&self) -> Result<Vec<Stretch>, Fault> {
        let reaches = self.state().available.within(self.frontier.range());
        let stretches = reaches.into_iter().map(|reached| Stretch {
            range: reached.range,
            newest: reached.newest,
        });
        Ok(stretches.collect())
    }

    fn place(&self, range: &KeyRange, holding: Holding) -> Result<(), Fault> {
        self.reeve.place(range, holding)
    }

    fn fetching(&self, range: &KeyRange) -> Fetching {
        Frontier::fetching(&self.state().ground, range)
    }

    fn trigger_watches(&self, range: &KeyRange) {
        self.state().alarms.ring_within(range);
    }

    fn report_empty(&self, range: &KeyRange) {
        self.state().host.report(
            Event::info(c"ChangeServerKeysAddEmptyRange")
                .detail(c"Begin", range.begin())
                .detail(c"End", range.end()),
        );
    }

    fn report_founding(&self, range: &KeyRange) {
        self.state().host.report(
            Event::info(c"ChangeServerKeysInitialRange")
                .detail(c"Begin", range.begin())
                .detail(c"End", range.end()),
        );
    }
}

pub fn found(state: &State<impl Host>) -> Result<(), Fault> {
    let everything = every_key();
    state.available.set(&everything, LATEST);
    state.ground.place(
        Layout::Logical,
        everything,
        Tenancy::Readable,
        Deed::default(),
    )
}
