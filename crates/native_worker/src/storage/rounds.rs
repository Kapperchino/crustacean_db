use std::{cell::RefCell, ffi::CStr, rc::Rc};

use bytes::Bytes;
use crustacean_core::version::Version;
use crustacean_runtime::{
    eventual::Eventual,
    fault::Fault,
    host::{Host, Operation},
    permits::Permit,
    priority::Priority,
    promise::Promise,
};
use crustacean_storage_server::{
    choice::choose,
    durability::{
        Amount, Budget, Errand, Feed, Progress, Reporting, Rest, Sharing, Store, Tuning, Written,
    },
};
use futures::{FutureExt, future::ready};

use crate::insistence::begun;

use super::{
    feed_store::{Feed as ChangeFeed, durable_row},
    ledger::Count,
    state::State,
};

const COMMIT_BYTES: i64 = 10_000_000;
const COMMIT_INTERVAL: f64 = 0.5;
const TUNING: Tuning = Tuning {
    commit_bytes: COMMIT_BYTES,
    remembered_commits: 1_000,
    budget: Sharing::Shared,
    late_commits: Reporting::On,
    late_engine_work: Reporting::Off,
    commit_reports: 0.0,
    engine_reports: 0.0,
};

pub trait LogEnd {
    fn pop(&self, before: Version);
}

pub struct Rounds<H: Host> {
    state: Rc<State<H>>,
    logs: Rc<dyn LogEnd>,
    rest: RefCell<Option<Operation<()>>>,
    durable: RefCell<Option<Eventual<()>>>,
    permit: Rc<RefCell<Option<Permit<H>>>>,
    feeds: RefCell<Vec<Bytes>>,
}

impl<H: Host> Rounds<H> {
    pub fn new(state: Rc<State<H>>, logs: Rc<dyn LogEnd>) -> Self {
        Self {
            state,
            logs,
            rest: RefCell::default(),
            durable: RefCell::default(),
            permit: Rc::default(),
            feeds: RefCell::default(),
        }
    }

    fn changed_feed(&self, index: usize) -> Option<Rc<ChangeFeed<H>>> {
        self.state.feeds.find(&self.feeds.borrow()[index])
    }

    fn unless_used(&self, reached: Operation<()>) -> Operation<()> {
        let used = self.state.purse.changed().boxed_local();
        choose([reached, used]).boxed_local()
    }
}

fn done() -> Operation<()> {
    ready(Ok(())).boxed_local()
}

impl<H: Host> Store for Rounds<H> {
    type Host = H;

    fn host(&self) -> &H {
        &self.state.host
    }
    fn tuning(&self) -> Tuning {
        TUNING
    }
    fn oldest(&self) -> Version {
        self.state.versions.oldest.get()
    }
    fn durable(&self) -> Version {
        self.state.versions.durable.get()
    }
    fn desired(&self) -> Version {
        self.state.versions.desired.get()
    }
    fn reboots_after(&self) -> Version {
        self.state.versions.reboots_after.get()
    }
    fn disabled_until(&self) -> f64 {
        0.0
    }
    fn budget(&self) -> Budget {
        self.state.purse.budget()
    }
    fn grant(&self, bytes: i64) {
        self.state.purse.grant(bytes);
    }
    fn renew_budget(&self) {
        self.state.purse.renew();
    }
    fn needed(&self, version: Version) -> Operation<()> {
        let desired = self.state.versions.desired.at_least(version);
        self.unless_used(desired.boxed_local())
    }
    fn rested(&self) -> Operation<()> {
        let rested = self.rest.borrow_mut().take();
        self.unless_used(rested.unwrap_or_else(done))
    }
    fn rest(&self, rest: Rest) {
        let host = &self.state.host;
        self.rest.replace(match rest {
            Rest::UntilNextCommit => {
                Some(begun(host.pause(COMMIT_INTERVAL, Priority::UPDATE_STORAGE)))
            }
            Rest::None => None,
        });
    }

    fn open_round(&self) {
        self.state.round.replace(Promise::default());
    }
    fn close_round(&self, outcome: Result<(), Fault>) {
        self.state.round.borrow().settle(outcome);
    }

    fn drop_stale_checkpoints(&self, _: Version) {}
    fn next(&self, _: Errand) -> Option<Version> {
        None
    }
    fn add_ranges(&self) -> Operation<()> {
        done()
    }
    fn map_added_ranges(&self) {}
    fn unmap_removed_ranges(&self) {}
    fn remove_ranges(&self) {}
    fn create_checkpoints(&self) -> Operation<()> {
        done()
    }
    fn forget_checkpoints(&self) {}

    fn write(&self, after: Version, until: Version, left: i64, amount: Amount) -> Written {
        let vault = &self.state.vault;
        let next = vault.memory.journal().next_version(after);
        let next = next.filter(|next| *next <= until);
        match (amount, left, next) {
            (Amount::Limited, ..=0, _) => Written {
                reached: after,
                left,
                progress: Progress::Complete,
            },
            (_, _, Some(next)) => Written {
                reached: next,
                left: left - vault.write_page(next),
                progress: Progress::Partial,
            },
            (_, _, None) => Written {
                reached: until,
                left,
                progress: Progress::Complete,
            },
        }
    }
    fn forget(&self, version: Version) -> Operation<()> {
        let state = &self.state;
        let forgotten = state.vault.memory.window_mut().forget_before(version);
        state.versions.oldest.set(version);
        drop(forgotten);
        done()
    }
    fn write_moved(&self, _: Version, _: Version) {}
    fn record(&self, version: Version) {
        self.state.vault.write_version(version);
    }

    fn changed_feeds(&self, version: Version) -> usize {
        self.feeds.replace(self.state.feeds.changed_until(version));
        self.feeds.borrow().len()
    }
    fn feed(&self, index: usize) -> Option<Feed> {
        let feed = self.changed_feed(index)?;
        let progress = feed.progress();
        Some(Feed {
            fetched: Some(progress.fetched).filter(|fetched| *fetched != Version::NONE),
            durably_fetched: feed.arrived().get(),
            stored: progress.stored,
            custody: feed.custody(),
            cleaned_at: self.state.feeds.cleanup(&feed.id),
        })
    }
    fn write_feed(&self, index: usize, after: Version, until: Version) -> usize {
        let feed = self.changed_feed(index);
        let entries = feed.iter().flat_map(|feed| {
            feed.between(after, until)
                .into_iter()
                .map(move |entry| (feed, entry))
        });
        entries
            .map(|(feed, entry)| {
                let row = durable_row(&feed.id, entry.version);
                self.state.vault.write_row(&row, &entry.encoded());
                feed.store(entry.version);
            })
            .count()
    }
    fn feed_reached(&self, index: usize, version: Version) {
        let feed = self.changed_feed(index);
        feed.iter().for_each(|feed| feed.store(version));
    }
    fn fetch_continues(&self, index: usize) {
        self.state.feeds.note_fetch(&self.feeds.borrow()[index]);
    }
    fn trim_feed(&self, index: usize, version: Version) {
        self.changed_feed(index).iter().for_each(|feed| {
            feed.trim(version);
            feed.settle();
        });
    }
    fn feed_durably_fetched(&self, index: usize, version: Version) {
        let feed = self.changed_feed(index);
        feed.iter().for_each(|feed| feed.arrived().set(version));
    }
    fn feed_fetch_ended(&self, index: usize) {
        let feed = self.changed_feed(index);
        feed.iter().for_each(|feed| feed.fetch(Version::NONE));
    }
    fn drop_cleaned_feeds(&self, version: Version) {
        self.state.feeds.drop_cleaned(version);
    }
    fn count_feed_mutations(&self, count: usize) {
        let ledger = &self.state.vault.ledger;
        ledger.add(Count::ChangeFeedMutationsDurable, count as i64);
    }

    fn written(&self, _: f64, _: Version) -> i64 {
        self.state.fetched.take()
    }
    fn can_commit(&self) -> Operation<()> {
        done()
    }
    fn commit(&self) -> i64 {
        let vault = &self.state.vault;
        let commit = Eventual::launch(vault.engine().commit());
        self.durable.replace(Some(commit));
        vault.ledger.count(Count::KvCommits);
        vault.ledger.total(Count::KvCommits)
    }
    fn committed(&self) -> Operation<()> {
        let running = self.durable.borrow().clone();
        async move {
            match running {
                Some(commit) => commit.await,
                None => Err(Fault::violated("a commit begins before it is awaited")),
            }
        }
        .boxed_local()
    }
    fn fetched_bytes(&self) -> i64 {
        self.state.fetched.get()
    }
    fn engine_reports_its_work(&self) -> Reporting {
        Reporting::Off
    }
    fn report_engine_work(&self, _: &'static CStr) {}
    fn commit_took(&self, _: f64) {}

    fn lock(&self) -> Operation<()> {
        let lock = self.state.journal_lock.clone();
        let slot = self.permit.clone();
        async move {
            let permit = lock.take(1, Priority::DEFAULT_YIELD).await?;
            slot.replace(Some(permit));
            Ok(())
        }
        .boxed_local()
    }
    fn unlock(&self) {
        let permit = self.permit.take();
        drop(permit);
    }
    fn release_log(&self) {
        self.logs.pop(self.state.versions.recoverable.get().next());
    }
    fn advance(&self, version: Version) -> Progress {
        self.state.advance_durable(version)
    }
    fn advancing_took(&self, _: f64) {}
}
