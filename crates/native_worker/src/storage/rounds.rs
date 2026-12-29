use std::{
    cell::{Cell, RefCell},
    ffi::CStr,
    rc::Rc,
};

use crustacean_core::version::Version;
use crustacean_log::storage::Deadline;
use crustacean_runtime::{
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

use super::{ledger::Count, state::State};

const COMMIT_BYTES: i64 = 10_000_000;
const COMMIT_INTERVAL: f64 = 0.5;
const LONGEST_COMMIT: Deadline = Deadline {
    seconds: 200.0,
    activity: c"StorageCommit",
};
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
    durable: RefCell<Option<Operation<()>>>,
    permit: Rc<RefCell<Option<Permit<H>>>>,
    fetched: Cell<i64>,
}

impl<H: Host> Rounds<H> {
    pub fn new(state: Rc<State<H>>, logs: Rc<dyn LogEnd>) -> Self {
        Self {
            state,
            logs,
            rest: RefCell::default(),
            durable: RefCell::default(),
            permit: Rc::default(),
            fetched: Cell::default(),
        }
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

    fn changed_feeds(&self, _: Version) -> usize {
        0
    }
    fn feed(&self, _: usize) -> Option<Feed> {
        None
    }
    fn write_feed(&self, _: usize, _: Version, _: Version) -> usize {
        0
    }
    fn feed_reached(&self, _: usize, _: Version) {}
    fn fetch_continues(&self, _: usize) {}
    fn trim_feed(&self, _: usize, _: Version) {}
    fn feed_durably_fetched(&self, _: usize, _: Version) {}
    fn feed_fetch_ended(&self, _: usize) {}
    fn drop_cleaned_feeds(&self, _: Version) {}
    fn count_feed_mutations(&self, _: usize) {}

    fn written(&self, _: f64, _: Version) -> i64 {
        self.fetched.take()
    }
    fn can_commit(&self) -> Operation<()> {
        done()
    }
    fn commit(&self) -> i64 {
        let vault = &self.state.vault;
        let commit = begun(vault.engine().commit_within(LONGEST_COMMIT));
        self.durable.replace(Some(commit));
        vault.ledger.count(Count::KvCommits);
        vault.ledger.total(Count::KvCommits)
    }
    fn committed(&self) -> Operation<()> {
        self.durable.borrow_mut().take().unwrap_or_else(done)
    }
    fn fetched_bytes(&self) -> i64 {
        self.fetched.get()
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
