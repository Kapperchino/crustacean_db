use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    ffi::CStr,
    ops::Range,
    rc::Rc,
};

use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Odds, Operation, Setting, Site},
    priority::Priority,
};
use crustacean_storage_server::{
    durability::{
        Amount, Budget, Errand, Feed, Progress, Reporting, Rest, Sharing, Store, Tuning, Written,
        make_durable,
    },
    feed_copy::Custody,
};
use futures::{
    FutureExt,
    future::{LocalBoxFuture, pending, ready},
};

const START: Version = Version(10);

#[derive(Clone, Copy, PartialEq)]
enum Commit {
    Succeeds,
    IsSlowOnce,
    TimesOut,
}

struct Script {
    desired: i64,
    writes: Vec<Written>,
    errands: BTreeMap<u32, i64>,
    feeds: Vec<Option<Feed>>,
    commit: Commit,
    reboots_after: i64,
}

impl Default for Script {
    fn default() -> Self {
        Self {
            desired: 20,
            writes: vec![written(20, 70, Progress::Complete)],
            errands: BTreeMap::new(),
            feeds: Vec::new(),
            commit: Commit::Succeeds,
            reboots_after: i64::MAX,
        }
    }
}

#[derive(Clone)]
struct Machine {
    log: Rc<RefCell<Vec<String>>>,
}

struct Server {
    host: Machine,
    script: RefCell<Script>,
    oldest: Cell<i64>,
    durable: Cell<i64>,
    commits_awaited: Cell<u32>,
    used: Cell<bool>,
}

fn written(reached: i64, left: i64, progress: Progress) -> Written {
    Written {
        reached: Version(reached),
        left,
        progress,
    }
}

fn feed(fetched: Option<i64>, durably_fetched: i64, stored: i64) -> Feed {
    Feed {
        fetched: fetched.map(Version),
        durably_fetched: Version(durably_fetched),
        stored: Version(stored),
        custody: Custody::Kept,
        cleaned_at: None,
    }
}

impl Machine {
    fn note(&self, entry: impl Into<String>) {
        self.log.borrow_mut().push(entry.into());
    }
}

impl Host for Machine {
    fn setting(&self) -> Setting {
        Setting::Simulated
    }
    fn spawn(&self, _task: LocalBoxFuture<'static, ()>) {}
    fn now(&self) -> f64 {
        5.0
    }
    fn priority(&self) -> Priority {
        Priority::UPDATE_STORAGE
    }
    fn set_priority(&self, _priority: Priority) {}
    fn pause(&self, seconds: f64, _priority: Priority) -> Operation<()> {
        if seconds > 0.0 {
            self.note(format!("pause {seconds}"));
        }
        ready(Ok(())).boxed_local()
    }
    fn pause_about(&self, seconds: f64, priority: Priority) -> Operation<()> {
        self.pause(seconds, priority)
    }
    fn hand_over(&self, priority: Priority) -> Operation<()> {
        self.pause(0.0, priority)
    }
    fn give_way(&self, _priority: Priority) -> Option<Operation<()>> {
        None
    }
    fn breathe(&self) -> Option<Operation<()>> {
        None
    }
    fn misbehaves(&self, _site: Site, _odds: Odds) -> bool {
        false
    }
    fn uniform(&self) -> f64 {
        0.0
    }
    fn between(&self, range: Range<i64>) -> i64 {
        range.start
    }
    fn skewed(&self, range: Range<i64>) -> i64 {
        range.start
    }
    fn report(&self, event: Event) {
        self.note(event.kind.to_str().expect("text"));
    }
}

impl Server {
    fn note(&self, entry: impl Into<String>) {
        self.host.note(entry);
    }

    fn change(&self, index: usize, change: impl FnMut(&mut Feed)) {
        self.script.borrow_mut().feeds[index]
            .as_mut()
            .into_iter()
            .for_each(change);
    }
}

fn done() -> Operation<()> {
    ready(Ok(())).boxed_local()
}

impl Store for Server {
    type Host = Machine;
    fn host(&self) -> &Machine {
        &self.host
    }
    fn tuning(&self) -> Tuning {
        Tuning {
            commit_bytes: 100,
            remembered_commits: 2,
            budget: Sharing::Shared,
            late_commits: Reporting::On,
            late_engine_work: Reporting::On,
            commit_reports: 0.0,
            engine_reports: 0.0,
        }
    }
    fn oldest(&self) -> Version {
        Version(self.oldest.get())
    }
    fn durable(&self) -> Version {
        Version(self.durable.get())
    }
    fn desired(&self) -> Version {
        Version(self.script.borrow().desired)
    }
    fn reboots_after(&self) -> Version {
        Version(self.script.borrow().reboots_after)
    }
    fn disabled_until(&self) -> f64 {
        0.0
    }
    fn budget(&self) -> Budget {
        match self.used.get() {
            true => Budget::Used,
            false => Budget::Left,
        }
    }
    fn grant(&self, bytes: i64) {
        self.note(format!("grant {bytes}"));
    }
    fn renew_budget(&self) {
        self.note("renew");
    }
    fn needed(&self, version: Version) -> Operation<()> {
        match version > START && self.script.borrow().writes.is_empty() {
            true => pending().boxed_local(),
            false => done(),
        }
    }
    fn rested(&self) -> Operation<()> {
        self.note("rested");
        done()
    }
    fn rest(&self, rest: Rest) {
        self.note(format!("rest {rest:?}"));
    }
    fn open_round(&self) {
        self.note("open");
    }
    fn close_round(&self, outcome: Result<(), Fault>) {
        self.note(outcome.map_or("fail", |()| "close"));
    }
    fn drop_stale_checkpoints(&self, _version: Version) {}
    fn next(&self, errand: Errand) -> Option<Version> {
        self.script
            .borrow()
            .errands
            .get(&(errand as u32))
            .copied()
            .map(Version)
    }
    fn add_ranges(&self) -> Operation<()> {
        self.note("add");
        done()
    }
    fn map_added_ranges(&self) {
        self.note("map added");
    }
    fn unmap_removed_ranges(&self) {
        self.note("unmap removed");
    }
    fn remove_ranges(&self) {
        self.note("remove");
    }
    fn create_checkpoints(&self) -> Operation<()> {
        self.note("checkpoint");
        done()
    }
    fn forget_checkpoints(&self) {
        self.note("forget checkpoint");
    }
    fn write(&self, after: Version, until: Version, left: i64, amount: Amount) -> Written {
        self.note(format!("write {}..{} {left} {amount:?}", after.0, until.0));
        self.script.borrow_mut().writes.remove(0)
    }
    fn forget(&self, version: Version) -> Operation<()> {
        self.oldest.set(version.0);
        done()
    }
    fn write_moved(&self, _after: Version, _until: Version) {}
    fn record(&self, version: Version) {
        self.note(format!("record {}", version.0));
    }
    fn changed_feeds(&self, _version: Version) -> usize {
        self.script.borrow().feeds.len()
    }
    fn feed(&self, index: usize) -> Option<Feed> {
        self.script.borrow().feeds[index]
    }
    fn write_feed(&self, index: usize, after: Version, until: Version) -> usize {
        self.note(format!("feed {index} {}..{}", after.0, until.0));
        1
    }
    fn feed_reached(&self, index: usize, version: Version) {
        self.note(format!("feed {index} reached {}", version.0));
        self.change(index, |feed| feed.stored = version);
    }
    fn fetch_continues(&self, index: usize) {
        self.note(format!("feed {index} continues"));
    }
    fn trim_feed(&self, index: usize, _version: Version) {
        self.note(format!("trim {index}"));
    }
    fn feed_durably_fetched(&self, index: usize, version: Version) {
        self.note(format!("feed {index} durable {}", version.0));
        self.change(index, |feed| feed.durably_fetched = version);
    }
    fn feed_fetch_ended(&self, index: usize) {
        self.note(format!("feed {index} ended"));
        self.change(index, |feed| feed.fetched = None);
    }
    fn drop_cleaned_feeds(&self, _version: Version) {}
    fn count_feed_mutations(&self, count: usize) {
        self.note(format!("count {count}"));
    }
    fn written(&self, _seconds: f64, _version: Version) -> i64 {
        0
    }
    fn can_commit(&self) -> Operation<()> {
        done()
    }
    fn commit(&self) -> i64 {
        self.note("commit");
        1
    }
    fn committed(&self) -> Operation<()> {
        let awaited = self.commits_awaited.replace(self.commits_awaited.get() + 1);
        match (self.script.borrow().commit, awaited) {
            (Commit::IsSlowOnce, 0) => pending().boxed_local(),
            (Commit::TimesOut, _) => {
                ready(Err(Fault::genuine(ErrorCode::IO_TIMEOUT))).boxed_local()
            }
            _ => done(),
        }
    }
    fn fetched_bytes(&self) -> i64 {
        0
    }
    fn engine_reports_its_work(&self) -> Reporting {
        Reporting::On
    }
    fn report_engine_work(&self, reason: &'static CStr) {
        self.note(format!("engine {}", reason.to_str().expect("text")));
    }
    fn commit_took(&self, _seconds: f64) {}
    fn lock(&self) -> Operation<()> {
        self.note("lock");
        done()
    }
    fn unlock(&self) {
        self.note("unlock");
    }
    fn release_log(&self) {}
    fn advance(&self, version: Version) -> Progress {
        self.note(format!("advance {}", version.0));
        self.durable.set(version.0);
        Progress::Complete
    }
    fn advancing_took(&self, _seconds: f64) {}
}

struct Played {
    log: Vec<String>,
    end: Option<ErrorCode>,
}

impl Played {
    fn has(&self, entry: &str) -> bool {
        self.log.iter().any(|logged| logged == entry)
    }
}

fn play(script: Script) -> Played {
    let log = Rc::new(RefCell::new(Vec::new()));
    let server = Server {
        host: Machine { log: log.clone() },
        script: script.into(),
        oldest: START.0.into(),
        durable: START.0.into(),
        commits_awaited: 0.into(),
        used: false.into(),
    };
    let end = make_durable(server)
        .now_or_never()
        .map(|outcome| match outcome {
            Ok(never) => match never {},
            Err(fault) => fault.code,
        });
    Played {
        end,
        log: log.take(),
    }
}

#[test]
fn a_round_writes_commits_and_advances_in_order() {
    let played = play(Script {
        writes: vec![
            written(15, 90, Progress::Partial),
            written(20, 70, Progress::Complete),
        ],
        ..Script::default()
    });
    assert_eq!(played.end, None);
    assert_eq!(
        played.log,
        [
            "open",
            "write 10..20 100 Limited",
            "write 15..20 90 Limited",
            "grant 70",
            "rested",
            "MoveInUpdatesPrePersist",
            "record 20",
            "commit",
            "rest UntilNextCommit",
            "count 0",
            "close",
            "lock",
            "advance 20",
            "unlock",
            "renew",
            "rested",
        ]
    );
}

#[test]
fn a_full_round_does_not_rest_and_grants_nothing() {
    let played = play(Script {
        writes: vec![written(12, -3, Progress::Complete)],
        ..Script::default()
    });
    assert!(played.has("rest None") && played.has("record 12") && played.has("advance 12"));
    assert!(!played.log.iter().any(|entry| entry.starts_with("grant")));
}

#[test]
fn a_round_that_writes_nothing_records_no_version() {
    let played = play(Script {
        writes: vec![written(10, 100, Progress::Complete)],
        ..Script::default()
    });
    assert!(played.has("commit") && !played.has("record 10"));
}

#[test]
fn errands_bound_the_round_and_wait_for_their_version() {
    let played = play(Script {
        errands: [
            (Errand::Checkpoint as u32, 18),
            (Errand::Removal as u32, 17),
        ]
        .into(),
        writes: vec![written(17, 5, Progress::Complete)],
        ..Script::default()
    });
    assert!(played.has("write 10..17 100 Limited"));
    assert!(played.has("unmap removed") && played.has("remove"));
    assert!(played.has("CheckpointVersionDurable") && !played.has("checkpoint"));
}

#[test]
fn a_checkpoint_is_created_once_its_version_is_committed() {
    let played = play(Script {
        errands: [(Errand::Checkpoint as u32, 18)].into(),
        writes: vec![written(18, 5, Progress::Complete)],
        ..Script::default()
    });
    let at = |entry: &str| played.log.iter().position(|logged| logged == entry);
    assert!(at("commit") < at("checkpoint") && at("checkpoint") < at("forget checkpoint"));
}

#[test]
fn added_ranges_lift_the_byte_limit() {
    let played = play(Script {
        errands: [(Errand::Addition as u32, 15)].into(),
        writes: vec![written(15, -50, Progress::Complete)],
        ..Script::default()
    });
    assert!(played.has("write 10..15 100 Unlimited") && played.has("map added"));
}

#[test]
fn a_late_errand_does_not_bound_the_round() {
    let played = play(Script {
        errands: [(Errand::Addition as u32, 21)].into(),
        ..Script::default()
    });
    assert!(played.has("write 10..20 100 Limited") && !played.has("add"));
}

#[test]
fn feeds_skip_what_was_fetched_and_keep_unfinished_fetches() {
    let cleaned = Feed {
        custody: Custody::Leaving,
        cleaned_at: Some(Version(20)),
        ..feed(None, 0, 0)
    };
    let played = play(Script {
        feeds: vec![
            Some(feed(Some(30), 0, 12)),
            Some(feed(Some(15), 18, 12)),
            Some(cleaned),
            None,
        ],
        ..Script::default()
    });
    assert!(played.has("feed 0 30..20") && played.has("feed 0 reached 20"));
    assert!(played.has("feed 0 continues") && played.has("feed 0 durable 30"));
    assert!(played.has("feed 1 18..20") && played.has("feed 1 reached 18"));
    assert!(!played.has("feed 1 continues") && !played.has("feed 1 durable 15"));
    assert!(played.has("feed 0 ended") && played.has("feed 1 ended"));
    assert!(!played.log.iter().any(|entry| entry.starts_with("feed 2")));
    assert!(played.has("trim 2") && !played.has("trim 3") && played.has("count 2"));
}

#[test]
fn a_feed_that_is_being_cleaned_keeps_its_fetch() {
    let played = play(Script {
        feeds: vec![Some(Feed {
            cleaned_at: Some(Version(40)),
            ..feed(Some(15), 0, 12)
        })],
        ..Script::default()
    });
    assert!(played.has("feed 0 15..20") && !played.has("feed 0 ended"));
}

#[test]
fn a_slow_commit_is_reported_and_awaited_again() {
    let played = play(Script {
        commit: Commit::IsSlowOnce,
        ..Script::default()
    });
    assert_eq!(played.end, None);
    assert!(played.has("pause 60") && played.has("CommitTooLong"));
    assert!(played.has("engine CommitTooLong") && played.has("close"));
}

#[test]
fn a_prompt_commit_starts_no_timer() {
    assert!(!play(Script::default()).has("pause 60"));
}

#[test]
fn a_commit_that_times_out_reports_the_recent_commits_and_leaves_the_round_open() {
    let played = play(Script {
        commit: Commit::TimesOut,
        ..Script::default()
    });
    assert_eq!(played.end, Some(ErrorCode::IO_TIMEOUT));
    assert!(played.has("UpdateStorageCommitStats") && played.has("engine I/O timeout error"));
    assert!(!played.has("close") && !played.has("fail"));
}

#[test]
fn a_reboot_ends_the_round_first() {
    let played = play(Script {
        reboots_after: 19,
        ..Script::default()
    });
    assert_eq!(played.end, Some(ErrorCode::PLEASE_REBOOT));
    assert_eq!(played.log.last().map(String::as_str), Some("fail"));
    assert!(played.has("RebootWhenDurableTriggered"));
}
