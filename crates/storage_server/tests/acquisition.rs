use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    ops::Range,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_core::{error::ErrorCode, key::KeyRange, version::Version};
use crustacean_runtime::{
    event::Event,
    eventual::Eventual,
    fault::Fault,
    host::{Host, Odds, Operation, Setting, Site},
    priority::Priority,
};
use crustacean_storage_server::{
    acquisition::{Budget, Mishap, Reach, Server, Shard, Source, acquire},
    arriving::Arriving,
    delivery::Phase as Landing,
};
use futures::{
    FutureExt, TryFutureExt,
    future::{LocalBoxFuture, pending, ready},
};

type Log = Rc<RefCell<Vec<String>>>;

#[derive(Clone)]
struct Machine(Log);

impl Host for Machine {
    fn setting(&self) -> Setting {
        Setting::Simulated
    }
    fn spawn(&self, _: LocalBoxFuture<'static, ()>) {
        unreachable!()
    }
    fn now(&self) -> f64 {
        0.0
    }
    fn priority(&self) -> Priority {
        Priority::DEFAULT_DELAY
    }
    fn set_priority(&self, _: Priority) {}
    fn pause(&self, _: f64, _: Priority) -> Operation<()> {
        self.0.borrow_mut().push("yield".into());
        ready(Ok(())).boxed_local()
    }
    fn pause_about(&self, _: f64, _: Priority) -> Operation<()> {
        self.0.borrow_mut().push("back off".into());
        ready(Ok(())).boxed_local()
    }
    fn hand_over(&self, _: Priority) -> Operation<()> {
        unreachable!()
    }
    fn give_way(&self, _: Priority) -> Option<Operation<()>> {
        None
    }
    fn breathe(&self) -> Option<Operation<()>> {
        None
    }
    fn misbehaves(&self, _: Site, _: Odds) -> bool {
        false
    }
    fn uniform(&self) -> f64 {
        unreachable!()
    }
    fn between(&self, _: Range<i64>) -> i64 {
        unreachable!()
    }
    fn skewed(&self, _: Range<i64>) -> i64 {
        unreachable!()
    }
    fn report(&self, _: Event) {}
}

struct Script {
    server: Server,
    durable: i64,
    last_available: Option<Version>,
    source: Source,
    restored: Source,
    blocks: VecDeque<Result<(), ErrorCode>>,
    reaches: VecDeque<Reach>,
    stale: bool,
    lost: bool,
    newest: i64,
    stuck: Option<&'static str>,
    broken: Option<&'static str>,
    withheld: Vec<i64>,
}

impl Default for Script {
    fn default() -> Self {
        Self {
            server: Server::Running,
            durable: 5,
            last_available: None,
            source: Source::Servers,
            restored: Source::Servers,
            blocks: [Ok(()), Err(ErrorCode::END_OF_STREAM)].into(),
            reaches: [Reach::Everything].into(),
            stale: false,
            lost: false,
            newest: 50,
            stuck: None,
            broken: None,
            withheld: Vec::new(),
        }
    }
}

struct Scripted {
    host: Machine,
    script: RefCell<Script>,
    landing: Rc<Arriving<i64>>,
    phase: Cell<Landing>,
}

impl Scripted {
    fn note(&self, entry: impl Into<String>) {
        let phase = self.landing.phase();
        if self.phase.replace(phase) != phase {
            self.host.0.borrow_mut().push(format!("enter {phase:?}"));
        }
        self.host.0.borrow_mut().push(entry.into());
    }

    fn answer(&self, step: &'static str) -> Operation<()> {
        self.note(step);
        let script = self.script.borrow();
        match (script.stuck == Some(step), script.broken == Some(step)) {
            (true, _) => pending().boxed_local(),
            (_, true) => ready(Err(Fault::genuine(ErrorCode::IO_ERROR))).boxed_local(),
            _ => ready(Ok(())).boxed_local(),
        }
    }
}

impl Shard for Scripted {
    type Host = Machine;
    type Contents = i64;

    fn host(&self) -> &Machine {
        &self.host
    }
    fn server(&self) -> Server {
        self.script.borrow().server
    }
    fn version(&self) -> Version {
        Version(10)
    }
    fn durable(&self) -> Version {
        Version(self.script.borrow().durable)
    }
    fn reached(&self, version: Version) -> Operation<()> {
        self.note(format!("reached {}", version.0));
        ready(Ok(())).boxed_local()
    }
    fn made_durable(&self, version: Version) -> Operation<()> {
        self.note(format!("durable {}", version.0));
        self.answer("durable")
    }
    fn landing(&self) -> Result<Rc<Arriving<i64>>, Fault> {
        Ok(self.landing.clone())
    }
    fn server_started(&self) -> Operation<()> {
        self.answer("start")
    }
    fn forget_feed_removals(&self) {
        self.note("forget removals");
    }
    fn announce(&self) {
        self.note("announce");
    }
    fn last_available(&self) -> Option<Version> {
        self.script.borrow().last_available
    }
    fn take_slot(&self) -> Operation<()> {
        self.answer("slot")
    }
    fn hold_slot(&self) {}
    fn release_slot(&self) {
        self.note("release slot");
    }
    fn source(&self) -> Operation<Source> {
        ready(Ok(self.script.borrow().source)).boxed_local()
    }
    fn feeds_listed(&self) -> Operation<()> {
        self.answer("feeds listed")
    }
    fn lock(&self) -> Operation<()> {
        self.answer("lock")
    }
    fn unlock(&self) {
        self.note("unlock");
    }
    fn forget_locations(&self) {}
    fn open_read(&self) {
        self.note("open");
    }
    fn suffers(&self, mishap: Mishap) -> bool {
        match mishap {
            Mishap::StaleVersion => self.script.borrow().stale,
            Mishap::LostVersion => self.script.borrow().lost,
        }
    }
    fn newest_committed(&self) -> Operation<Version> {
        let newest = Version(self.script.borrow().newest);
        self.answer("newest").map_ok(move |()| newest).boxed_local()
    }
    fn report_lost_version(&self, fault: &Fault) {
        self.note(format!("lost version {}", fault.code.0));
    }
    fn read_at(&self, version: Version) {
        self.note(format!("read at {}", version.0));
    }
    fn restored_source(&self) -> Operation<Source> {
        ready(Ok(self.script.borrow().restored)).boxed_local()
    }
    fn restored_version(&self, version: Version) -> Operation<Version> {
        ready(Ok(Version(version.0 - 1))).boxed_local()
    }
    fn read_servers(&self) {
        self.note("servers");
    }
    fn read_backup(&self, version: Version) {
        self.note(format!("backup {}", version.0));
    }
    fn expect_blocks(&self) {}
    fn budget(&self) -> Budget {
        Budget::Left
    }
    fn budget_changed(&self) -> Operation<()> {
        unreachable!()
    }
    fn next_block(&self) -> Operation<()> {
        let next = self.script.borrow_mut().blocks.pop_front();
        match next {
            Some(block) => ready(block.map_err(Fault::genuine)).boxed_local(),
            None => pending().boxed_local(),
        }
    }
    fn store_block(&self, _: Version) -> Operation<()> {
        self.answer("store")
    }
    fn sample_block(&self) {
        self.note("sample");
    }
    fn reach(&self) -> Reach {
        self.script.borrow_mut().reaches.pop_front().unwrap()
    }
    fn report_failed_block(&self, fault: &Fault) {
        self.note(format!("failed block {}", fault.code.0));
    }
    fn ignore_locality(&self) {
        self.note("ignore locality");
    }
    fn report_attempts(&self, attempts: u32, _: Version) {
        self.note(format!("attempts {attempts}"));
    }
    fn retry_delay(&self) -> f64 {
        0.01
    }
    fn split(&self) -> Result<(), Fault> {
        self.note("split");
        Ok(())
    }
    fn trust_locality(&self) {}
    fn report_copied(&self) {
        assert!(self.landing.is_copied());
        self.note("complete");
    }
    fn fetch_feeds(&self, until: Version) {
        self.note(format!("feeds until {}", until.0));
    }
    fn expect_data(&self, version: Version) {
        self.note(format!("expect {}", version.0));
    }
    fn data_arrived(&self) -> Operation<()> {
        self.answer("arrived")
    }
    fn feeds_fetched(&self) -> Operation<()> {
        self.answer("feeds")
    }
    fn turn_in_update(&self) -> Operation<()> {
        self.answer("turn")
    }
    fn transfer(&self, version: Version) {
        self.note(format!("transfer {}", version.0));
    }
    fn fetch_new_feeds(&self, after: Version, until: Version) {
        self.note(format!("new feeds {}..{}", after.0, until.0));
    }
    fn inject(&self, version: Version, updates: Vec<i64>) {
        assert_eq!(updates, self.script.borrow().withheld);
        self.note(format!("inject {}", version.0));
    }
    fn new_feeds_fetched(&self) -> Operation<()> {
        self.answer("new feeds")
    }
    fn make_available(&self, version: Version) {
        self.note(format!("available {}", version.0));
    }
    fn publish(&self) -> Result<(), Fault> {
        self.note("finish");
        Ok(())
    }
    fn report_success(&self) {}
    fn report_end(&self, fault: &Fault) {
        self.note(format!("end {}", fault.code.0));
    }
    fn discard_stored(&self) {
        self.note("discard stored");
    }
    fn discard_applied(&self) {
        self.note("discard applied");
    }
    fn fail(&self, fault: &Fault) {
        self.note(format!("fail {}", fault.code.0));
    }
}

fn play(script: Script) -> (Option<Result<(), Fault>>, Vec<String>) {
    let log = Log::default();
    let everything = KeyRange::new(Bytes::new(), Bytes::from_static(b"\xff")).unwrap();
    let landing = Arriving::begin(everything, |_| Eventual::ready(()));
    script.withheld.iter().for_each(|version| {
        let withheld = landing.withhold(Version(*version), || *version, |_| ());
        assert_eq!(withheld, Ok(()));
    });
    let witness = landing.clone();
    let shard = Scripted {
        host: Machine(log.clone()),
        script: RefCell::new(script),
        landing,
        phase: Cell::new(Landing::AwaitsPrevious),
    };
    let mut fetch = acquire(shard).boxed_local();
    let outcome = (&mut fetch).now_or_never();
    if outcome.is_none() {
        assert_eq!(
            Rc::strong_count(&witness),
            2,
            "a waiting fetch lets go of its shard"
        );
    }
    drop(fetch);
    let log = log.borrow().clone();
    (outcome, log)
}

fn after<'a>(log: &'a [String], entry: &str) -> &'a [String] {
    let index = log.iter().position(|logged| logged == entry).unwrap();
    &log[index + 1..]
}

#[test]
fn acquires_a_shard_in_order() {
    let (outcome, log) = play(Script::default());
    assert_eq!(outcome, Some(Ok(())));
    assert_eq!(
        log,
        [
            "start",
            "announce",
            "slot",
            "feeds listed",
            "lock",
            "enter Fetching",
            "unlock",
            "yield",
            "open",
            "read at 10",
            "servers",
            "store",
            "sample",
            "complete",
            "feeds until 11",
            "expect 10",
            "release slot",
            "arrived",
            "feeds",
            "turn",
            "enter FetchingFeeds",
            "transfer 11",
            "new feeds 11..11",
            "inject 11",
            "new feeds",
            "forget removals",
            "enter Waiting",
            "available 11",
            "durable 11",
            "durable",
            "finish",
        ]
    );
}

#[test]
fn waits_for_a_newer_version_right_after_a_restart() {
    let (_, log) = play(Script {
        durable: 10,
        ..Script::default()
    });
    assert_eq!(log[..4], ["start", "reached 11", "yield", "announce"]);
}

#[test]
fn waits_until_earlier_data_is_durable() {
    let (_, log) = play(Script {
        last_available: Some(Version(5)),
        ..Script::default()
    });
    assert_eq!(after(&log, "announce")[0], "durable 6");
    let (_, log) = play(Script {
        last_available: Some(Version(4)),
        ..Script::default()
    });
    assert_eq!(after(&log, "announce")[0], "slot");
}

#[test]
fn a_stale_read_asks_for_the_newest_version() {
    let (_, log) = play(Script {
        blocks: [
            Err(ErrorCode::TRANSACTION_TOO_OLD),
            Err(ErrorCode::END_OF_STREAM),
        ]
        .into(),
        reaches: [Reach::Nothing, Reach::Everything].into(),
        ..Script::default()
    });
    assert_eq!(
        after(&log, "servers")[..6],
        [
            "failed block 1007",
            "attempts 1",
            "back off",
            "open",
            "newest",
            "read at 50"
        ]
    );
}

#[test]
fn losing_the_newest_version_falls_back_to_the_local_one() {
    let (_, log) = play(Script {
        stale: true,
        lost: true,
        ..Script::default()
    });
    assert_eq!(
        after(&log, "open")[..3],
        ["newest", "lost version 1078", "read at 10"]
    );
}

#[test]
fn reports_repeated_failures_ever_more_rarely() {
    let failures = 102;
    let (_, log) = play(Script {
        blocks: (0..failures)
            .map(|_| Err(ErrorCode::FUTURE_VERSION))
            .chain([Err(ErrorCode::END_OF_STREAM)])
            .collect(),
        reaches: (0..failures)
            .map(|_| Reach::Nothing)
            .chain([Reach::Everything])
            .collect(),
        ..Script::default()
    });
    let reports: Vec<_> = log
        .iter()
        .filter(|entry| entry.starts_with("attempts"))
        .collect();
    assert_eq!(
        reports,
        [
            "attempts 1",
            "attempts 2",
            "attempts 4",
            "attempts 8",
            "attempts 16",
            "attempts 32",
            "attempts 64"
        ]
    );
    let ignored = log
        .iter()
        .filter(|entry| *entry == "ignore locality")
        .count();
    assert_eq!(ignored, 2);
}

#[test]
fn splits_a_partly_copied_shard() {
    let (outcome, log) = play(Script {
        blocks: [Ok(()), Err(ErrorCode::CONNECTION_FAILED)].into(),
        reaches: [Reach::Part].into(),
        ..Script::default()
    });
    assert_eq!(outcome, Some(Ok(())));
    assert_eq!(after(&log, "sample")[..2], ["split", "complete"]);
}

#[test]
fn a_restore_reads_the_backup_while_it_copies() {
    let (_, log) = play(Script {
        source: Source::Backup,
        restored: Source::Backup,
        ..Script::default()
    });
    assert_eq!(after(&log, "read at 10")[0], "backup 9");
    assert!(!log.contains(&"feeds listed".into()));
    let (_, log) = play(Script {
        source: Source::Backup,
        ..Script::default()
    });
    assert_eq!(after(&log, "read at 10")[0], "servers");
}

#[test]
fn an_unexpected_error_fails_the_server_without_cleaning() {
    let (outcome, log) = play(Script {
        broken: Some("store"),
        ..Script::default()
    });
    assert_eq!(outcome, Some(Err(Fault::IO)));
    assert_eq!(
        after(&log, "store"),
        ["end 1510", "forget removals", "fail 1510"]
    );
}

#[test]
fn an_error_before_the_start_only_forgets_the_feed_removals() {
    let (_, log) = play(Script {
        broken: Some("start"),
        ..Script::default()
    });
    assert_eq!(log, ["start", "forget removals"]);
}

#[test]
fn cancelling_cleans_up_what_the_phase_left_behind() {
    let cases = [
        ("slot", vec!["end 1101", "forget removals", "fail 1101"]),
        (
            "store",
            vec!["end 1101", "forget removals", "discard stored", "fail 1101"],
        ),
        (
            "new feeds",
            vec![
                "end 1101",
                "forget removals",
                "discard applied",
                "fail 1101",
            ],
        ),
        (
            "durable",
            vec![
                "end 1101",
                "forget removals",
                "discard applied",
                "fail 1101",
            ],
        ),
    ];
    for (step, expected) in cases {
        let (outcome, log) = play(Script {
            stuck: Some(step),
            ..Script::default()
        });
        assert_eq!(outcome, None);
        assert_eq!(after(&log, step), expected, "{step}");
    }
}

#[test]
fn cancelling_during_shutdown_leaves_the_data_alone() {
    let (_, log) = play(Script {
        server: Server::ShuttingDown,
        stuck: Some("store"),
        ..Script::default()
    });
    assert_eq!(after(&log, "store"), ["end 1101", "fail 1101"]);
}

#[test]
fn updates_withheld_during_the_copy_are_injected() {
    let (outcome, log) = play(Script {
        withheld: vec![90, 91],
        ..Script::default()
    });
    assert_eq!(outcome, Some(Ok(())));
    assert_eq!(after(&log, "inject 11")[0], "new feeds");
}

#[test]
fn a_waiting_fetch_never_keeps_its_shard() {
    let steps = [
        "start",
        "slot",
        "feeds listed",
        "lock",
        "newest",
        "store",
        "arrived",
        "feeds",
        "turn",
        "new feeds",
        "durable",
    ];
    for step in steps {
        let (outcome, _) = play(Script {
            stuck: Some(step),
            stale: step == "newest",
            ..Script::default()
        });
        assert_eq!(outcome, None, "{step}");
    }
}
