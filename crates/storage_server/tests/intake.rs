use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    ops::Range,
    rc::Rc,
};

use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Odds, Operation, Setting, Site},
    priority::Priority,
};
use crustacean_storage_server::intake::{
    Brake, Contents, Horizon, Intake, Limits, Portion, Queue, Reach, Registration, Step, Trouble,
    take_update,
};
use futures::{
    FutureExt,
    future::{LocalBoxFuture, ready},
};

#[derive(Clone)]
struct Machine {
    log: Rc<RefCell<Vec<String>>>,
    clock: Rc<Cell<f64>>,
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
        self.clock.get()
    }
    fn priority(&self) -> Priority {
        Priority::TLOG_PEEK_REPLY
    }
    fn set_priority(&self, _priority: Priority) {}
    fn pause(&self, seconds: f64, _priority: Priority) -> Operation<()> {
        self.note(format!("pause {seconds}"));
        self.clock.set(self.clock.get() + seconds);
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
        0.5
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

struct Script {
    queues: VecDeque<Queue>,
    contents: VecDeque<Contents>,
    epochs: VecDeque<u64>,
    exhausted: usize,
    popped: i64,
    changes: Vec<usize>,
    messages: VecDeque<i64>,
    end: i64,
    applied: Result<i64, ErrorCode>,
    registration: Registration,
    registered: Result<(), ErrorCode>,
    trouble: Trouble,
}

impl Default for Script {
    fn default() -> Self {
        Self {
            queues: [queue(0, 10)].into(),
            contents: [Contents::Ordinary].into(),
            epochs: [1].into(),
            exhausted: 0,
            popped: 0,
            changes: Vec::new(),
            messages: [12, 12, 14].into(),
            end: 16,
            applied: Ok(1),
            registration: Registration::Done,
            registered: Ok(()),
            trouble: Trouble::None,
        }
    }
}

struct Server {
    host: Machine,
    script: RefCell<Script>,
}

fn queue(bytes: i64, durable: i64) -> Queue {
    Queue {
        bytes,
        input: 500,
        version: Version(11),
        durable: Version(durable),
        desired: Version(20),
        braked: Brake {
            input: 0,
            durable: Version(0),
        },
    }
}

fn shift<T: Copy>(queue: &mut VecDeque<T>) -> T {
    match queue.len() {
        1 => queue[0],
        _ => queue.pop_front().expect("a scripted answer"),
    }
}

impl Server {
    fn note(&self, entry: impl Into<String>) {
        self.host.note(entry);
    }

    fn does(&self, entry: impl Into<String>) -> Operation<()> {
        self.note(entry);
        ready(Ok(())).boxed_local()
    }
}

impl Intake for Server {
    type Host = Machine;
    fn host(&self) -> &Machine {
        &self.host
    }
    fn limits(&self) -> Limits {
        Limits {
            queue_bytes: 100,
            spare_bytes: 50,
            spare_versions: 1000,
        }
    }
    fn queue(&self) -> Queue {
        shift(&mut self.script.borrow_mut().queues)
    }
    fn fall_behind(&self) {
        self.note("behind");
    }
    fn release_brake(&self, brake: Brake) {
        self.note(format!("release {} {}", brake.input, brake.durable.0));
    }
    fn trouble(&self) -> Trouble {
        self.script.borrow().trouble
    }
    fn stay_stuck(&self) -> Operation<()> {
        self.does("stuck")
    }
    fn is_held_up(&self) -> bool {
        false
    }
    fn sample_fits(&self) -> Option<Operation<()>> {
        None
    }
    fn open_cursor(&self) {}
    fn more(&self) -> Operation<()> {
        self.does("more")
    }
    fn is_exhausted(&self) -> bool {
        let left = self.script.borrow().exhausted;
        self.script.borrow_mut().exhausted = left.saturating_sub(1);
        left > 0
    }
    fn popped(&self) -> Version {
        Version(self.script.borrow().popped)
    }
    fn acknowledge(&self) -> Result<(), Fault> {
        self.note("acknowledge");
        Ok(())
    }
    fn took(&self, _step: Step, _seconds: f64) {}
    fn lock(&self) -> Operation<()> {
        self.does("lock")
    }
    fn hold(&self) {}
    fn last_balanced(&self) -> u64 {
        0
    }
    fn prepare(&self) {}
    fn epoch(&self) -> u64 {
        shift(&mut self.script.borrow_mut().epochs)
    }
    fn collect(&self) -> Result<Contents, Fault> {
        Ok(shift(&mut self.script.borrow_mut().contents))
    }
    fn find_keys(&self) -> Operation<()> {
        self.does("find keys")
    }
    fn adopt_keys(&self) {}
    fn finish_fetches(&self) {
        self.note("finish fetches");
    }
    fn read_eagerly(&self) -> Operation<()> {
        self.does("read")
    }
    fn start_over(&self) {
        self.note("start over");
    }
    fn start_applying(&self) -> Result<(), Fault> {
        Ok(())
    }
    fn portion(&self) -> Portion {
        Portion {
            bytes: 2,
            pause: 0.25,
        }
    }
    fn changes(&self) -> usize {
        self.script.borrow().changes.len()
    }
    fn mutations(&self, change: usize) -> usize {
        self.script.borrow().changes[change]
    }
    fn apply_fetched(&self, change: usize, mutation: usize) -> Result<i64, Fault> {
        self.note(format!("fetched {change}.{mutation}"));
        Ok(1)
    }
    fn start_messages(&self) {}
    fn message(&self) -> Option<Version> {
        self.script.borrow().messages.front().copied().map(Version)
    }
    fn open_version(&self) {
        self.note("open");
    }
    fn apply_message(&self, version: Version) -> Result<i64, Fault> {
        self.note(format!("apply {}", version.0));
        self.script.borrow().applied.map_err(Fault::genuine)
    }
    fn skip_message(&self) {
        self.script.borrow_mut().messages.pop_front();
    }
    fn apply_generated(&self, _version: Version) -> Result<(), Fault> {
        Ok(())
    }
    fn close_feeds(&self, version: Version) {
        self.note(format!("feeds {}", version.0));
    }
    fn last_with_data(&self, version: Version) {
        self.note(format!("data {}", version.0));
    }
    fn end_of_messages(&self) -> Version {
        Version(self.script.borrow().end)
    }
    fn applied(&self) -> Version {
        Version(13)
    }
    fn finish_applying(&self) {}
    fn publish(&self, version: Version) -> Result<(), Fault> {
        self.note(format!("publish {}", version.0));
        Ok(())
    }
    fn horizon(&self) -> Horizon {
        horizon(Reach::Local)
    }
    fn retain_from(&self, version: Version) {
        self.note(format!("retain {}", version.0));
    }
    fn check(&self) -> Result<(), Fault> {
        Ok(())
    }
    fn registration(&self) -> Registration {
        self.script.borrow().registration
    }
    fn register(&self) -> Operation<()> {
        ready(self.script.borrow().registered.map_err(Fault::genuine)).boxed_local()
    }
    fn finish(&self) -> Result<(), Fault> {
        self.note("finish");
        Ok(())
    }
    fn succeeded(&self, _seconds: f64) {
        self.note("succeeded");
    }
    fn failed(&self, _fault: Fault, severity: Severity) {
        self.note(format!("failed {severity:?}"));
    }
    fn became_durable(&self) -> Operation<()> {
        self.does("became durable")
    }
}

fn horizon(reach: Reach) -> Horizon {
    Horizon {
        oldest: Version(2),
        desired: Version(3),
        first: Version(1),
        committed: Version(12),
        logged: Version(40),
        reach,
        kept_versions: 5,
    }
}

struct Played {
    log: Vec<String>,
    outcome: Result<(), ErrorCode>,
}

impl Played {
    fn count(&self, entry: &str) -> usize {
        self.log.iter().filter(|logged| *logged == entry).count()
    }

    fn has(&self, entry: &str) -> bool {
        self.count(entry) > 0
    }
}

fn play(script: Script) -> Played {
    let host = Machine {
        log: Rc::default(),
        clock: Rc::new(Cell::new(5.0)),
    };
    let server = Server {
        host: host.clone(),
        script: script.into(),
    };
    let outcome = take_update(server)
        .now_or_never()
        .expect("nothing waits")
        .map_err(|fault| fault.code);
    Played {
        outcome,
        log: host.log.take(),
    }
}

#[test]
fn messages_are_applied_version_by_version() {
    let played = play(Script::default());
    assert_eq!(played.outcome, Ok(()));
    assert_eq!(
        played.log,
        [
            "more",
            "acknowledge",
            "lock",
            "finish fetches",
            "read",
            "open",
            "feeds -1",
            "apply 12",
            "apply 12",
            "open",
            "feeds 12",
            "apply 14",
            "feeds 14",
            "data 14",
            "publish 15",
            "retain 10",
            "finish",
            "succeeded",
        ]
    );
}

#[test]
fn a_large_portion_is_followed_by_a_pause_before_the_next_message() {
    let played = play(Script {
        applied: Ok(3),
        ..Script::default()
    });
    assert_eq!(played.count("pause 0.25"), 2);
}

#[test]
fn fetched_changes_come_first_and_count_as_data() {
    let played = play(Script {
        changes: vec![2, 0],
        messages: VecDeque::new(),
        ..Script::default()
    });
    assert!(played.has("fetched 0.0") && played.has("fetched 0.1"));
    assert!(played.has("data 15") && played.has("publish 15"));
}

#[test]
fn without_a_logged_version_the_fetched_one_is_published() {
    let played = play(Script {
        changes: vec![0],
        messages: VecDeque::new(),
        end: 0,
        ..Script::default()
    });
    assert!(played.has("publish 13"));
    let played = play(Script {
        messages: VecDeque::new(),
        end: 0,
        ..Script::default()
    });
    assert!(!played.log.iter().any(|entry| entry.starts_with("publish")));
}

#[test]
fn private_mutations_postpone_finished_fetches() {
    let played = play(Script {
        contents: [Contents::Settled].into(),
        ..Script::default()
    });
    assert!(!played.has("finish fetches") && played.has("read"));
}

#[test]
fn encrypted_messages_need_keys_and_moved_shards_a_new_reading() {
    let played = play(Script {
        contents: [Contents::Encrypted, Contents::Ordinary].into(),
        epochs: [1, 1, 2, 2].into(),
        ..Script::default()
    });
    assert_eq!(played.count("find keys"), 1);
    assert_eq!(played.count("start over"), 1);
    assert_eq!(played.count("read"), 2);
}

#[test]
fn an_exhausted_cursor_is_asked_again() {
    let played = play(Script {
        exhausted: 2,
        ..Script::default()
    });
    assert_eq!(played.count("more"), 3);
}

#[test]
fn popped_data_removes_the_worker_silently() {
    let played = play(Script {
        popped: 7,
        ..Script::default()
    });
    assert_eq!(played.outcome, Err(ErrorCode::WORKER_REMOVED));
    assert_eq!(played.log, ["more", "StorageServerWorkerRemoved"]);
}

#[test]
fn an_old_message_fails_the_update() {
    let played = play(Script {
        messages: [11].into(),
        ..Script::default()
    });
    assert_eq!(played.outcome, Err(ErrorCode::INTERNAL_ERROR));
    assert!(played.has("failed Error"));
}

#[test]
fn a_reboot_waits_for_the_running_commit() {
    let played = play(Script {
        applied: Err(ErrorCode::PLEASE_REBOOT),
        ..Script::default()
    });
    assert_eq!(played.outcome, Err(ErrorCode::PLEASE_REBOOT));
    assert_eq!(
        played.log.last().map(String::as_str),
        Some("became durable")
    );
}

#[test]
fn missing_keys_are_a_warning() {
    let played = play(Script {
        applied: Err(ErrorCode::ENCRYPT_KEYS_FETCH_FAILED),
        ..Script::default()
    });
    assert!(played.has("failed Warning"));
}

#[test]
fn a_failed_registration_ends_the_update() {
    let played = play(Script {
        registration: Registration::Open,
        registered: Err(ErrorCode::WORKER_REMOVED),
        ..Script::default()
    });
    assert_eq!(played.outcome, Err(ErrorCode::WORKER_REMOVED));
    assert!(played.has("StorageInterfaceRegistrationFailed") && !played.has("finish"));
}

#[test]
fn a_full_queue_brakes_until_it_is_durable() {
    let played = play(Script {
        queues: [
            queue(200, 10),
            queue(200, 10),
            queue(200, 11),
            queue(90, 12),
        ]
        .into(),
        ..Script::default()
    });
    assert_eq!(played.count("StorageServerUpdateLag"), 1);
    assert_eq!(played.count("behind"), 3);
    assert!(played.has("release 500 12"));
}

#[test]
fn a_brake_that_has_not_used_its_spare_stays_released() {
    let braked = Brake {
        input: 480,
        durable: Version(9),
    };
    let played = play(Script {
        queues: [Queue {
            braked,
            ..queue(200, 10)
        }]
        .into(),
        ..Script::default()
    });
    assert!(!played.has("behind"));
}

#[test]
fn a_troubled_replica_is_delayed() {
    let played = play(Script {
        trouble: Trouble::Delays,
        ..Script::default()
    });
    assert!(played.has("TSSInjectDelay") && played.has("pause 0.5"));
}

#[test]
fn versions_are_kept_for_running_transactions() {
    assert_eq!(horizon(Reach::Local).proposed(Version(11)), Version(7));
    assert_eq!(horizon(Reach::Local).proposed(Version(30)), Version(25));
    assert_eq!(horizon(Reach::Primary).proposed(Version(30)), Version(29));
    assert_eq!(horizon(Reach::Primary).proposed(Version(80)), Version(75));
    let late = Horizon {
        oldest: Version(28),
        ..horizon(Reach::Local)
    };
    assert_eq!(late.proposed(Version(30)), Version(28));
}
