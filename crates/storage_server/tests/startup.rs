use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    ops::Range,
    rc::Rc,
};

use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_runtime::{
    event::Event as Report,
    fault::Fault,
    host::{Host, Odds, Operation, Setting, Site},
    priority::Priority,
};
use crustacean_storage_server::{
    choice::choose,
    core::{
        Audit, Core, CostReport, Event, Lag, LagTuning, Logs, Pacer, Pull, Recovery, Reporter,
        ShardQuestion, check_lag, run_core,
    },
    recollection::Recollection,
    registration::{
        History, Kind, Membership, Outcast, Registrar, Transactor, await_removal, register,
    },
    startup::{KnownServer, NewServer, Origin, Server, Step, run_known_server, run_new_server},
};
use futures::{
    FutureExt,
    future::{LocalBoxFuture, pending, ready},
};

#[derive(Clone, Default)]
struct Machine {
    now: Rc<Cell<f64>>,
    restarts: Rc<Cell<bool>>,
}

impl Host for Machine {
    fn setting(&self) -> Setting {
        Setting::Simulated
    }
    fn spawn(&self, _task: LocalBoxFuture<'static, ()>) {}
    fn now(&self) -> f64 {
        self.now.get()
    }
    fn priority(&self) -> Priority {
        Priority(0)
    }
    fn set_priority(&self, _priority: Priority) {}
    fn pause(&self, _seconds: f64, _priority: Priority) -> Operation<()> {
        done()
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
        self.restarts.get()
    }
    fn scrutinizes(&self) -> bool {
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
    fn report(&self, _event: Report) {}
}

fn done() -> Operation<()> {
    ready(Ok(())).boxed_local()
}

fn failing(code: ErrorCode) -> Operation<()> {
    ready(Err(Fault::genuine(code))).boxed_local()
}

#[derive(Clone, Default)]
struct Log(Rc<RefCell<Vec<String>>>);

impl Log {
    fn note(&self, entry: impl Into<String>) {
        self.0.borrow_mut().push(entry.into());
    }

    fn take(&self) -> Vec<String> {
        self.0.take()
    }
}

#[test]
fn the_first_ready_option_wins_and_later_ones_are_never_started() {
    let started = Cell::new(0);
    let options = [None, Some(1), Some(2)].map(|option| {
        let started = &started;
        move || -> Operation<i32> {
            started.set(started.get() + 1);
            option.map_or_else(
                || pending().boxed_local(),
                |value| ready(Ok(value)).boxed_local(),
            )
        }
    });
    let chosen = choose(options.iter().map(|start| start())).now_or_never();
    assert_eq!(chosen, Some(Ok(1)));
    assert_eq!(started.get(), 2);
}

struct Desk {
    machine: Machine,
    log: Log,
    events: RefCell<VecDeque<Event>>,
    recovery: Recovery,
    logs: Logs,
    pull: Pull,
    last_update: f64,
    report: CostReport,
    audit: Audit,
    queue: Result<(), Fault>,
}

fn desk(log: &Log, events: &[Event]) -> Desk {
    Desk {
        machine: Machine::default(),
        log: log.clone(),
        events: RefCell::new(events.iter().copied().collect()),
        recovery: Recovery::AcceptingCommits,
        logs: Logs::Known,
        pull: Pull::Waiting,
        last_update: 0.0,
        report: CostReport {
            reporter: Reporter::Known,
            posted: 5.0,
            latest: 4.0,
        },
        audit: Audit::Replicas,
        queue: Ok(()),
    }
}

impl Core for Desk {
    type Host = Machine;
    fn host(&self) -> &Machine {
        &self.machine
    }
    fn open(&self) {}
    fn count_loop(&self) {}
    fn report_slow_loop(&self, _elapsed: f64) {}
    fn occurred(&self, event: Event) -> Operation<()> {
        match self.events.borrow().front() == Some(&event) {
            true => done(),
            false => pending().boxed_local(),
        }
    }
    fn quiet_period(&self) -> f64 {
        20.0
    }
    fn last_update(&self) -> f64 {
        self.last_update
    }
    fn become_quiet(&self) {
        self.log.note("quiet");
    }
    fn check_traffic_after(&self, seconds: f64) {
        self.log.note(format!("check after {seconds}"));
    }
    fn follow_servers(&self) {}
    fn recovery(&self) -> Recovery {
        self.recovery
    }
    fn connect_logs(&self) -> Result<Logs, Fault> {
        self.log.note("connect");
        Ok(self.logs)
    }
    fn read_logs(&self) -> Result<(), Fault> {
        self.log.note("read logs");
        Ok(())
    }
    fn pull(&self) -> Pull {
        self.pull
    }
    fn restart_updates(&self) {
        self.log.note("restart updates");
    }
    fn follow_latency_bands(&self) {
        self.log.note("bands");
    }
    fn shard_question(&self) -> ShardQuestion {
        ShardQuestion::Now
    }
    fn answer_shard_state(&self) {}
    fn await_shard(&self) {}
    fn answer_queue(&self) -> Result<(), Fault> {
        self.log.note("queue");
        self.queue
    }
    fn answer_engine(&self) {}
    fn finish_pull(&self) {}
    fn logs(&self) -> Logs {
        self.logs
    }
    fn update(&self) {
        self.log.note("update");
    }
    fn stop_updates(&self) {
        self.log.note("stop updates");
    }
    fn make_checkpoint(&self) {}
    fn send_checkpoint(&self) {}
    fn cost_report(&self) -> CostReport {
        self.report
    }
    fn follow_reporter(&self) {
        self.log.note("follow reporter");
    }
    fn accept_costs(&self) {
        self.log.note("accept costs");
    }
    fn send_checkpoint_rows(&self) {}
    fn audit(&self) -> Audit {
        self.audit
    }
    fn refuse_audit(&self) {
        self.log.note("refuse audit");
    }
    fn audit_replicas(&self) {
        self.log.note("audit replicas");
    }
    fn audit_shard(&self) {}
    fn refuse_unknown_audit(&self) {}
    fn publish_statistics(&self) {}
    fn refuse_hot_shards(&self) {}
    fn refuse_check_sum(&self) {}
    fn forget(&self, _event: Event) {
        self.events.borrow_mut().pop_front();
    }
}

fn handled(event: Event, change: impl Fn(&mut Desk)) -> Vec<String> {
    let log = Log::default();
    let mut desk = desk(&log, &[event]);
    change(&mut desk);
    assert!(run_core(desk).now_or_never().is_none());
    log.take()
}

#[test]
fn a_question_about_the_queue_that_fails_ends_the_server() {
    let log = Log::default();
    let failure = Fault::genuine(ErrorCode::IO_ERROR);
    let desk = Desk {
        queue: Err(failure),
        ..desk(&log, &[Event::QueueAsked])
    };
    let outcome = run_core(desk).now_or_never();
    assert!(matches!(outcome, Some(Err(fault)) if fault == failure));
    assert_eq!(log.take(), ["queue"]);
}

#[test]
fn traffic_is_quiet_after_a_whole_period_without_an_update() {
    let at = |now: f64, last_update| {
        handled(Event::TrafficDue, |desk| {
            desk.machine.now.set(now);
            desk.last_update = last_update;
        })
    };
    assert_eq!(at(30.0, 10.0), ["quiet", "check after 20"]);
    assert_eq!(at(30.0, 15.0), ["check after 5"]);
    assert_eq!(at(30.0, 10.0625), ["check after 0.1"]);
}

#[test]
fn updates_restart_with_new_logs_unless_one_was_received() {
    let changed = |change: fn(&mut Desk)| handled(Event::ServersChanged, change);
    assert_eq!(
        changed(|_| {}),
        ["connect", "read logs", "restart updates", "bands"]
    );
    assert_eq!(
        changed(|desk| desk.pull = Pull::Received),
        ["connect", "read logs", "bands"]
    );
    assert_eq!(
        changed(|desk| desk.logs = Logs::Missing),
        ["connect", "restart updates", "bands"]
    );
    assert_eq!(
        changed(|desk| desk.recovery = Recovery::Underway),
        ["bands"]
    );
    assert_eq!(handled(Event::Updated, |_| {}), ["update"]);
    assert_eq!(
        handled(Event::Updated, |desk| desk.logs = Logs::Missing),
        ["stop updates"]
    );
}

#[test]
fn only_newer_costs_of_a_known_reporter_are_accepted() {
    let reported = |reporter, posted| {
        handled(Event::CostReported, |desk| {
            desk.report = CostReport {
                reporter,
                posted,
                latest: 4.0,
            };
        })
    };
    assert_eq!(reported(Reporter::Known, 5.0), ["accept costs"]);
    assert_eq!(reported(Reporter::Known, 4.0), ["accept costs"]);
    assert!(reported(Reporter::Known, 3.0).is_empty());
    assert_eq!(
        reported(Reporter::New, 3.0),
        ["follow reporter", "accept costs"]
    );
}

#[test]
fn audits_are_started_or_refused_by_their_kind() {
    let audited = |audit| handled(Event::AuditAsked, |desk| desk.audit = audit);
    assert_eq!(audited(Audit::Replicas), ["audit replicas"]);
    assert_eq!(audited(Audit::Invalid), ["refuse audit"]);
}

struct Walker {
    newest: RefCell<VecDeque<Result<i64, ErrorCode>>>,
    log: Log,
}

impl Pacer for Walker {
    type Host = Machine;
    fn host(&self) -> &Machine {
        thread_local! {
            static MACHINE: &'static Machine = Box::leak(Box::default());
        }
        MACHINE.with(|machine| *machine)
    }
    fn tuning(&self) -> LagTuning {
        LagTuning {
            interval: 1.0,
            versions: 100,
            checks: 2,
        }
    }
    fn open_read(&self) {}
    fn newest_committed(&self) -> Operation<Version> {
        let next = self.newest.borrow_mut().pop_front();
        next.map_or_else(
            || pending().boxed_local(),
            |next| ready(next.map(Version).map_err(Fault::genuine)).boxed_local(),
        )
    }
    fn recover(&self, _fault: Fault) -> Operation<()> {
        self.log.note("recover");
        done()
    }
    fn version(&self) -> Version {
        Version(1000)
    }
    fn set_lag(&self, lag: Lag) {
        self.log.note(format!("{lag:?}"));
    }
}

#[test]
fn a_server_lags_after_enough_late_checks_in_a_row() {
    let log = Log::default();
    let walker = Walker {
        newest: RefCell::new(
            [
                Ok(1101),
                Err(ErrorCode::NOT_COMMITTED),
                Ok(1101),
                Ok(1100),
                Ok(1101),
            ]
            .into(),
        ),
        log: log.clone(),
    };
    assert!(check_lag(walker).now_or_never().is_none());
    assert_eq!(log.take(), ["Small", "recover", "Large", "Small", "Small"]);
}

struct Newcomer {
    machine: Machine,
    log: Log,
    origin: Origin,
    serving: Option<ErrorCode>,
    recollection: Recollection,
    belongs: bool,
}

fn newcomer(log: &Log) -> Newcomer {
    Newcomer {
        machine: Machine::default(),
        log: log.clone(),
        origin: Origin::Recruit,
        serving: Some(ErrorCode::WORKER_REMOVED),
        recollection: Recollection::Server,
        belongs: true,
    }
}

impl Server for Newcomer {
    type Host = Machine;
    fn host(&self) -> &Machine {
        &self.machine
    }
    fn open_storage(&self) -> Operation<()> {
        done()
    }
    fn commit_storage(&self) -> Operation<()> {
        self.log.note("commit");
        match self.belongs {
            true => done(),
            false => pending().boxed_local(),
        }
    }
    fn count_commit(&self) {}
    fn learn_encryption(&self) -> Operation<()> {
        done()
    }
    fn register(&self) {
        self.log.note("register");
    }
    fn serve(&self) -> Operation<()> {
        self.log.note("serve");
        self.serving
            .map_or_else(|| pending().boxed_local(), failing)
    }
    fn abandon(&self) {
        self.log.note("abandon");
    }
    fn shut_down(&self) {
        self.log.note("shut down");
    }
    fn dispose_storage(&self, _fault: &Fault) {
        self.log.note("dispose");
    }
    fn close_storage(&self) {
        self.log.note("close");
    }
    fn report_end(&self, _fault: &Fault) {
        self.log.note("report");
    }
    fn stop_serving(&self) {
        self.log.note("stop");
    }
    fn release_requests(&self) {
        self.log.note("release");
    }
}

impl NewServer for Newcomer {
    fn report(&self, _step: Step) {}
    fn create_folders(&self) -> Result<(), Fault> {
        Ok(())
    }
    fn origin(&self) -> Origin {
        self.origin
    }
    fn accept_requests(&self) {
        self.log.note("accept");
    }
    fn join(&self) -> Operation<()> {
        self.log.note("join");
        done()
    }
    fn adopt_membership(&self) {}
    fn load_tenants(&self) -> Operation<()> {
        self.log.note("tenants");
        done()
    }
    fn adopt_seed(&self) {
        self.log.note("seed");
    }
    fn make_durable(&self) {
        self.log.note("durable");
    }
    fn answer_recruiter(&self) {
        self.log.note("answer");
    }
}

impl KnownServer for Newcomer {
    fn report_restart(&self) {}
    fn never_belonged(&self) -> Operation<()> {
        self.log.note("stranger");
        done()
    }
    fn report_disposal(&self) {}
    fn recollect(&self) -> Operation<Recollection> {
        ready(Ok(self.recollection)).boxed_local()
    }
    fn announce_recovery(&self) {
        self.log.note("recovered");
    }
    fn adopt_identity(&self, _elapsed: f64) -> Result<(), Fault> {
        Ok(())
    }
    fn announce(&self) {
        self.log.note("announce");
    }
    fn announced(&self) -> Operation<()> {
        done()
    }
    fn report_serving(&self, _elapsed: f64) {}
}

const REMOVED: [&str; 6] = [
    "abandon",
    "shut down",
    "dispose",
    "report",
    "stop",
    "release",
];

#[test]
fn a_new_server_joins_unless_it_is_seeded() {
    let log = Log::default();
    assert_eq!(run_new_server(newcomer(&log)).now_or_never(), Some(Ok(())));
    let start = ["commit", "accept", "join", "tenants", "durable", "commit"];
    let rest = ["register", "answer", "serve"];
    let expected = start.iter().chain(&rest).chain(&REMOVED);
    assert_eq!(log.take(), expected.copied().collect::<Vec<_>>());
    let seeded = Newcomer {
        origin: Origin::Seed,
        ..newcomer(&log)
    };
    assert_eq!(run_new_server(seeded).now_or_never(), Some(Ok(())));
    assert_eq!(log.take()[..3], ["commit", "seed", "durable"]);
}

#[test]
fn storage_is_kept_disposed_or_closed_by_the_reason_of_the_end() {
    let ended = |serving| {
        let log = Log::default();
        let server = Newcomer {
            serving,
            ..newcomer(&log)
        };
        let outcome = run_known_server(server).now_or_never();
        let entries = log.take();
        let begin = entries.iter().position(|entry| entry == "abandon");
        (
            outcome.map(|outcome| outcome.map_err(|fault| fault.code)),
            entries[begin.unwrap_or(entries.len())..].to_vec(),
        )
    };
    let owned = |entries: &[&str]| entries.iter().map(|entry| (*entry).to_owned()).collect();
    assert_eq!(
        ended(Some(ErrorCode::WORKER_REMOVED)),
        (Some(Ok(())), owned(&REMOVED))
    );
    assert_eq!(
        ended(Some(ErrorCode::PLEASE_REBOOT)),
        (
            Some(Err(ErrorCode::PLEASE_REBOOT)),
            owned(&["abandon", "shut down", "stop", "release"])
        )
    );
    assert_eq!(
        ended(Some(ErrorCode::IO_ERROR)),
        (
            Some(Err(ErrorCode::IO_ERROR)),
            owned(&["abandon", "shut down", "close", "stop", "release"])
        )
    );
    assert_eq!(
        ended(None),
        (
            None,
            owned(&["abandon", "shut down", "close", "report", "stop", "release"])
        )
    );
}

#[test]
fn a_known_server_without_a_past_ends_quietly() {
    let log = Log::default();
    let nothing = Newcomer {
        recollection: Recollection::Nothing,
        ..newcomer(&log)
    };
    assert_eq!(run_known_server(nothing).now_or_never(), Some(Ok(())));
    assert_eq!(log.take(), ["commit", "recovered"]);
    let stranger = Newcomer {
        belongs: false,
        ..newcomer(&log)
    };
    assert_eq!(run_known_server(stranger).now_or_never(), Some(Ok(())));
    let expected = ["commit", "stranger"].iter().chain(&REMOVED);
    assert_eq!(log.take(), expected.copied().collect::<Vec<_>>());
}

struct Clerk {
    machine: Machine,
    log: Log,
    kind: Kind,
    history: History,
    commits: RefCell<VecDeque<Option<ErrorCode>>>,
    recovery: Result<(), ErrorCode>,
}

impl Transactor for Clerk {
    fn recover(&self, fault: Fault) -> Operation<()> {
        self.log.note(format!("recover {}", fault.code.0));
        ready(self.recovery.map_err(Fault::genuine)).boxed_local()
    }
}

impl Registrar for Clerk {
    type Host = Machine;
    fn host(&self) -> &Machine {
        &self.machine
    }
    fn admission(&self) -> Option<Operation<()>> {
        Some(done())
    }
    fn accept_requests(&self) {
        self.log.note("accept");
    }
    fn refuse_requests(&self) {}
    fn kind(&self) -> Result<Kind, Fault> {
        Ok(self.kind)
    }
    fn learn_encryption(&self) -> Operation<()> {
        done()
    }
    fn open(&self) {}
    fn follow_proxies(&self) {
        self.log.note("follow");
    }
    fn proxies_changed(&self) -> Operation<()> {
        done()
    }
    fn ask(&self) -> Operation<()> {
        done()
    }
    fn check_encryption(&self) -> Result<(), Fault> {
        Ok(())
    }
    fn propose(&self) -> Result<(), Fault> {
        Ok(())
    }
    fn commit(&self) -> Operation<()> {
        match self.commits.borrow_mut().pop_front() {
            None => done(),
            Some(None) => pending().boxed_local(),
            Some(Some(code)) => failing(code),
        }
    }
    fn adopt(&self) -> History {
        self.log.note("adopt");
        self.history
    }
    fn report_restart(&self) {
        self.log.note("restart");
    }
    fn read_pair_tag(&self) -> Operation<()> {
        self.log.note("read tag");
        done()
    }
    fn propose_testing(&self) -> Result<(), Fault> {
        Ok(())
    }
    fn adopt_pair_tag(&self) {
        self.log.note("adopt tag");
    }
}

fn clerk(log: &Log, kind: Kind, commits: &[Option<ErrorCode>]) -> Clerk {
    Clerk {
        machine: Machine::default(),
        log: log.clone(),
        kind,
        history: History::Moved,
        commits: RefCell::new(commits.iter().copied().collect()),
        recovery: Ok(()),
    }
}

#[test]
fn registration_repeats_after_a_conflict_or_new_proxies() {
    let log = Log::default();
    let conflict = Some(ErrorCode::NOT_COMMITTED);
    let regular = clerk(&log, Kind::Regular, &[conflict, None]);
    assert_eq!(register(regular).now_or_never(), Some(Ok(())));
    assert_eq!(
        log.take(),
        [
            "accept",
            "follow",
            "recover 1020",
            "follow",
            "follow",
            "adopt"
        ]
    );
    let testing = clerk(&log, Kind::Testing, &[conflict]);
    assert_eq!(register(testing).now_or_never(), Some(Ok(())));
    assert_eq!(
        log.take(),
        [
            "accept",
            "read tag",
            "recover 1020",
            "read tag",
            "adopt tag"
        ]
    );
}

#[test]
fn a_moved_server_may_restart_after_it_registers() {
    let log = Log::default();
    let restarting = Clerk {
        recovery: Err(ErrorCode::PLEASE_REBOOT),
        ..clerk(&log, Kind::Regular, &[])
    };
    restarting.machine.restarts.set(true);
    assert_eq!(
        register(restarting).now_or_never(),
        Some(Err(Fault::genuine(ErrorCode::PLEASE_REBOOT)))
    );
    assert_eq!(
        log.take(),
        ["accept", "follow", "adopt", "restart", "recover 1207"]
    );
}

struct Leaver {
    machine: Machine,
    log: Log,
    answers: RefCell<VecDeque<Result<Membership, ErrorCode>>>,
}

impl Transactor for Leaver {
    fn recover(&self, _fault: Fault) -> Operation<()> {
        done()
    }
}

impl Outcast for Leaver {
    type Host = Machine;
    fn host(&self) -> &Machine {
        &self.machine
    }
    fn membership(&self) -> Operation<Membership> {
        let answer = self.answers.borrow_mut().pop_front();
        answer.map_or_else(
            || pending().boxed_local(),
            |answer| ready(answer.map_err(Fault::genuine)).boxed_local(),
        )
    }
    fn retry_delay(&self) -> f64 {
        1.0
    }
    fn retry(&self, attempt: i32) {
        self.log.note(format!("retry {attempt}"));
    }
    fn report_failure(&self, fault: &Fault) {
        self.log.note(format!("failed {}", fault.code.0));
    }
}

#[test]
fn removal_is_awaited_until_no_key_is_assigned() {
    let log = Log::default();
    let leaver = Leaver {
        machine: Machine::default(),
        log: log.clone(),
        answers: RefCell::new(
            [
                Ok(Membership::Possible),
                Err(ErrorCode::NOT_COMMITTED),
                Ok(Membership::Possible),
                Ok(Membership::Gone),
            ]
            .into(),
        ),
    };
    assert_eq!(await_removal(leaver).now_or_never(), Some(Ok(())));
    assert_eq!(log.take(), ["retry 0", "failed 1020", "retry 1"]);
}
