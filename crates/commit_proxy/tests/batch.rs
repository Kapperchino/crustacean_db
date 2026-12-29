use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use crustacean_bench::{bench::Bench, dice::Dice};
use crustacean_commit_proxy::{
    batch::{
        Batch, BatchDesk, Domain, Encryption, Measure, Milestone, Phase, Queue,
        answering::{Answering, Curiosity, Identity, Refusal},
        commit,
        effects::{
            Awareness, Content, Coordinators, Effects, Lock, Opening, Place, Reach, Recovery,
            Requirement, RestartStage, Standing, Tenancy,
        },
        logging::Logging,
        processing::{Pace, Processing},
        queueing::{Lead, QueueRule, Queueing, Refusals, ResetRule},
        resolving::{Headers, Resolving},
        writing::{Backup, Envelope, Interest, Kind, Picked, Space, Tail, Writing, Written},
    },
    pipeline::{Announcement, Room},
    ruling::Ruling,
};
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use futures::{
    FutureExt,
    future::{pending, ready},
};

#[derive(Clone)]
struct Case {
    waits: f64,
    refusals: Refusals,
    leads: Vec<Lead>,
    encryption: Encryption,
    tenants: Vec<Option<Domain>>,
    foreign: Vec<Vec<Vec<Ruling>>>,
    opening: Opening,
    lock: Lock,
    tenancy: Tenancy,
    requirement: Requirement,
    rulings: Vec<Ruling>,
    awareness: Vec<Awareness>,
    access: Option<usize>,
    recovers_at: Option<usize>,
    coordinators: Coordinators,
    picked: Picked,
    mutations: usize,
    backup: Backup,
    blocks: usize,
    crowded: u32,
    logged: Result<(), Fault>,
    announcement: Announcement,
    repeatable: usize,
}

impl Default for Case {
    fn default() -> Self {
        Self {
            waits: 0.0,
            refusals: Refusals::Allowed,
            leads: vec![Lead::Checked; 2],
            encryption: Encryption::Disabled,
            tenants: vec![None; 2],
            foreign: vec![vec![vec![]]],
            opening: Opening::Passed,
            lock: Lock::Open,
            tenancy: Tenancy::Lenient,
            requirement: Requirement::Nothing,
            rulings: vec![Ruling::Committed, Ruling::Conflict],
            awareness: vec![Awareness::Unaware; 2],
            access: None,
            recovers_at: None,
            coordinators: Coordinators::Kept,
            picked: Picked {
                kind: Kind::Point,
                envelope: Envelope::Open,
                space: Space::Data,
                bytes: 10,
            },
            mutations: 1,
            backup: Backup::Idle,
            blocks: 0,
            crowded: 0,
            logged: Ok(()),
            announcement: Announcement::Needed,
            repeatable: 0,
        }
    }
}

struct Trial {
    host: Bench,
    case: Case,
    rulings: RefCell<Vec<Ruling>>,
    crowded: Cell<u32>,
    blocks: Cell<usize>,
    journal: Rc<RefCell<Vec<String>>>,
}

impl Trial {
    fn note(&self, note: impl Into<String>) {
        self.journal.borrow_mut().push(note.into());
    }

    fn noted(&self, note: impl Into<String>) -> Operation<()> {
        self.note(note);
        ready(Ok(())).boxed_local()
    }
}

macro_rules! notes {
    ($($name:ident)*) => { $(fn $name(&self) { self.note(stringify!($name)); })* };
}
macro_rules! tries {
    ($($name:ident)*) => { $(fn $name(&self) -> Result<(), Fault> { self.note(stringify!($name)); Ok(()) })* };
}
macro_rules! waits {
    ($($name:ident)*) => { $(fn $name(&self) -> Operation<()> { self.noted(stringify!($name)) })* };
}

impl BatchDesk for Trial {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.host
    }
    fn size(&self) -> usize {
        self.case.rulings.len()
    }
    fn encryption(&self) -> Encryption {
        self.case.encryption
    }
    fn tenant(&self, transaction: usize) -> Option<Domain> {
        self.case.tenants[transaction]
    }
    fn begin(&self, phase: Phase) {
        self.note(format!("begin {phase:?}"));
    }
    fn mark(&self, _milestone: Milestone) {}
    fn measure(&self, _measure: Measure, _seconds: f64) {}
    fn behind(&self, _queue: Queue) -> i64 {
        1
    }
    fn turn(&self, queue: Queue) -> Operation<()> {
        self.note(format!("turn {queue:?}"));
        match queue {
            Queue::Versions => self.host.pause(self.case.waits, Priority::DEFAULT_DELAY),
            Queue::Logs => ready(Ok(())).boxed_local(),
        }
    }
    notes! { end release_memory }
}

const NO_RESET: ResetRule = ResetRule {
    most_batches: 100,
    pause: 1.0,
};

impl Queueing for Trial {
    fn queue_rule(&self) -> QueueRule {
        QueueRule {
            reset: NO_RESET,
            longest_wait: 5.0,
            refusals: self.case.refusals,
        }
    }
    fn last_master_reset(&self) -> f64 {
        0.0
    }
    fn lead(&self, transaction: usize) -> Lead {
        self.case.leads[transaction]
    }
    fn refuse(&self, _waited: f64) {
        self.note("refuse");
    }
    notes! { reset_master answer_refused time_release adopt_version }
    waits! { ask_version }
}

impl Resolving for Trial {
    fn resolver_reset_rule(&self) -> ResetRule {
        NO_RESET
    }
    fn last_resolver_reset(&self) -> f64 {
        0.0
    }
    fn headers(&self) -> Headers {
        Headers::Authenticated
    }
    fn ask_ciphers(&self, domains: &[Domain]) {
        let domains: Vec<_> = domains.iter().map(|domain| domain.0).collect();
        self.note(format!("ask_ciphers {domains:?}"));
    }
    notes! { reset_resolvers release_versions_later }
    tries! { ask_resolvers }
    waits! { rulings ciphers }
}

impl Effects for Trial {
    fn resolvers(&self) -> usize {
        self.case.foreign.len()
    }
    fn versions(&self, resolver: usize) -> usize {
        self.case.foreign[resolver].len()
    }
    fn transactions_at(&self, resolver: usize, version: usize) -> usize {
        self.case.foreign[resolver][version].len()
    }
    fn foreign_ruling(&self, resolver: usize, place: Place) -> Ruling {
        self.case.foreign[resolver][place.version][place.transaction]
    }
    fn foreign_content(&self, _place: Place) -> Content {
        Content::Filled
    }
    fn tenancy(&self) -> Tenancy {
        self.case.tenancy
    }
    fn check_foreign_tenants(&self, _place: Place) -> Result<Ruling, Fault> {
        Ok(Ruling::Committed)
    }
    fn apply_foreign(&self, place: Place) -> Result<Recovery, Fault> {
        self.note(format!(
            "apply_foreign {}.{}",
            place.version, place.transaction
        ));
        Ok(Recovery::Unforced)
    }
    fn combine_rulings(&self) -> Result<Lock, Fault> {
        self.note("combine_rulings");
        Ok(self.case.lock)
    }
    fn requirement(&self) -> Requirement {
        self.case.requirement
    }
    fn reach(&self, _transaction: usize) -> Reach {
        Reach::Data
    }
    fn ruling(&self, transaction: usize) -> Ruling {
        self.rulings.borrow()[transaction]
    }
    fn overrule(&self, transaction: usize, ruling: Ruling) {
        self.rulings.borrow_mut()[transaction] = ruling;
    }
    fn awareness(&self, transaction: usize) -> Awareness {
        self.case.awareness[transaction]
    }
    fn standing(&self, tenant: Domain) -> Standing {
        match tenant.0 {
            1 => Standing::Unknown,
            2 => Standing::Restricted,
            _ => Standing::Admitted,
        }
    }
    fn report_unknown(&self, tenant: Domain) {
        self.note(format!("report_unknown {}", tenant.0));
    }
    fn note_writer(&self, tenant: Domain) {
        self.note(format!("note_writer {}", tenant.0));
    }
    fn split_raw_access(&self, transaction: usize) -> Result<(), Fault> {
        match self.case.access == Some(transaction) {
            true => Err(Fault::genuine(ErrorCode::ILLEGAL_TENANT_ACCESS)),
            false => Ok(()),
        }
    }
    fn refuse_access(&self, transaction: usize, fault: &Fault) {
        self.note(format!("refuse_access {transaction} {}", fault.code.0));
    }
    fn apply_own(&self, transaction: usize) -> Result<Recovery, Fault> {
        self.note(format!("apply_own {transaction}"));
        Ok(match self.case.recovers_at == Some(transaction) {
            true => Recovery::Forced,
            false => Recovery::Unforced,
        })
    }
    fn report_restart(&self, stage: RestartStage) {
        self.note(format!("report_restart {stage:?}"));
    }
    fn coordinators(&self) -> Coordinators {
        self.case.coordinators
    }
    fn missing_domains(&self) -> Vec<Domain> {
        Vec::new()
    }
    fn ask_missing_ciphers(&self, _domains: &[Domain]) -> Operation<()> {
        self.noted("ask_missing_ciphers")
    }
    notes! { keep_store_commit adopt_private_mutations }
    tries! { restart_store finish_effects }
    waits! { change_coordinators }
}

impl Writing for Trial {
    fn longest_breath(&self) -> i64 {
        1000
    }
    fn mutations(&self, _transaction: usize) -> usize {
        self.case.mutations
    }
    fn open_transaction(&self, transaction: usize) -> Result<(), Fault> {
        self.note(format!("open_transaction {transaction}"));
        Ok(())
    }
    fn pick(&self, _transaction: usize, _position: usize) -> Result<Picked, Fault> {
        Ok(self.case.picked)
    }
    fn charge(&self, transaction: usize, position: usize) {
        self.note(format!("charge {transaction}.{position}"));
    }
    fn close_transaction(&self, transaction: usize) {
        self.note(format!("close_transaction {transaction}"));
    }
    fn domain(&self) -> Domain {
        Domain(77)
    }
    fn seal(&self, domain: Domain) -> Result<(), Fault> {
        self.note(format!("seal {}", domain.0));
        Ok(())
    }
    fn backup(&self) -> Backup {
        self.case.backup
    }
    fn interest(&self) -> Interest {
        Interest::Recorded
    }
    fn backup_logs(&self) -> usize {
        1
    }
    fn backup_tail(&self) -> Tail {
        match self.blocks.get() {
            0 => Tail::Finished,
            _ => Tail::More,
        }
    }
    fn copy_backup_block(&self) -> i64 {
        self.blocks.set(self.blocks.get() - 1);
        self.note("copy_backup_block");
        5
    }
    fn expired_ids(&self) -> usize {
        0
    }
    fn pick_expired(&self, _position: usize) -> Picked {
        self.case.picked
    }
    fn finish_writing(&self, written: Written) {
        self.note(format!("written {} {}", written.mutations, written.bytes));
    }
    notes! { address write_open write_sealed begin_backup_logs open_backup_log close_backup_log forget_expired }
    tries! { back_up_whole back_up_clips add_idempotency_ids }
    waits! { check_sealed }
}

impl Processing for Trial {
    fn opening(&self) -> Result<Opening, Fault> {
        Ok(self.case.opening)
    }
    fn room(&self) -> Room {
        match self.crowded.get() {
            0 => Room::Available,
            _ => Room::Crowded,
        }
    }
    fn committed_enough(&self) -> Operation<()> {
        pending().boxed_local()
    }
    fn proxies_changed(&self) -> Operation<()> {
        pending().boxed_local()
    }
    fn adopt_committed_version(&self) {
        self.crowded.set(self.crowded.get() - 1);
        self.note("adopt_committed_version");
    }
    fn spin_delay(&self) -> f64 {
        0.01
    }
    fn pace(&self, spent: f64) -> Pace {
        Pace {
            operations: 1,
            estimate: 0.0,
            spent,
            longest_unreported: 100.0,
        }
    }
    fn learn(&self, _pace: Pace) -> f64 {
        self.note("learn");
        0.0
    }
    fn report_slow(&self, _pace: Pace, _learned: f64) {
        self.note("report_slow");
    }
    notes! { begin_processing start_counting begin_waiting finish_waiting release_logging }
    tries! { take_state_messages push }
    waits! { ask_committed_version }
}

impl Logging for Trial {
    fn logged(&self) -> Operation<()> {
        ready(self.case.logged).boxed_local()
    }
    fn overtaken(&self) -> Operation<()> {
        pending().boxed_local()
    }
    notes! { adopt_known_committed note_latency }
    tries! { pop_state_messages }
}

impl Answering for Trial {
    fn announcement(&self) -> Announcement {
        self.case.announcement
    }
    fn identity(&self, _transaction: usize) -> Identity {
        match self.case.repeatable {
            0 => Identity::Anonymous,
            _ => Identity::Repeatable,
        }
    }
    fn curiosity(&self, transaction: usize) -> Curiosity {
        match transaction {
            0 => Curiosity::WantsConflicts,
            _ => Curiosity::Satisfied,
        }
    }
    fn answer_committed(&self, transaction: usize) {
        self.note(format!("committed {transaction}"));
    }
    fn answer_conflicts(&self, transaction: usize) -> Result<(), Fault> {
        self.note(format!("conflicts {transaction}"));
        Ok(())
    }
    fn refuse_commit(&self, transaction: usize, refusal: Refusal) {
        self.note(format!("refused {transaction} {refusal:?}"));
    }
    fn check_answered(&self, _transaction: usize) -> Result<(), Fault> {
        Ok(())
    }
    fn record_latency(&self, _transaction: usize, _ended: f64) {}
    fn expect_ids(&self, page: u8, count: i16) {
        self.note(format!("expect {page} {count}"));
    }
    fn count_answers(&self, committed: usize) {
        self.note(format!("answers {committed}"));
    }
    fn since_coalesced(&self) -> f64 {
        0.0
    }
    fn coalesce_interval(&self) -> f64 {
        1.0
    }
    fn regions(&self) -> usize {
        1
    }
    notes! { confirm_version begin_answers coalesce report_regions adapt_interval }
    tries! { acknowledge_store advance_committed }
    waits! { announce released }
}

impl Batch for Trial {
    notes! { open }
}

struct Outcome {
    result: Option<Result<(), Fault>>,
    journal: Vec<String>,
}

impl Outcome {
    fn has(&self, note: &str) -> bool {
        self.journal.iter().any(|entry| entry == note)
    }

    fn between(&self, from: &str, until: &str) -> Vec<&str> {
        let entries = self.journal.iter().map(String::as_str);
        entries
            .skip_while(|entry| *entry != from)
            .skip(1)
            .take_while(|entry| *entry != until)
            .collect()
    }
}

fn run(case: Case) -> Outcome {
    let host = Bench::new(Dice::seeded(7));
    let journal = Rc::<RefCell<Vec<String>>>::default();
    let trial = Trial {
        host: host.clone(),
        rulings: RefCell::new(case.rulings.clone()),
        crowded: Cell::new(case.crowded),
        blocks: Cell::new(case.blocks),
        journal: journal.clone(),
        case,
    };
    let mut life = commit(trial).boxed_local();
    let result = (0..200).find_map(|_| {
        let ended = (&mut life).now_or_never();
        host.run_for(0.1);
        ended
    });
    drop(life);
    Outcome {
        result,
        journal: journal.take(),
    }
}

#[test]
fn a_batch_passes_through_its_phases_in_order() {
    let outcome = run(Case::default());
    assert_eq!(outcome.result, Some(Ok(())));
    let phases: Vec<_> = outcome
        .journal
        .iter()
        .filter(|note| note.starts_with("begin ") || *note == "end")
        .map(String::as_str)
        .collect();
    let expected = [
        "begin Queueing",
        "end",
        "begin Resolution",
        "end",
        "begin Processing",
        "end",
        "begin Logging",
        "end",
        "begin Replies",
        "end",
    ];
    assert_eq!(phases, expected);
    assert_eq!(
        outcome.between("begin_answers", "answers 1"),
        ["committed 0", "refused 1 Conflict"]
    );
    let tail = &outcome.journal[outcome.journal.len() - 4..];
    assert_eq!(
        tail,
        ["adapt_interval", "release_memory", "released", "end"]
    );
}

#[test]
fn a_batch_that_waited_too_long_is_refused_as_a_whole() {
    let case = Case {
        waits: 6.0,
        ..Case::default()
    };
    let outcome = run(case.clone());
    assert_eq!(outcome.result, Some(Ok(())));
    assert_eq!(
        outcome.between("turn Versions", "nothing"),
        [
            "refuse",
            "turn Logs",
            "answer_refused",
            "end",
            "release_memory"
        ]
    );
    let privileged = Case {
        leads: vec![Lead::Checked, Lead::SystemKey],
        ..case.clone()
    };
    let forbidden = Case {
        refusals: Refusals::Forbidden,
        ..case
    };
    assert!(run(privileged).has("time_release"));
    assert!(run(forbidden).has("time_release"));
}

#[test]
fn a_locked_database_takes_only_aware_transactions() {
    let case = Case {
        lock: Lock::Locked,
        rulings: vec![Ruling::Committed; 2],
        awareness: vec![Awareness::Unaware, Awareness::Aware],
        ..Case::default()
    };
    let outcome = run(case);
    assert!(!outcome.has("apply_own 0"));
    assert!(outcome.has("apply_own 1"));
    assert!(outcome.has("conflicts 0"));
    assert!(outcome.has("committed 1"));
}

#[test]
fn a_denied_transaction_hears_it_before_the_batch_is_logged() {
    let case = Case {
        rulings: vec![Ruling::Committed; 2],
        tenancy: Tenancy::Required,
        access: Some(0),
        ..Case::default()
    };
    let outcome = run(case);
    assert_eq!(
        outcome.between("combine_rulings", "adopt_private_mutations"),
        ["refuse_access 0 2138", "apply_own 1"]
    );
    assert_eq!(
        outcome.between("begin_answers", "answers 1"),
        ["committed 1"]
    );
}

#[test]
fn a_transaction_needs_a_known_and_open_tenant() {
    let case = Case {
        rulings: vec![Ruling::Committed; 4],
        leads: vec![Lead::Tenant; 4],
        tenants: vec![Some(Domain(1)), Some(Domain(2)), Some(Domain(2)), None],
        awareness: vec![
            Awareness::Aware,
            Awareness::Unaware,
            Awareness::Aware,
            Awareness::Unaware,
        ],
        ..Case::default()
    };
    assert_eq!(
        run(case).between("combine_rulings", "adopt_private_mutations"),
        [
            "report_unknown 1",
            "refuse_access 0 2131",
            "refuse_access 1 2144",
            "note_writer 2",
            "apply_own 2",
            "apply_own 3"
        ]
    );
}

#[test]
fn a_forced_recovery_rejects_the_rest_and_removes_the_proxy() {
    let case = Case {
        rulings: vec![Ruling::Committed; 2],
        recovers_at: Some(0),
        ..Case::default()
    };
    let outcome = run(case);
    let removed = Fault::genuine(ErrorCode::WORKER_REMOVED);
    assert_eq!(outcome.result, Some(Err(removed)));
    assert!(!outcome.has("apply_own 1"));
    assert!(!outcome.has("release_logging"));
    assert!(outcome.has("report_restart AwaitCommit"));
    assert!(outcome.has("report_restart ProxyShutdown"));
}

#[test]
fn only_what_every_resolver_committed_is_adopted() {
    let foreign = |ruling| vec![vec![Ruling::Committed, ruling], vec![Ruling::Committed]];
    let case = Case {
        foreign: vec![foreign(Ruling::Committed), foreign(Ruling::Conflict)],
        opening: Opening::Awaited,
        ..Case::default()
    };
    assert_eq!(
        run(case).between("start_counting", "combine_rulings"),
        [
            "apply_foreign 0.0",
            "keep_store_commit",
            "restart_store",
            "apply_foreign 1.0",
            "keep_store_commit"
        ]
    );
}

#[test]
fn a_change_of_coordinators_is_not_survived() {
    let case = Case {
        coordinators: Coordinators::Changed,
        ..Case::default()
    };
    let first = Case {
        opening: Opening::Awaited,
        ..case.clone()
    };
    assert_eq!(run(case).result, Some(Err(Fault::INTERNAL)));
    assert!(!run(first).has("change_coordinators"));
}

#[test]
fn mutations_are_sealed_for_their_owner() {
    let sealed = |encryption, tenant| {
        let outcome = run(Case {
            encryption,
            tenants: vec![tenant, None],
            ..Case::default()
        });
        let asked = outcome
            .journal
            .iter()
            .find(|note| note.starts_with("ask_ciphers"));
        let written = outcome.between("charge 0.0", "close_transaction 0").join();
        (asked.cloned().unwrap_or_default(), written)
    };
    let tenant = Some(Domain(9));
    assert_eq!(
        sealed(Encryption::DomainAware, tenant),
        ("ask_ciphers [-2, -4, -3, 9]".into(), "seal 9".into())
    );
    assert_eq!(
        sealed(Encryption::DomainAware, None),
        ("ask_ciphers [-2, -4, -3]".into(), "seal 77".into())
    );
    assert_eq!(
        sealed(Encryption::ClusterAware, tenant),
        ("ask_ciphers [-2, -4, -3]".into(), "seal -4".into())
    );
    assert_eq!(
        sealed(Encryption::Disabled, tenant),
        (String::new(), "write_open".into())
    );
}

trait Join {
    fn join(self) -> String;
}

impl Join for Vec<&str> {
    fn join(self) -> String {
        self.as_slice().join(", ")
    }
}

#[test]
fn a_running_backup_keeps_clears_in_clips() {
    let picked = Case::default().picked;
    let case = Case {
        backup: Backup::Running,
        blocks: 2,
        ..Case::default()
    };
    let cleared = Case {
        picked: Picked {
            kind: Kind::Range,
            ..picked
        },
        ..case.clone()
    };
    let outcome = run(case);
    assert!(outcome.has("back_up_whole"));
    assert_eq!(
        outcome.between("begin_backup_logs", "add_idempotency_ids"),
        [
            "open_backup_log",
            "copy_backup_block",
            "copy_backup_block",
            "close_backup_log"
        ]
    );
    assert!(run(cleared).has("back_up_clips"));
}

#[test]
fn a_crowded_pipeline_asks_until_there_is_room() {
    let case = Case {
        crowded: 2,
        ..Case::default()
    };
    assert_eq!(
        run(case).between("written 1 10", "take_state_messages"),
        [
            "begin_waiting",
            "ask_committed_version",
            "adopt_committed_version",
            "begin_waiting",
            "ask_committed_version",
            "adopt_committed_version",
            "finish_waiting"
        ]
    );
}

#[test]
fn a_lost_log_server_ends_the_proxy() {
    let case = Case {
        logged: Err(Fault::ABANDONED),
        ..Case::default()
    };
    let failed = Fault::genuine(ErrorCode::TLOG_FAILED);
    assert_eq!(run(case).result, Some(Err(failed)));
}

#[test]
fn repeatable_commits_are_announced_by_page() {
    let size = 257;
    let case = Case {
        rulings: vec![Ruling::Committed; size],
        leads: vec![Lead::Checked; size],
        tenants: vec![None; size],
        awareness: vec![Awareness::Unaware; size],
        repeatable: size,
        ..Case::default()
    };
    let outcome = run(case);
    assert!(outcome.has("expect 0 256"));
    assert!(outcome.has("expect 1 1"));
}
