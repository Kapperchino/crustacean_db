use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use crustacean_bench::{bench::Bench, dice::Dice};
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_worker::{
    office::{
        Cache, Call, Chaos, Component, Data, Ending, Files, Incumbent, Injection, MetricsTarget,
        ProfilePaths, Recruit, Seat, Singleton, WorkerOffice, hold_office,
    },
    recruitment::{Recruitment, Request},
};
use futures::{
    FutureExt,
    future::{pending, ready},
};

type Journal = Rc<RefCell<Vec<String>>>;

#[derive(Clone)]
struct Case {
    target: MetricsTarget,
    stores: Vec<Component>,
    cache: Cache,
    calls: Vec<Call>,
    end: Option<Fault>,
    incumbent: Incumbent,
    backup: Request,
    shared_log: Seat,
    storage: Recruitment,
    blob_seat: Seat,
    chaos: Chaos,
    output: &'static str,
    files: Files,
    data: Data,
}

impl Default for Case {
    fn default() -> Self {
        Self {
            target: MetricsTarget::TraceFiles,
            stores: Vec::new(),
            cache: Cache::Absent,
            calls: Vec::new(),
            end: Some(Fault::genuine(ErrorCode::IO_ERROR)),
            incumbent: Incumbent::Nobody,
            backup: Request::New,
            shared_log: Seat::Vacant,
            storage: Recruitment::Start,
            blob_seat: Seat::Vacant,
            chaos: Chaos::Allowed,
            output: "/logs/profile",
            files: Files::Trusted,
            data: Data::Kept,
        }
    }
}

struct Office {
    host: Bench,
    case: Case,
    answered: Cell<usize>,
    journal: Journal,
}

impl Drop for Office {
    fn drop(&mut self) {
        self.note("released");
    }
}

impl Office {
    fn note(&self, note: impl Into<String>) {
        self.journal.borrow_mut().push(note.into());
    }

    fn answered(&self, note: impl Into<String>) {
        self.answered.set(self.answered.get() + 1);
        self.note(note);
    }
}

macro_rules! notes {
    ($($name:ident)*) => { $(fn $name(&self) { self.note(stringify!($name)); })* };
}
macro_rules! tries {
    ($($name:ident)*) => { $(fn $name(&self) -> Result<(), Fault> { self.note(stringify!($name)); Ok(()) })* };
}
macro_rules! stores {
    ($($name:ident)*) => { $(fn $name(&self, store: usize) -> Result<(), Fault> { self.note(format!("{} {store}", stringify!($name))); Ok(()) })* };
}
macro_rules! waits {
    ($($name:ident)*) => { $(fn $name(&self) -> Operation<()> { self.note(stringify!($name)); ready(Ok(())).boxed_local() })* };
}

impl WorkerOffice for Office {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.host
    }
    fn metrics_target(&self) -> MetricsTarget {
        self.case.target
    }
    fn log_to_other_cluster(&self) -> Result<(), Fault> {
        Err(Fault::MISSING)
    }
    fn report_bad_cluster_file(&self, _fault: &Fault) {
        self.note("report_bad_cluster_file");
    }
    fn survey_stores(&self) -> Result<usize, Fault> {
        Ok(self.case.stores.len())
    }
    fn component(&self, store: usize) -> Component {
        self.case.stores[store]
    }
    fn storage_start_delay(&self) -> f64 {
        1.0
    }
    fn stored_blob_seat(&self) -> Seat {
        self.case.blob_seat
    }
    fn discard_store(&self, store: usize) {
        self.note(format!("discard_store {store}"));
    }
    fn cache(&self) -> Cache {
        self.case.cache
    }
    fn open(&self, cache: Cache) -> Result<(), Fault> {
        self.note(format!("open {cache:?}"));
        Ok(())
    }
    fn listen(&self, call: Call) -> Operation<()> {
        match (self.case.calls.get(self.answered.get()), self.case.end) {
            (Some(next), _) if *next == call => ready(Ok(())).boxed_local(),
            (None, Some(fault)) if call == Call::Errors => ready(Err(fault)).boxed_local(),
            _ => pending().boxed_local(),
        }
    }
    fn receive_info(&self) -> Result<(), Fault> {
        self.answered("receive_info");
        Ok(())
    }
    fn suspend(&self) {
        self.answered("suspend");
    }
    fn files(&self) -> Files {
        self.case.files
    }
    fn data(&self) -> Data {
        self.case.data
    }
    fn chaos(&self) -> Chaos {
        self.case.chaos
    }
    fn injection(&self) -> Injection {
        Injection::SlowDisks
    }
    fn answer_injection(&self) {
        self.answered("answer_injection");
    }
    fn refuse_injection(&self) {
        self.answered("refuse_injection");
    }
    fn profile_paths(&self) -> Result<ProfilePaths, Fault> {
        Ok(ProfilePaths {
            folder: b"/logs".to_vec(),
            output: self.case.output.as_bytes().to_vec(),
        })
    }
    fn answer_profiler(&self) {
        self.answered("answer_profiler");
    }
    fn refuse_profiler(&self, fault: &Fault) {
        self.answered(format!("refuse_profiler {}", fault.code.0));
    }
    fn recruit(&self, recruit: Recruit) -> Result<(), Fault> {
        self.answered(format!("recruit {recruit:?}"));
        Ok(())
    }
    fn propose(&self, singleton: Singleton) {
        self.note(format!("propose {singleton:?}"));
    }
    fn incumbent(&self, _singleton: Singleton) -> Result<Incumbent, Fault> {
        Ok(self.case.incumbent)
    }
    fn install(&self, _singleton: Singleton) -> Result<(), Fault> {
        self.note("install");
        Ok(())
    }
    fn defer(&self, _singleton: Singleton) {
        self.note("defer");
    }
    fn answer_proposal(&self, _singleton: Singleton) {
        self.answered("answer_proposal");
    }
    fn backup_request(&self) -> Request {
        self.answered.set(self.answered.get() + 1);
        self.case.backup
    }
    fn shared_log(&self) -> Seat {
        self.case.shared_log
    }
    fn hand_to_log(&self) {
        self.answered("hand_to_log");
    }
    fn consider_storage(&self) -> Recruitment {
        self.answered.set(self.answered.get() + 1);
        self.case.storage
    }
    fn blob_seat(&self) -> Seat {
        self.answered.set(self.answered.get() + 1);
        self.case.blob_seat
    }
    fn change_logging_rate(&self, current: f64) -> f64 {
        self.answered(format!("change_logging_rate from {current}"));
        4.0
    }
    fn monitor_in(&self, seconds: f64) {
        self.answered(format!("monitor_in {seconds}"));
    }
    fn logging_interval(&self) -> f64 {
        5.0
    }
    fn end_role(&self, ending: Ending, fault: &Fault) {
        self.note(format!("end_role {ending:?} {}", fault.code.0));
    }
    notes! {
        log_to_trace_files log_to_own_cluster begin start_cache report_simulated_reboot slow_disks
        flip_bits repeat_backup check_log_version repeat_storage refuse_storage refuse_blob_worker
        report_ping monitor_now monitor answer_event_log dump_trace_batch answer_stores
        take_snapshot cancel_recoveries dismiss begin_shutdown report_shutdown
    }
    tries! { leave_process profile start_backup start_log start_storage start_blob_worker }
    stores! { restore_storage restore_log restore_blob_worker }
    waits! { open_marker sync_marker files_closed }
}

struct Outcome {
    fault: Option<ErrorCode>,
    journal: Vec<String>,
}

impl Outcome {
    fn served(&self) -> Vec<&str> {
        let entries = self.journal.iter().map(String::as_str);
        entries
            .skip_while(|entry| !entry.starts_with("open "))
            .skip(1)
            .take_while(|entry| *entry != "cancel_recoveries")
            .collect()
    }
}

fn hold(case: Case) -> Outcome {
    let host = Bench::new(Dice::seeded(3));
    let journal = Journal::default();
    let office = Office {
        host: host.clone(),
        answered: Cell::new(0),
        journal: journal.clone(),
        case,
    };
    let mut life = hold_office(office).boxed_local();
    let ended = (0..100).find_map(|_| {
        let ended = (&mut life).now_or_never();
        host.run_for(0.1);
        ended
    });
    drop(life);
    Outcome {
        fault: ended.map(|ended| match ended {
            Err(fault) => fault.code,
        }),
        journal: journal.take(),
    }
}

fn served(calls: &[Call], case: Case) -> Vec<String> {
    let outcome = hold(Case {
        calls: calls.to_vec(),
        ..case
    });
    outcome.served().into_iter().map(str::to_owned).collect()
}

#[test]
fn a_failed_worker_closes_its_files_before_it_goes() {
    let outcome = hold(Case::default());
    assert_eq!(outcome.fault, Some(ErrorCode::IO_ERROR));
    assert_eq!(
        outcome.journal,
        [
            "log_to_trace_files",
            "begin",
            "open Absent",
            "cancel_recoveries",
            "end_role Unexpected 1510",
            "dismiss",
            "begin_shutdown",
            "files_closed",
            "report_shutdown",
            "released"
        ]
    );
}

#[test]
fn a_cancelled_worker_ends_its_role_at_once() {
    let outcome = hold(Case {
        end: None,
        ..Case::default()
    });
    assert_eq!(outcome.fault, None);
    let tail = &outcome.journal[outcome.journal.len() - 4..];
    assert_eq!(
        tail,
        [
            "cancel_recoveries",
            "end_role Expected 1101",
            "dismiss",
            "released"
        ]
    );
}

#[test]
fn stores_are_restored_in_order_and_a_second_blob_worker_is_discarded() {
    let outcome = hold(Case {
        target: MetricsTarget::OtherCluster,
        stores: vec![
            Component::Storage,
            Component::Log,
            Component::Unknown,
            Component::BlobWorker,
            Component::Storage,
        ],
        cache: Cache::Present,
        blob_seat: Seat::Taken,
        ..Case::default()
    });
    assert_eq!(
        outcome.journal[..8],
        [
            "report_bad_cluster_file",
            "begin",
            "restore_storage 0",
            "restore_log 1",
            "discard_store 3",
            "restore_storage 4",
            "start_cache",
            "open Present"
        ]
    );
}

#[test]
fn a_singleton_is_installed_deferred_or_left_to_its_successor() {
    let seated = |incumbent| {
        let case = Case {
            incumbent,
            ..Case::default()
        };
        served(&[Call::BlobManager], case)
    };
    let proposal = "propose BlobManager";
    assert_eq!(
        seated(Incumbent::Nobody),
        [proposal, "install", "answer_proposal"]
    );
    assert_eq!(
        seated(Incumbent::Known),
        [proposal, "defer", "answer_proposal"]
    );
    assert_eq!(seated(Incumbent::Departed), [proposal, "answer_proposal"]);
}

#[test]
fn recruits_start_once() {
    let calls = [
        Call::Backup,
        Call::LogServer,
        Call::Storage,
        Call::BlobWorker,
        Call::GrvProxy,
    ];
    assert_eq!(
        served(&calls, Case::default()),
        [
            "start_backup",
            "check_log_version",
            "start_log",
            "hand_to_log",
            "start_storage",
            "start_blob_worker",
            "recruit GrvProxy"
        ]
    );
    let repeated = Case {
        backup: Request::Repeated,
        shared_log: Seat::Taken,
        storage: Recruitment::Refuse,
        blob_seat: Seat::Taken,
        ..Case::default()
    };
    assert_eq!(
        served(&calls[..4], repeated),
        [
            "repeat_backup",
            "check_log_version",
            "hand_to_log",
            "refuse_storage",
            "refuse_blob_worker"
        ]
    );
}

#[test]
fn a_changed_logging_rate_holds_from_the_next_round() {
    let calls = [Call::Monitoring, Call::LoggingRate, Call::Monitoring];
    assert_eq!(
        served(&calls, Case::default()),
        [
            "monitor",
            "monitor_in 5",
            "change_logging_rate from 5",
            "monitor_now",
            "monitor",
            "monitor_in 0.25"
        ]
    );
}

#[test]
fn a_profile_stays_in_the_log_folder() {
    let profile = |output| {
        let case = Case {
            output,
            ..Case::default()
        };
        served(&[Call::Profiler], case)
    };
    assert_eq!(profile("/logs/profile"), ["profile", "answer_profiler"]);
    assert_eq!(profile("/etc/passwd"), ["refuse_profiler 2000"]);
    assert_eq!(profile("/logs"), ["refuse_profiler 2000"]);
}

#[test]
fn failures_are_injected_only_where_chaos_is_allowed() {
    let forbidden = Case {
        chaos: Chaos::Forbidden,
        ..Case::default()
    };
    let calls = [Call::FailureInjection];
    assert_eq!(
        served(&calls, Case::default()),
        ["slow_disks", "answer_injection"]
    );
    assert_eq!(served(&calls, forbidden), ["refuse_injection"]);
}

#[test]
fn a_simulated_reboot_marks_its_files_first() {
    let outcome = hold(Case {
        calls: vec![Call::Reboot],
        files: Files::Checked,
        data: Data::Deleted,
        ..Case::default()
    });
    assert_eq!(outcome.fault, Some(ErrorCode::PLEASE_REBOOT_DELETE));
    assert_eq!(
        outcome.served(),
        [
            "suspend",
            "open_marker",
            "sync_marker",
            "report_simulated_reboot"
        ]
    );
    assert!(
        outcome
            .journal
            .contains(&"end_role Expected 1208".to_owned())
    );
}
