use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    rc::Rc,
};

use crustacean_bench::{bench::Bench, dice::Dice};
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_worker::remote_store::{
    Call, CommitRelay, Patience, ProcessDesk, Reach, Relay, StoreDesk, Watchman, conclude_commit,
    forward, run_process, serve_store, watch_store,
};
use futures::{
    FutureExt,
    future::{pending, ready},
};

type Journal = Rc<RefCell<Vec<String>>>;

const FAILED: Fault = Fault::genuine(ErrorCode::IO_ERROR);

struct Store {
    journal: Journal,
    calls: RefCell<VecDeque<Call>>,
    flaw: Option<Call>,
}

impl Store {
    fn note(&self, note: impl Into<String>) {
        self.journal.borrow_mut().push(note.into());
    }
}

impl StoreDesk for Store {
    fn open(&self) -> Operation<()> {
        ready(Ok(())).boxed_local()
    }
    fn introduce(&self) {
        self.note("introduce");
    }
    fn listen(&self, call: Call) -> Operation<()> {
        let mut calls = self.calls.borrow_mut();
        match calls.front() == Some(&call) {
            true => {
                calls.pop_front();
                ready(Ok(())).boxed_local()
            }
            false => pending().boxed_local(),
        }
    }
    fn answer(&self, call: Call) -> Result<(), Fault> {
        self.note(format!("{call:?}"));
        match self.flaw == Some(call) {
            true => Err(FAILED),
            false => Ok(()),
        }
    }
    fn announce_closure(&self) {
        self.note("closed");
    }
    fn report_cancellation(&self) {
        self.note("cancelled");
    }
    fn report_failure(&self, _: Fault) {
        self.note("failed");
    }
}

fn store(calls: &[Call], flaw: Option<Call>) -> (Store, Journal) {
    let journal = Journal::default();
    let store = Store {
        journal: journal.clone(),
        calls: RefCell::new(calls.iter().copied().collect()),
        flaw,
    };
    (store, journal)
}

#[test]
fn a_store_serves_until_it_is_disposed_of() {
    let (disposed, journal) = store(&[Call::Set, Call::Dispose, Call::Set], None);
    assert_eq!(serve_store(disposed).now_or_never(), Some(Ok(())));
    assert_eq!(journal.take(), ["introduce", "Set", "Dispose", "closed"]);

    let (broken, journal) = store(&[Call::Commit], Some(Call::Commit));
    assert_eq!(serve_store(broken).now_or_never(), Some(Err(FAILED)));
    assert_eq!(journal.take(), ["introduce", "Commit", "failed"]);

    let (waiting, journal) = store(&[], None);
    let mut life = serve_store(waiting).boxed_local();
    assert!((&mut life).now_or_never().is_none());
    drop(life);
    assert_eq!(journal.take(), ["introduce", "cancelled", "closed"]);
}

struct Letter {
    journal: Journal,
    outcome: Option<Result<(), Fault>>,
    closed: bool,
}

impl Letter {
    fn note(&self, note: impl Into<String>) {
        self.journal.borrow_mut().push(note.into());
    }
    fn arrival(&self) -> Operation<()> {
        self.outcome.map_or_else(
            || pending().boxed_local(),
            |outcome| ready(outcome).boxed_local(),
        )
    }
}

impl Relay for Letter {
    fn result(&self) -> Operation<()> {
        self.arrival()
    }
    fn deliver(&self) {
        self.note("deliver");
    }
    fn refuse(&self, fault: Fault) {
        self.note(format!("refuse {}", fault.code.0));
    }
}

impl CommitRelay for Letter {
    fn closure(&self) -> Operation<()> {
        match self.closed {
            true => ready(Ok(())).boxed_local(),
            false => pending().boxed_local(),
        }
    }
    fn commit(&self) -> Operation<()> {
        self.arrival()
    }
    fn deliver(&self) {
        self.note("deliver");
    }
    fn withdraw(&self) {
        self.note("withdraw");
    }
    fn refuse(&self, fault: Fault) {
        self.note(format!("refuse {}", fault.code.0));
    }
}

fn letter(outcome: Option<Result<(), Fault>>, closed: bool) -> (Letter, Journal) {
    let journal = Journal::default();
    let letter = Letter {
        journal: journal.clone(),
        outcome,
        closed,
    };
    (letter, journal)
}

#[test]
fn every_reader_gets_an_answer_even_when_the_store_goes_away() {
    let forwarded = |outcome| {
        let (letter, journal) = letter(outcome, false);
        let _ = forward(letter).now_or_never();
        journal.take()
    };
    assert_eq!(forwarded(Some(Ok(()))), ["deliver"]);
    assert_eq!(
        forwarded(Some(Err(FAILED))),
        [format!("refuse {}", FAILED.code.0)]
    );
    assert_eq!(forwarded(None), ["refuse 1101"]);
}

#[test]
fn a_commit_is_withdrawn_when_the_store_is_closed() {
    let concluded = |outcome, closed| {
        let (letter, journal) = letter(outcome, closed);
        assert_eq!(conclude_commit(letter).now_or_never(), Some(Ok(())));
        journal.take()
    };
    assert_eq!(concluded(Some(Ok(())), false), ["deliver"]);
    assert_eq!(concluded(Some(Ok(())), true), ["withdraw"]);
    assert_eq!(
        concluded(Some(Err(FAILED)), false),
        [format!("refuse {}", FAILED.code.0)]
    );
}

struct Child {
    registers: bool,
    code: i32,
    adopted: Rc<Cell<bool>>,
}

impl ProcessDesk for Child {
    fn start(&self) {}
    fn registration(&self) -> Operation<()> {
        match self.registers {
            true => ready(Ok(())).boxed_local(),
            false => pending().boxed_local(),
        }
    }
    fn exit(&self) -> Operation<i32> {
        ready(Ok(self.code)).boxed_local()
    }
    fn adopt(&self) {
        self.adopted.set(true);
    }
}

#[test]
fn a_process_that_ends_before_it_registers_has_failed() {
    let run = |registers, code| {
        let adopted = Rc::new(Cell::new(false));
        let child = Child {
            registers,
            code,
            adopted: adopted.clone(),
        };
        (run_process(child).now_or_never().unwrap(), adopted.get())
    };
    assert_eq!(run(true, 0), (Ok(0), true));
    assert_eq!(run(false, 3), (Ok(3), false));
    assert_eq!(run(false, 0), (Err(Fault::INTERNAL), false));
}

struct Guard {
    host: Bench,
    launched: bool,
    answer: Option<Result<(), Fault>>,
    exit: Option<i32>,
    reach: Rc<Cell<Reach>>,
    journal: Journal,
}

impl Guard {
    fn new(host: &Bench) -> Self {
        Self {
            host: host.clone(),
            launched: true,
            answer: None,
            exit: None,
            reach: Rc::new(Cell::new(Reach::Reachable)),
            journal: Journal::default(),
        }
    }
    fn note(&self, note: impl Into<String>) {
        self.journal.borrow_mut().push(note.into());
    }
}

impl Watchman for Guard {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.host
    }
    fn patience(&self) -> Patience {
        Patience {
            longest_launch: 10.0,
            check_interval: 4.0,
        }
    }
    fn launched(&self) -> Operation<()> {
        match self.launched {
            true => ready(Ok(())).boxed_local(),
            false => pending().boxed_local(),
        }
    }
    fn ask_for_errors(&self) {
        self.note("ask");
    }
    fn answered(&self) -> Operation<()> {
        match self.answer {
            Some(_) => ready(Ok(())).boxed_local(),
            None => pending().boxed_local(),
        }
    }
    fn judge_answer(&self) -> Result<(), Fault> {
        self.note("answer");
        self.answer.unwrap()
    }
    fn exit(&self) -> Operation<i32> {
        self.exit.map_or_else(
            || pending().boxed_local(),
            |code| ready(Ok(code)).boxed_local(),
        )
    }
    fn reach(&self) -> Reach {
        self.reach.get()
    }
    fn report_slow_launch(&self) {
        self.note("slow");
    }
    fn report_exit(&self, code: i32) {
        self.note(format!("exit {code}"));
    }
    fn report_stuck(&self) {
        self.note("stuck");
    }
}

#[test]
fn a_store_is_rebooted_when_its_process_is_lost() {
    let host = Bench::new(Dice::seeded(1));
    let reboot = Some(Err(Fault::genuine(ErrorCode::PLEASE_REBOOT_KV_STORE)));

    let failed = Guard {
        answer: Some(Err(FAILED)),
        ..Guard::new(&host)
    };
    assert_eq!(watch_store(failed).now_or_never(), Some(Err(FAILED)));

    let killed = Guard {
        exit: Some(9),
        ..Guard::new(&host)
    };
    assert_eq!(watch_store(killed).now_or_never(), reboot);

    let finished = Guard {
        exit: Some(0),
        ..Guard::new(&host)
    };
    assert_eq!(watch_store(finished).now_or_never(), None);

    let slow = Guard {
        launched: false,
        ..Guard::new(&host)
    };
    let mut life = watch_store(slow).boxed_local();
    assert!((&mut life).now_or_never().is_none());
    host.run_for(11.0);
    assert_eq!((&mut life).now_or_never(), reboot);

    let guard = Guard::new(&host);
    let (reach, journal) = (guard.reach.clone(), guard.journal.clone());
    let mut life = watch_store(guard).boxed_local();
    assert!((&mut life).now_or_never().is_none());
    host.run_for(5.0);
    assert!((&mut life).now_or_never().is_none());
    reach.set(Reach::Failed);
    host.run_for(5.0);
    assert_eq!((&mut life).now_or_never(), reboot);
    assert_eq!(journal.take(), ["ask", "stuck"]);
}
