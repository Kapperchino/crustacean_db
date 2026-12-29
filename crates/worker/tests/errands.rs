use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    rc::Rc,
};

use crustacean_bench::{bench::Bench, dice::Dice};
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_worker::errands::{
    Cache, Incumbent, Registry, Response, TraceWriter, keep_cache, register_end,
    tolerate_missing_files, vacate_when_done, watch_trace_writer,
};
use futures::{
    FutureExt,
    future::{pending, ready},
};

type Journal = Rc<RefCell<Vec<String>>>;

const FAILED: Fault = Fault::genuine(ErrorCode::IO_ERROR);
const REMOVED: Fault = Fault::genuine(ErrorCode::WORKER_REMOVED);

fn done(outcome: Result<(), Fault>) -> Operation<()> {
    ready(outcome).boxed_local()
}

struct Clerk(Journal);

impl Registry for Clerk {
    fn conclude(&self, outcome: Result<(), Fault>) {
        let code = outcome.err().map_or(0, |fault| fault.code.0);
        self.0.borrow_mut().push(format!("ended {code}"));
    }
}

#[test]
fn every_end_of_a_role_is_registered_even_a_cancelled_one() {
    let journal = Journal::default();
    let ended = |work| register_end(Clerk(journal.clone()), work).now_or_never();
    assert_eq!(ended(done(Ok(()))), Some(Ok(())));
    assert_eq!(ended(done(Err(FAILED))), Some(Ok(())));
    assert_eq!(ended(pending().boxed_local()), None);
    let codes = [0, FAILED.code.0, 1101].map(|code| format!("ended {code}"));
    assert_eq!(journal.take(), codes);
}

struct Process(Journal);

impl Drop for Process {
    fn drop(&mut self) {
        self.0.borrow_mut().push("released".into());
    }
}

#[test]
fn the_end_of_a_cancelled_role_is_registered_before_its_process_is_released() {
    let journal = Journal::default();
    let process = Process(journal.clone());
    let work = async move {
        let _process = process;
        pending().await
    };
    let mut registered = register_end(Clerk(journal.clone()), work.boxed_local()).boxed_local();
    assert!((&mut registered).now_or_never().is_none());
    drop(registered);
    assert_eq!(journal.take(), ["ended 1101", "released"]);
}

struct Post(Journal);

impl Incumbent for Post {
    fn step_down(&self) {
        self.0.borrow_mut().push("vacant".into());
    }
}

#[test]
fn a_post_is_vacated_however_its_work_ends() {
    let journal = Journal::default();
    let ended = |work| vacate_when_done(Post(journal.clone()), work).now_or_never();
    assert_eq!(ended(done(Ok(()))), Some(Ok(())));
    assert_eq!(ended(done(Err(FAILED))), Some(Ok(())));
    assert_eq!(journal.take().len(), 2);
    assert_eq!(
        ended(done(Err(Fault::CANCELLED))),
        Some(Err(Fault::CANCELLED))
    );
    assert!(journal.take().is_empty());
}

#[test]
fn a_coordinator_without_files_waits_forever() {
    let bench = Bench::new(Dice::seeded(1));
    let ended = |work| tolerate_missing_files(bench.clone(), work).now_or_never();
    assert_eq!(ended(done(Err(FAILED))), Some(Err(FAILED)));
    assert!(bench.events().is_empty());
    assert_eq!(ended(done(Err(Fault::MISSING))), None);
    assert_eq!(bench.events().len(), 1);
}

struct Keeper(RefCell<VecDeque<Result<(), Fault>>>, Journal);

impl Cache for Keeper {
    fn work(&self) -> Operation<()> {
        done(self.0.borrow_mut().pop_front().unwrap())
    }
    fn report_end(&self) {
        self.1.borrow_mut().push("end".into());
    }
    fn report_failure(&self, _: &Fault) {
        self.1.borrow_mut().push("failure".into());
    }
    fn restart(&self) {
        self.1.borrow_mut().push("restart".into());
    }
}

#[test]
fn a_cache_is_restarted_until_it_ends_or_fails() {
    let kept = |ends: Vec<_>| {
        let journal = Journal::default();
        let keeper = Keeper(RefCell::new(ends.into()), journal.clone());
        (keep_cache(keeper).now_or_never().unwrap(), journal.take())
    };
    let (ended, journal) = kept(vec![Err(REMOVED), Ok(())]);
    assert_eq!(
        (ended, journal),
        (Ok(()), vec!["restart".into(), "end".into()])
    );
    let (ended, journal) = kept(vec![Err(FAILED)]);
    assert_eq!((ended, journal), (Err(FAILED), vec!["failure".into()]));
}

struct Writer {
    host: Bench,
    pings: Cell<u32>,
    journal: Journal,
}

impl TraceWriter for Writer {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.host
    }
    fn interval(&self) -> f64 {
        2.0
    }
    fn ping(&self) -> Operation<()> {
        self.pings.set(self.pings.get() + 1);
        done(match self.pings.get() {
            1 => Ok(()),
            2 => Err(Fault::genuine(ErrorCode::TIMED_OUT)),
            _ => Err(FAILED),
        })
    }
    fn publish(&self, response: Response) {
        self.journal.borrow_mut().push(format!("{response:?}"));
    }
}

#[test]
fn a_silent_trace_writer_becomes_an_issue() {
    let (host, journal) = (Bench::new(Dice::seeded(1)), Journal::default());
    let writer = Writer {
        host: host.clone(),
        pings: Cell::new(0),
        journal: journal.clone(),
    };
    let mut watch = watch_trace_writer(writer).boxed_local();
    let ended = (0..4).find_map(|_| {
        let ended = (&mut watch).now_or_never();
        host.run_for(2.0);
        ended
    });
    assert_eq!(ended, Some(Err(FAILED)));
    assert_eq!(journal.take(), ["Prompt", "Missing"]);
}
