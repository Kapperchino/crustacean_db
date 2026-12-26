use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    rc::Rc,
};

use crustacean_bench::{bench::Bench, dice::Dice};
use crustacean_core::error::ErrorCode;
use crustacean_native_client::monitoring::{
    Election, Electorate, Nomination, Registrant, Reply, Staleness, register, watch_election,
};
use crustacean_runtime::{
    eventual::Eventual,
    fault::Fault,
    host::{Hosted, Operation},
};
use futures::{
    FutureExt,
    channel::oneshot,
    executor::block_on,
    future::{pending, ready},
};

#[derive(Clone)]
struct Desk {
    bench: Bench,
    diary: Rc<RefCell<Vec<String>>>,
    nominations: Rc<RefCell<VecDeque<(usize, Nomination)>>>,
    elections: Rc<RefCell<VecDeque<Election>>>,
    keeping: Rc<RefCell<VecDeque<Option<oneshot::Receiver<()>>>>>,
    files: Rc<RefCell<VecDeque<bool>>>,
    replies: Rc<RefCell<VecDeque<Reply>>>,
    stored: Rc<Cell<usize>>,
    answer: Rc<RefCell<Option<oneshot::Receiver<()>>>>,
    rival: Rc<RefCell<Option<Eventual<()>>>>,
}

impl Desk {
    fn new() -> Self {
        Self {
            bench: Bench::new(Dice::seeded(1)),
            diary: Rc::default(),
            nominations: Rc::default(),
            elections: Rc::default(),
            keeping: Rc::default(),
            files: Rc::default(),
            replies: Rc::default(),
            stored: Rc::default(),
            answer: Rc::default(),
            rival: Rc::default(),
        }
    }

    fn note(&self, entry: impl Into<String>) {
        self.diary.borrow_mut().push(entry.into());
    }

    fn told(&self) -> String {
        self.diary.take().join(" ")
    }
}

fn done<T: 'static>(value: T) -> Operation<T> {
    ready(Ok(value)).boxed_local()
}

impl Hosted for Desk {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.bench
    }
}

impl Electorate for Desk {
    fn coordinators(&self) -> usize {
        3
    }

    fn ask(&self, coordinator: usize) -> Operation<()> {
        self.note(format!("ask{coordinator}"));
        match self.nominations.borrow().front() {
            Some((next, _)) if *next == coordinator => match self.answer.take() {
                Some(answer) => answer.map(|_| Ok(())).boxed_local(),
                None => done(()),
            },
            _ => pending().boxed_local(),
        }
    }

    fn adopt(&self, coordinator: usize) -> Nomination {
        self.note(format!("adopt{coordinator}"));
        self.nominations.borrow_mut().pop_front().unwrap().1
    }

    fn companion(&self) -> Option<Operation<()>> {
        None
    }

    fn judge(&self) -> Result<Election, Fault> {
        self.note("judge");
        Ok(self.elections.borrow_mut().pop_front().unwrap())
    }

    fn keep_connection(&self) -> Option<Operation<()>> {
        let keeping = self.keeping.borrow_mut().pop_front().flatten();
        keeping.map(|kept| kept.map(|_| Ok(())).boxed_local())
    }

    fn proclaim(&self) {
        self.note("proclaim");
        if let Some(rival) = self.rival.take() {
            rival.cancel();
        }
    }
}

#[test]
fn a_watcher_that_ends_itself_by_proclaiming_asks_no_more() {
    let desk = Desk::new();
    let (answer, answered) = oneshot::channel();
    desk.answer.replace(Some(answered));
    desk.nominations
        .borrow_mut()
        .push_back((1, Nomination::Changed));
    desk.elections
        .borrow_mut()
        .extend([Election::Undecided, Election::Elected]);
    let watching = Eventual::launch(watch_election(desk.clone()));
    desk.rival.replace(Some(watching));
    answer.send(()).unwrap();
    assert_eq!(desk.told(), "ask0 ask1 ask2 judge adopt1 judge proclaim");
}

#[test]
fn a_changed_nominee_is_judged_before_the_next_question() {
    let desk = Desk::new();
    desk.nominations.borrow_mut().extend([
        (1, Nomination::Changed),
        (1, Nomination::Unchanged),
        (1, Nomination::Forwarded),
    ]);
    desk.elections.borrow_mut().extend([
        Election::Undecided,
        Election::Elected,
        Election::Forwarded,
    ]);
    block_on(watch_election(desk.clone())).unwrap();
    assert_eq!(
        desk.told(),
        "ask0 ask1 ask2 judge adopt1 judge proclaim ask1 adopt1 ask1 adopt1 judge"
    );
}

#[test]
fn nominees_are_not_judged_while_the_connection_is_kept() {
    let desk = Desk::new();
    let (keep, kept) = oneshot::channel();
    desk.nominations
        .borrow_mut()
        .extend([(1, Nomination::Changed), (1, Nomination::Changed)]);
    desk.elections
        .borrow_mut()
        .extend([Election::Undecided, Election::Elected]);
    desk.keeping.borrow_mut().push_back(Some(kept));
    let mut watching = watch_election(desk.clone()).boxed_local();
    assert!(watching.as_mut().now_or_never().is_none());
    assert_eq!(
        desk.told(),
        "ask0 ask1 ask2 judge adopt1 judge ask1 adopt1 ask1"
    );
    keep.send(()).unwrap();
    assert!(watching.as_mut().now_or_never().is_none());
    assert_eq!(desk.told(), "proclaim");
}

#[derive(Clone)]
struct Registering(Desk);

impl Hosted for Registering {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.0.bench
    }
}

impl Registrant for Registering {
    fn coordinators(&self) -> usize {
        2
    }

    fn prepare(&self, coordinator: usize) {
        self.0.note(format!("{coordinator}"));
    }

    fn compare_file(&self) -> Option<Operation<bool>> {
        self.0.files.borrow_mut().pop_front().map(done)
    }

    fn stored_coordinators(&self) -> usize {
        self.0.stored.get()
    }

    fn adopt_file(&self) -> Operation<()> {
        self.0.note("adopt");
        done(())
    }

    fn report_stale_file(&self, staleness: Staleness) {
        self.0.note(format!("{staleness:?}"));
    }

    fn ask(&self) -> Operation<()> {
        done(())
    }

    fn hear(&self) -> Result<Reply, Fault> {
        let reply = self.0.replies.borrow_mut().pop_front();
        reply.ok_or(Fault::genuine(ErrorCode::CONNECTION_STRING_INVALID))
    }

    fn keep_connection(&self) -> Option<Operation<()>> {
        None
    }

    fn proclaim(&self) {
        self.0.note("proclaim");
    }
}

fn registering(files: &[bool], replies: &[Reply], stored: usize) -> (Result<(), ErrorCode>, Desk) {
    let desk = Desk::new();
    desk.files.borrow_mut().extend(files);
    desk.replies.borrow_mut().extend(replies);
    desk.stored.set(stored);
    let mut registering = register(Registering(desk.clone()), 1.0).boxed_local();
    let registered = std::iter::repeat_with(|| {
        let registered = registering.as_mut().now_or_never();
        desk.bench.run_for(1.0);
        registered
    })
    .flatten()
    .next()
    .unwrap();
    (registered.map_err(|fault| fault.code), desk)
}

#[test]
fn a_failed_coordinator_gives_way_to_the_next() {
    use Reply::{Failed, Forwarded, Informed};
    let (outcome, desk) = registering(&[], &[Failed, Informed, Failed, Failed, Forwarded], 0);
    assert_eq!(outcome, Ok(()));
    assert_eq!(desk.told(), "0 1 proclaim 1 0 1");
}

#[test]
fn a_replaced_file_is_adopted_once_nobody_answers() {
    use Reply::Failed;
    let (outcome, desk) = registering(&[false, false, false], &[Failed, Failed], 3);
    assert_eq!(outcome, Ok(()));
    assert_eq!(desk.told(), "0 Recent 1 Recent 0 adopt");
}

#[test]
fn an_empty_file_is_only_reported() {
    use Reply::{Failed, Forwarded};
    let (outcome, desk) = registering(&[false, false, false], &[Failed, Failed, Forwarded], 0);
    assert_eq!(outcome, Ok(()));
    assert_eq!(desk.told(), "0 Recent 1 Recent 0 Recent");
}

#[test]
fn a_broken_answer_ends_the_registration() {
    let (outcome, _) = registering(&[], &[], 0);
    assert_eq!(outcome, Err(ErrorCode::CONNECTION_STRING_INVALID));
}
