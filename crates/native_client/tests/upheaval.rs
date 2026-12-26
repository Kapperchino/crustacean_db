use std::{cell::RefCell, collections::VecDeque, rc::Rc};

use crustacean_bench::{bench::Bench, dice::Dice};
use crustacean_core::error::ErrorCode;
use crustacean_native_client::{
    checkpoints::{Rests, Shard, Sweep, inspect, sweep},
    upheaval::{Exclusion, Knock, Reboot, Verdict, Worker, knock, reboot, weigh_exclusion},
};
use crustacean_runtime::{
    eventual::Eventual,
    fault::Fault,
    host::{Hosted, Operation},
};
use futures::{
    FutureExt,
    future::{pending, ready},
};

const MISSING: Fault = Fault::genuine(ErrorCode::CHECKPOINT_NOT_FOUND);
const SLOW: Fault = Fault::genuine(ErrorCode::TIMED_OUT);
const MOVED: Fault = Fault::genuine(ErrorCode::WRONG_SHARD_SERVER);
const RESTS: Rests = Rests {
    patience: 5.0,
    moved: 1.0,
};

type Answers = VecDeque<Option<Result<(), Fault>>>;

#[derive(Clone)]
struct Story {
    bench: Bench,
    answers: Rc<RefCell<Answers>>,
    outcomes: Rc<[Result<(), Fault>]>,
    workers: Rc<[Worker]>,
    silent: usize,
    told: Rc<RefCell<Vec<String>>>,
}

impl Story {
    fn new(answers: impl IntoIterator<Item = Option<Result<(), Fault>>>) -> Self {
        Self {
            bench: Bench::new(Dice::seeded(1)),
            answers: Rc::new(RefCell::new(answers.into_iter().collect())),
            outcomes: Rc::from([]),
            workers: Rc::from([]),
            silent: 0,
            told: Rc::default(),
        }
    }

    fn tell(&self, step: impl Into<String>) {
        self.told.borrow_mut().push(step.into());
    }

    fn told(&self) -> String {
        self.told.borrow().join(" ")
    }

    fn done(&self) -> Operation<()> {
        ready(Ok(())).boxed_local()
    }

    fn answer(&self) -> Operation<()> {
        match self.answers.borrow_mut().pop_front().flatten() {
            Some(answer) => ready(answer).boxed_local(),
            None => pending().boxed_local(),
        }
    }
}

impl Hosted for Story {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.bench
    }
}

impl Shard for Story {
    fn ask_all(&self) -> Operation<()> {
        self.done()
    }

    fn replicas(&self) -> usize {
        self.outcomes.len()
    }

    fn outcome(&self, replica: usize) -> Result<(), Fault> {
        self.outcomes[replica]
    }

    fn complain(&self, replica: usize, _fault: Fault) {
        self.tell(format!("!{replica}"));
    }

    fn settle(&self, replica: usize) {
        self.tell(format!("={replica}"));
    }
}

impl Sweep for Story {
    fn begin(&self) {
        self.tell("begin");
    }

    fn locate(&self) -> Operation<()> {
        self.done()
    }

    fn ask_all(&self) {}

    fn cluster_changed(&self) -> Operation<()> {
        pending().boxed_local()
    }

    fn answered(&self) -> Operation<()> {
        self.answer()
    }

    fn forget(&self) {
        self.tell("forget");
    }

    fn lament_silence(&self) {
        self.tell("silence");
    }

    fn complain(&self, _fault: Fault) {
        self.tell("complain");
    }

    fn conclude(&self) {
        self.tell("conclude");
    }
}

impl Exclusion for Story {
    fn ask_distributor(&self) -> Operation<()> {
        self.done()
    }

    fn ask_coordinators(&self) {
        self.tell("coordinators");
    }

    fn quorum(&self) -> Operation<()> {
        self.answer()
    }

    fn lament_silence(&self) {
        self.tell("silence");
    }

    fn conclude(&self) {
        self.tell("conclude");
    }
}

impl Knock for Story {
    fn take_turn(&self) -> Operation<()> {
        self.done()
    }

    fn hold_turn(&self) {
        self.tell("hold");
    }

    fn ask(&self) -> Operation<()> {
        self.answer()
    }

    fn settle(&self, verdict: Verdict) {
        self.tell(format!("{verdict:?}"));
    }
}

impl Reboot for Story {
    fn list_workers(&self) -> Operation<()> {
        self.done()
    }

    fn requested(&self) -> usize {
        self.workers.len()
    }

    fn worker(&self, place: usize) -> Worker {
        self.workers[place]
    }

    fn knock(&self, place: usize) {
        self.tell(format!("knock{place}"));
    }

    fn all_heard(&self) -> Operation<()> {
        self.done()
    }

    fn silent(&self) -> usize {
        self.silent
    }

    fn send(&self, place: usize) {
        self.tell(format!("send{place}"));
    }

    fn settle(&self, verdict: Verdict) {
        self.tell(format!("{verdict:?}"));
    }
}

fn inspected(outcomes: &[Result<(), Fault>]) -> (Option<Result<(), Fault>>, String) {
    let story = Story {
        outcomes: Rc::from(outcomes),
        ..Story::new([])
    };
    let work = Eventual::launch(inspect(story.clone()));
    (work.outcome().copied(), story.told())
}

fn rebooted(workers: &[Worker], silent: usize) -> String {
    let story = Story {
        workers: Rc::from(workers),
        silent,
        ..Story::new([])
    };
    let work = Eventual::launch(reboot(story.clone()));
    assert_eq!(work.outcome(), Some(&Ok(())));
    story.told()
}

#[test]
fn the_first_replica_with_a_checkpoint_wins() {
    assert_eq!(
        inspected(&[Err(MISSING), Ok(()), Ok(())]),
        (Some(Ok(())), "!0 =1".to_owned())
    );
}

#[test]
fn a_missing_checkpoint_never_hides_another_error() {
    assert_eq!(inspected(&[Err(SLOW), Err(MISSING)]).0, Some(Err(SLOW)));
    assert_eq!(inspected(&[Err(MISSING), Err(SLOW)]).0, Some(Err(SLOW)));
    assert_eq!(
        inspected(&[Err(MISSING), Err(MISSING)]).0,
        Some(Err(MISSING))
    );
}

#[test]
fn a_moved_shard_is_swept_again_after_a_rest() {
    let story = Story::new([Some(Err(MOVED)), None, Some(Ok(()))]);
    let work = Eventual::launch(sweep(story.clone(), RESTS));
    story.bench.run_for(7.0);
    assert_eq!(work.outcome(), Some(&Ok(())));
    assert_eq!(
        story.told(),
        "begin complain forget begin silence begin conclude"
    );
}

#[test]
fn another_error_ends_the_sweep() {
    let story = Story::new([Some(Err(MISSING))]);
    let work = Eventual::launch(sweep(story.clone(), RESTS));
    assert_eq!(work.outcome(), Some(&Err(MISSING)));
    assert_eq!(story.told(), "begin complain");
}

#[test]
fn an_exclusion_needs_a_quorum_of_coordinators() {
    let heard = Story::new([Some(Ok(()))]);
    let work = Eventual::launch(weigh_exclusion(heard.clone()));
    assert_eq!(work.outcome(), Some(&Ok(())));
    assert_eq!(heard.told(), "coordinators conclude");
    let silent = Story::new([None]);
    let work = Eventual::launch(weigh_exclusion(silent.clone()));
    silent.bench.run_for(4.0);
    assert_eq!(work.outcome(), Some(&Ok(())));
    assert_eq!(silent.told(), "coordinators silence");
}

#[test]
fn a_silent_worker_is_given_up() {
    let story = Story::new([None]);
    let work = Eventual::launch(knock(story.clone(), 10.0));
    story.bench.run_for(11.0);
    assert_eq!(work.outcome(), Some(&Ok(())));
    assert_eq!(story.told(), "hold Refused");
}

#[test]
fn workers_restart_together_or_not_at_all() {
    use Worker::{Known, Unknown};
    assert_eq!(
        rebooted(&[Known, Known], 0),
        "knock0 knock1 send0 send1 Granted"
    );
    assert_eq!(rebooted(&[Known, Known], 1), "knock0 knock1 Refused");
    assert_eq!(rebooted(&[Known, Unknown, Known], 0), "knock0 Refused");
}
