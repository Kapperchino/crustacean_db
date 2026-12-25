use std::panic::{AssertUnwindSafe, catch_unwind};

use crustacean_commit_proxy::pipeline::{
    Announcement, BatchNumber, Pace, PaceLimits, Pipeline, Room, Smoothing,
};
use crustacean_core::version::Version;
use fastrand::Rng;

const WINDOW: i64 = 50;

#[derive(Clone, Copy, Debug, PartialEq)]
enum Step {
    Assign,
    Process,
    Log,
    Persist,
    Answer,
    Skip,
    Done,
}

struct Model {
    pipeline: Pipeline,
    steps: Vec<Step>,
    versions: Vec<Version>,
    newest: Version,
    committed: Version,
    answered: usize,
}

impl Model {
    fn new(batches: usize) -> Self {
        let mut pipeline = Pipeline::new(WINDOW, Version(0));
        (1..=batches as i64).for_each(|number| pipeline.enter(BatchNumber(number)));
        Self {
            pipeline,
            steps: vec![Step::Assign; batches],
            versions: vec![Version(0); batches],
            newest: Version(0),
            committed: Version(0),
            answered: 0,
        }
    }

    fn is_ready(&self, index: usize) -> bool {
        let earlier = &self.steps[..index];
        match self.steps[index] {
            Step::Assign => earlier.iter().all(|step| *step != Step::Assign),
            Step::Process | Step::Skip => earlier
                .iter()
                .all(|step| matches!(step, Step::Persist | Step::Answer | Step::Done)),
            Step::Log | Step::Persist | Step::Answer => true,
            Step::Done => false,
        }
    }

    fn take(&mut self, index: usize, rng: &mut Rng) {
        let batch = BatchNumber(index as i64 + 1);
        let version = self.versions[index];
        self.steps[index] = match self.steps[index] {
            Step::Assign if rng.u8(..8) == 0 => {
                self.pipeline.refuse(batch);
                Step::Skip
            }
            Step::Assign => {
                self.newest = Version(self.newest.0 + rng.i64(1..40));
                self.versions[index] = self.newest;
                self.pipeline.assign(batch, self.newest);
                self.pipeline.release_versions(batch);
                Step::Process
            }
            Step::Skip => {
                self.pipeline.skip_logging(batch);
                Step::Done
            }
            Step::Process => {
                self.pipeline.process(batch);
                Step::Log
            }
            Step::Log => {
                let crowded = self.committed.0 < version.0 - WINDOW;
                let room = self.pipeline.room(batch);
                assert_eq!(room == Room::Crowded, crowded);
                self.pipeline.log(batch);
                self.pipeline.release_logging(batch);
                Step::Persist
            }
            Step::Persist => {
                let announcement = self.pipeline.persist(batch);
                let needed = version >= self.committed;
                assert_eq!(announcement == Announcement::Needed, needed);
                Step::Answer
            }
            Step::Answer => {
                self.committed = self.committed.max(version);
                self.pipeline.observe_commit(version);
                self.pipeline.answer(batch);
                self.answered += 1;
                Step::Done
            }
            Step::Done => Step::Done,
        };
    }
}

#[test]
fn every_interleaving_the_gates_allow_finishes() {
    for seed in 0..300 {
        let mut rng = Rng::with_seed(seed);
        let mut model = Model::new(12);
        while let Some(index) = {
            let ready = (0..12).filter(|index| model.is_ready(*index));
            rng.choice(ready.collect::<Vec<_>>())
        } {
            model.take(index, &mut rng);
        }
        assert!(model.steps.iter().all(|step| *step == Step::Done));
        assert!(model.answered > 0);
    }
}

fn refuses(steps: impl FnOnce(&mut Pipeline)) -> bool {
    let mut pipeline = Pipeline::new(WINDOW, Version(0));
    (1..=2).for_each(|number| pipeline.enter(BatchNumber(number)));
    catch_unwind(AssertUnwindSafe(|| steps(&mut pipeline))).is_err()
}

#[test]
fn steps_out_of_order_are_refused() {
    let (first, second) = (BatchNumber(1), BatchNumber(2));
    assert!(refuses(|pipeline| pipeline.release_versions(second)));
    assert!(refuses(|pipeline| pipeline.process(first)));
    assert!(refuses(|pipeline| {
        pipeline.assign(first, Version(10));
        pipeline.assign(second, Version(10));
    }));
    assert!(refuses(|pipeline| {
        pipeline.assign(first, Version(10));
        pipeline.assign(second, Version(20));
        pipeline.process(second);
    }));
    assert!(refuses(|pipeline| {
        pipeline.assign(first, Version(10));
        pipeline.process(first);
        pipeline.log(first);
        pipeline.observe_commit(Version(10));
        pipeline.answer(first);
    }));
    assert!(refuses(|pipeline| {
        pipeline.assign(first, Version(10));
        pipeline.process(first);
        pipeline.log(first);
        pipeline.persist(first);
        pipeline.answer(first);
    }));
}

#[test]
fn a_batch_that_forces_recovery_becomes_durable_but_nothing_follows_it() {
    let (first, second) = (BatchNumber(1), BatchNumber(2));
    let force = |pipeline: &mut Pipeline| {
        pipeline.assign(first, Version(10));
        pipeline.assign(second, Version(20));
        pipeline.process(first);
        pipeline.log(first);
        assert_eq!(pipeline.persist(first), Announcement::Needed);
    };
    assert!(!refuses(force));
    assert!(refuses(|pipeline| {
        force(pipeline);
        pipeline.process(second);
    }));
}

#[test]
fn the_pace_drops_at_once_and_grows_slowly() {
    let limits = PaceLimits {
        longest_delay: 0.5,
        longest_operation: 0.1,
        growth: 0.25,
    };
    let mut pace = Pace::new(limits, 2);
    assert_eq!(pace.delay(1, 1_000), 0.0);
    pace.learn(1, 10, 0.4);
    assert_eq!(pace.operation(1), 0.25_f64.mul_add(0.04, 0.0));
    assert_eq!(pace.operation(0), 0.0);
    pace.learn(1, 10, 0.001);
    assert_eq!(pace.operation(1), 0.0001);
    pace.learn(1, 1, 100.0);
    assert_eq!(pace.operation(1), 0.25_f64.mul_add(0.1, 0.75 * 0.0001));
    assert_eq!(pace.delay(1, 1_000_000), 0.5);
}

#[test]
fn the_interval_follows_latency_within_its_limits() {
    let smoothing = Smoothing {
        shortest: 0.001,
        longest: 0.02,
        latency_fraction: 0.1,
        weight: 0.1,
    };
    assert_eq!(smoothing.interval(0.001, 0.0), 0.001);
    assert_eq!(smoothing.interval(0.02, 100.0), 0.02);
    let settled = (0..500).fold(0.001, |interval, _| smoothing.interval(interval, 0.1));
    assert!((settled - 0.01).abs() < 1e-9);
}
