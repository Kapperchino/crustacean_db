use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    rc::Rc,
};

use crustacean_bench::{bench::Bench, dice::Dice};
use crustacean_core::error::ErrorCode;
use crustacean_native_client::{
    rounds::{Generation, Lookout, Rounds, Saturation, Spell, busyness, look_out, patrol},
    transacting::{
        Charting, Costing, Effort, Retried, Vigil, chart, estimate, keep_vigil, persevere,
    },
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

const OLD: Fault = Fault::genuine(ErrorCode::TRANSACTION_TOO_OLD);
const BROKEN: Fault = Fault::genuine(ErrorCode::INTERNAL_ERROR);

type Script = Rc<RefCell<VecDeque<Option<Result<(), Fault>>>>>;

#[derive(Clone)]
struct Story {
    bench: Bench,
    script: Script,
    generation: Generation,
    doubt: f64,
    efforts: Rc<[Effort]>,
    concluded: Rc<Cell<Result<(), Fault>>>,
    told: Rc<RefCell<Vec<String>>>,
}

impl Story {
    fn new(script: impl IntoIterator<Item = Option<Result<(), Fault>>>) -> Self {
        Self {
            bench: Bench::new(Dice::seeded(1)),
            script: Rc::new(RefCell::new(script.into_iter().collect())),
            generation: Generation::Same,
            doubt: 0.0,
            efforts: Rc::from([]),
            concluded: Rc::new(Cell::new(Ok(()))),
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

    fn next(&self) -> Operation<()> {
        match self.script.borrow_mut().pop_front().flatten() {
            Some(outcome) => ready(outcome).boxed_local(),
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

impl Rounds for Story {
    fn log(&self, elapsed: f64) {
        self.tell(format!("{elapsed:.0}"));
    }
}

impl Lookout for Story {
    fn changed(&self) -> Operation<()> {
        self.next()
    }

    fn failed(&self) -> Operation<()> {
        pending().boxed_local()
    }

    fn generation(&self) -> Generation {
        self.generation
    }

    fn doubt(&self) -> f64 {
        self.doubt
    }

    fn probe(&self) {
        self.tell("probe");
    }

    fn adopt(&self) {
        self.tell("adopt");
    }
}

impl Retried for Story {
    fn begin(&self) {
        self.tell("begin");
    }

    fn prepare(&self) -> Result<(), Fault> {
        self.tell("prepare");
        Ok(())
    }

    fn read(&self) -> Operation<()> {
        self.done()
    }

    fn commit(&self) -> Operation<()> {
        self.next()
    }

    fn conclude(&self) -> Result<(), Fault> {
        self.tell("conclude");
        self.concluded.replace(Ok(()))
    }

    fn complain(&self, _fault: Fault) {
        self.tell("complain");
    }

    fn recover(&self, fault: Fault) -> Operation<()> {
        self.tell("recover");
        ready(match fault {
            OLD | BROKEN => Ok(()),
            fault => Err(fault),
        })
        .boxed_local()
    }
}

impl Vigil for Story {
    fn overwritten(&self) -> Operation<()> {
        self.next()
    }

    fn armed(&self) -> Operation<()> {
        self.next()
    }

    fn tenant(&self) -> Operation<()> {
        self.done()
    }

    fn fired(&self) -> Operation<()> {
        self.next()
    }

    fn cluster_changed(&self) -> Operation<()> {
        self.next()
    }

    fn restart(&self) {
        self.tell("restart");
    }

    fn let_go(&self) {
        self.tell("let go");
    }
}

impl Costing for Story {
    fn mutations(&self) -> usize {
        self.efforts.len()
    }

    fn effort(&self, place: usize) -> Effort {
        self.efforts[place]
    }

    fn count_write(&self, place: usize) {
        self.tell(format!("write{place}"));
    }

    fn begin_clear(&self, place: usize) {
        self.tell(format!("clear{place}"));
    }

    fn tenant(&self) -> Operation<()> {
        self.done()
    }

    fn weigh(&self) -> Operation<()> {
        self.done()
    }

    fn count_bytes(&self, place: usize) {
        self.tell(format!("bytes{place}"));
    }

    fn locate(&self) -> Operation<()> {
        self.done()
    }

    fn count_shards(&self, place: usize) {
        self.tell(format!("shards{place}"));
    }

    fn conclude(&self) {
        self.tell("conclude");
    }
}

impl Charting for Story {
    fn begin(&self) -> Result<(), Fault> {
        Ok(())
    }

    fn ask_tags(&self) -> Operation<()> {
        self.done()
    }

    fn ranges(&self) -> Result<usize, Fault> {
        Ok(2)
    }

    fn ask_shards(&self, place: usize) -> Operation<()> {
        self.tell(format!("ask{place}"));
        self.done()
    }

    fn note_shards(&self) -> Result<(), Fault> {
        self.tell("note");
        Ok(())
    }

    fn conclude(&self) -> Result<(), Fault> {
        self.concluded.get()
    }
}

#[test]
fn a_patrol_reports_the_time_since_the_last_round() {
    let story = Story::new([]);
    let work = Eventual::launch(patrol(story.clone(), 5.0));
    story.bench.run_for(16.0);
    assert_eq!(work.outcome(), None);
    assert_eq!(story.told(), "0 5 5");
}

#[test]
fn busyness_is_the_larger_of_share_and_burst() {
    let saturation = Saturation {
        start: 0.1,
        full: 0.5,
    };
    let of = |total, longest| busyness(1.0, Spell { total, longest }, saturation);
    assert_eq!(of(0.25, 0.05), 0.25);
    assert!((of(0.25, 0.3) - 0.5).abs() < 1e-9);
    assert_eq!(of(0.25, 0.9), 1.0);
    assert_eq!(of(3.0, 0.0), 1.0);
}

#[test]
fn an_inverted_saturation_ignores_bursts() {
    let spell = Spell {
        total: 0.2,
        longest: 9.0,
    };
    let inverted = Saturation {
        start: 0.5,
        full: 0.1,
    };
    let negative = Saturation {
        start: -1.0,
        full: 0.1,
    };
    assert_eq!(busyness(1.0, spell, inverted), 0.2);
    assert_eq!(busyness(1.0, spell, negative), 0.2);
}

#[test]
fn old_proxies_are_probed_only_after_a_recovery() {
    let sight = |generation, doubt| {
        let story = Story {
            generation,
            doubt,
            ..Story::new([Some(Ok(())), None])
        };
        let work = Eventual::launch(look_out(story.clone()));
        assert_eq!(work.outcome(), None);
        story.told()
    };
    assert_eq!(sight(Generation::Same, 1.0), "");
    assert_eq!(sight(Generation::Provisional, 1.0), "adopt");
    assert_eq!(sight(Generation::Recovered, 0.0), "adopt");
    assert_eq!(sight(Generation::Recovered, 1.0), "probe adopt");
}

#[test]
fn a_transaction_is_retried_until_it_commits() {
    let story = Story::new([Some(Err(OLD)), Some(Ok(()))]);
    let work = Eventual::launch(persevere(story.clone()));
    assert_eq!(work.outcome(), Some(&Ok(())));
    assert_eq!(
        story.told(),
        "begin prepare complain recover prepare conclude"
    );
}

#[test]
fn a_failed_conclusion_is_retried_too() {
    let story = Story::new([Some(Ok(())), Some(Ok(()))]);
    story.concluded.set(Err(BROKEN));
    let work = Eventual::launch(persevere(story.clone()));
    assert_eq!(work.outcome(), Some(&Ok(())));
    assert_eq!(
        story.told(),
        "begin prepare conclude complain recover prepare conclude"
    );
}

#[test]
fn a_watch_survives_a_switch_and_is_counted_down_once() {
    let story = Story::new([None, Some(Ok(())), None, Some(Ok(())), Some(Ok(())), None]);
    let work = Eventual::launch(keep_vigil(story.clone()));
    assert_eq!(work.outcome(), Some(&Ok(())));
    assert_eq!(story.told(), "restart let go");
}

#[test]
fn a_cancelled_watch_is_counted_down() {
    let story = Story::new([]);
    let work = Eventual::launch(keep_vigil(story.clone()));
    drop(work);
    assert_eq!(story.told(), "let go");
}

#[test]
fn every_mutation_is_weighed_by_its_effort() {
    let story = Story {
        efforts: Rc::from([
            Effort::Write,
            Effort::Free,
            Effort::ClearByBytes,
            Effort::ClearByShards,
        ]),
        ..Story::new([])
    };
    let work = Eventual::launch(estimate(story.clone()));
    assert_eq!(work.outcome(), Some(&Ok(())));
    assert_eq!(story.told(), "write0 clear2 bytes2 clear3 shards3 conclude");
}

#[test]
fn a_checkpoint_charts_every_range() {
    let story = Story::new([]);
    let work = Eventual::launch(chart(story.clone()));
    assert_eq!(work.outcome(), Some(&Ok(())));
    assert_eq!(story.told(), "ask0 note ask1 note");
}
