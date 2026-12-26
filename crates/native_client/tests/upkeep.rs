use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_bench::{bench::Bench, dice::Dice};
use crustacean_core::error::ErrorCode;
use crustacean_native_client::{
    caches::{Border, Cached, Following, Mark, Relabeling, follow, relabel},
    greeting::{Coordinator, Greeting, News, greet},
    quarantine::{Quarantine, Suspect, quarantine},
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

const CONFLICT: Fault = Fault::genuine(ErrorCode::NOT_COMMITTED);

type Answers = Rc<RefCell<VecDeque<Result<(), Fault>>>>;

fn answers(outcomes: impl IntoIterator<Item = Result<(), Fault>>) -> Answers {
    Rc::new(RefCell::new(outcomes.into_iter().collect()))
}

fn next(answers: &Answers) -> Operation<()> {
    match answers.borrow_mut().pop_front() {
        Some(outcome) => ready(outcome).boxed_local(),
        None => pending().boxed_local(),
    }
}

#[derive(Clone)]
struct Keeper {
    bench: Bench,
    told: Rc<RefCell<Vec<String>>>,
    signals: Answers,
    work: Answers,
    recovered: Result<(), Fault>,
    news: News,
    resolutions: Rc<Cell<usize>>,
}

impl Keeper {
    fn new(signals: Answers, work: Answers) -> Self {
        Self {
            bench: Bench::new(Dice::seeded(1)),
            told: Rc::default(),
            signals,
            work,
            recovered: Ok(()),
            news: News::Protocol,
            resolutions: Rc::default(),
        }
    }

    fn tell(&self, step: impl Into<String>) {
        self.told.borrow_mut().push(step.into());
    }

    fn told(&self) -> String {
        self.told.borrow().join(" ")
    }

    fn recovery(&self) -> Operation<()> {
        self.tell("again");
        ready(self.recovered).boxed_local()
    }
}

impl Hosted for Keeper {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.bench
    }
}

impl Relabeling for Keeper {
    fn let_go(&self) {
        self.tell("rest");
    }

    fn triggered(&self) -> Operation<()> {
        next(&self.signals)
    }

    fn renew(&self) {}

    fn read(&self) -> Operation<()> {
        next(&self.work)
    }

    fn borders(&self) -> Vec<Border> {
        [("a", Mark::Cached), ("b", Mark::Uncached)]
            .map(|(key, mark)| Border {
                key: Bytes::from(key),
                mark,
            })
            .to_vec()
    }

    fn relabel(&self, cached: &Cached) {
        self.tell(format!("{:?}..{:?}", cached.begin, cached.end));
    }

    fn forget_servers(&self) {}

    fn recover(&self, _fault: Fault) -> Operation<()> {
        self.recovery()
    }

    fn complain(&self, _fault: Fault) {
        self.tell("complain");
    }
}

#[test]
fn cached_ranges_are_relabeled_after_every_trigger() {
    let keeper = Keeper::new(answers([Ok(()), Ok(())]), answers([Err(CONFLICT), Ok(())]));
    let work = Eventual::launch(relabel(keeper.clone()));
    keeper.bench.run_for(60.0);
    assert_eq!(work.outcome(), None);
    assert_eq!(keeper.told(), "rest again rest b\"a\"..b\"b\" rest");
}

#[test]
fn a_relabeling_that_cannot_recover_complains() {
    let keeper = Keeper {
        recovered: Err(CONFLICT),
        ..Keeper::new(answers([Ok(())]), answers([Err(CONFLICT)]))
    };
    let work = Eventual::launch(relabel(keeper.clone()));
    keeper.bench.run_for(60.0);
    assert_eq!(work.outcome(), Some(&Err(CONFLICT)));
    assert_eq!(keeper.told(), "rest again complain");
}

impl Following for Keeper {
    fn triggered(&self) -> Operation<()> {
        next(&self.signals)
    }

    fn refresh(&self) -> Operation<()> {
        ready(Ok(())).boxed_local()
    }

    fn adopt(&self) -> Operation<()> {
        self.tell("adopt");
        next(&self.work)
    }

    fn relax(&self) {
        self.tell("relax");
    }

    fn recover(&self, _fault: Fault) -> Operation<()> {
        self.recovery()
    }

    fn back_off(&self) -> Operation<()> {
        self.tell("back off");
        ready(Ok(())).boxed_local()
    }

    fn complain(&self, _fault: Fault) {
        self.tell("complain");
    }
}

#[test]
fn cache_servers_are_followed_from_the_first_trigger() {
    let keeper = Keeper::new(answers([]), answers([]));
    let _work = Eventual::launch(follow(keeper.clone()));
    keeper.bench.run_for(60.0);
    assert_eq!(keeper.told(), "");

    let keeper = Keeper::new(answers([Ok(())]), answers([Err(CONFLICT), Ok(())]));
    let _work = Eventual::launch(follow(keeper.clone()));
    keeper.bench.run_for(60.0);
    assert_eq!(keeper.told(), "adopt again back off adopt relax adopt");
}

impl Quarantine for Keeper {
    fn hear(&self) -> Operation<()> {
        next(&self.signals)
    }

    fn suspect(&self) -> Suspect {
        Suspect::Known
    }

    fn begin(&self) {
        self.tell("begin");
    }

    fn write(&self) {
        self.tell("write");
    }

    fn commit(&self) -> Operation<()> {
        next(&self.work)
    }

    fn recover(&self, _fault: Fault) -> Operation<()> {
        self.recovery()
    }

    fn give_up(&self) {
        self.tell("give up");
    }

    fn let_go(&self) {
        self.tell("let go");
    }
}

#[test]
fn twins_are_quarantined_with_eleven_attempts() {
    let keeper = Keeper::new(answers([Ok(())]), answers([Err(CONFLICT), Ok(())]));
    let _work = Eventual::launch(quarantine(keeper.clone()));
    keeper.bench.run_for(60.0);
    assert_eq!(keeper.told(), "begin write again write let go");

    let keeper = Keeper::new(answers([Ok(())]), answers([Err(CONFLICT); 20]));
    let _work = Eventual::launch(quarantine(keeper.clone()));
    keeper.bench.run_for(60.0);
    assert_eq!(keeper.told().matches("write").count(), 11);
    assert!(keeper.told().ends_with("write again give up let go"));
}

impl Greeting for Keeper {
    fn coordinator(&self) -> Coordinator {
        self.resolutions.set(self.resolutions.get() + 1);
        match self.resolutions.get() {
            1 => Coordinator::Unknown,
            _ => Coordinator::Known,
        }
    }

    fn changed(&self) -> Operation<()> {
        next(&self.signals)
    }

    fn resolve(&self) -> Option<Operation<()>> {
        None
    }

    fn connect(&self) {
        self.tell("connect");
    }

    fn answered(&self) -> Operation<()> {
        pending().boxed_local()
    }

    fn answer(&self) -> News {
        News::Nothing
    }

    fn packet_seen(&self) -> Operation<()> {
        next(&self.work)
    }

    fn packet(&self) -> News {
        self.tell("packet");
        self.news
    }
}

#[test]
fn a_cluster_is_greeted_again_when_its_coordinator_changes() {
    let keeper = Keeper::new(answers([Ok(()), Ok(())]), answers([Ok(())]));
    let work = Eventual::launch(greet(keeper.clone()));
    assert_eq!(work.outcome(), Some(&Ok(())));
    assert_eq!(keeper.told(), "connect connect packet");
}

#[test]
fn an_empty_packet_connects_again() {
    let keeper = Keeper {
        news: News::Nothing,
        ..Keeper::new(answers([Ok(())]), answers([Ok(())]))
    };
    let work = Eventual::launch(greet(keeper.clone()));
    assert_eq!(work.outcome(), None);
    assert_eq!(keeper.told(), "connect packet connect");
}
