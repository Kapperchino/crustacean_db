mod bench;

use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    rc::Rc,
};

use bench::Bench;
use crustacean_core::version::Version;
use crustacean_log_system::{
    durability::Durable,
    ending::Recovery,
    epoch_end::{Archive, Delivery, Heritage, Resolve, end_epoch},
};
use crustacean_runtime::{
    eventual::{Eventual, Settler},
    fault::Fault,
    host::Operation,
};
use futures::FutureExt;

#[derive(Clone, Debug, PartialEq, Eq)]
enum Deed {
    Found,
    Survive,
    Open,
    FallBack(usize),
    Survey(Option<Version>),
    Compose(Recovery),
    Settle,
    Inform(usize),
    Publish,
}

#[derive(Clone)]
struct Vault {
    bench: Bench,
    heritage: Heritage,
    resolve: Rc<Cell<Resolve>>,
    survives: bool,
    delivery: Delivery,
    generations: Rc<RefCell<Vec<Option<Durable>>>>,
    surveys: Rc<RefCell<VecDeque<Vec<Durable>>>>,
    signal: Rc<RefCell<Settler<()>>>,
    deeds: Rc<RefCell<Vec<Deed>>>,
}

fn durable(end: i64, known: i64) -> Durable {
    Durable {
        end: Version(end),
        known_committed: Version(known),
    }
}

impl Vault {
    fn holding(surveys: &[&[Durable]]) -> Self {
        let surveys = surveys.iter().map(|sets| sets.to_vec());
        Self {
            bench: Bench::default(),
            heritage: Heritage::Logs,
            resolve: Rc::new(Cell::new(Resolve::Ordinary)),
            survives: true,
            delivery: Delivery::ToEveryLog,
            generations: Rc::default(),
            surveys: Rc::new(RefCell::new(surveys.collect())),
            signal: Rc::default(),
            deeds: Rc::default(),
        }
    }

    fn note(&self, deed: Deed) {
        self.deeds.borrow_mut().push(deed);
    }

    fn start(&self) -> Eventual<()> {
        Eventual::launch(end_epoch(self.clone()))
    }

    fn stir(&self) {
        let signal = self.signal.take();
        signal.settle(Ok(()));
    }

    fn deeds(&self) -> Vec<Deed> {
        self.deeds.take()
    }
}

impl Archive for Vault {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.bench
    }

    fn heritage(&self) -> Heritage {
        self.heritage
    }

    fn found(&self) {
        self.note(Deed::Found);
    }

    fn resolve(&self) -> Resolve {
        self.resolve.get()
    }

    fn survive(&self) {
        self.note(Deed::Survive);
        if !self.survives {
            self.resolve.set(Resolve::Ordinary);
        }
    }

    fn open(&self) {
        self.note(Deed::Open);
    }

    fn lock_older_generations(&self) -> Result<usize, Fault> {
        Ok(self.generations.borrow().len())
    }

    fn durable(&self, generation: usize) -> Option<Durable> {
        self.generations.borrow()[generation]
    }

    fn durable_change(&self, _generation: usize) -> Operation<()> {
        self.news()
    }

    fn fall_back(&self, generation: usize) -> Result<(), Fault> {
        self.note(Deed::FallBack(generation));
        Ok(())
    }

    fn survey(&self, end: Option<Version>) -> Vec<Durable> {
        self.note(Deed::Survey(end));
        self.surveys.borrow_mut().pop_front().unwrap_or_default()
    }

    fn news(&self) -> Operation<()> {
        self.signal.borrow().eventual().into_future().boxed_local()
    }

    fn delivery(&self) -> Delivery {
        self.delivery
    }

    fn compose(&self, recovery: Recovery) {
        self.note(Deed::Compose(recovery));
    }

    fn settle_recovery_version(&self, recovery: Recovery) -> Result<Version, Fault> {
        self.note(Deed::Settle);
        Ok(Version(recovery.recover_at.0 + 1))
    }

    fn informed_logs(&self) -> usize {
        2
    }

    fn inform(&self, log: usize) -> Operation<()> {
        self.note(Deed::Inform(log));
        futures::future::ready(Ok(())).boxed_local()
    }

    fn publish(&self) {
        self.note(Deed::Publish);
    }
}

fn recovery(recover_at: i64, known: i64, everywhere: i64) -> Recovery {
    Recovery {
        recover_at: Version(recover_at),
        known_committed: Version(known),
        known_committed_everywhere: Version(everywhere),
    }
}

#[test]
fn a_new_database_gets_an_empty_log_system_and_waits() {
    let vault = Vault {
        heritage: Heritage::Nothing,
        ..Vault::holding(&[])
    };
    let ending = vault.start();
    assert!(!ending.is_settled());
    assert_eq!(vault.deeds(), [Deed::Found]);
}

#[test]
fn each_earlier_end_is_published_and_a_later_one_is_not() {
    let vault = Vault::holding(&[
        &[],
        &[durable(90, 70), durable(80, 60)],
        &[durable(95, 70)],
        &[durable(50, 40)],
    ]);
    let ending = vault.start();
    (0..3).for_each(|_| vault.stir());
    assert!(!ending.is_settled());
    let (first, second) = (recovery(80, 70, 60), recovery(50, 50, 40));
    let expected = [
        Deed::Open,
        Deed::Survey(None),
        Deed::Survey(None),
        Deed::Compose(first),
        Deed::Publish,
        Deed::Survey(Some(Version(80))),
        Deed::Survey(Some(Version(80))),
        Deed::Compose(second),
        Deed::Publish,
    ];
    assert_eq!(vault.deeds(), expected);
    assert_eq!(vault.bench.kinds(), ["FinalRecoveryVersionInfo"; 2]);
}

#[test]
fn concerned_logs_learn_the_recovery_version_before_it_is_published() {
    let vault = Vault {
        delivery: Delivery::ToConcernedLogs,
        ..Vault::holding(&[&[durable(80, 70)]])
    };
    let _ending = vault.start();
    let expected = [
        Deed::Compose(recovery(80, 70, 70)),
        Deed::Settle,
        Deed::Inform(0),
        Deed::Inform(1),
        Deed::Publish,
    ];
    assert_eq!(vault.deeds()[2..], expected);
    let events = ["FinalRecoveryVersionInfo", "RecoveryVersionInfo"];
    assert_eq!(vault.bench.kinds(), events);
}

fn forced(generations: &[Option<Durable>]) -> Vault {
    let vault = Vault::holding(&[]);
    vault.resolve.set(Resolve::Forced);
    vault.generations.replace(generations.to_vec());
    vault
}

#[test]
fn a_forced_recovery_falls_back_to_the_generation_that_reaches_furthest() {
    let vault = forced(&[Some(durable(50, 1)), None, Some(durable(70, 1))]);
    let _ending = vault.start();
    assert_eq!(vault.deeds(), [Deed::Survive, Deed::Open]);
    vault.generations.borrow_mut()[1] = Some(durable(70, 1));
    vault.stir();
    assert_eq!(vault.deeds(), [Deed::FallBack(1), Deed::Survey(None)]);
    assert_eq!(vault.bench.kinds(), ["HigherRecoveryVersion"; 2]);
}

#[test]
fn a_forced_recovery_keeps_the_current_generation_when_nothing_is_further() {
    let vault = forced(&[Some(durable(50, 1)), Some(durable(50, 1))]);
    let _ending = vault.start();
    assert_eq!(
        vault.deeds(),
        [Deed::Survive, Deed::Open, Deed::Survey(None)]
    );
}

#[test]
fn a_recovery_without_a_surviving_region_is_no_longer_forced() {
    let vault = Vault {
        survives: false,
        ..forced(&[Some(durable(50, 1)), Some(durable(90, 1))])
    };
    let _ending = vault.start();
    assert_eq!(
        vault.deeds(),
        [Deed::Survive, Deed::Open, Deed::Survey(None)]
    );
}
