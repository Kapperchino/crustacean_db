use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use crustacean_commit_proxy::office::{
    BatchRule, Call, Era, Listing, Load, MemoryRule, Pipeline, ProxyOffice, Readiness, Roll,
    hold_office,
};
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{event::Severity, fault::Fault, host::Operation, trigger::Trigger};
use futures::{
    FutureExt,
    future::{pending, ready},
};

struct Building {
    journal: RefCell<Vec<String>>,
    news: Trigger,
    own_news: Trigger,
    era: Cell<Era>,
    load: Cell<Load>,
    pipeline: Cell<Pipeline>,
    waiting: Cell<Option<Call>>,
    failure: Cell<Option<Fault>>,
    roll: Cell<Roll>,
}

impl Default for Building {
    fn default() -> Self {
        Self {
            journal: RefCell::default(),
            news: Trigger::default(),
            own_news: Trigger::default(),
            era: Cell::new(Era::Accepting),
            load: Cell::new(Load::Empty),
            pipeline: Cell::new(Pipeline::Idle),
            waiting: Cell::default(),
            failure: Cell::default(),
            roll: Cell::new(Roll {
                listing: Listing::Listed,
                recruited: 5,
                published: 5,
                known: 5,
            }),
        }
    }
}

struct Office(Rc<Building>);

impl Office {
    fn note(&self, note: impl Into<String>) {
        self.0.journal.borrow_mut().push(note.into());
    }
}

impl ProxyOffice for Office {
    fn enter(&self) {
        self.note("enter");
    }
    fn leave(&self) {
        self.note("leave");
    }
    fn readiness(&self) -> Readiness {
        Readiness::Ready
    }
    fn own_news(&self) -> Operation<()> {
        self.0.own_news.next().boxed_local()
    }
    fn open(&self) -> Result<(), Fault> {
        self.note("open");
        Ok(())
    }
    fn recovered(&self) -> Operation<()> {
        ready(Ok(())).boxed_local()
    }
    fn begin_batching(&self) {
        self.note("batch");
    }
    fn listen(&self, call: Call) -> Operation<()> {
        match (call, self.0.failure.get(), self.0.waiting.get()) {
            (Call::Failure, Some(fault), _) => ready(Err(fault)).boxed_local(),
            (_, _, Some(waiting)) if waiting == call => {
                self.0.waiting.set(None);
                ready(Ok(())).boxed_local()
            }
            _ => pending().boxed_local(),
        }
    }
    fn follow_news(&self) {
        self.note("follow");
    }
    fn era(&self) -> Era {
        self.0.era.get()
    }
    fn adopt_log_system(&self) -> Result<(), Fault> {
        self.note("log system");
        Ok(())
    }
    fn adopt_latency_bands(&self) {
        self.note("bands");
    }
    fn load(&self) -> Load {
        self.0.load.get()
    }
    fn pipeline(&self) -> Pipeline {
        self.0.pipeline.get()
    }
    fn commit(&self) {
        self.note("commit");
    }
    fn skip_batch(&self) {
        self.note("skip");
    }
    fn take_snapshot(&self) {
        self.note("snapshot");
    }
    fn check_exclusion(&self) {
        self.note("exclusion");
    }
    fn receive_state(&self) {
        self.note("state");
    }
    fn roll(&self) -> Roll {
        self.0.roll.get()
    }
    fn adopt_news(&self) {
        self.note("adopt");
    }
    fn news(&self) -> Operation<()> {
        self.0.news.next().boxed_local()
    }
    fn report_end(&self, severity: Severity, fault: &Fault) {
        self.note(format!("end {severity:?} {}", fault.code.0));
    }
}

fn answers(call: Call, prepare: impl Fn(&Building)) -> Vec<String> {
    let building = Rc::<Building>::default();
    prepare(&building);
    building.waiting.set(Some(call));
    let mut life = hold_office(Office(building.clone())).boxed_local();
    assert!((&mut life).now_or_never().is_none());
    let journal = building.journal.take();
    assert_eq!(journal[..3], ["enter", "open", "batch"]);
    assert_eq!(journal.last().unwrap(), "adopt");
    journal[3..journal.len() - 1].to_vec()
}

#[test]
fn news_are_adopted_as_far_as_they_concern_the_proxy() {
    let heard = |era| answers(Call::News, |building| building.era.set(era));
    assert_eq!(heard(Era::Foreign), ["follow", "bands"]);
    assert_eq!(heard(Era::Recovering), ["follow", "log system", "bands"]);
}

#[test]
fn an_empty_batch_is_committed_only_while_nothing_else_is() {
    let batched = |load, era, pipeline| {
        answers(Call::Batch, |building| {
            building.load.set(load);
            building.era.set(era);
            building.pipeline.set(pipeline);
        })
    };
    let committing = Pipeline::Committing;
    assert_eq!(batched(Load::Filled, Era::Foreign, committing), ["commit"]);
    assert_eq!(
        batched(Load::Empty, Era::Accepting, Pipeline::Idle),
        ["commit"]
    );
    assert_eq!(batched(Load::Empty, Era::Accepting, committing), ["skip"]);
    assert_eq!(
        batched(Load::Empty, Era::Recovering, Pipeline::Idle),
        ["skip"]
    );
}

#[test]
fn a_proxy_hears_news_until_a_later_recovery_drops_it() {
    let building = Rc::<Building>::default();
    let mut life = hold_office(Office(building.clone())).boxed_local();
    let mut hear = |listing, published| {
        building.roll.set(Roll {
            listing,
            recruited: 5,
            published,
            known: 4,
        });
        building.journal.take();
        building.news.fire();
        ((&mut life).now_or_never(), building.journal.take())
    };
    hear(Listing::Missing, 3);
    assert_eq!(hear(Listing::Missing, 4), (None, vec!["adopt".into()]));
    assert_eq!(hear(Listing::Missing, 3), (None, vec![]));
    assert_eq!(hear(Listing::Listed, 5), (None, vec!["adopt".into()]));
    assert_eq!(hear(Listing::Missing, 4), (None, vec![]));
    let (ended, journal) = hear(Listing::Missing, 5);
    assert_eq!(ended, Some(Ok(())));
    assert_eq!(journal, ["end Info 1202", "leave"]);
}

#[test]
fn a_proxy_that_makes_no_progress_raises_an_alarm() {
    let ended = |code| {
        let building = Rc::<Building>::default();
        building.failure.set(Some(Fault::genuine(code)));
        let ended = hold_office(Office(building.clone())).now_or_never();
        (ended.unwrap(), building.journal.take()[3..].to_vec())
    };
    let stuck = ended(ErrorCode::FAILED_TO_PROGRESS);
    assert_eq!(
        stuck,
        (
            Ok(()),
            vec!["leave".into(), "adopt".into(), "end Alarm 1216".into()]
        )
    );
    let fault = Fault::genuine(ErrorCode::IO_ERROR);
    let (failed, journal) = ended(ErrorCode::IO_ERROR);
    assert_eq!((failed, journal.len()), (Err(fault), 3));
}

#[test]
fn batches_grow_with_the_proxies_and_stay_within_memory() {
    let rule = BatchRule {
        least: 100,
        most: 1000,
        base: 200.0,
        power: 0.5,
    };
    assert_eq!(
        [0, 1, 4, 900].map(|proxies| rule.bytes(proxies)),
        [100, 200, 400, 1000]
    );
    let memory = |server_limit| MemoryRule {
        hard_limit: 1000,
        server_limit,
        share: 0.5,
        scale: 10.0,
    };
    assert_eq!(
        [0, 1000, 90_000].map(|limit| memory(limit).limit()),
        [1000, 50, 1000]
    );
}
