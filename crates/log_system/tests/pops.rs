mod bench;
mod dice;

use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use bench::Bench;
use crustacean_core::{
    error::ErrorCode,
    tag::{Locality, Tag},
    version::Version,
};
use crustacean_log_system::{
    history::{Generation, History, LogFormat, LogSet, Reach, Status, Uid},
    pops::{Drain, Goal, Kind, Log, Pops},
};
use crustacean_runtime::{
    event::Severity,
    fault::Fault,
    host::{Host, Operation},
    promise::Promised,
};
use dice::Dice;
use futures::FutureExt;

const LOGS: [Uid; 2] = [Uid([1, 0]), Uid([1, 1])];
const ROUTERS: [Uid; 1] = [Uid([2, 0])];
const OLD_ROUTERS: [Uid; 1] = [Uid([3, 0])];

#[derive(Clone)]
struct Shelf {
    log: Uid,
    answer: Rc<Cell<Option<Result<(), Fault>>>>,
    popped: Rc<RefCell<Vec<Goal>>>,
}

impl Shelf {
    fn holding(log: Uid) -> Self {
        Self {
            log,
            answer: Rc::new(Cell::new(Some(Ok(())))),
            popped: Rc::default(),
        }
    }
}

impl Log for Shelf {
    fn id(&self) -> Uid {
        self.log
    }

    fn pop(&self, _tag: Tag, goal: Goal) -> Option<Operation<()>> {
        self.answer.get().map(|answer| {
            self.popped.borrow_mut().push(goal);
            Promised::settled(answer).boxed_local()
        })
    }
}

fn set(locality: Locality, reach: Reach, start: i64) -> LogSet<'static> {
    LogSet {
        locality,
        reach,
        start: Version(start),
        format: LogFormat(6),
        placement: None,
        servers: &LOGS,
        routers: &[],
        backups: &[],
    }
}

fn history() -> History<'static> {
    let remote = |routers, start| LogSet {
        routers,
        servers: &[],
        ..set(Locality(1), Reach::Remote, start)
    };
    History {
        sets: vec![set(Locality(0), Reach::Local, 100), remote(&ROUTERS, 100)],
        transaction_state_tags: 1,
        old: vec![Generation {
            sets: vec![set(Locality(0), Reach::Local, 50), remote(&OLD_ROUTERS, 50)],
            end: Version(100),
            router_tags: 1,
            transaction_state_tags: 1,
        }],
        status: Status::Running,
        recover_at: None,
        recovered_at: None,
    }
}

fn goal(up_to: i64) -> Goal {
    Goal {
        up_to: Version(up_to),
        known_committed: Version(up_to - 1),
    }
}

fn storage_tag() -> Tag {
    Tag {
        locality: Locality(0),
        id: 7,
    }
}

fn router_tag() -> Tag {
    Tag {
        locality: Locality::REMOTE_LOG,
        id: 0,
    }
}

fn run(pops: &Rc<Pops>, bench: &Bench, shelf: &Shelf, tag: Tag, kind: Kind) {
    let drain = pops
        .clone()
        .drain(bench.clone(), shelf.clone(), tag, kind, 0.0);
    bench.spawn(
        drain
            .map(|drained| drained.expect("nothing cancels it"))
            .boxed_local(),
    );
}

#[test]
fn a_tag_has_one_drain_per_log_and_it_reaches_the_newest_goal() {
    (0..500).for_each(|seed| {
        let mut dice = Dice::seeded(seed);
        let (pops, bench, history) = (Rc::<Pops>::default(), Bench::default(), history());
        let shelves = LOGS.map(Shelf::holding);
        let newest = (0..12)
            .map(|_| {
                let up_to = 1 + dice.below(200) as i64;
                let tag = storage_tag();
                pops.request(&history, tag, goal(up_to), Locality::INVALID)
                    .iter()
                    .for_each(|drain| {
                        run(&pops, &bench, &shelves[drain.worker], tag, drain.kind);
                    });
                let waiting = (0..dice.below(3)).map(|_| bench.pass_time());
                assert!(waiting.max().unwrap_or(0) <= LOGS.len(), "seed {seed}");
                up_to
            })
            .max();
        (0..3).for_each(|_| {
            bench.pass_time();
        });
        shelves.iter().for_each(|shelf| {
            let popped = shelf.popped.borrow();
            let farthest = popped.iter().map(|goal| goal.up_to.0).max();
            assert_eq!(farthest, newest, "seed {seed}");
            let mut asked = popped.iter().map(|popped| (*popped, goal(popped.up_to.0)));
            assert!(asked.all(|(sent, asked)| sent == asked), "seed {seed}");
        });
        assert_eq!(bench.pass_time(), 0, "seed {seed}");
    });
}

#[test]
fn a_failed_pop_is_not_repeated() {
    let (pops, bench, history) = (Rc::<Pops>::default(), Bench::default(), history());
    let shelf = Shelf::holding(LOGS[0]);
    let failures = [
        (ErrorCode(1100), Severity::Info),
        (ErrorCode::IO_ERROR, Severity::Error),
    ];
    failures
        .iter()
        .zip([1, 2])
        .for_each(|((code, severity), id)| {
            let tag = Tag {
                id,
                ..storage_tag()
            };
            shelf.answer.set(Some(Err(Fault::genuine(*code))));
            let request = |up_to| pops.request(&history, tag, goal(up_to), Locality::INVALID);
            assert_eq!(request(10).len(), 2);
            run(&pops, &bench, &shelf, tag, Kind::Server);
            bench.pass_time();
            let events = bench.events.take();
            assert_eq!(events.len(), 1);
            assert_eq!(
                (events[0].kind, events[0].severity),
                (c"LogPopError", *severity)
            );
            assert_eq!(request(20), []);
        });
}

#[test]
fn a_cancelled_pop_cancels_its_drain_without_a_report() {
    let (pops, bench, history) = (Rc::<Pops>::default(), Bench::default(), history());
    let shelf = Shelf::holding(LOGS[0]);
    shelf.answer.set(Some(Err(Fault::CANCELLED)));
    let request = |up_to| pops.request(&history, storage_tag(), goal(up_to), Locality::INVALID);
    assert_eq!(request(10).len(), 2);
    let drain = pops
        .clone()
        .drain(bench.clone(), shelf, storage_tag(), Kind::Server, 0.0);
    let drained = Promised::launch(&bench, drain);
    bench.pass_time();
    assert_eq!(drained.outcome(), Some(Err(Fault::CANCELLED)));
    assert_eq!(bench.events.take().len(), 0);
    assert_eq!(request(20), []);
}

#[test]
fn an_emptied_generation_of_routers_is_left_alone() {
    let (pops, bench, history) = (Rc::<Pops>::default(), Bench::default(), history());
    let router = |generation| Drain {
        generation,
        set: 1,
        worker: 0,
        kind: Kind::Router,
    };
    let request = |up_to| pops.request(&history, router_tag(), goal(up_to), Locality(1));
    assert_eq!(request(40), []);
    assert_eq!(request(60), [router(1)]);
    assert_eq!(request(120), [router(0)]);
    let old = Shelf::holding(OLD_ROUTERS[0]);
    run(&pops, &bench, &old, router_tag(), Kind::Router);
    bench.pass_time();
    bench.pass_time();
    assert_eq!(*old.popped.borrow(), [goal(120)]);
    let current = Shelf::holding(ROUTERS[0]);
    run(&pops, &bench, &current, router_tag(), Kind::Router);
    bench.pass_time();
    bench.pass_time();
    assert_eq!(request(130), [router(0)], "the old generation is empty");
}

#[test]
fn a_shared_router_tag_is_popped_as_far_as_every_reader_has_read() {
    let pops = Pops::default();
    let readers = [Locality::LOG_ROUTER_MAPPED, Locality::BACKUP];
    let share = |reader: usize, up_to| {
        let tag = Tag {
            locality: readers[reader],
            id: 3,
        };
        pops.share(tag, Version(up_to), readers).0
    };
    assert_eq!(share(0, 100), 0);
    assert_eq!(share(1, 50), 50);
    assert_eq!(share(1, 150), 100);
    assert_eq!(share(0, 90), 100);
    assert_eq!(share(0, 170), 150);
}
