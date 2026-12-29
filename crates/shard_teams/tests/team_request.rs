use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    rc::Rc,
};

use crustacean_bench::{bench::Bench, dice::Dice};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
};
use crustacean_shard_teams::{
    team_request::{
        Catch, Demands, Outlook, Phase, Replicas, Search, Source, Stock, TeamDesk, find_team,
    },
    tracker::Answer,
};
use futures::{FutureExt, future::ready};

type Journal = Rc<RefCell<Vec<String>>>;

struct Desk {
    host: Bench,
    phase: Phase,
    stock: Stock,
    wanted: i32,
    gathered: Option<i32>,
    shortage: Cell<Option<f64>>,
    catches: RefCell<VecDeque<Catch>>,
    demands: Cell<Demands>,
    settling: Result<(), Fault>,
    journal: Journal,
}

impl Desk {
    fn new() -> Self {
        Self {
            host: Bench::new(Dice::seeded(1)),
            phase: Phase::Started,
            stock: Stock::Filled,
            wanted: 3,
            gathered: None,
            shortage: Cell::default(),
            catches: RefCell::new([Catch::Team].into()),
            demands: Cell::new(Demands::Usual),
            settling: Ok(()),
            journal: Journal::default(),
        }
    }

    fn note(&self, note: impl Into<String>) {
        self.journal.borrow_mut().push(note.into());
    }
}

impl TeamDesk for Desk {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.host
    }
    fn settle(&self) -> Operation<()> {
        self.note("settle");
        ready(self.settling).boxed_local()
    }
    fn phase(&self) -> Phase {
        self.phase
    }
    fn answer_unprepared(&self) {
        self.note("unprepared");
    }
    fn refresh_pivots(&self) {}
    fn source(&self) -> Source {
        Source::Found
    }
    fn stock(&self) -> Stock {
        self.stock
    }
    fn replicas(&self) -> Replicas {
        Replicas {
            wanted: self.wanted,
            usual: 3,
        }
    }
    fn gather(&self, _: i32) -> Option<i32> {
        self.gathered
    }
    fn first_shortage(&self, _: i32) -> Option<f64> {
        self.shortage.get()
    }
    fn keep_first_shortage(&self, _: i32, since: Option<f64>) {
        self.note(format!("shortage {}", since.is_some()));
    }
    fn patience(&self) -> f64 {
        10.0
    }
    fn mark_short(&self) {
        self.note("short");
    }
    fn give_large_team(&self, _: Source, replicas: i32) {
        self.note(format!("large {replicas}"));
    }
    fn search(&self) -> Search {
        Search {
            catch: self.catches.borrow_mut().pop_front().unwrap(),
            unmeasured: 0,
            overlong: 0,
        }
    }
    fn demands(&self) -> Demands {
        self.demands.get()
    }
    fn relent(&self) {
        self.demands.set(Demands::Usual);
        self.note("relent");
    }
    fn description(&self) -> String {
        String::new()
    }
    fn outlook(&self) -> Outlook {
        Outlook {
            healthy_teams: 0,
            cpu: 0.0,
            space: 0.0,
            heeds_queues: Answer::No,
        }
    }
    fn give_catch(&self, _: Source) {
        self.note("team");
    }
    fn give_nothing(&self, _: Source) {
        self.note("nothing");
    }
    fn refuse(&self, _: Fault) {
        self.note("refuse");
    }
}

fn found(desk: Desk) -> (Result<(), Fault>, Vec<String>) {
    let journal = desk.journal.clone();
    let result = find_team(desk).now_or_never().unwrap();
    (result, journal.take())
}

fn given(desk: Desk) -> Vec<String> {
    let (result, notes) = found(desk);
    assert_eq!(result, Ok(()));
    notes
}

#[test]
fn a_request_before_the_start_or_without_teams_is_answered_at_once() {
    let preparing = Desk {
        phase: Phase::Preparing,
        ..Desk::new()
    };
    assert_eq!(given(preparing), ["settle", "unprepared"]);
    let empty = Desk {
        stock: Stock::Empty,
        ..Desk::new()
    };
    assert_eq!(given(empty), ["settle", "nothing"]);
}

#[test]
fn a_strict_request_without_a_team_is_repeated_once_with_usual_demands() {
    assert_eq!(given(Desk::new()), ["settle", "team"]);
    let strict = Desk {
        demands: Cell::new(Demands::Strict),
        catches: RefCell::new([Catch::Nothing, Catch::Nothing].into()),
        ..Desk::new()
    };
    assert_eq!(given(strict), ["settle", "relent", "settle", "nothing"]);
}

fn large(gathered: Option<i32>, waited: Option<f64>) -> Vec<String> {
    let host = Bench::new(Dice::seeded(1));
    host.run_for(100.0);
    given(Desk {
        wanted: 5,
        gathered,
        shortage: Cell::new(waited.map(|waited| host.now() - waited)),
        host,
        ..Desk::new()
    })
}

#[test]
fn a_large_team_is_awaited_before_a_smaller_one_is_given() {
    assert_eq!(
        large(Some(5), None),
        ["settle", "shortage false", "large 5"]
    );
    assert_eq!(large(Some(4), None), ["settle", "shortage true", "nothing"]);
    assert_eq!(
        large(Some(4), Some(5.0)),
        ["settle", "shortage true", "nothing"]
    );
    assert_eq!(
        large(Some(4), Some(11.0)),
        ["settle", "shortage true", "short", "large 5"]
    );
    assert_eq!(
        large(None, Some(11.0)),
        ["settle", "shortage true", "short", "team"]
    );
}

#[test]
fn a_fault_is_told_to_the_requester() {
    let failing = Desk {
        settling: Err(Fault::CANCELLED),
        ..Desk::new()
    };
    let (result, notes) = found(failing);
    assert_eq!(result, Err(Fault::CANCELLED));
    assert_eq!(notes, ["settle", "refuse"]);
}
