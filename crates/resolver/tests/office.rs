use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_bench::{bench::Bench, dice::Dice};
use crustacean_commit_proxy::{assembly::Place, restoration::StatePart, world::Row};
use crustacean_core::error::ErrorCode;
use crustacean_resolver::office::{Call, Readiness, ResolverOffice, Standing, hold_office};
use crustacean_runtime::{fault::Fault, host::Operation, trigger::Trigger};
use futures::{
    FutureExt,
    future::{LocalBoxFuture, pending, ready},
};

#[derive(Clone)]
struct Part(i64, Place);

impl StatePart for Part {
    fn sequence(&self) -> i64 {
        self.0
    }
    fn place(&self) -> Place {
        self.1
    }
}

struct Building {
    journal: RefCell<Vec<String>>,
    news: Trigger,
    readiness: Cell<Readiness>,
    standing: Cell<Standing>,
    failure: RefCell<Option<Fault>>,
    parts: RefCell<VecDeque<Part>>,
    pages: RefCell<VecDeque<Vec<Row>>>,
}

impl Default for Building {
    fn default() -> Self {
        Self {
            journal: RefCell::default(),
            news: Trigger::default(),
            readiness: Cell::new(Readiness::Waiting),
            standing: Cell::new(Standing::Serving),
            failure: RefCell::default(),
            parts: RefCell::default(),
            pages: RefCell::default(),
        }
    }
}

impl Building {
    fn note(&self, note: impl Into<String>) {
        self.journal.borrow_mut().push(note.into());
    }
}

struct Office {
    host: Bench,
    building: Rc<Building>,
}

impl ResolverOffice for Office {
    type Host = Bench;
    type Part = Part;

    fn host(&self) -> &Bench {
        &self.host
    }
    fn enter(&self) {
        self.building.note("enter");
    }
    fn leave(&self) {
        self.building.note("leave");
    }
    fn readiness(&self) -> Readiness {
        self.building.readiness.get()
    }
    fn news(&self) -> Operation<()> {
        self.building.news.next().boxed_local()
    }
    fn open(&self) -> Result<Option<Operation<()>>, Fault> {
        self.building.note("open");
        Ok(Some(ready(Ok(())).boxed_local()))
    }
    fn chain_logs(&self) {
        self.building.note("chain logs");
    }
    fn resolve(&self) {
        self.building.note("resolve");
    }
    fn listen(&self, call: Call) -> Operation<()> {
        match call {
            Call::Work => pending().boxed_local(),
            Call::Failure => match self.building.failure.take() {
                None => pending().boxed_local(),
                Some(fault) => ready(Err(fault)).boxed_local(),
            },
            Call::State => match self.building.parts.borrow().is_empty() {
                true => pending().boxed_local(),
                false => ready(Ok(())).boxed_local(),
            },
        }
    }
    fn part(&self) -> Result<Part, Fault> {
        Ok(self.building.parts.borrow_mut().pop_front().unwrap())
    }
    fn employ(&self, work: Operation<()>) {
        assert_eq!(work.now_or_never(), Some(Ok(())));
    }
    fn standing(&self) -> Standing {
        self.building.standing.get()
    }
    fn report_end(&self, fault: &Fault) {
        self.building.note(format!("end {}", fault.code.0));
    }
    fn keep(&self, Part(sequence, _): &Part) {
        self.building.note(format!("keep {sequence}"));
    }
    fn system_ciphers(&self) -> Option<Operation<()>> {
        None
    }
    fn rows_from(&self, _: &[u8]) -> Vec<Row> {
        let page = self.building.pages.borrow_mut().pop_front();
        page.unwrap_or_default()
    }
    fn restore(&self, rows: &[Row]) -> Result<(), Fault> {
        let keys = rows.iter().map(|row| String::from_utf8_lossy(&row.key));
        let keys: Vec<_> = keys.collect();
        self.building.note(format!("restore {}", keys.join(" ")));
        Ok(())
    }
    fn finish_restoring(&self) {
        self.building.note("restored");
    }
    fn pass_on(&self, Part(sequence, _): Part) {
        self.building.note(format!("pass on {sequence}"));
    }
}

type Life = LocalBoxFuture<'static, Result<(), Fault>>;

fn begin(building: &Rc<Building>) -> Life {
    let office = Office {
        host: Bench::new(Dice::seeded(1)),
        building: building.clone(),
    };
    let mut life = hold_office(office).boxed_local();
    assert!((&mut life).now_or_never().is_none());
    life
}

fn row(key: &'static str) -> Row {
    Row {
        key: Bytes::from(key),
        value: Bytes::new(),
    }
}

#[test]
fn a_resolver_opens_once_its_recovery_is_under_way() {
    let building = Rc::<Building>::default();
    let mut life = begin(&building);
    building.news.fire();
    assert!((&mut life).now_or_never().is_none());
    assert_eq!(building.journal.take(), ["enter"]);
    building.readiness.set(Readiness::Ready);
    building.news.fire();
    assert!((&mut life).now_or_never().is_none());
    assert_eq!(building.journal.take(), ["open", "chain logs", "resolve"]);
}

#[test]
fn the_state_is_restored_once_every_part_has_arrived() {
    let building = Rc::<Building>::default();
    building.readiness.set(Readiness::Ready);
    building.parts.borrow_mut().extend([
        Part(1, Place::Last),
        Part(1, Place::Last),
        Part(0, Place::Within),
    ]);
    building
        .pages
        .borrow_mut()
        .extend([vec![row("b"), row("c")], vec![row("d")]]);
    let _life = begin(&building);
    let expected = [
        "enter",
        "open",
        "chain logs",
        "resolve",
        "keep 1",
        "pass on 1",
        "pass on 1",
        "keep 0",
        "restore b c",
        "restore d",
        "restored",
        "pass on 0",
    ];
    assert_eq!(building.journal.take(), expected);
}

#[test]
fn a_removed_resolver_reports_before_it_leaves() {
    let building = Rc::<Building>::default();
    building.standing.set(Standing::Removed);
    let office = Office {
        host: Bench::new(Dice::seeded(1)),
        building: building.clone(),
    };
    assert_eq!(hold_office(office).now_or_never(), Some(Ok(())));
    assert_eq!(building.journal.take(), ["enter", "end 1202", "leave"]);
}

#[test]
fn a_cancelled_resolver_reports_before_it_leaves() {
    let building = Rc::<Building>::default();
    drop(begin(&building));
    assert_eq!(building.journal.take(), ["enter", "end 1101", "leave"]);
}

#[test]
fn an_unexpected_failure_is_left_to_the_worker() {
    let building = Rc::<Building>::default();
    building.readiness.set(Readiness::Ready);
    let fault = Fault::genuine(ErrorCode::IO_ERROR);
    building.failure.replace(Some(fault));
    let office = Office {
        host: Bench::new(Dice::seeded(1)),
        building: building.clone(),
    };
    assert_eq!(hold_office(office).now_or_never(), Some(Err(fault)));
    assert_eq!(building.journal.take().last().unwrap(), "leave");
}
