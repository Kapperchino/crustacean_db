use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    rc::Rc,
};

use crustacean_core::error::ErrorCode;
use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_storage_server::range_reading::{
    Coverage, Extent, GranuleReading, Method, RangeReading, read_granules, read_range,
};
use futures::{
    FutureExt,
    executor::block_on,
    future::{pending, ready},
};

const TOO_OLD: Fault = Fault::genuine(ErrorCode::TRANSACTION_TOO_OLD);

type Notes = Rc<RefCell<Vec<String>>>;

fn answered(answer: Result<(), Fault>) -> Operation<()> {
    ready(answer).boxed_local()
}

struct Pages {
    notes: Notes,
    method: Method,
    pages: RefCell<VecDeque<Result<Extent, Fault>>>,
    current: Cell<Extent>,
}

impl Pages {
    fn new(method: Method, pages: impl IntoIterator<Item = Result<Extent, Fault>>) -> Self {
        Self {
            notes: Notes::default(),
            method,
            pages: RefCell::new(pages.into_iter().collect()),
            current: Cell::new(Extent::Part),
        }
    }

    fn note(&self, note: impl Into<String>) {
        self.notes.borrow_mut().push(note.into());
    }
}

impl RangeReading for Pages {
    fn method(&self) -> Method {
        self.method
    }
    fn stream(&self) -> Operation<()> {
        self.note("stream");
        answered(Ok(()))
    }
    fn read(&self) -> Operation<()> {
        let page = self.pages.borrow_mut().pop_front().unwrap();
        answered(page.map(|extent| self.current.set(extent)))
    }
    fn send(&self) -> Extent {
        self.note("send");
        self.current.get()
    }
    fn finish(&self) {
        self.note("finish");
    }
    fn fail(&self, fault: &Fault) {
        self.note(format!("fail {}", fault.code.0));
    }
}

fn read(pages: Pages) -> (Result<(), Fault>, Vec<String>) {
    let notes = pages.notes.clone();
    let outcome = block_on(read_range(pages));
    (outcome, notes.take())
}

#[test]
fn pages_are_sent_until_the_range_is_read() {
    let pages = Pages::new(Method::Paged, [Ok(Extent::Part), Ok(Extent::Rest)]);
    let (outcome, notes) = read(pages);
    assert_eq!(outcome, Ok(()));
    assert_eq!(notes, ["send", "send", "finish"]);
}

#[test]
fn a_stream_ends_by_itself() {
    let (outcome, notes) = read(Pages::new(Method::Streamed, []));
    assert_eq!((outcome, notes), (Ok(()), vec!["stream".to_owned()]));
}

#[test]
fn a_failed_page_fails_the_reader_and_whoever_listens() {
    let (outcome, notes) = read(Pages::new(Method::Paged, [Ok(Extent::Part), Err(TOO_OLD)]));
    assert_eq!(outcome, Err(TOO_OLD));
    assert_eq!(notes, ["send", "fail 1007"]);
    let (outcome, notes) = read(Pages::new(Method::Paged, [Err(Fault::CANCELLED)]));
    assert_eq!((outcome, notes), (Err(Fault::CANCELLED), vec![]));
}

struct Granules {
    notes: Notes,
    failures: Cell<u32>,
    listed: usize,
    coverage: Coverage,
    reads: fn() -> Operation<()>,
}

impl Granules {
    fn new(failures: u32) -> Self {
        Self {
            notes: Notes::default(),
            failures: Cell::new(failures),
            listed: 2,
            coverage: Coverage::Everything,
            reads: || answered(Ok(())),
        }
    }

    fn note(&self, note: impl Into<String>) {
        self.notes.borrow_mut().push(note.into());
    }
}

impl GranuleReading for Granules {
    fn list(&self) -> Operation<()> {
        self.note("list");
        let left = self.failures.get();
        self.failures.set(left.saturating_sub(1));
        answered(match left {
            0 => Ok(()),
            _ => Err(TOO_OLD),
        })
    }
    fn listed(&self) -> usize {
        self.listed
    }
    fn recover(&self, _: &Fault) -> Operation<()> {
        answered(Ok(()))
    }
    fn coverage(&self) -> Coverage {
        self.coverage
    }
    fn read(&self, _: usize) -> Operation<()> {
        (self.reads)()
    }
    fn send(&self, granule: usize, extent: Extent) -> Result<(), Fault> {
        self.note(format!("send {granule} {extent:?}"));
        Ok(())
    }
    fn finish(&self) {
        self.note("finish");
    }
    fn fail(&self, fault: &Fault) {
        self.note(format!("fail {}", fault.code.0));
    }
}

fn import(granules: Granules) -> Vec<String> {
    let notes = granules.notes.clone();
    assert_eq!(block_on(read_granules(granules)), Ok(()));
    notes.take()
}

#[test]
fn granules_are_sent_in_order_and_the_last_one_ends_the_range() {
    let notes = import(Granules::new(1));
    let expected = ["list", "list", "send 0 Part", "send 1 Rest", "finish"];
    assert_eq!(notes, expected);
}

#[test]
fn listing_granules_is_tried_eleven_times() {
    let notes = import(Granules::new(11));
    assert_eq!(notes.iter().filter(|note| *note == "list").count(), 11);
    assert_eq!(notes.last().unwrap(), "fail 1007");
    assert_eq!(import(Granules::new(10)).last().unwrap(), "finish");
}

#[test]
fn gaps_between_granules_are_a_failure() {
    let granules = Granules {
        coverage: Coverage::Gaps,
        ..Granules::new(0)
    };
    assert_eq!(import(granules), ["list", "fail 1064"]);
}

#[test]
fn whoever_listens_hears_of_a_cancelled_import() {
    let granules = Granules {
        reads: || pending().boxed_local(),
        ..Granules::new(0)
    };
    let notes = granules.notes.clone();
    let mut importing = read_granules(granules).boxed_local();
    assert!((&mut importing).now_or_never().is_none());
    drop(importing);
    assert_eq!(*notes.borrow(), ["list", "fail 1101"]);
}
