#[path = "../../tenancy/tests/shelf/mod.rs"]
mod shelf;

use std::{cell::RefCell, rc::Rc};

use crustacean_core::error::ErrorCode;
use crustacean_native_client::{
    watch::Watched,
    watch_book::{Place, Request, WatchBook, Watcher},
};
use crustacean_runtime::{
    eventual::{Eventual, Settler},
    fault::Fault,
    host::Operation,
};
use futures::FutureExt;
use shelf::{Draft, Fate, Shelf, text};

#[derive(Clone, Default)]
struct Ear {
    asked: Rc<RefCell<Vec<Settler<i64>>>>,
    shelf: Shelf,
}

impl Watcher for Ear {
    type Transaction = Draft;

    fn listen(&self) -> Operation<i64> {
        let settler = Settler::default();
        let reply = settler.eventual();
        self.asked.borrow_mut().push(settler);
        async move { reply.await }.boxed_local()
    }
    fn compare(&self) -> Draft {
        self.shelf.draft(&Fate::default())
    }
    fn tenant_of(&self, _transaction: &Draft) -> i64 {
        -1
    }
}

impl Ear {
    fn questions(&self) -> usize {
        self.asked.borrow().len()
    }

    fn reply(&self, question: usize, reply: Result<i64, Fault>) {
        let settler = self.asked.borrow()[question].clone();
        settler.settle(reply);
    }
}

fn place() -> Place {
    Place {
        tenant: -1,
        key: text("k"),
    }
}

fn watch(book: &WatchBook<Ear>, ear: &Ear, value: &'static str, version: i64) -> Eventual<()> {
    let request = Request {
        place: place(),
        watched: Watched {
            value: Some(text(value)),
            version,
        },
        watcher: ear.clone(),
    };
    Eventual::launch(book.clone().watch(request))
}

fn outcome(watch: &Eventual<()>) -> Option<Result<(), ErrorCode>> {
    let outcome = watch.outcome().copied();
    outcome.map(|outcome| outcome.map_err(|fault| fault.code))
}

#[test]
fn watches_of_one_value_share_a_question() {
    let (book, ear) = (WatchBook::default(), Ear::default());
    let watches = [watch(&book, &ear, "a", 5), watch(&book, &ear, "a", 7)];
    assert_eq!((book.len(), ear.questions()), (1, 1));
    ear.reply(0, Ok(6));
    assert_eq!(ear.questions(), 2);
    assert_eq!(watches.each_ref().map(outcome), [None, None]);
    ear.reply(1, Ok(7));
    assert_eq!(watches.each_ref().map(outcome), [Some(Ok(())); 2]);
    assert!(book.is_empty());
}

#[test]
fn a_newer_value_ends_the_older_watch() {
    let (book, ear) = (WatchBook::default(), Ear::default());
    let older = watch(&book, &ear, "a", 5);
    let newer = watch(&book, &ear, "b", 6);
    assert_eq!((outcome(&older), outcome(&newer)), (Some(Ok(())), None));
    let late = watch(&book, &ear, "a", 5);
    assert_eq!(outcome(&late), Some(Ok(())));
    assert_eq!((book.len(), ear.questions()), (1, 2));
    ear.reply(0, Ok(9));
    assert_eq!(outcome(&newer), None);
}

#[test]
fn the_last_reader_takes_the_watch_along() {
    let (book, ear) = (WatchBook::default(), Ear::default());
    let first = watch(&book, &ear, "a", 5);
    let second = watch(&book, &ear, "a", 5);
    first.cancel();
    assert_eq!(book.len(), 1);
    second.cancel();
    assert!(book.is_empty());
    ear.reply(0, Ok(9));
    assert_eq!(ear.questions(), 1);
}

#[test]
fn a_failure_reaches_the_readers_and_a_future_version_is_asked_again() {
    let (book, ear) = (WatchBook::default(), Ear::default());
    let reader = watch(&book, &ear, "a", 5);
    ear.reply(0, Err(Fault::genuine(ErrorCode::FUTURE_VERSION)));
    assert_eq!((outcome(&reader), ear.questions()), (None, 2));
    ear.reply(1, Err(Fault::IO));
    assert_eq!(outcome(&reader), Some(Err(ErrorCode::IO_ERROR)));
    assert!(book.is_empty());
}

#[test]
fn watches_of_one_version_are_settled_by_the_stored_value() {
    let (book, ear) = (WatchBook::default(), Ear::default());
    let first = watch(&book, &ear, "a", 5);
    ear.shelf.put(b"k", text("b"));
    let stored = watch(&book, &ear, "b", 5);
    assert_eq!((outcome(&first), outcome(&stored)), (Some(Ok(())), None));
    assert_eq!((book.len(), ear.questions()), (1, 2));
    let gone = watch(&book, &ear, "c", 5);
    assert_eq!((outcome(&gone), outcome(&stored)), (Some(Ok(())), None));
    ear.reply(1, Ok(5));
    assert_eq!(outcome(&stored), Some(Ok(())));
}

#[test]
fn a_forgotten_place_is_watched_anew() {
    let (book, ear) = (WatchBook::default(), Ear::default());
    let old = watch(&book, &ear, "a", 5);
    book.forget(&place());
    let fresh = watch(&book, &ear, "a", 6);
    assert_eq!((book.len(), ear.questions()), (1, 2));
    old.cancel();
    assert_eq!(book.len(), 1);
    ear.reply(1, Ok(6));
    assert_eq!(outcome(&fresh), Some(Ok(())));
}
