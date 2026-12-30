use std::{
    cell::{Cell, RefCell},
    ffi::CString,
    rc::{Rc, Weak},
};

use crustacean_redwood_pager::{
    journal::{Cache, Entry, Journal, Rhythm, Tally, keep_journal, queue_entries},
    shelf::Shelf,
    turns::Turns,
};
use crustacean_runtime::{event::Event, host::Host};
use futures::FutureExt;

use crate::leaf::NativePage;

const RHYTHM: Rhythm = Rhythm {
    report_interval: 5.0,
    histogram_interval: 30.0,
};

#[derive(Clone, Copy, PartialEq, Eq)]
enum Keeping {
    Idle,
    Begun,
}

struct Larder {
    shelf: Rc<Shelf<NativePage>>,
    tally: RefCell<Tally>,
    since: Cell<f64>,
    turns: RefCell<Weak<Turns>>,
    keeping: Cell<Keeping>,
}

#[derive(Clone, Copy)]
pub struct Pantry(&'static Larder);

struct Book<H: Host> {
    host: H,
    pantry: Pantry,
}

fn noted(event: Event, Entry { name, value }: Entry) -> Event {
    let name = CString::new(name).expect("a figure's name has no zero byte");
    event.detail(name, value)
}

impl<H: Host> Journal for Book<H> {
    type Host = H;

    fn host(&self) -> &H {
        &self.host
    }

    fn clear(&self) {
        let Pantry(larder) = self.pantry;
        larder.tally.take();
        larder.since.set(self.host.now());
    }

    fn write_histograms(&self, _elapsed: f64) {}

    fn write_report(&self) {
        let elapsed = self.host.now() - self.pantry.0.since.get();
        let event = Event::info(c"RedwoodMetrics").detail(c"Elapsed", elapsed);
        let entries = self.pantry.entries().into_iter();
        self.host.report(entries.fold(event, noted));
    }
}

impl Pantry {
    pub fn for_the_process(bytes: i64) -> Self {
        Self(Box::leak(Box::new(Larder {
            shelf: Shelf::new(bytes),
            tally: RefCell::default(),
            since: Cell::default(),
            turns: RefCell::default(),
            keeping: Cell::new(Keeping::Idle),
        })))
    }

    pub fn begin_journal(self, host: &impl Host) {
        if self.0.keeping.replace(Keeping::Begun) == Keeping::Idle {
            let book = Book {
                host: host.clone(),
                pantry: self,
            };
            host.spawn(keep_journal(book, RHYTHM).map(drop).boxed_local());
        }
    }

    pub(crate) fn shelf(self) -> &'static Rc<Shelf<NativePage>> {
        &self.0.shelf
    }

    pub(crate) fn watch(self, turns: &Rc<Turns>) {
        self.0.turns.replace(Rc::downgrade(turns));
    }

    pub(crate) fn change(self, change: impl FnOnce(&mut Tally)) {
        change(&mut self.0.tally.borrow_mut());
    }

    fn entries(self) -> Vec<Entry> {
        let shelf = &self.0.shelf;
        let tally = Tally {
            cache: Cache {
                count: shelf.count() as i64,
                moved: shelf.prioritized(),
                size: shelf.used(),
                decoded_size: shelf.reserved().get(),
            },
            ..*self.0.tally.borrow()
        };
        let turns = self.0.turns.borrow().upgrade();
        let queued = turns.map(|turns| queue_entries(&turns));
        let queued = queued.into_iter().flatten();
        tally.entries().into_iter().chain(queued).collect()
    }
}
