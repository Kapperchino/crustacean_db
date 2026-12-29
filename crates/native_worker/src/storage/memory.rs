use std::{
    cell::{Ref, RefCell, RefMut},
    rc::Rc,
};

use crustacean_core::{key::KeyRange, version::Version};
use crustacean_runtime::host::Host;
use crustacean_storage_server::{
    history::Draw,
    journal::{Journal, Page, Written},
    window::{Placement, Window},
};

use super::ledger::{Count, Ledger};

const VERSION_BYTES: i64 = 272;
const WRITE_BYTES: i64 = 792;
const COPIES: i64 = 2;

pub fn kept_bytes(payload: usize) -> i64 {
    WRITE_BYTES + COPIES * payload as i64
}

pub struct Memory<H> {
    window: RefCell<Window>,
    journal: RefCell<Journal>,
    ledger: Rc<Ledger<H>>,
}

impl<H: Host> Memory<H> {
    pub fn new(draw: Draw, ledger: Rc<Ledger<H>>) -> Self {
        Self {
            window: RefCell::new(Window::new(draw)),
            journal: RefCell::default(),
            ledger,
        }
    }

    pub fn window(&self) -> Ref<'_, Window> {
        self.window.borrow()
    }

    pub fn window_mut(&self) -> RefMut<'_, Window> {
        self.window.borrow_mut()
    }

    pub fn journal(&self) -> Ref<'_, Journal> {
        self.journal.borrow()
    }

    pub fn latest(&self) -> Version {
        self.window().latest_version()
    }

    pub fn queued(&self) -> i64 {
        self.ledger.total(Count::BytesInput) - self.ledger.total(Count::BytesDurable)
    }

    pub fn open(&self, version: Version) {
        match self.journal.borrow_mut().open(version) {
            Page::Fresh => self.receive(VERSION_BYTES),
            Page::Continued => {}
        }
    }

    fn receive(&self, bytes: i64) {
        self.ledger.add(Count::BytesInput, bytes);
    }

    pub fn note_set(&self, version: Version, key: &[u8], value: &[u8]) -> Written {
        self.open(version);
        self.receive(kept_bytes(key.len() + value.len()));
        self.journal.borrow_mut().set(version, key, value).clone()
    }

    pub fn note_clear(&self, version: Version, range: &KeyRange) -> Written {
        let (begin, end) = (range.begin(), range.end());
        self.open(version);
        self.receive(kept_bytes(begin.len() + end.len()));
        self.journal.borrow_mut().clear(version, begin, end).clone()
    }

    pub fn apply(&self, written: &Written) -> Placement {
        written.apply(&mut self.window_mut())
    }

    pub fn first_kept(&self) -> Option<Version> {
        self.journal().first_version()
    }

    pub fn advance_past(&self, version: Version) {
        let mut window = self.window_mut();
        if window.latest_version() <= version {
            window.advance(version.next());
        }
    }

    pub fn retire_first(&self) {
        let mut journal = self.journal.borrow_mut();
        let retired = journal.retire_first(&mut self.window_mut());
        let writes = retired.writes as i64 * kept_bytes(0);
        let released = VERSION_BYTES + writes + COPIES * retired.payload as i64;
        self.ledger.add(Count::BytesDurable, released);
    }
}
