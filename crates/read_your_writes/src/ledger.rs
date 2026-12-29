use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use bytes::Bytes;
use crustacean_core::{key::KeyRange, protocol::Direction, selector::KeySelector};
use crustacean_runtime::{fault::Fault, host::Host};

use crate::{
    change::Change,
    conflicts::{Bounds, Conflicts, Stretch, Tolerance, claimed_by, read_for_key},
    edge::Edge,
    known::Known,
    page::{Page, Query},
    scan::{Reader, Source},
    selector::KeyLimits,
    view::{Sight, View},
    written::{self, Claim, Cover, END_OF_KEYS, Written},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Isolation {
    Serializable,
    Snapshot,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outlook {
    Merged { sight: Sight, isolation: Isolation },
    Database,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Step {
    Clear(KeyRange),
    Claim(KeyRange),
    Apply { key: Bytes, change: Change },
}

#[derive(Default)]
pub struct Ledger {
    known: RefCell<Known>,
    written: RefCell<Written>,
    conflicts: RefCell<Conflicts>,
    read_size: Cell<usize>,
}

pub struct Reading<S, H> {
    pub ledger: Rc<Ledger>,
    pub source: S,
    pub host: H,
    pub limits: KeyLimits,
    pub most_bytes: i32,
    pub outlook: Outlook,
}

impl Ledger {
    pub fn is_unused(&self) -> bool {
        self.known.borrow().is_empty() && self.written.borrow().is_empty()
    }

    pub fn take_read_size(&self) -> usize {
        self.read_size.take()
    }

    pub fn mutate(&self, key: Bytes, change: Change, claim: Claim) -> Result<usize, Fault> {
        self.written.borrow_mut().mutate(key, change, claim)
    }

    pub fn clear(&self, range: &KeyRange, claim: Claim) -> Result<usize, Fault> {
        self.written.borrow_mut().clear(range, claim)
    }

    pub fn obscure(&self, range: &KeyRange) -> Result<usize, Fault> {
        self.written.borrow_mut().obscure(range)
    }

    pub fn claim(&self, range: &KeyRange) -> Result<usize, Fault> {
        self.written.borrow_mut().claim(range)
    }

    pub fn segments(&self, begin: &Bytes) -> Result<Vec<written::Cursor>, Fault> {
        let mut at = self.written.borrow().cursor(begin)?;
        let mut segments = Vec::new();
        while at.begin() < Bytes::from_static(END_OF_KEYS) {
            segments.push(at.clone());
            at.advance()?;
        }
        Ok(segments)
    }

    pub fn look(&self, key: &Bytes, sight: Sight) -> Result<View, Fault> {
        View::new(&self.known.borrow(), &self.written.borrow(), sight, key)
    }

    fn grow(&self, size: usize) {
        self.read_size.set(self.read_size.get() + size);
    }

    pub fn read(&self, range: &KeyRange, tolerance: Tolerance) -> Result<(), Fault> {
        let mut at = self.written.borrow().cursor(range.begin())?;
        let mut conflicts = self.conflicts.borrow_mut();
        conflicts
            .read_range(range, &mut at, tolerance)
            .map(|size| self.grow(size))
    }

    pub fn read_key(&self, key: &Bytes, tolerance: Tolerance) -> Result<(), Fault> {
        let at = self.written.borrow().cursor(key)?;
        let mut conflicts = self.conflicts.borrow_mut();
        conflicts
            .read_key(key, &at, tolerance)
            .map(|size| self.grow(size))
    }

    pub fn read_ranges(&self) -> Vec<KeyRange> {
        self.conflicts.borrow().ranges()
    }

    pub fn read_stretches(&self, range: &KeyRange) -> Vec<Stretch> {
        self.conflicts.borrow().stretches(range)
    }

    pub fn claimed(&self, range: &KeyRange) -> Result<Vec<KeyRange>, Fault> {
        let mut at = self.written.borrow().cursor(range.begin())?;
        if !at.begin().is_empty() {
            at.retreat()?;
        }
        claimed_by(at, &range.end().into())
    }

    pub fn replay(&self, range: &KeyRange) -> Result<Vec<Step>, Fault> {
        let start = self.written.borrow().cursor(range.begin())?;
        let within = |begin: &Edge, end: &Edge| {
            let begin = begin.max(&range.begin().into()).key();
            let end = end.min(&range.end().into()).key();
            KeyRange::new(begin, end).map_err(Fault::genuine)
        };
        let mut steps = Vec::new();
        let mut open: Option<Edge> = None;
        let mut at = start.clone();
        while at.begin() < *range.end() {
            match (at.cover(), open.take()) {
                (Cover::Cleared, begun) => open = begun.or_else(|| Some(at.begin())),
                (Cover::Untouched, Some(begun)) => {
                    steps.push(Step::Clear(within(&begun, &at.begin())?));
                }
                (Cover::Untouched, None) => {}
            }
            at.advance()?;
        }
        if let Some(begun) = open.take() {
            steps.push(Step::Clear(within(&begun, &range.end().into())?));
        }
        let mut at = start;
        while at.begin() < *range.end() {
            match (at.claim(), open.take()) {
                (Claim::Conflicting, begun) => open = begun.or_else(|| Some(at.begin())),
                (Claim::Free, Some(begun)) => {
                    steps.push(Step::Claim(within(&begun, &at.begin())?));
                }
                (Claim::Free, None) => {}
            }
            let changes = at.changes().into_iter().flat_map(|changes| changes.iter());
            steps.extend(changes.map(|change| Step::Apply {
                key: at.key().clone(),
                change: change.clone(),
            }));
            at.advance()?;
        }
        if let Some(begun) = open {
            steps.push(Step::Claim(within(&begun, &range.end().into())?));
        }
        Ok(steps)
    }
}

impl<S: Source, H: Host> Reading<S, H> {
    fn view(&self) -> Result<View, Fault> {
        self.view_at(&Bytes::new())
    }

    fn view_at(&self, key: &Bytes) -> Result<View, Fault> {
        let known = self.ledger.known.borrow();
        match self.outlook {
            Outlook::Merged { sight, .. } => {
                View::new(&known, &self.ledger.written.borrow(), sight, key)
            }
            Outlook::Database => View::new(&known, &Written::default(), Sight::Unguarded, key),
        }
    }

    fn is_serializable(&self) -> bool {
        matches!(
            self.outlook,
            Outlook::Merged {
                isolation: Isolation::Serializable,
                ..
            }
        )
    }

    fn reader(&self) -> Reader<'_, S, H> {
        Reader {
            source: &self.source,
            host: &self.host,
            known: &self.ledger.known,
            limits: &self.limits,
            most_bytes: self.most_bytes,
        }
    }

    fn note(
        &self,
        view: &mut View,
        range: impl FnOnce() -> Result<KeyRange, Fault>,
    ) -> Result<(), Fault> {
        match self.outlook {
            Outlook::Merged {
                isolation: Isolation::Serializable,
                ..
            } => {
                let mut conflicts = self.ledger.conflicts.borrow_mut();
                conflicts
                    .read_range(&range()?, view.written_mut(), Tolerance::AnyWrites)
                    .map(|size| self.ledger.grow(size))
            }
            _ => Ok(()),
        }
    }

    pub async fn value(self, key: Bytes) -> Result<Option<Bytes>, Fault> {
        let view = self.view_at(&key)?;
        let reads_database = view.written().reads_database();
        let value = self.reader().value(&key, view).await?;
        if self.is_serializable() && reads_database {
            let mut conflicts = self.ledger.conflicts.borrow_mut();
            self.ledger.grow(conflicts.note_key(&key));
        }
        Ok(value)
    }

    pub async fn key(self, selector: KeySelector) -> Result<Bytes, Fault> {
        let mut view = self.view()?;
        let found = self.reader().key(selector.clone(), &view).await?;
        self.note(&mut view, || read_for_key(&selector, &found))?;
        Ok(found)
    }

    pub async fn range(self, query: Query, direction: Direction) -> Result<Page, Fault> {
        let reader = self.reader();
        let mut view = self.view()?;
        let page = match direction {
            Direction::Forward => reader.forward(query.clone(), &view).await?,
            Direction::Reverse => reader.backward(query.clone(), &view).await?,
        };
        let bounds = Bounds {
            begin: &query.begin,
            end: &query.end,
            last: &self.limits.last,
        };
        self.note(&mut view, || bounds.read(&page, direction))?;
        Ok(page)
    }
}
