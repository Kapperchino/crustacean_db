use bytes::Bytes;
use crustacean_core::{
    key::{KeyRange, successor},
    treap::Treap,
};
use crustacean_runtime::{codec::Coded, fault::Fault};

pub const END: Bytes = Bytes::from_static(b"\xff\xff");

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Side {
    Containing,
    Before,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Stretch<P> {
    pub begin: Bytes,
    pub end: Bytes,
    pub place: Option<P>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Located<P> {
    pub begin: Bytes,
    pub end: Bytes,
    pub place: P,
}

pub struct Chart<P> {
    boundaries: Treap<Option<P>, ()>,
}

impl<P: Clone + PartialEq> Default for Chart<P> {
    fn default() -> Self {
        Self {
            boundaries: Treap::singleton(Bytes::new(), None),
        }
    }
}

struct Closing<P> {
    after: Bytes,
    place: Option<Option<P>>,
}

impl<P: Clone + PartialEq> Chart<P> {
    pub fn len(&self) -> usize {
        self.boundaries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.boundaries.is_empty()
    }

    fn begin_at(&self, index: usize) -> Bytes {
        self.boundaries
            .nth(index)
            .map_or(END, |entry| entry.key.clone())
    }

    pub fn stretch(&self, index: usize) -> Stretch<P> {
        Stretch {
            begin: self.begin_at(index),
            end: self.begin_at(index + 1),
            place: self
                .boundaries
                .nth(index)
                .and_then(|entry| entry.value.clone()),
        }
    }

    pub fn index_of(&self, key: &[u8], side: Side) -> usize {
        let before = self.boundaries.rank(key);
        match side {
            Side::Containing if key == END || self.boundaries.get(key).is_some() => before,
            _ => before.saturating_sub(1),
        }
    }

    pub fn at(&self, key: &[u8], side: Side) -> Stretch<P> {
        self.stretch(self.index_of(key, side))
    }

    fn preceding(&self, key: &[u8]) -> Option<P> {
        self.at(key, Side::Before).place
    }

    fn closing(&self, end: &Bytes, place: &Option<P>) -> Closing<P> {
        let next = self.boundaries.rank(end);
        let preceding = self.preceding(end);
        match self.boundaries.nth(next) {
            _ if *end == END => Closing {
                after: END,
                place: None,
            },
            entry if entry.as_ref().is_none_or(|entry| entry.key != end) && preceding != *place => {
                Closing {
                    after: end.clone(),
                    place: Some(preceding),
                }
            }
            Some(entry) if entry.value == place => Closing {
                after: successor(entry.key),
                place: None,
            },
            _ => Closing {
                after: end.clone(),
                place: None,
            },
        }
    }

    pub fn insert(&mut self, begin: &Bytes, end: &Bytes, place: Option<P>) {
        if begin < end {
            let Closing {
                after,
                place: beyond,
            } = self.closing(end, &place);
            let opens = begin.is_empty() || self.preceding(begin) != place;
            let removed = KeyRange::covering(begin.clone(), [after]);
            let kept = std::mem::take(&mut self.boundaries).without(&removed);
            let kept = match beyond {
                Some(beyond) => kept.insert(end.clone(), beyond),
                None => kept,
            };
            self.boundaries = match opens {
                true => kept.insert(begin.clone(), place),
                false => kept,
            };
        }
    }

    fn put(&mut self, index: usize, place: Option<P>) {
        let begin = self.begin_at(index);
        self.boundaries = std::mem::take(&mut self.boundaries).insert(begin, place);
    }

    pub fn evict(&mut self, index: usize) {
        let Stretch { begin, end, .. } = self.stretch(index);
        self.insert(&begin, &end, None);
    }

    pub fn forget(&mut self, key: &[u8], side: Side) {
        self.put(self.index_of(key, side), None);
    }

    pub fn forget_between(&mut self, begin: &[u8], end: &[u8]) {
        let begin = self.at(begin, Side::Containing).begin;
        let end = self.begin_at(self.boundaries.rank(end));
        self.insert(&begin, &end, None);
    }

    pub fn between(&self, begin: &Bytes, end: &Bytes, order: Order) -> Option<Vec<Located<P>>> {
        let first = self.index_of(begin, Side::Containing);
        let last = self.index_of(end, Side::Before);
        let count = last.saturating_sub(first) + 1;
        let most = match order.limit {
            1.. => count.min(order.limit as usize),
            _ => count,
        };
        (0..most)
            .map(|step| match order.direction {
                Direction::Forward => first + step,
                Direction::Backward => last - step,
            })
            .map(|index| {
                let stretch = self.stretch(index);
                stretch.place.map(|place| Located {
                    begin: stretch.begin.max(begin.clone()),
                    end: stretch.end.min(end.clone()),
                    place,
                })
            })
            .collect()
    }

    pub fn revise(&mut self, revision: impl Fn(&P) -> Option<P>) {
        (0..self.len()).for_each(|index| self.revise_at(index, &revision));
    }

    fn revise_at(&mut self, index: usize, revision: &impl Fn(&P) -> Option<P>) {
        let revised = self.stretch(index).place.as_ref().and_then(revision);
        if revised.is_some() {
            self.put(index, revised);
        }
    }

    pub fn revise_between(
        &mut self,
        begin: &Bytes,
        end: &Bytes,
        revision: impl Fn(&P) -> Option<P>,
    ) {
        let first = self.boundaries.rank(begin);
        let last = self.index_of(end, Side::Containing);
        (first..last).for_each(|index| self.revise_at(index, &revision));
        let opening = self.at(begin, Side::Containing);
        if let Some(revised) = opening.place.as_ref().and_then(&revision) {
            self.insert(begin, &opening.end.min(end.clone()), Some(revised));
        }
        let closing = self.at(end, Side::Before);
        if let Some(revised) = closing.place.as_ref().and_then(&revision) {
            self.insert(&closing.begin, end, Some(revised));
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Direction {
    Forward,
    Backward,
}

impl Coded for Direction {
    fn write(&self, output: &mut Vec<u8>) {
        (*self == Self::Backward).write(output);
    }

    fn read(input: &mut Bytes) -> Result<Self, Fault> {
        Ok(match bool::read(input)? {
            true => Self::Backward,
            false => Self::Forward,
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Order {
    pub direction: Direction,
    pub limit: i32,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Prefix(pub Bytes);

impl Prefix {
    pub fn absolute(&self, key: &Bytes) -> Bytes {
        match self.0.is_empty() {
            true => key.clone(),
            false => Bytes::from([self.0.as_ref(), key].concat()),
        }
    }

    fn stripped(&self, key: Bytes, outside: Bytes) -> Bytes {
        match key.starts_with(&self.0) {
            true => key.slice(self.0.len()..),
            false => outside,
        }
    }

    pub fn relative<P>(&self, located: Located<P>) -> Located<P> {
        match self.0.is_empty() {
            true => located,
            false => Located {
                begin: self.stripped(located.begin, Bytes::new()),
                end: self.stripped(located.end, END),
                place: located.place,
            },
        }
    }
}
