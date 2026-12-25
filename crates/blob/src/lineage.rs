use std::{
    cmp::Reverse,
    collections::{BTreeMap, BTreeSet, BinaryHeap, VecDeque, btree_map::Entry},
    rc::Rc,
};

use bytes::Bytes;
use crustacean_core::{
    error::ErrorCode,
    key::KeyRange,
    range_map::{RangeMap, Segment},
    version::Version,
};
use crustacean_runtime::fault::Fault;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(transparent)]
pub struct GranuleId(pub [u64; 2]);

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Ancestor {
    pub range: KeyRange,
    pub since: Version,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Record {
    pub id: GranuleId,
    pub born: Ancestor,
    parents: Vec<Ancestor>,
}

impl Record {
    pub fn new(
        id: GranuleId,
        born: Ancestor,
        boundaries: &[Bytes],
        versions: &[Version],
    ) -> Result<Self, ErrorCode> {
        let parents = boundaries
            .windows(2)
            .zip(versions)
            .map(|(ends, since)| {
                KeyRange::new(ends[0].clone(), ends[1].clone()).map(|range| Ancestor {
                    range,
                    since: *since,
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        (parents.len() == versions.len())
            .then_some(Self { id, born, parents })
            .ok_or_else(|| Fault::violated("a granule has one version for each parent").code)
    }

    pub fn parents(&self) -> &[Ancestor] {
        &self.parents
    }
}

pub struct Past<F> {
    pub id: GranuleId,
    pub range: KeyRange,
    pub since: Version,
    pub until: Version,
    pub files: F,
    parents: Vec<Rc<Past<F>>>,
}

enum Presence {
    Before,
    During,
    After,
}

impl<F> Past<F> {
    fn presence(&self, read: Version) -> Presence {
        match (read >= self.since, read < self.until) {
            (false, _) => Presence::Before,
            (true, true) => Presence::During,
            (true, false) => Presence::After,
        }
    }
}

struct Latest<F>(Option<Rc<Past<F>>>);

impl<F> Clone for Latest<F> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<F> Default for Latest<F> {
    fn default() -> Self {
        Self(None)
    }
}

impl<F> PartialEq for Latest<F> {
    fn eq(&self, other: &Self) -> bool {
        match (&self.0, &other.0) {
            (Some(one), Some(other)) => Rc::ptr_eq(one, other),
            (None, None) => true,
            _ => false,
        }
    }
}

impl<F> Latest<F> {
    fn until(&self) -> Option<Version> {
        self.0.as_ref().map(|past| past.until)
    }
}

pub struct Visit<F> {
    pub touched: Vec<Rc<Past<F>>>,
    pub covering: Result<Vec<Rc<Past<F>>>, ErrorCode>,
}

#[derive(Clone, Copy)]
pub struct Moment {
    pub granule_since: Version,
    pub read: Version,
}

pub struct Lineage<F>(RangeMap<Latest<F>, ()>);

impl<F> Default for Lineage<F> {
    fn default() -> Self {
        Self(RangeMap::default())
    }
}

impl<F: Default> Lineage<F> {
    pub fn visit(&self, range: &KeyRange, moment: Moment) -> Visit<F> {
        let mut trace = Trace {
            range,
            read: moment.read,
            waiting: VecDeque::new(),
            visited: BTreeSet::new(),
            touched: Vec::new(),
        };
        let covering = self
            .immediate(range, moment.granule_since)
            .and_then(|immediate| trace.follow(immediate));
        Visit {
            touched: trace.touched,
            covering,
        }
    }

    fn immediate(
        &self,
        range: &KeyRange,
        granule_since: Version,
    ) -> Result<Vec<Rc<Past<F>>>, ErrorCode> {
        self.0
            .segments(range)
            .map(|segment| {
                segment
                    .value
                    .0
                    .filter(|past| past.until >= granule_since)
                    .ok_or(ErrorCode::BLOB_GRANULE_TRANSACTION_TOO_OLD)
            })
            .collect()
    }

    fn supersedes(&self, born: &Ancestor) -> bool {
        self.0
            .segments(&born.range)
            .all(|segment| segment.value.until() > Some(born.since))
    }

    fn place(&mut self, draft: Draft) -> Placement {
        let existing: Vec<Segment<Latest<F>>> = self.0.segments(&draft.born.range).collect();
        let known = existing
            .iter()
            .any(|segment| segment.value.until() == Some(draft.until));
        let newer: Vec<&Segment<Latest<F>>> = existing
            .iter()
            .filter(|segment| segment.value.until() > Some(draft.until))
            .collect();
        match known || newer.len() == existing.len() {
            true => Placement::Skipped,
            false => {
                let range = draft.born.range.clone();
                let past = Latest(Some(Rc::new(draft.descending_from(&existing))));
                let placed = self.0.assign(&range, past);
                self.0 = newer.into_iter().fold(placed, |map, segment| {
                    map.assign(&segment.range, segment.value.clone())
                });
                Placement::Added
            }
        }
    }
}

struct Trace<'a, F> {
    range: &'a KeyRange,
    read: Version,
    waiting: VecDeque<Rc<Past<F>>>,
    visited: BTreeSet<GranuleId>,
    touched: Vec<Rc<Past<F>>>,
}

impl<F> Trace<'_, F> {
    fn follow(&mut self, immediate: Vec<Rc<Past<F>>>) -> Result<Vec<Rc<Past<F>>>, ErrorCode> {
        self.visited.extend(immediate.iter().map(|past| past.id));
        self.waiting.extend(immediate);
        while let Some(past) = self.waiting.pop_front() {
            match past.presence(self.read) {
                Presence::During => self.touched.push(past),
                Presence::Before => self.ascend(&past.parents)?,
                Presence::After => {
                    Err(Fault::violated("a granule precedes the version read").code)?
                }
            }
        }
        self.arrange()
    }

    fn ascend(&mut self, parents: &[Rc<Past<F>>]) -> Result<(), ErrorCode> {
        let unvisited = parents
            .iter()
            .filter(|parent| parent.range.intersects(self.range))
            .filter(|parent| self.visited.insert(parent.id))
            .cloned();
        self.waiting.extend(unvisited);
        match parents {
            [] => Err(ErrorCode::BLOB_GRANULE_TRANSACTION_TOO_OLD),
            _ => Ok(()),
        }
    }

    fn arrange(&self) -> Result<Vec<Rc<Past<F>>>, ErrorCode> {
        let mut covering = self.touched.clone();
        covering.sort_by(|one, next| one.range.begin().cmp(next.range.begin()));
        let joined = covering
            .windows(2)
            .all(|pair| pair[0].range.end() == pair[1].range.begin());
        let ends = covering.first().zip(covering.last());
        let covered = ends.is_some_and(|(first, last)| {
            first.range.begin() <= self.range.begin() && last.range.end() >= self.range.end()
        });
        (joined && covered)
            .then_some(covering)
            .ok_or_else(|| Fault::violated("past granules cover the range").code)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Placement {
    Added,
    Skipped,
}

struct Draft {
    id: GranuleId,
    born: Ancestor,
    until: Version,
}

impl Draft {
    fn descending_from<F: Default>(self, existing: &[Segment<Latest<F>>]) -> Past<F> {
        let parents: Vec<Rc<Past<F>>> = existing
            .iter()
            .filter_map(|segment| segment.value.0.clone())
            .filter(|past| past.until == self.born.since)
            .collect();
        Past {
            id: self.id,
            range: self.born.range,
            since: self.born.since,
            until: self.until,
            files: F::default(),
            parents: match parents.len() == existing.len() {
                true => parents,
                false => Vec::new(),
            },
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Birth {
    since: Version,
    id: GranuleId,
}

impl From<&Record> for Birth {
    fn from(record: &Record) -> Self {
        Self {
            since: record.born.since,
            id: record.id,
        }
    }
}

struct Found {
    draft: Draft,
    children: Vec<Birth>,
}

#[derive(Clone, Copy)]
enum Parentage {
    Complete,
    Incomplete,
}

struct Reading {
    record: Record,
    asked: usize,
    parentage: Parentage,
    parents: Vec<Record>,
}

impl Reading {
    fn of(record: Record) -> Self {
        Self {
            asked: 0,
            parentage: match record.parents.is_empty() {
                true => Parentage::Incomplete,
                false => Parentage::Complete,
            },
            parents: Vec::new(),
            record,
        }
    }

    fn wanted(&self) -> Option<&Ancestor> {
        self.record.parents.get(self.asked)
    }
}

pub struct Walk {
    waiting: VecDeque<Record>,
    reading: Option<Reading>,
    found: BTreeMap<GranuleId, Found>,
    roots: BinaryHeap<Reverse<Birth>>,
}

impl Walk {
    pub fn from_active(record: Record) -> Self {
        let waiting = match record.parents.is_empty() {
            true => VecDeque::new(),
            false => VecDeque::from([record]),
        };
        Self {
            waiting,
            reading: None,
            found: BTreeMap::new(),
            roots: BinaryHeap::new(),
        }
    }

    pub fn wanted<F: Default>(&mut self, lineage: &Lineage<F>) -> Option<&Ancestor> {
        while let Some(record) = self.next_record() {
            match lineage.supersedes(&record.born) {
                true => self.roots.push(Reverse(Birth::from(&record))),
                false => self.reading = Some(Reading::of(record)),
            }
        }
        self.reading.as_ref().and_then(Reading::wanted)
    }

    pub fn supply(&mut self, parent: Option<Record>) -> Result<(), ErrorCode> {
        let reading = self
            .reading
            .as_mut()
            .ok_or_else(|| Fault::violated("a granule was wanted").code)?;
        reading.asked += 1;
        match parent {
            None => reading.parentage = Parentage::Incomplete,
            Some(parent) => {
                let child = Birth::from(&reading.record);
                match self.found.entry(parent.id) {
                    Entry::Occupied(mut known) => {
                        let known = known.get_mut();
                        known.children.push(child);
                        (known.draft.until == child.since)
                            .then_some(())
                            .ok_or_else(|| {
                                Fault::violated("children of a granule start together").code
                            })?;
                    }
                    Entry::Vacant(vacant) => {
                        vacant.insert(Found {
                            draft: Draft {
                                id: parent.id,
                                born: parent.born.clone(),
                                until: child.since,
                            },
                            children: vec![child],
                        });
                        reading.parents.push(parent);
                    }
                }
            }
        }
        Ok(())
    }

    pub fn place_next<F: Default>(&mut self, lineage: &mut Lineage<F>) -> Option<Placement> {
        let found = std::iter::from_fn(|| self.roots.pop())
            .find_map(|Reverse(birth)| self.found.remove(&birth.id))?;
        self.roots.extend(found.children.into_iter().map(Reverse));
        Some(lineage.place(found.draft))
    }

    fn next_record(&mut self) -> Option<Record> {
        match self.reading.take() {
            Some(reading) if reading.wanted().is_some() => {
                self.reading = Some(reading);
                None
            }
            finished => {
                finished
                    .into_iter()
                    .for_each(|reading| self.conclude(reading));
                self.waiting.pop_front()
            }
        }
    }

    fn conclude(&mut self, reading: Reading) {
        match reading.parentage {
            Parentage::Complete => self.waiting.extend(reading.parents),
            Parentage::Incomplete => self.roots.push(Reverse(Birth::from(&reading.record))),
        }
    }
}
