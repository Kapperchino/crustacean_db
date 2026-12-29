use std::{cmp::Ordering, mem::take, sync::Arc};

use bytes::Bytes;
use crustacean_core::{
    key::{KeyRange, successor},
    treap::Treap,
};
use crustacean_runtime::fault::Fault;

use crate::{
    change::{Change, Changes},
    edge::Edge,
};

pub const END_OF_KEYS: &[u8] = b"\xff\xff";
pub const BEYOND_KEYS: &[u8] = b"\xff\xff\x00";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Cover {
    Untouched,
    Cleared,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Claim {
    Free,
    Conflicting,
}

impl Claim {
    fn or(self, other: Self) -> Self {
        match self {
            Self::Conflicting => Self::Conflicting,
            Self::Free => other,
        }
    }

    fn flipped(self) -> Self {
        match self {
            Self::Conflicting => Self::Free,
            Self::Free => Self::Conflicting,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Access {
    Readable,
    Unreadable,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Region {
    pub cover: Cover,
    pub claim: Claim,
    pub access: Access,
}

impl Region {
    const UNTOUCHED: Self = Self {
        cover: Cover::Untouched,
        claim: Claim::Free,
        access: Access::Readable,
    };
    const CLEARED: Self = Self {
        cover: Cover::Cleared,
        claim: Claim::Conflicting,
        access: Access::Readable,
    };
    const OBSCURED: Self = Self {
        cover: Cover::Untouched,
        claim: Claim::Free,
        access: Access::Unreadable,
    };
}

#[derive(Clone, Debug)]
struct Entry {
    changes: Changes,
    claim: Claim,
    access: Access,
    following: Region,
}

impl Entry {
    fn boundary(region: Region) -> Self {
        Self {
            changes: Changes::default(),
            claim: region.claim,
            access: region.access,
            following: region,
        }
    }

    fn is_claimed(&self) -> bool {
        self.claim == Claim::Conflicting && self.following.claim == Claim::Conflicting
    }

    fn claimed(self) -> Self {
        Self {
            claim: Claim::Conflicting,
            following: Region {
                claim: Claim::Conflicting,
                ..self.following
            },
            ..self
        }
    }
}

type Tree = Treap<Arc<Entry>, ()>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Place {
    Key,
    Gap,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Segment {
    Untouched,
    Cleared,
    Independent,
    Dependent,
}

#[derive(Clone)]
struct Node {
    key: Bytes,
    entry: Arc<Entry>,
}

impl Node {
    fn at(tree: &Tree, index: usize) -> Result<Self, Fault> {
        tree.nth(index)
            .map(|found| Self {
                key: found.key.clone(),
                entry: found.value.clone(),
            })
            .ok_or_else(|| Fault::violated("a cursor stays inside the write map"))
    }
}

#[derive(Clone)]
pub struct Cursor {
    tree: Tree,
    index: usize,
    node: Node,
    next: Bytes,
    place: Place,
}

impl Cursor {
    fn new(
        tree: Tree,
        index: usize,
        place: impl FnOnce(&Node, &Bytes) -> Place,
    ) -> Result<Self, Fault> {
        let node = Node::at(&tree, index)?;
        let next = Node::at(&tree, index + 1)?.key;
        Ok(Self {
            place: place(&node, &next),
            tree,
            index,
            node,
            next,
        })
    }

    fn seeking(tree: Tree, key: &Bytes) -> Result<Self, Fault> {
        let lost = || Fault::violated("a cursor stays inside the write map");
        let vicinity = tree.around(key).ok_or_else(lost)?;
        let node = Node {
            key: vicinity.entry.key.clone(),
            entry: vicinity.entry.value.clone(),
        };
        let next = vicinity.next.ok_or_else(lost)?.key.clone();
        Ok(Self {
            place: match node.key == *key && !node.entry.changes.is_empty() {
                true => Place::Key,
                false => Place::Gap,
            },
            index: vicinity.index,
            tree,
            node,
            next,
        })
    }

    pub fn seek(&mut self, key: &Bytes) -> Result<(), Fault> {
        *self = Self::seeking(take(&mut self.tree), key)?;
        Ok(())
    }

    pub fn advance(&mut self) -> Result<(), Fault> {
        let leaves_a_gap = !Edge::from(&self.next).follows(&(&self.node.key).into());
        match (self.place, leaves_a_gap) {
            (Place::Key, true) => self.place = Place::Gap,
            _ => {
                *self = Self::new(take(&mut self.tree), self.index + 1, |node, _| {
                    match node.entry.changes.is_empty() {
                        true => Place::Gap,
                        false => Place::Key,
                    }
                })?;
            }
        }
        Ok(())
    }

    pub fn retreat(&mut self) -> Result<(), Fault> {
        match (self.place, self.node.entry.changes.is_empty()) {
            (Place::Gap, false) => self.place = Place::Key,
            _ => {
                let earlier = self
                    .index
                    .checked_sub(1)
                    .ok_or_else(|| Fault::violated("a cursor stays after the first key"))?;
                *self = Self::new(take(&mut self.tree), earlier, |node, next| {
                    let adjoins = Edge::from(next).follows(&(&node.key).into());
                    match adjoins && !node.entry.changes.is_empty() {
                        true => Place::Key,
                        false => Place::Gap,
                    }
                })?;
            }
        }
        Ok(())
    }

    pub fn segment(&self) -> Segment {
        match (
            self.place,
            self.node.entry.following.cover,
            self.node.entry.changes.depend(),
        ) {
            (Place::Gap, Cover::Untouched, _) => Segment::Untouched,
            (Place::Gap, Cover::Cleared, _) => Segment::Cleared,
            (Place::Key, _, false) => Segment::Independent,
            (Place::Key, _, true) => Segment::Dependent,
        }
    }

    pub fn claim(&self) -> Claim {
        match self.place {
            Place::Key => self.node.entry.claim,
            Place::Gap => self.node.entry.following.claim,
        }
    }

    pub fn access(&self) -> Access {
        match self.place {
            Place::Key => self.node.entry.access,
            Place::Gap => self.node.entry.following.access,
        }
    }

    pub fn begin(&self) -> Edge {
        match (self.place, self.node.entry.changes.is_empty()) {
            (Place::Gap, false) => Edge::after(self.node.key.clone()),
            _ => (&self.node.key).into(),
        }
    }

    pub fn end(&self) -> Edge {
        match self.place {
            Place::Key => Edge::after(self.node.key.clone()),
            Place::Gap => (&self.next).into(),
        }
    }

    pub fn is_settled(&self) -> bool {
        self.node.entry.following.cover == Cover::Cleared || !self.node.entry.changes.depend()
    }

    pub fn reads_database(&self) -> bool {
        match self.segment() {
            Segment::Untouched => true,
            Segment::Cleared => false,
            Segment::Independent | Segment::Dependent => !self.is_settled(),
        }
    }

    pub fn changes(&self) -> Option<&Changes> {
        match self.place {
            Place::Key => Some(&self.node.entry.changes),
            Place::Gap => None,
        }
    }

    pub fn key(&self) -> &Bytes {
        &self.node.key
    }

    pub fn is_at(&self, other: &Self) -> bool {
        self.index == other.index && self.place == other.place
    }

    fn region(&self) -> Option<Region> {
        match self.place {
            Place::Key => None,
            Place::Gap => Some(self.node.entry.following),
        }
    }

    fn opens_at_its_key(&self) -> bool {
        self.place == Place::Key || self.node.entry.changes.is_empty()
    }

    fn starts_at(&self, key: &Bytes) -> bool {
        self.opens_at_its_key() && self.node.key == *key
    }

    pub fn cover(&self) -> Cover {
        self.region()
            .map_or(Cover::Untouched, |region| region.cover)
    }

    fn settle(&mut self, end: &Bytes) -> Result<(), Fault> {
        match self.end().cmp(&end.into()) {
            Ordering::Less => self.seek(end),
            Ordering::Equal => self.advance(),
            Ordering::Greater => Ok(()),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Extent {
    Pristine,
    Touched,
}

#[derive(Clone)]
pub struct Written {
    tree: Tree,
    extent: Extent,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Tail {
    Kept,
    Absorbed,
}

impl From<bool> for Tail {
    fn from(continues: bool) -> Self {
        match continues {
            true => Self::Absorbed,
            false => Self::Kept,
        }
    }
}

struct Placement {
    key: Bytes,
    entry: Entry,
}

impl Default for Written {
    fn default() -> Self {
        let untouched = || Arc::new(Entry::boundary(Region::UNTOUCHED));
        let tree = [b"".as_slice(), END_OF_KEYS, BEYOND_KEYS]
            .into_iter()
            .fold(Tree::default(), |tree, key| {
                tree.insert(Bytes::from_static(key), untouched())
            });
        Self {
            tree,
            extent: Extent::Pristine,
        }
    }
}

impl Written {
    pub const FIRST_NODES: usize = 3;

    pub fn is_empty(&self) -> bool {
        self.extent == Extent::Pristine
    }

    pub fn cursor(&self, key: &Bytes) -> Result<Cursor, Fault> {
        Cursor::seeking(self.tree.clone(), key)
    }

    pub fn mutate(&mut self, key: Bytes, change: Change, claim: Claim) -> Result<usize, Fault> {
        let entry = self.changed(&key, change, claim)?;
        self.extent = Extent::Touched;
        self.tree = take(&mut self.tree).insert(key, Arc::new(entry));
        Ok(1)
    }

    fn changed(&self, key: &Bytes, change: Change, claim: Claim) -> Result<Entry, Fault> {
        let at = self.cursor(key)?;
        let found = &at.node.entry;
        let is_known = at.node.key == *key;
        let access = match change.is_stamped() {
            true => Access::Unreadable,
            false => at.access(),
        };
        let earlier = match is_known {
            true => found.changes.clone(),
            false => Changes::default(),
        };
        let replaces = matches!(change, Change::Set(_) | Change::StampedValue(_))
            && at.access() == Access::Readable;
        let changes = match (earlier.is_empty(), at.cover(), access) {
            (true, Cover::Cleared, _) if change.depends() => Changes::erased().merged(change)?,
            _ if replaces => change.into(),
            (false, _, Access::Readable) => earlier.merged(change)?,
            _ => earlier.stacked(change),
        };
        Ok(Entry {
            changes,
            claim: claim.or(at.claim()),
            access,
            following: found.following,
        })
    }

    pub fn clear(&mut self, range: &KeyRange, claim: Claim) -> Result<usize, Fault> {
        self.extent = Extent::Touched;
        match claim {
            Claim::Conflicting => self.paint(range, Region::CLEARED),
            Claim::Free => self.clear_quietly(range),
        }
    }

    pub fn obscure(&mut self, range: &KeyRange) -> Result<usize, Fault> {
        self.paint(range, Region::OBSCURED)
    }

    pub fn claim(&mut self, range: &KeyRange) -> Result<usize, Fault> {
        self.extent = Extent::Touched;
        let mut at = self.cursor(range.begin())?;
        let mut removed = Vec::new();
        let mut placed = Vec::new();
        if !at.node.entry.is_claimed() {
            removed.extend(at.starts_at(range.begin()).then(|| range.begin().clone()));
            placed.push(Placement {
                key: range.begin().clone(),
                entry: Entry {
                    changes: at.changes().cloned().unwrap_or_default(),
                    ..Entry::clone(&at.node.entry)
                }
                .claimed(),
            });
        }
        while at.end() < *range.end() {
            at.advance()?;
            if at.opens_at_its_key() && !at.node.entry.is_claimed() {
                removed.push(at.node.key.clone());
                placed.push(Placement {
                    key: at.node.key.clone(),
                    entry: Entry::clone(&at.node.entry).claimed(),
                });
            }
        }
        if !at.node.entry.is_claimed() {
            let last = at.node.entry.clone();
            at.advance()?;
            placed.extend((!at.starts_at(range.end())).then(|| Placement {
                key: range.end().clone(),
                entry: Entry {
                    changes: Changes::default(),
                    claim: Claim::Free,
                    access: last.access,
                    following: Region {
                        claim: Claim::Free,
                        ..last.following
                    },
                },
            }));
        }
        drop(at);
        self.tree = removed.into_iter().fold(take(&mut self.tree), |tree, key| {
            tree.without(&KeyRange::single(key))
        });
        Ok(self.place(placed))
    }

    fn paint(&mut self, range: &KeyRange, region: Region) -> Result<usize, Fault> {
        let mut at = self.cursor(range.begin())?;
        let begins = at.region() != Some(region);
        at.settle(range.end())?;
        let ends = at.region() != Some(region) && !at.starts_at(range.end());
        let tail = Tail::from(at.region() == Some(region) && at.begin() == *range.end());
        let first = begins.then(|| Placement {
            key: range.begin().clone(),
            entry: Entry::boundary(region),
        });
        self.repaint(range, tail, first, ends.then_some(at))
    }

    fn clear_quietly(&mut self, range: &KeyRange) -> Result<usize, Fault> {
        let mut at = self.cursor(range.begin())?;
        let begins = at.cover() != Cover::Cleared || at.access() == Access::Unreadable;
        let mut latest = at.claim();
        let first = match begins {
            true => latest,
            false => latest.flipped(),
        };
        let mut edges: Vec<Edge> = begins.then(|| range.begin().into()).into_iter().collect();
        while at.end() < *range.end() {
            at.advance()?;
            edges.extend((latest != at.claim()).then(|| at.begin()));
            latest = at.claim();
        }
        if at.end() == *range.end() {
            at.advance()?;
        }
        let shows_more = at.segment() == Segment::Untouched || at.access() == Access::Unreadable;
        let entry = &at.node.entry;
        let follows_a_claimed_key = entry.claim == Claim::Conflicting
            && entry.following.claim == Claim::Free
            && at.begin() == *range.end()
            && !at.opens_at_its_key();
        let ends = (shows_more && !at.starts_at(range.end())) || follows_a_claimed_key;
        let continues = at.cover() == Cover::Cleared
            && at.begin() == *range.end()
            && at.claim() == latest
            && at.access() == Access::Readable;
        let claims = std::iter::successors(Some(first), |claim| Some(claim.flipped()));
        let painted: Vec<Placement> = edges
            .iter()
            .zip(claims)
            .map(|(edge, claim)| Placement {
                key: edge.key(),
                entry: Entry::boundary(Region {
                    claim,
                    ..Region::CLEARED
                }),
            })
            .collect();
        self.repaint(range, Tail::from(continues), painted, ends.then_some(at))
    }

    fn repaint(
        &mut self,
        range: &KeyRange,
        tail: Tail,
        painted: impl IntoIterator<Item = Placement>,
        rest: Option<Cursor>,
    ) -> Result<usize, Fault> {
        let painted: Vec<Placement> = painted.into_iter().collect();
        let starts_anew = painted
            .first()
            .is_some_and(|placement| placement.key == *range.begin());
        let begin = match starts_anew {
            true => range.begin().clone(),
            false => successor(range.begin()),
        };
        let end = match tail {
            Tail::Absorbed => successor(range.end()),
            Tail::Kept => range.end().clone(),
        };
        let replaced = KeyRange::new(begin, end).map_err(Fault::genuine)?;
        let rest = rest.map(|at| Placement {
            key: range.end().clone(),
            entry: Entry::boundary(Region {
                cover: at.cover(),
                claim: at.claim(),
                access: at.access(),
            }),
        });
        Ok(self.replace(&replaced, painted.into_iter().chain(rest)))
    }

    fn replace(&mut self, range: &KeyRange, placed: impl IntoIterator<Item = Placement>) -> usize {
        self.tree = take(&mut self.tree).without(range);
        self.place(placed)
    }

    fn place(&mut self, placed: impl IntoIterator<Item = Placement>) -> usize {
        placed
            .into_iter()
            .map(|Placement { key, entry }| {
                let is_new = self.tree.get(&key).is_none();
                self.tree = take(&mut self.tree).insert(key, Arc::new(entry));
                usize::from(is_new)
            })
            .sum()
    }
}
