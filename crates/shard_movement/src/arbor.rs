use std::{cmp::Ordering, collections::VecDeque};

use bytes::Bytes;
use crustacean_core::key::KeyRange;

const FELLING_WINDOW: usize = 10;

#[derive(Clone, Copy)]
enum Side {
    Before,
    After,
}

impl Side {
    fn opposite(self) -> Self {
        match self {
            Self::Before => Self::After,
            Self::After => Self::Before,
        }
    }
}

type Branch<V> = Option<Box<Node<V>>>;

struct Node<V> {
    before: Branch<V>,
    after: Branch<V>,
    height: i32,
    key: Bytes,
    value: V,
}

fn height<V>(branch: &Branch<V>) -> i32 {
    branch.as_ref().map_or(0, |node| node.height)
}

impl<V> Node<V> {
    fn planted(branch: Branch<V>, key: Bytes, value: V) -> Box<Self> {
        match branch {
            None => Box::new(Self {
                before: None,
                after: None,
                height: 1,
                key,
                value,
            }),
            Some(mut node) => match key.cmp(&node.key) {
                Ordering::Equal => {
                    node.value = value;
                    node
                }
                Ordering::Less => {
                    node.graft(Side::Before, |before| {
                        Some(Self::planted(before, key, value))
                    });
                    node.balanced()
                }
                Ordering::Greater => {
                    node.graft(Side::After, |after| Some(Self::planted(after, key, value)));
                    node.balanced()
                }
            },
        }
    }

    fn side(&mut self, side: Side) -> &mut Branch<V> {
        match side {
            Side::Before => &mut self.before,
            Side::After => &mut self.after,
        }
    }

    fn graft(&mut self, side: Side, grow: impl FnOnce(Branch<V>) -> Branch<V>) {
        let branch = self.side(side).take();
        *self.side(side) = grow(branch);
        self.height = 1 + height(&self.before).max(height(&self.after));
    }

    fn lean(&self) -> i32 {
        height(&self.after) - height(&self.before)
    }

    fn leans(&self, side: Side) -> bool {
        match side {
            Side::Before => self.lean() < 0,
            Side::After => self.lean() > 0,
        }
    }

    fn rotated(mut self: Box<Self>, toward: Side) -> Box<Self> {
        let rising = self.side(toward.opposite()).take();
        let mut risen = rising.expect("the taller side has a node");
        self.graft(toward.opposite(), |_| risen.side(toward).take());
        risen.graft(toward, |_| Some(self));
        risen
    }

    fn balanced(self: Box<Self>) -> Box<Self> {
        match self.lean() {
            ..=-2 => self.settled(Side::After),
            -1..=1 => self,
            2.. => self.settled(Side::Before),
        }
    }

    fn settled(mut self: Box<Self>, toward: Side) -> Box<Self> {
        let heavy = toward.opposite();
        self.graft(heavy, |branch| {
            branch.map(|node| match node.leans(toward) {
                true => node.rotated(heavy),
                false => node,
            })
        });
        let mut risen = self.rotated(toward);
        risen.graft(toward, |branch| branch.map(Self::balanced));
        risen.balanced()
    }

    fn uprooted(mut self: Box<Self>, key: &Bytes) -> Uprooted<V> {
        let side = match key.cmp(&self.key) {
            Ordering::Equal => None,
            Ordering::Less => Some(Side::Before),
            Ordering::Greater => Some(Side::After),
        };
        match side {
            None => self.extracted(),
            Some(side) => {
                let branch = self.side(side).take();
                let Uprooted { rest, node } = branch.expect("the key is planted").uprooted(key);
                self.graft(side, |_| rest);
                Uprooted {
                    rest: Some(self.balanced()),
                    node,
                }
            }
        }
    }

    fn extracted(mut self: Box<Self>) -> Uprooted<V> {
        let rest = match (self.before.take(), self.after.take()) {
            (Some(before), Some(after)) => {
                let Uprooted { rest, mut node } = before.without_last();
                node.graft(Side::Before, |_| rest);
                node.graft(Side::After, |_| Some(after));
                Some(node.balanced())
            }
            (before, after) => before.or(after),
        };
        Uprooted { rest, node: self }
    }

    fn without_last(mut self: Box<Self>) -> Uprooted<V> {
        match self.after.take() {
            None => Uprooted {
                rest: self.before.take(),
                node: self,
            },
            Some(after) => {
                let Uprooted { rest, node } = after.without_last();
                self.graft(Side::After, |_| rest);
                Uprooted {
                    rest: Some(self.balanced()),
                    node,
                }
            }
        }
    }

    fn first_where(&self, is_late: &impl Fn(&Bytes) -> bool) -> Option<&Self> {
        match is_late(&self.key) {
            false => self.after.as_ref()?.first_where(is_late),
            true => {
                let closer = self.before.as_ref();
                closer
                    .and_then(|before| before.first_where(is_late))
                    .or(Some(self))
            }
        }
    }

    fn last_where(&self, is_early: &impl Fn(&Bytes) -> bool) -> Option<&Self> {
        match is_early(&self.key) {
            false => self.before.as_ref()?.last_where(is_early),
            true => {
                let closer = self.after.as_ref();
                closer
                    .and_then(|after| after.last_where(is_early))
                    .or(Some(self))
            }
        }
    }

    fn find_mut(&mut self, key: &Bytes) -> Option<&mut V> {
        match key.cmp(&self.key) {
            Ordering::Equal => Some(&mut self.value),
            Ordering::Less => self.before.as_mut()?.find_mut(key),
            Ordering::Greater => self.after.as_mut()?.find_mut(key),
        }
    }
}

struct Uprooted<V> {
    rest: Branch<V>,
    node: Box<Node<V>>,
}

struct Felling<'a, V> {
    range: &'a KeyRange,
    top: Option<Bytes>,
    felled: Vec<Box<Node<V>>>,
}

impl<V> Felling<'_, V> {
    fn trim(&mut self, branch: Branch<V>) -> Branch<V> {
        branch.map(|mut node| {
            match (
                node.key < *self.range.begin(),
                node.key >= *self.range.end(),
            ) {
                (true, _) => node.graft(Side::After, |after| self.trim(after)),
                (_, true) => node.graft(Side::Before, |before| self.trim(before)),
                _ => {
                    self.top = Some(node.key.clone());
                    node.graft(Side::Before, |before| self.halve(before, Side::After));
                    node.graft(Side::After, |after| self.halve(after, Side::Before));
                }
            }
            node.balanced()
        })
    }

    fn halve(&mut self, branch: Branch<V>, erased: Side) -> Branch<V> {
        branch.and_then(|mut node| {
            match *self.range.begin() <= node.key && node.key < *self.range.end() {
                true => {
                    let spared = node.side(erased.opposite()).take();
                    let spared = self.halve(spared, erased);
                    self.felled.push(node);
                    spared
                }
                false => {
                    node.graft(erased, |half| self.halve(half, erased));
                    Some(node.balanced())
                }
            }
        })
    }

    fn values(mut self) -> Vec<V> {
        let mut window: VecDeque<Box<Node<V>>> = VecDeque::new();
        let mut values = Vec::new();
        while !(window.is_empty() && self.felled.is_empty()) {
            let room = FELLING_WINDOW - window.len();
            let taken = self.felled.len().saturating_sub(room);
            window.extend(self.felled.drain(taken..).rev());
            values.extend(window.pop_front().map(|node| {
                let Node {
                    before,
                    after,
                    value,
                    ..
                } = *node;
                self.felled.extend(before.into_iter().chain(after));
                value
            }));
        }
        values
    }
}

pub struct Entry<'a, V> {
    pub key: &'a Bytes,
    pub value: &'a V,
}

impl<'a, V> From<&'a Node<V>> for Entry<'a, V> {
    fn from(node: &'a Node<V>) -> Self {
        Self {
            key: &node.key,
            value: &node.value,
        }
    }
}

pub struct Arbor<V> {
    root: Branch<V>,
}

impl<V> Default for Arbor<V> {
    fn default() -> Self {
        Self { root: None }
    }
}

impl<V> Arbor<V> {
    pub fn plant(&mut self, key: Bytes, value: V) {
        self.root = Some(Node::planted(self.root.take(), key, value));
    }

    pub fn fell(&mut self, range: &KeyRange) -> Vec<V> {
        let mut felling = Felling {
            range,
            top: None,
            felled: Vec::new(),
        };
        self.root = felling.trim(self.root.take());
        let top = felling.top.take().and_then(|top| self.uproot(&top));
        top.into_iter().chain(felling.values()).collect()
    }

    pub fn first_at_or_after(&self, key: &Bytes) -> Option<Entry<'_, V>> {
        let node = self.root.as_ref()?.first_where(&|late| late >= key);
        node.map(Entry::from)
    }

    pub fn first_after(&self, key: &Bytes) -> Option<Entry<'_, V>> {
        let node = self.root.as_ref()?.first_where(&|late| late > key);
        node.map(Entry::from)
    }

    pub fn last_at_or_before(&self, key: &Bytes) -> Option<Entry<'_, V>> {
        let node = self.root.as_ref()?.last_where(&|early| early <= key);
        node.map(Entry::from)
    }

    pub fn last_before(&self, key: &Bytes) -> Option<Entry<'_, V>> {
        let node = self.root.as_ref()?.last_where(&|early| early < key);
        node.map(Entry::from)
    }

    pub fn get_mut(&mut self, key: &Bytes) -> Option<&mut V> {
        self.root.as_mut()?.find_mut(key)
    }

    fn uproot(&mut self, key: &Bytes) -> Option<V> {
        let root = self.root.take()?;
        let Uprooted { rest, node } = root.uprooted(key);
        self.root = rest;
        Some(node.value)
    }
}
