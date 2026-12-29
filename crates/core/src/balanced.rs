use std::{cmp::Ordering, collections::VecDeque, iter::from_fn};

use bytes::Bytes;

const HANDLED_AT_ONCE: usize = 10;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Position {
    Before,
    Within,
    After,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Entry<'a, V> {
    pub key: &'a Bytes,
    pub value: &'a V,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Side {
    Left,
    Right,
}

impl Side {
    fn opposite(self) -> Self {
        match self {
            Self::Left => Self::Right,
            Self::Right => Self::Left,
        }
    }
}

type Branch<V> = Option<Box<Node<V>>>;

#[derive(Clone, Debug)]
struct Node<V> {
    left: Branch<V>,
    right: Branch<V>,
    key: Bytes,
    value: V,
    height: u32,
}

struct Parted<V> {
    rest: Branch<V>,
    last: Box<Node<V>>,
}

fn height<V>(branch: &Branch<V>) -> u32 {
    branch.as_ref().map_or(0, |node| node.height)
}

impl<V> Node<V> {
    fn single(key: Bytes, value: V) -> Box<Self> {
        Box::new(Self {
            left: None,
            right: None,
            key,
            value,
            height: 1,
        })
    }

    fn branch(&self, side: Side) -> &Branch<V> {
        match side {
            Side::Left => &self.left,
            Side::Right => &self.right,
        }
    }

    fn branch_mut(&mut self, side: Side) -> &mut Branch<V> {
        match side {
            Side::Left => &mut self.left,
            Side::Right => &mut self.right,
        }
    }

    fn measure(&mut self) {
        self.height = 1 + height(&self.left).max(height(&self.right));
    }

    fn leans(&self, side: Side) -> bool {
        height(self.branch(side)) > height(self.branch(side.opposite()))
    }

    fn overloaded(&self) -> Option<Side> {
        let [left, right] = [&self.left, &self.right].map(height);
        match left.abs_diff(right) > 1 {
            false => None,
            true if left > right => Some(Side::Left),
            true => Some(Side::Right),
        }
    }

    fn lifted(mut self: Box<Self>, side: Side) -> Box<Self> {
        match self.branch_mut(side).take() {
            None => self,
            Some(mut lifted) => {
                let inner = side.opposite();
                *self.branch_mut(side) = lifted.branch_mut(inner).take();
                *lifted.branch_mut(inner) = Some(self.balanced());
                lifted.measure();
                lifted
            }
        }
    }

    fn balanced(mut self: Box<Self>) -> Box<Self> {
        self.measure();
        match self.overloaded() {
            None => self,
            Some(side) => {
                let inner = side.opposite();
                let leaning = self.branch_mut(side).take_if(|child| child.leans(inner));
                if let Some(child) = leaning {
                    *self.branch_mut(side) = Some(child.lifted(inner));
                }
                self.lifted(side).balanced()
            }
        }
    }

    fn with(mut self: Box<Self>, key: Bytes, value: V) -> Box<Self> {
        let side = match key.cmp(&self.key) {
            Ordering::Equal => None,
            Ordering::Less => Some(Side::Left),
            Ordering::Greater => Some(Side::Right),
        };
        match side {
            None => {
                self.value = value;
                self
            }
            Some(side) => {
                let grown = match self.branch_mut(side).take() {
                    None => Self::single(key, value),
                    Some(child) => child.with(key, value),
                };
                *self.branch_mut(side) = Some(grown);
                self.balanced()
            }
        }
    }

    fn part_last(mut self: Box<Self>) -> Parted<V> {
        match self.right.take() {
            None => Parted {
                rest: self.left.take(),
                last: self,
            },
            Some(right) => {
                let parted = right.part_last();
                self.right = parted.rest;
                Parted {
                    rest: Some(self.balanced()),
                    last: parted.last,
                }
            }
        }
    }

    fn without(mut self: Box<Self>, key: &Bytes, removed: &mut Vec<V>) -> Branch<V> {
        let side = match key.cmp(&self.key) {
            Ordering::Equal => None,
            Ordering::Less => Some(Side::Left),
            Ordering::Greater => Some(Side::Right),
        };
        match side {
            None => {
                let rest = match (self.left.take(), self.right.take()) {
                    (Some(left), Some(right)) => {
                        let Parted { rest, mut last } = left.part_last();
                        last.left = rest;
                        last.right = Some(right);
                        Some(last.balanced())
                    }
                    (left, right) => left.or(right),
                };
                removed.push(self.value);
                rest
            }
            Some(side) => {
                let child = self.branch_mut(side).take();
                *self.branch_mut(side) = child.and_then(|child| child.without(key, removed));
                Some(self.balanced())
            }
        }
    }

    fn trimmed(
        mut self: Box<Self>,
        side: Side,
        place: &impl Fn(&Bytes) -> Position,
        felled: &mut Vec<Box<Self>>,
    ) -> Branch<V> {
        match place(&self.key) {
            Position::Within => {
                let inner = self.branch_mut(side.opposite()).take();
                let rest = inner.and_then(|inner| inner.trimmed(side, place, felled));
                felled.push(self);
                rest
            }
            Position::Before | Position::After => {
                let outer = self.branch_mut(side).take();
                *self.branch_mut(side) = outer.and_then(|outer| outer.trimmed(side, place, felled));
                Some(self.balanced())
            }
        }
    }

    fn carved(
        mut self: Box<Self>,
        place: &impl Fn(&Bytes) -> Position,
        felled: &mut Vec<Box<Self>>,
    ) -> Box<Self> {
        match place(&self.key) {
            Position::Before => {
                let right = self.right.take();
                self.right = right.map(|right| right.carved(place, felled));
            }
            Position::After => {
                let left = self.left.take();
                self.left = left.map(|left| left.carved(place, felled));
            }
            Position::Within => {
                let left = self.left.take();
                self.left = left.and_then(|left| left.trimmed(Side::Right, place, felled));
                let right = self.right.take();
                self.right = right.and_then(|right| right.trimmed(Side::Left, place, felled));
            }
        }
        self.balanced()
    }

    fn highest_within(&self, place: &impl Fn(&Bytes) -> Position) -> Option<&Bytes> {
        match place(&self.key) {
            Position::Before => self.right.as_ref()?.highest_within(place),
            Position::After => self.left.as_ref()?.highest_within(place),
            Position::Within => Some(&self.key),
        }
    }
}

fn values_of<V>(mut felled: Vec<Box<Node<V>>>) -> Vec<V> {
    let mut values = Vec::new();
    let mut handled = VecDeque::new();
    while !(handled.is_empty() && felled.is_empty()) {
        let room = HANDLED_AT_ONCE - handled.len();
        handled.extend(from_fn(|| felled.pop()).take(room));
        values.extend(handled.pop_front().map(|mut node| {
            felled.extend([node.left.take(), node.right.take()].into_iter().flatten());
            node.value
        }));
    }
    values
}

#[derive(Clone, Debug)]
pub struct Balanced<V>(Branch<V>);

impl<V> Default for Balanced<V> {
    fn default() -> Self {
        Self(None)
    }
}

impl<V> Balanced<V> {
    pub fn insert(&mut self, key: Bytes, value: V) {
        self.0 = Some(match self.0.take() {
            None => Node::single(key, value),
            Some(root) => root.with(key, value),
        });
    }

    pub fn remove(&mut self, key: &Bytes) -> Option<V> {
        let mut removed = Vec::new();
        self.0 = self
            .0
            .take()
            .and_then(|root| root.without(key, &mut removed));
        removed.pop()
    }

    pub fn carve(&mut self, place: impl Fn(&Bytes) -> Position) -> Vec<V> {
        let root = self.0.as_ref();
        let highest = root.and_then(|root| root.highest_within(&place)).cloned();
        let mut felled = Vec::new();
        self.0 = self.0.take().map(|root| root.carved(&place, &mut felled));
        let highest = highest.and_then(|highest| self.remove(&highest));
        highest.into_iter().chain(values_of(felled)).collect()
    }

    pub fn fell(&mut self) -> Vec<V> {
        self.carve(|_| Position::Within)
    }

    pub fn at_mut(&mut self, key: &Bytes) -> Option<&mut V> {
        let mut branch = &mut self.0;
        while branch.as_ref().is_some_and(|node| node.key != *key) {
            branch = branch.as_mut().map(|node| match *key < node.key {
                true => &mut node.left,
                false => &mut node.right,
            })?;
        }
        branch.as_mut().map(|node| &mut node.value)
    }

    pub fn last_until(&self, key: &Bytes) -> Option<Entry<'_, V>> {
        self.last_where(|known| known <= key)
    }

    pub fn last_before(&self, key: &Bytes) -> Option<Entry<'_, V>> {
        self.last_where(|known| known < key)
    }

    fn last_where(&self, is_low: impl Fn(&Bytes) -> bool) -> Option<Entry<'_, V>> {
        let mut found = None;
        let mut branch = &self.0;
        while let Some(node) = branch {
            branch = match is_low(&node.key) {
                true => {
                    found = Some(Entry {
                        key: &node.key,
                        value: &node.value,
                    });
                    &node.right
                }
                false => &node.left,
            };
        }
        found
    }

    pub fn since(&self, key: &Bytes) -> Walk<'_, V> {
        let mut ahead = Vec::new();
        let mut branch = &self.0;
        while let Some(node) = branch {
            branch = match node.key >= *key {
                true => {
                    ahead.push(node.as_ref());
                    &node.left
                }
                false => &node.right,
            };
        }
        Walk { ahead }
    }

    pub fn iter(&self) -> Walk<'_, V> {
        self.since(&Bytes::new())
    }

    pub fn len(&self) -> usize {
        self.iter().count()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_none()
    }
}

pub struct Walk<'a, V> {
    ahead: Vec<&'a Node<V>>,
}

impl<V> Clone for Walk<'_, V> {
    fn clone(&self) -> Self {
        Self {
            ahead: self.ahead.clone(),
        }
    }
}

impl<'a, V> Iterator for Walk<'a, V> {
    type Item = Entry<'a, V>;

    fn next(&mut self) -> Option<Entry<'a, V>> {
        let node = self.ahead.pop()?;
        let mut branch = &node.right;
        while let Some(later) = branch {
            self.ahead.push(later);
            branch = &later.left;
        }
        Some(Entry {
            key: &node.key,
            value: &node.value,
        })
    }
}
