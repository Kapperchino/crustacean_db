use std::{
    cmp::Ordering,
    hash::{DefaultHasher, Hash, Hasher},
    iter::successors,
    mem::take,
    sync::Arc,
};

use bytes::Bytes;

use crate::key::KeyRange;

pub trait Measure<V>: Clone + Default {
    fn of(key: &Bytes, value: &V) -> Self;
    fn combine(&self, other: &Self) -> Self;
}

impl<V> Measure<V> for () {
    fn of(_key: &Bytes, _value: &V) -> Self {}

    fn combine(&self, _other: &Self) -> Self {}
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Entry<'a, V> {
    pub key: &'a Bytes,
    pub value: &'a V,
}

pub struct Split<V, M> {
    pub before: Treap<V, M>,
    pub after: Treap<V, M>,
}

#[derive(Clone)]
struct Node<V, M> {
    key: Bytes,
    value: V,
    priority: u64,
    left: Treap<V, M>,
    right: Treap<V, M>,
    len: usize,
    measure: M,
}

impl<V: Clone, M: Measure<V>> Node<V, M> {
    fn leaf(key: Bytes, value: V) -> Self {
        let mut hasher = DefaultHasher::new();
        key.hash(&mut hasher);
        Self {
            measure: M::of(&key, &value),
            priority: hasher.finish(),
            left: Treap::default(),
            right: Treap::default(),
            len: 1,
            key,
            value,
        }
    }

    fn refresh(&mut self) {
        self.len = self.left.len() + 1 + self.right.len();
        self.measure = self
            .left
            .measure()
            .combine(&M::of(&self.key, &self.value))
            .combine(&self.right.measure());
    }

    fn entry(&self) -> Entry<'_, V> {
        Entry {
            key: &self.key,
            value: &self.value,
        }
    }
}

pub struct Treap<V, M>(Option<Arc<Node<V, M>>>);

impl<V, M> Clone for Treap<V, M> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<V, M> Default for Treap<V, M> {
    fn default() -> Self {
        Self(None)
    }
}

impl<V: Clone, M: Measure<V>> Treap<V, M> {
    pub fn singleton(key: Bytes, value: V) -> Self {
        Self(Some(Arc::new(Node::leaf(key, value))))
    }

    pub fn len(&self) -> usize {
        self.0.as_deref().map_or(0, |node| node.len)
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_none()
    }

    pub fn measure(&self) -> M {
        self.0
            .as_deref()
            .map_or_else(M::default, |node| node.measure.clone())
    }

    pub fn split(mut self, key: &[u8]) -> Split<V, M> {
        match self.0.as_mut().map(Arc::make_mut) {
            None => Split {
                before: Self::default(),
                after: Self::default(),
            },
            Some(node) if node.key.as_ref() < key => {
                let Split { before, after } = take(&mut node.right).split(key);
                node.right = before;
                node.refresh();
                Split {
                    before: self,
                    after,
                }
            }
            Some(node) => {
                let Split { before, after } = take(&mut node.left).split(key);
                node.left = after;
                node.refresh();
                Split {
                    before,
                    after: self,
                }
            }
        }
    }

    pub fn join(mut self, mut other: Self) -> Self {
        match (self.0.as_mut(), other.0.as_mut()) {
            (None, _) => other,
            (_, None) => self,
            (Some(left), Some(right)) => match left.priority.cmp(&right.priority) {
                Ordering::Less => {
                    let node = Arc::make_mut(right);
                    node.left = self.join(take(&mut node.left));
                    node.refresh();
                    other
                }
                _ => {
                    let node = Arc::make_mut(left);
                    node.right = take(&mut node.right).join(other);
                    node.refresh();
                    self
                }
            },
        }
    }

    pub fn insert(self, key: Bytes, value: V) -> Self {
        self.place(Node::leaf(key, value))
    }

    fn place(mut self, mut leaf: Node<V, M>) -> Self {
        match self.0.as_mut().map(Arc::make_mut) {
            None => Self(Some(Arc::new(leaf))),
            Some(node) => match (leaf.key.cmp(&node.key), leaf.priority.cmp(&node.priority)) {
                (Ordering::Equal, _) => {
                    node.value = leaf.value;
                    node.refresh();
                    self
                }
                (_, Ordering::Greater) => {
                    let Split { before, after } = self.split(&leaf.key);
                    leaf.left = before;
                    leaf.right = after;
                    leaf.refresh();
                    Self(Some(Arc::new(leaf)))
                }
                (Ordering::Less, _) => {
                    node.left = take(&mut node.left).place(leaf);
                    node.refresh();
                    self
                }
                (Ordering::Greater, _) => {
                    node.right = take(&mut node.right).place(leaf);
                    node.refresh();
                    self
                }
            },
        }
    }

    pub fn range(&self, range: &KeyRange) -> Self {
        let from = self.clone().split(range.begin()).after;
        from.split(range.end()).before
    }

    pub fn without(self, range: &KeyRange) -> Self {
        let Split { before, after } = self.split(range.begin());
        before.join(after.split(range.end()).after)
    }

    pub fn get(&self, key: &[u8]) -> Option<&V> {
        self.0
            .as_deref()
            .and_then(|node| match key.cmp(node.key.as_ref()) {
                Ordering::Less => node.left.get(key),
                Ordering::Equal => Some(&node.value),
                Ordering::Greater => node.right.get(key),
            })
    }

    pub fn rank(&self, key: &[u8]) -> usize {
        self.0
            .as_deref()
            .map_or(0, |node| match node.key.as_ref().cmp(key) {
                Ordering::Less => node.left.len() + 1 + node.right.rank(key),
                _ => node.left.rank(key),
            })
    }

    pub fn nth(&self, index: usize) -> Option<Entry<'_, V>> {
        self.0
            .as_deref()
            .and_then(|node| match index.cmp(&node.left.len()) {
                Ordering::Less => node.left.nth(index),
                Ordering::Equal => Some(node.entry()),
                Ordering::Greater => node.right.nth(index - node.left.len() - 1),
            })
    }

    pub fn last(&self) -> Option<Entry<'_, V>> {
        self.len().checked_sub(1).and_then(|index| self.nth(index))
    }

    pub fn floor(&self, key: &[u8]) -> Option<Entry<'_, V>> {
        self.0
            .as_deref()
            .and_then(|node| match node.key.as_ref().cmp(key) {
                Ordering::Less => node.right.floor(key).or(Some(node.entry())),
                Ordering::Equal => Some(node.entry()),
                Ordering::Greater => node.left.floor(key),
            })
    }

    pub fn iter(&self) -> Iter<'_, V, M> {
        Iter {
            front: self.left_edge().collect(),
            back: self.right_edge().collect(),
            remaining: self.len(),
        }
    }

    pub fn within(&self, range: &KeyRange) -> Iter<'_, V, M> {
        Iter {
            front: self
                .path(range.begin())
                .filter(|node| node.key >= range.begin())
                .collect(),
            back: self
                .path(range.end())
                .filter(|node| node.key < range.end())
                .collect(),
            remaining: self.rank(range.end()) - self.rank(range.begin()),
        }
    }

    pub fn starting_at(&self, key: &[u8]) -> Iter<'_, V, M> {
        Iter {
            front: self
                .path(key)
                .filter(|node| node.key.as_ref() >= key)
                .collect(),
            back: self.right_edge().collect(),
            remaining: self.len() - self.rank(key),
        }
    }

    fn path(&self, key: &[u8]) -> impl Iterator<Item = &Node<V, M>> {
        successors(self.0.as_deref(), move |node| {
            match node.key.as_ref().cmp(key) {
                Ordering::Less => &node.right,
                Ordering::Equal | Ordering::Greater => &node.left,
            }
            .0
            .as_deref()
        })
    }

    fn left_edge(&self) -> impl Iterator<Item = &Node<V, M>> {
        successors(self.0.as_deref(), |node| node.left.0.as_deref())
    }

    fn right_edge(&self) -> impl Iterator<Item = &Node<V, M>> {
        successors(self.0.as_deref(), |node| node.right.0.as_deref())
    }
}

pub struct Iter<'a, V, M> {
    front: Vec<&'a Node<V, M>>,
    back: Vec<&'a Node<V, M>>,
    remaining: usize,
}

impl<'a, V: Clone, M: Measure<V>> Iterator for Iter<'a, V, M> {
    type Item = Entry<'a, V>;

    fn next(&mut self) -> Option<Entry<'a, V>> {
        self.remaining = self.remaining.checked_sub(1)?;
        let node = self.front.pop()?;
        self.front.extend(node.right.left_edge());
        Some(node.entry())
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        (self.remaining, Some(self.remaining))
    }
}

impl<'a, V: Clone, M: Measure<V>> DoubleEndedIterator for Iter<'a, V, M> {
    fn next_back(&mut self) -> Option<Entry<'a, V>> {
        self.remaining = self.remaining.checked_sub(1)?;
        let node = self.back.pop()?;
        self.back.extend(node.left.right_edge());
        Some(node.entry())
    }
}

impl<V: Clone, M: Measure<V>> ExactSizeIterator for Iter<'_, V, M> {}
