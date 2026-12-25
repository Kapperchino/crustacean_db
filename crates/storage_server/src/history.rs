use std::{cell::RefCell, cmp::Ordering, collections::VecDeque, ops::ControlFlow, rc::Rc};

use bytes::Bytes;
use crustacean_core::version::Version;
use crustacean_storage::table::Order;

pub type Draw = fn() -> u32;

type Link<V> = Option<Rc<Node<V>>>;

#[derive(Clone, Copy, PartialEq, Eq)]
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

    fn visited_first(order: Order) -> Self {
        match order {
            Order::Ascending => Self::Left,
            Order::Descending => Self::Right,
        }
    }
}

enum Amendment<V> {
    Unused,
    Used { side: Side, child: Link<V> },
}

struct Links<V> {
    changed: Version,
    left: Link<V>,
    right: Link<V>,
    amendment: Amendment<V>,
}

enum Revision<V> {
    InPlace,
    Copied(Links<V>),
}

impl<V> Links<V> {
    fn new(left: Link<V>, right: Link<V>, at: Version) -> Self {
        Self {
            changed: at,
            left,
            right,
            amendment: Amendment::Unused,
        }
    }

    fn child(&self, side: Side, at: Version) -> &Link<V> {
        match (&self.amendment, side) {
            (
                Amendment::Used {
                    side: amended,
                    child,
                },
                _,
            ) if *amended == side && self.changed <= at => child,
            (_, Side::Left) => &self.left,
            (_, Side::Right) => &self.right,
        }
    }

    fn replacing(&self, side: Side, child: Link<V>, at: Version) -> Self {
        let kept = self.child(side.opposite(), at).clone();
        match side {
            Side::Left => Self::new(child, kept, at),
            Side::Right => Self::new(kept, child, at),
        }
    }

    fn revise(&mut self, side: Side, child: Link<V>, at: Version) -> Revision<V> {
        let current = self.changed == at;
        match (&mut self.amendment, side) {
            (
                Amendment::Used {
                    side: amended,
                    child: latest,
                },
                _,
            ) if current && *amended == side => {
                *latest = child;
                Revision::InPlace
            }
            (Amendment::Used { .. }, _) => {
                let copy = self.replacing(side, child, at);
                if current {
                    self.retract();
                }
                Revision::Copied(copy)
            }
            (Amendment::Unused, Side::Left) if current => {
                self.left = child;
                Revision::InPlace
            }
            (Amendment::Unused, Side::Right) if current => {
                self.right = child;
                Revision::InPlace
            }
            (Amendment::Unused, _) => {
                self.changed = at;
                self.amendment = Amendment::Used { side, child };
                Revision::InPlace
            }
        }
    }

    fn retract(&mut self) {
        if let Amendment::Used { child, .. } = &mut self.amendment {
            *child = None;
        }
    }

    fn take_unshared(&mut self) -> impl Iterator<Item = Rc<Node<V>>> {
        let amended = match &mut self.amendment {
            Amendment::Unused => None,
            Amendment::Used { child, .. } => Some(child),
        };
        [Some(&mut self.left), Some(&mut self.right), amended]
            .into_iter()
            .flatten()
            .filter_map(|child| child.take_if(|child| Rc::strong_count(child) == 1))
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Shape {
    pub entries: usize,
    pub height: usize,
}

#[derive(Clone, Copy)]
struct Bounds<'a> {
    after: Option<&'a Bytes>,
    before: Option<&'a Bytes>,
}

impl Bounds<'_> {
    fn include(&self, key: &Bytes) -> bool {
        self.after.is_none_or(|after| after <= key)
            && self.before.is_none_or(|before| key <= before)
    }
}

struct Node<V> {
    key: Bytes,
    value: V,
    priority: u32,
    links: RefCell<Links<V>>,
}

impl<V> Node<V> {
    fn child(&self, side: Side, at: Version) -> Link<V> {
        self.links.borrow().child(side, at).clone()
    }

    fn holds(&self, side: Side, child: &Link<V>, at: Version) -> bool {
        match (self.links.borrow().child(side, at), child) {
            (Some(held), Some(child)) => Rc::ptr_eq(held, child),
            (held, child) => held.is_none() && child.is_none(),
        }
    }

    fn nearest(
        link: &Link<V>,
        order: Order,
        includes: &impl Fn(&[u8]) -> bool,
        at: Version,
    ) -> Link<V> {
        let node = link.as_ref()?;
        let links = node.links.borrow();
        let first = Side::visited_first(order);
        match includes(&node.key) {
            true => Self::nearest(links.child(first, at), order, includes, at)
                .or_else(|| Some(node.clone())),
            false => Self::nearest(links.child(first.opposite(), at), order, includes, at),
        }
    }

    fn shape(link: &Link<V>, within: Bounds, most: u32, at: Version) -> Option<Shape> {
        match link {
            None => Some(Shape::default()),
            Some(node) if within.include(&node.key) && node.priority <= most => {
                let links = node.links.borrow();
                let lower = Bounds {
                    before: Some(&node.key),
                    ..within
                };
                let upper = Bounds {
                    after: Some(&node.key),
                    ..within
                };
                let left = Self::shape(links.child(Side::Left, at), lower, node.priority, at)?;
                let right = Self::shape(links.child(Side::Right, at), upper, node.priority, at)?;
                Some(Shape {
                    entries: left.entries + right.entries + 1,
                    height: left.height.max(right.height) + 1,
                })
            }
            Some(_) => None,
        }
    }

    fn walk<B>(
        link: &Link<V>,
        order: Order,
        includes: &impl Fn(&[u8]) -> bool,
        visit: &mut impl FnMut(&Bytes, &V) -> ControlFlow<B>,
        at: Version,
    ) -> ControlFlow<B> {
        let first = Side::visited_first(order);
        match link {
            None => ControlFlow::Continue(()),
            Some(node) if includes(&node.key) => {
                let links = node.links.borrow();
                Self::walk(links.child(first, at), order, includes, visit, at)?;
                visit(&node.key, &node.value)?;
                Self::walk_all(links.child(first.opposite(), at), order, visit, at)
            }
            Some(node) => {
                let links = node.links.borrow();
                Self::walk(
                    links.child(first.opposite(), at),
                    order,
                    includes,
                    visit,
                    at,
                )
            }
        }
    }

    fn walk_all<B>(
        link: &Link<V>,
        order: Order,
        visit: &mut impl FnMut(&Bytes, &V) -> ControlFlow<B>,
        at: Version,
    ) -> ControlFlow<B> {
        match link {
            None => ControlFlow::Continue(()),
            Some(node) => {
                let links = node.links.borrow();
                let first = Side::visited_first(order);
                Self::walk_all(links.child(first, at), order, visit, at)?;
                visit(&node.key, &node.value)?;
                Self::walk_all(links.child(first.opposite(), at), order, visit, at)
            }
        }
    }
}

impl<V: Clone> Node<V> {
    fn with_links(&self, value: V, links: Links<V>) -> Rc<Self> {
        Rc::new(Self {
            key: self.key.clone(),
            value,
            priority: self.priority,
            links: RefCell::new(links),
        })
    }

    fn with_child(self: Rc<Self>, side: Side, child: Link<V>, at: Version) -> Rc<Self> {
        let revision = match self.holds(side, &child, at) {
            true => Revision::InPlace,
            false => self.links.borrow_mut().revise(side, child, at),
        };
        match revision {
            Revision::InPlace => self,
            Revision::Copied(links) => self.with_links(self.value.clone(), links),
        }
    }

    fn rotated(self: Rc<Self>, down: Side, at: Version) -> Rc<Self> {
        let up = down.opposite();
        let raised = self
            .child(up, at)
            .expect("a rotation raises an existing child");
        let inner = raised.child(down, at);
        let lowered = self.with_child(up, inner, at);
        raised.with_child(down, Some(lowered), at)
    }

    fn placed(link: Link<V>, key: Bytes, value: V, draw: Draw, at: Version) -> Rc<Self> {
        match link {
            None => Rc::new(Self {
                key,
                value,
                priority: draw(),
                links: RefCell::new(Links::new(None, None, at)),
            }),
            Some(node) => match key.cmp(&node.key) {
                Ordering::Equal => {
                    let links =
                        Links::new(node.child(Side::Left, at), node.child(Side::Right, at), at);
                    node.with_links(value, links)
                }
                Ordering::Less => node.placed_beneath(Side::Left, key, value, draw, at),
                Ordering::Greater => node.placed_beneath(Side::Right, key, value, draw, at),
            },
        }
    }

    fn placed_beneath(
        self: Rc<Self>,
        side: Side,
        key: Bytes,
        value: V,
        draw: Draw,
        at: Version,
    ) -> Rc<Self> {
        let child = Self::placed(self.child(side, at), key, value, draw, at);
        let promoted = child.priority > self.priority;
        let node = self.with_child(side, Some(child), at);
        match promoted {
            true => node.rotated(side.opposite(), at),
            false => node,
        }
    }

    fn without_root(self: Rc<Self>, at: Version) -> Link<V> {
        match (self.child(Side::Left, at), self.child(Side::Right, at)) {
            (left, None) => left,
            (None, right) => right,
            (Some(left), Some(right)) => {
                let down = match right.priority < left.priority {
                    true => Side::Right,
                    false => Side::Left,
                };
                let raised = self.rotated(down, at);
                let rest = raised
                    .child(down, at)
                    .and_then(|lowered| lowered.without_root(at));
                Some(raised.with_child(down, rest, at))
            }
        }
    }

    fn without_key(link: Link<V>, key: &[u8], at: Version) -> Link<V> {
        let node = link?;
        let side = match key.cmp(&node.key) {
            Ordering::Less => Some(Side::Left),
            Ordering::Equal => None,
            Ordering::Greater => Some(Side::Right),
        };
        match side {
            None => node.without_root(at),
            Some(side) => {
                let child = Self::without_key(node.child(side, at), key, at);
                Some(node.with_child(side, child, at))
            }
        }
    }

    fn without_range(link: Link<V>, begin: &[u8], end: &[u8], at: Version) -> Link<V> {
        let node = link?;
        match (begin.cmp(&node.key), node.key.as_ref() < end) {
            (Ordering::Less, false) => {
                let child = Self::without_range(node.child(Side::Left, at), begin, end, at);
                Some(node.with_child(Side::Left, child, at))
            }
            (Ordering::Greater, true) => {
                let child = Self::without_range(node.child(Side::Right, at), begin, end, at);
                Some(node.with_child(Side::Right, child, at))
            }
            (Ordering::Less, true) => node
                .trimmed(Side::Left, begin, at)
                .trimmed(Side::Right, end, at)
                .without_root(at),
            (Ordering::Equal, true) => node.trimmed(Side::Right, end, at).without_root(at),
            (Ordering::Equal | Ordering::Greater, false) => Some(node),
        }
    }

    fn trimmed(self: Rc<Self>, side: Side, pivot: &[u8], at: Version) -> Rc<Self> {
        let child = Self::cut(self.child(side, at), side.opposite(), pivot, at);
        self.with_child(side, child, at)
    }

    fn cut(link: Link<V>, beyond: Side, pivot: &[u8], at: Version) -> Link<V> {
        let node = link?;
        let side = match node.key.as_ref() < pivot {
            true => Side::Left,
            false => Side::Right,
        };
        match side == beyond {
            true => Self::cut(node.child(beyond.opposite(), at), beyond, pivot, at),
            false => {
                let child = Self::cut(node.child(beyond, at), beyond, pivot, at);
                Some(node.with_child(beyond, child, at))
            }
        }
    }
}

pub struct Entry<V>(Rc<Node<V>>);

impl<V> Entry<V> {
    pub fn key(&self) -> &Bytes {
        &self.0.key
    }

    pub fn value(&self) -> &V {
        &self.0.value
    }
}

pub struct Snapshot<V> {
    version: Version,
    root: Link<V>,
}

impl<V> Clone for Snapshot<V> {
    fn clone(&self) -> Self {
        Self {
            version: self.version,
            root: self.root.clone(),
        }
    }
}

impl<V> Snapshot<V> {
    pub fn nearest(&self, order: Order, includes: impl Fn(&[u8]) -> bool) -> Option<Entry<V>> {
        Node::nearest(&self.root, order, &includes, self.version).map(Entry)
    }

    pub fn floor(&self, key: &[u8]) -> Option<Entry<V>> {
        self.nearest(Order::Descending, |other| other <= key)
    }

    pub fn before(&self, key: &[u8]) -> Option<Entry<V>> {
        self.nearest(Order::Descending, |other| other < key)
    }

    pub fn ceiling(&self, key: &[u8]) -> Option<Entry<V>> {
        self.nearest(Order::Ascending, |other| other >= key)
    }

    pub fn after(&self, key: &[u8]) -> Option<Entry<V>> {
        self.nearest(Order::Ascending, |other| other > key)
    }

    pub fn shape(&self) -> Option<Shape> {
        let everything = Bounds {
            after: None,
            before: None,
        };
        Node::shape(&self.root, everything, u32::MAX, self.version)
    }

    pub fn walk<B>(
        &self,
        order: Order,
        includes: impl Fn(&[u8]) -> bool,
        mut visit: impl FnMut(&Bytes, &V) -> ControlFlow<B>,
    ) -> ControlFlow<B> {
        Node::walk(&self.root, order, &includes, &mut visit, self.version)
    }
}

pub struct Discarded<V>(Vec<Rc<Node<V>>>);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Release {
    Partial,
    Complete,
}

impl<V> Discarded<V> {
    pub fn release(&mut self, most: usize) -> Release {
        let released = (0..most).map_while(|_| self.release_next()).count();
        match released == most {
            true => Release::Partial,
            false => Release::Complete,
        }
    }

    fn release_next(&mut self) -> Option<()> {
        let node = self.0.pop()?;
        self.0.extend(node.links.borrow_mut().take_unshared());
        Some(())
    }

    pub fn pin(&self) -> Pinned<V> {
        Pinned(self.0.clone())
    }
}

pub struct Pinned<V>(#[allow(dead_code)] Vec<Rc<Node<V>>>);

pub struct History<V> {
    snapshots: VecDeque<Snapshot<V>>,
    draw: Draw,
}

impl<V: Clone> History<V> {
    pub fn new(draw: Draw) -> Self {
        let empty = Snapshot {
            version: Version(0),
            root: None,
        };
        Self {
            snapshots: [empty].into(),
            draw,
        }
    }

    pub fn oldest_version(&self) -> Version {
        self.snapshots[0].version
    }

    pub fn latest_version(&self) -> Version {
        self.latest().version
    }

    pub fn latest(&self) -> &Snapshot<V> {
        self.snapshots
            .back()
            .expect("the latest version is always retained")
    }

    pub fn at(&self, version: Version) -> Snapshot<V> {
        let index = self
            .index_at(version)
            .expect("the version is still retained");
        Snapshot {
            version,
            root: self.snapshots[index].root.clone(),
        }
    }

    pub fn advance(&mut self, version: Version) {
        let latest = self.latest_version();
        assert!(version >= latest, "versions never decrease");
        if version > latest {
            let snapshot = self.at(version);
            self.snapshots.push_back(snapshot);
        }
    }

    pub fn forget_before(&mut self, oldest: Version) -> Discarded<V> {
        assert!(
            oldest <= self.latest_version(),
            "the latest version is always retained"
        );
        let kept = self
            .index_at(oldest)
            .expect("the version is still retained");
        self.snapshots[kept].version = oldest;
        let mut roots: Vec<_> = self
            .snapshots
            .drain(..kept)
            .filter_map(|snapshot| snapshot.root)
            .collect();
        roots.dedup_by(|next, previous| Rc::ptr_eq(next, previous));
        let unshared = roots
            .iter()
            .filter(|root| Rc::strong_count(root) == 1)
            .cloned()
            .collect();
        Discarded(unshared)
    }

    pub fn insert(&mut self, key: Bytes, value: V) {
        let draw = self.draw;
        self.change(|root, at| Some(Node::placed(root, key, value, draw, at)));
    }

    pub fn remove(&mut self, key: &[u8]) {
        self.change(|root, at| Node::without_key(root, key, at));
    }

    pub fn remove_range(&mut self, begin: &[u8], end: &[u8]) {
        self.change(|root, at| Node::without_range(root, begin, end, at));
    }

    fn change(&mut self, revise: impl FnOnce(Link<V>, Version) -> Link<V>) {
        if let Some(latest) = self.snapshots.back_mut() {
            latest.root = revise(latest.root.take(), latest.version);
        }
    }

    fn index_at(&self, version: Version) -> Option<usize> {
        self.snapshots
            .partition_point(|snapshot| snapshot.version <= version)
            .checked_sub(1)
    }
}
