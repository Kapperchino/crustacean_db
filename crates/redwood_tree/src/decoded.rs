use std::{
    cell::{Cell, Ref, RefCell},
    ops::Range,
};

use crate::{
    arena::ArenaSize,
    delta::Neighbour,
    record::Record,
    tree::{HEADER_SIZE, Reach, Side, Tree},
};

pub const NODE_FOOTPRINT: usize = 28;
const INITIAL_NODES: usize = 10;

pub type Meter = &'static Cell<i64>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NodeId(u16);

#[derive(Clone, Copy, Debug, Default)]
struct Slot {
    start: u32,
    length: u32,
}

impl Slot {
    fn range(self) -> Range<usize> {
        self.start as usize..(self.start + self.length) as usize
    }
}

#[derive(Clone, Copy, Debug, Default)]
struct Bound {
    key: Slot,
    value: Option<Slot>,
}

#[derive(Debug)]
enum Value<'a> {
    Encoded(&'a [u8]),
    Kept(Ref<'a, [u8]>),
}

#[derive(Debug)]
pub struct Item<'a> {
    key: Ref<'a, [u8]>,
    value: Option<Value<'a>>,
}

impl Item<'_> {
    pub fn record(&self) -> Record<'_> {
        Record {
            key: &self.key,
            value: self.value.as_ref().map(|value| match value {
                Value::Encoded(bytes) => *bytes,
                Value::Kept(bytes) => bytes,
            }),
        }
    }
}

#[derive(Clone, Copy, Debug)]
struct Children {
    left: Option<NodeId>,
    right: Option<NodeId>,
}

#[derive(Clone, Copy, Debug)]
pub struct Ancestors {
    pub lower: Option<NodeId>,
    pub upper: Option<NodeId>,
}

#[derive(Clone, Copy, Debug)]
struct Node {
    offset: u32,
    ancestors: Ancestors,
    children: Children,
    key: Option<Slot>,
}

#[derive(Debug)]
struct Decoded {
    bytes: Vec<u8>,
    nodes: Vec<Node>,
    lower: Bound,
    upper: Bound,
    arena: ArenaSize,
}

#[derive(Debug)]
pub struct DecodeCache {
    decoded: RefCell<Decoded>,
    meter: Option<Meter>,
    published: Cell<i64>,
}

impl DecodeCache {
    pub fn new(lower: Record<'_>, upper: Record<'_>, meter: Option<Meter>) -> Self {
        let mut decoded = Decoded {
            bytes: Vec::with_capacity(lower.bytes() + upper.bytes()),
            nodes: Vec::with_capacity(INITIAL_NODES),
            lower: Bound::default(),
            upper: Bound::default(),
            arena: ArenaSize::default(),
        };
        decoded.lower = decoded.keep_bound(lower);
        decoded.upper = decoded.keep_bound(upper);
        Self {
            decoded: RefCell::new(decoded),
            meter,
            published: Cell::new(0),
        }
    }

    pub fn publish(&self) {
        let footprint = self.decoded.borrow().footprint() as i64;
        self.adjust(footprint - self.published.replace(footprint));
    }

    pub fn footprint(&self) -> usize {
        self.decoded.borrow().footprint()
    }

    pub fn reach(&self) -> Reach {
        let decoded = self.decoded.borrow();
        Reach {
            lower: decoded.lower.key.length as usize,
            upper: decoded.upper.key.length as usize,
        }
    }

    fn adjust(&self, change: i64) {
        if let Some(meter) = self.meter {
            meter.set(meter.get() + change);
        }
    }

    pub fn root(&self, tree: Tree<'_>) -> Option<NodeId> {
        let mut decoded = self.decoded.borrow_mut();
        match decoded.nodes.is_empty() {
            false => Some(NodeId(0)),
            true => tree.root().map(|offset| {
                decoded.discover(
                    offset,
                    Ancestors {
                        lower: None,
                        upper: None,
                    },
                )
            }),
        }
    }

    pub fn offset(&self, node: NodeId) -> usize {
        self.decoded.borrow().node(node).offset as usize
    }

    pub fn ancestors(&self, node: NodeId) -> Ancestors {
        self.decoded.borrow().node(node).ancestors
    }

    pub fn child(&self, tree: Tree<'_>, parent: NodeId, side: Side) -> Option<NodeId> {
        let mut decoded = self.decoded.borrow_mut();
        let known = *decoded.node(parent);
        tree.child(known.offset as usize, side).map(|offset| {
            known
                .child(side)
                .unwrap_or_else(|| decoded.attach(parent, side, offset))
        })
    }

    pub fn item<'a>(&'a self, tree: Tree<'a>, node: NodeId) -> Item<'a> {
        let known = *self.decoded.borrow().node(node);
        let key = known
            .key
            .unwrap_or_else(|| self.decoded.borrow_mut().decode(tree, node));
        Item {
            key: self.kept(key),
            value: tree
                .delta(known.offset as usize)
                .value()
                .map(Value::Encoded),
        }
    }

    pub fn lower(&self) -> Item<'_> {
        let bound = self.decoded.borrow().lower;
        self.bound(bound)
    }

    pub fn upper(&self) -> Item<'_> {
        let bound = self.decoded.borrow().upper;
        self.bound(bound)
    }

    fn bound(&self, bound: Bound) -> Item<'_> {
        Item {
            key: self.kept(bound.key),
            value: bound.value.map(|value| Value::Kept(self.kept(value))),
        }
    }

    fn kept(&self, slot: Slot) -> Ref<'_, [u8]> {
        Ref::map(self.decoded.borrow(), |decoded| {
            &decoded.bytes[slot.range()]
        })
    }

    pub fn adopt(&self, parent: NodeId, side: Side, offset: usize, key: &[u8]) {
        let mut decoded = self.decoded.borrow_mut();
        let node = decoded.attach(parent, side, offset);
        let slot = decoded.keep(key);
        decoded.node_mut(node).key = Some(slot);
    }
}

impl Drop for DecodeCache {
    fn drop(&mut self) {
        self.adjust(-self.published.get());
    }
}

impl Node {
    fn child(&self, side: Side) -> Option<NodeId> {
        match side {
            Side::Left => self.children.left,
            Side::Right => self.children.right,
        }
    }

    fn child_ancestors(&self, own: NodeId, side: Side) -> Ancestors {
        match side {
            Side::Left => Ancestors {
                upper: Some(own),
                ..self.ancestors
            },
            Side::Right => Ancestors {
                lower: Some(own),
                ..self.ancestors
            },
        }
    }
}

impl Decoded {
    fn node(&self, id: NodeId) -> &Node {
        &self.nodes[usize::from(id.0)]
    }

    fn node_mut(&mut self, id: NodeId) -> &mut Node {
        &mut self.nodes[usize::from(id.0)]
    }

    fn footprint(&self) -> usize {
        HEADER_SIZE + self.arena.estimate() + self.nodes.capacity() * NODE_FOOTPRINT
    }

    fn keep_bound(&mut self, bound: Record<'_>) -> Bound {
        Bound {
            key: self.keep(bound.key),
            value: bound.value.map(|value| self.keep(value)),
        }
    }

    fn keep(&mut self, bytes: &[u8]) -> Slot {
        let start = self.bytes.len() as u32;
        self.bytes.extend_from_slice(bytes);
        self.arena.allocate(bytes.len());
        Slot {
            start,
            length: bytes.len() as u32,
        }
    }

    fn discover(&mut self, offset: usize, ancestors: Ancestors) -> NodeId {
        let id = NodeId(self.nodes.len() as u16);
        self.reserve_node();
        self.nodes.push(Node {
            offset: offset as u32,
            ancestors,
            children: Children {
                left: None,
                right: None,
            },
            key: None,
        });
        id
    }

    fn reserve_node(&mut self) {
        let count = self.nodes.len();
        if count == self.nodes.capacity() {
            self.nodes.reserve_exact(count);
        }
    }

    fn attach(&mut self, parent: NodeId, side: Side, offset: usize) -> NodeId {
        let ancestors = self.node(parent).child_ancestors(parent, side);
        let child = self.discover(offset, ancestors);
        let children = &mut self.node_mut(parent).children;
        match side {
            Side::Left => children.left = Some(child),
            Side::Right => children.right = Some(child),
        }
        child
    }

    fn decode(&mut self, tree: Tree<'_>, id: NodeId) -> Slot {
        let node = *self.node(id);
        node.key.unwrap_or_else(|| {
            let delta = tree.delta(node.offset as usize);
            let base = match delta.neighbour() {
                Neighbour::Previous => node
                    .ancestors
                    .lower
                    .map_or(self.lower.key, |ancestor| self.decode(tree, ancestor)),
                Neighbour::Next => node
                    .ancestors
                    .upper
                    .map_or(self.upper.key, |ancestor| self.decode(tree, ancestor)),
            };
            let prefix = Slot {
                length: delta.prefix_length() as u32,
                ..base
            };
            let slot = self.completed(prefix, delta.suffix());
            self.node_mut(id).key = Some(slot);
            slot
        })
    }

    fn completed(&mut self, prefix: Slot, suffix: &[u8]) -> Slot {
        match suffix {
            [] => prefix,
            _ => {
                let slot = Slot {
                    start: self.bytes.len() as u32,
                    length: prefix.length + suffix.len() as u32,
                };
                self.bytes.extend_from_within(prefix.range());
                self.bytes.extend_from_slice(suffix);
                self.arena.allocate(slot.length as usize);
                slot
            }
        }
    }
}
