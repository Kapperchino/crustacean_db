use crustacean_runtime::fault::Fault;

use crate::{
    delta::{Delta, Encoding, Neighbour, Overhead, Presence, mark},
    record::Record,
};

pub const HEADER_SIZE: usize = 17;
pub const EXTRA_LARGE_NODE_BYTES: usize = 4;

const COUNT: usize = 0;
const USED: usize = 2;
const FREE: usize = 6;
const ERASED: usize = 10;
const INITIAL_HEIGHT: usize = 14;
const MAX_HEIGHT: usize = 15;
const LARGE: usize = 16;

const LARGEST_SMALL_TREE: usize = 0xffff;
const DEEPEST_NODE: usize = 0xff;
const USUAL_PENDING_SPOTS: usize = 32;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Width {
    Small,
    Large,
}

impl Width {
    pub fn of_space(space: usize) -> Self {
        match space {
            0..=LARGEST_SMALL_TREE => Self::Small,
            _ => Self::Large,
        }
    }

    fn offset_size(self) -> usize {
        match self {
            Self::Small => 2,
            Self::Large => 4,
        }
    }

    pub fn node_header(self) -> usize {
        self.offset_size() * 2
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Side {
    Left,
    Right,
}

impl Side {
    fn position(self) -> usize {
        match self {
            Self::Left => 0,
            Self::Right => 1,
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Bounds<'a> {
    pub lower: Record<'a>,
    pub upper: Record<'a>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Reach {
    pub lower: usize,
    pub upper: usize,
}

impl Reach {
    pub const UNKNOWN: Self = Self {
        lower: usize::MAX,
        upper: usize::MAX,
    };
}

struct Spot {
    node: usize,
    depth: usize,
    reach: Reach,
}

impl Spot {
    fn key_length(&self, delta: &Delta<'_>) -> Option<usize> {
        let longest = match delta.neighbour() {
            Neighbour::Previous => self.reach.lower,
            Neighbour::Next => self.reach.upper,
        };
        (self.depth <= DEEPEST_NODE && delta.prefix_length() <= longest)
            .then(|| delta.prefix_length() + delta.suffix().len())
    }

    fn below(&self, node: usize, side: Side, key: usize) -> Self {
        let reach = match side {
            Side::Left => Reach {
                upper: key,
                ..self.reach
            },
            Side::Right => Reach {
                lower: key,
                ..self.reach
            },
        };
        Self {
            node,
            depth: self.depth + 1,
            reach,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Overflow {
    pub needed: usize,
}

#[derive(Clone, Copy, Debug)]
pub struct Tree<'a>(&'a [u8]);

impl<'a> Tree<'a> {
    pub fn new(bytes: &'a [u8]) -> Self {
        Self(bytes)
    }

    pub fn checked(bytes: &'a [u8], reach: Reach) -> Result<Self, Fault> {
        let tree = Self(bytes);
        let is_whole = bytes.len() >= HEADER_SIZE && tree.size() + tree.free_bytes() <= bytes.len();
        is_whole
            .then_some(tree)
            .and_then(|tree| tree.with_whole_nodes(reach))
            .ok_or_else(|| Fault::violated("a stored page is whole"))
    }

    fn with_whole_nodes(self, reach: Reach) -> Option<Self> {
        let mut unseen = self.used_bytes();
        let mut pending = Vec::with_capacity(USUAL_PENDING_SPOTS);
        pending.extend((unseen > 0).then_some(Spot {
            node: HEADER_SIZE,
            depth: 1,
            reach,
        }));
        while let Some(spot) = pending.pop() {
            let start = spot.node + self.width().node_header();
            let delta = Delta::checked(self.0.get(start..self.size())?)?;
            let key = spot.key_length(&delta)?;
            unseen = unseen.checked_sub(self.width().node_header() + delta.size())?;
            [Side::Left, Side::Right].into_iter().try_for_each(|side| {
                let child = self.child(spot.node, side);
                pending.extend(child.map(|child| spot.below(child, side, key)));
                child.is_none_or(|child| child > spot.node).then_some(())
            })?;
        }
        Some(self)
    }

    pub fn len(self) -> usize {
        self.short(COUNT)
    }

    pub fn is_empty(self) -> bool {
        self.len() == 0
    }

    pub fn used_bytes(self) -> usize {
        self.long(USED)
    }

    pub fn free_bytes(self) -> usize {
        self.long(FREE)
    }

    pub fn erased_bytes(self) -> usize {
        self.long(ERASED)
    }

    pub fn size(self) -> usize {
        HEADER_SIZE + self.used_bytes()
    }

    pub fn initial_height(self) -> usize {
        usize::from(self.0[INITIAL_HEIGHT])
    }

    pub fn max_height(self) -> usize {
        usize::from(self.0[MAX_HEIGHT])
    }

    pub fn width(self) -> Width {
        match self.0[LARGE] {
            0 => Width::Small,
            _ => Width::Large,
        }
    }

    pub fn root(self) -> Option<usize> {
        (!self.is_empty()).then_some(HEADER_SIZE)
    }

    pub fn delta(self, node: usize) -> Delta<'a> {
        Delta::at(&self.0[node + self.width().node_header()..])
    }

    pub fn child(self, node: usize, side: Side) -> Option<usize> {
        let width = self.width();
        let at = node + side.position() * width.offset_size();
        let child = match width {
            Width::Small => self.short(at),
            Width::Large => self.long(at),
        };
        (child != 0).then_some(child)
    }

    pub fn live_values(self) -> Vec<&'a [u8]> {
        let mut values = Vec::with_capacity(self.len());
        self.collect_values(self.root(), &mut values);
        values
    }

    fn collect_values(self, node: Option<usize>, values: &mut Vec<&'a [u8]>) {
        if let Some(node) = node {
            let delta = self.delta(node);
            self.collect_values(self.child(node, Side::Left), values);
            values.extend(delta.value().filter(|_| delta.presence() == Presence::Live));
            self.collect_values(self.child(node, Side::Right), values);
        }
    }

    fn short(self, at: usize) -> usize {
        usize::from(u16::from_le_bytes([self.0[at], self.0[at + 1]]))
    }

    fn long(self, at: usize) -> usize {
        self.short(at) | self.short(at + 2) << 16
    }
}

pub struct TreeMut<'a>(&'a mut [u8]);

impl<'a> TreeMut<'a> {
    pub fn new(bytes: &'a mut [u8]) -> Self {
        Self(bytes)
    }

    pub fn build(
        space: &'a mut [u8],
        records: &[Record<'_>],
        bounds: Bounds<'_>,
    ) -> Result<Self, Overflow> {
        let capacity = space.len();
        let mut tree = Self(space);
        let width = Width::of_space(capacity);
        tree.set_short(COUNT, records.len());
        tree.set_long(ERASED, 0);
        tree.0[INITIAL_HEIGHT] = records.len().checked_ilog2().map_or(0, |log| log as u8 + 1);
        tree.0[MAX_HEIGHT] = 0;
        tree.0[LARGE] = match width {
            Width::Small => 0,
            Width::Large => 1,
        };
        let everything = Subtree {
            records,
            bounds,
            shared: bounds.lower.shared_prefix(bounds.upper, 0),
        };
        let end = tree
            .build_subtree(everything, HEADER_SIZE)
            .ok_or_else(|| Overflow {
                needed: HEADER_SIZE + everything.size(width),
            })?;
        tree.set_long(USED, end - HEADER_SIZE);
        tree.set_long(FREE, capacity - end);
        tree.0[end..].fill(0);
        Ok(tree)
    }

    fn build_subtree(&mut self, subtree: Subtree<'_, '_>, node: usize) -> Option<usize> {
        match subtree.records.len().checked_sub(1) {
            None => Some(node),
            Some(others) => {
                let split = subtree.split(others);
                let width = self.view().width();
                let start = node + width.node_header();
                let left = start + split.encoding.write(self.0.get_mut(start..)?)?;
                let right = self.build_subtree(split.left, left)?;
                let end = self.build_subtree(split.right, right)?;
                self.set_child(node, Side::Left, left * usize::from(right != left));
                self.set_child(node, Side::Right, right * usize::from(end != right));
                Some(end)
            }
        }
    }

    pub fn view(&self) -> Tree<'_> {
        Tree(self.0)
    }

    pub fn value_mut(&mut self, node: usize) -> Option<&mut [u8]> {
        let start = node + self.view().width().node_header();
        let within = Delta::at(&self.0[start..]).value_range()?;
        Some(&mut self.0[start + within.start..start + within.end])
    }

    pub fn set_presence(&mut self, node: usize, presence: Presence) {
        let view = self.view();
        let header = view.width().node_header();
        let changed = view.delta(node).size() + header;
        let (count, erased) = match presence {
            Presence::Live => (view.len() + 1, view.erased_bytes().wrapping_sub(changed)),
            Presence::Erased => (view.len().wrapping_sub(1), view.erased_bytes() + changed),
        };
        mark(&mut self.0[node + header], presence);
        self.set_short(COUNT, count);
        self.set_long(ERASED, erased);
    }

    pub fn append(&mut self, link: Link, encoding: &Encoding<'_>) -> Option<usize> {
        let view = self.view();
        let (width, node) = (view.width(), view.size());
        let needed = encoding.size(Overhead::Actual) + width.node_header();
        let remaining = view.free_bytes().checked_sub(needed)?;
        let (used, count) = (view.used_bytes() + needed, view.len() + 1);
        let max_height = view.max_height().max(link.height);
        let start = node + width.node_header();
        encoding.write(self.0.get_mut(start..)?)?;
        self.0[node..start].fill(0);
        self.set_child(link.parent, link.side, node);
        self.set_long(USED, used);
        self.set_long(FREE, remaining);
        self.set_short(COUNT, count);
        self.0[MAX_HEIGHT] = max_height as u8;
        Some(node)
    }

    fn set_child(&mut self, node: usize, side: Side, child: usize) {
        let width = self.view().width();
        let at = node + side.position() * width.offset_size();
        match width {
            Width::Small => self.set_short(at, child),
            Width::Large => self.set_long(at, child),
        }
    }

    fn set_short(&mut self, at: usize, value: usize) {
        self.0[at..at + 2].copy_from_slice(&(value as u16).to_le_bytes());
    }

    fn set_long(&mut self, at: usize, value: usize) {
        self.0[at..at + 4].copy_from_slice(&(value as u32).to_le_bytes());
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Link {
    pub parent: usize,
    pub side: Side,
    pub height: usize,
}

#[derive(Clone, Copy)]
struct Subtree<'s, 'a> {
    records: &'s [Record<'a>],
    bounds: Bounds<'a>,
    shared: usize,
}

struct Split<'s, 'a> {
    encoding: Encoding<'a>,
    left: Subtree<'s, 'a>,
    right: Subtree<'s, 'a>,
}

impl<'s, 'a> Subtree<'s, 'a> {
    fn size(self, width: Width) -> usize {
        self.records.len().checked_sub(1).map_or(0, |others| {
            let split = self.split(others);
            width.node_header()
                + split.encoding.size(Overhead::Actual)
                + split.left.size(width)
                + split.right.size(width)
        })
    }

    fn split(self, others: usize) -> Split<'s, 'a> {
        let (before, rest) = self.records.split_at(root_position(others));
        let (item, after) = (rest[0], &rest[1..]);
        let with_lower = item.shared_prefix(self.bounds.lower, self.shared);
        let with_upper = item.shared_prefix(self.bounds.upper, self.shared);
        Split {
            encoding: closest(item, with_lower, with_upper),
            left: Subtree {
                records: before,
                bounds: Bounds {
                    upper: item,
                    ..self.bounds
                },
                shared: with_lower,
            },
            right: Subtree {
                records: after,
                bounds: Bounds {
                    lower: item,
                    ..self.bounds
                },
                shared: with_upper,
            },
        }
    }
}

pub fn closest(item: Record<'_>, with_lower: usize, with_upper: usize) -> Encoding<'_> {
    match with_lower >= with_upper {
        true => Encoding::new(item, Neighbour::Previous, with_lower),
        false => Encoding::new(item, Neighbour::Next, with_upper),
    }
}

fn root_position(others: usize) -> usize {
    let half = 1 << (others / 2 + 1).ilog2();
    (half * 2 - 1).min(others + 1 - half)
}
