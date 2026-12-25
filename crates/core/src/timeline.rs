use std::ops::Range;

use crate::{interval::Interval, version::Version};

const CAPACITY: usize = 128;
const FILL: usize = 96;
const NEVER: Version = Version(i64::MIN);

struct Keys {
    bytes: Vec<u8>,
    ends: Vec<usize>,
}

impl Keys {
    fn with_capacity(keys: usize, bytes: usize) -> Self {
        let mut ends = Vec::with_capacity(keys + 1);
        ends.push(0);
        Self {
            bytes: Vec::with_capacity(bytes),
            ends,
        }
    }

    fn len(&self) -> usize {
        self.ends.len() - 1
    }

    fn get(&self, index: usize) -> &[u8] {
        &self.bytes[self.ends[index]..self.ends[index + 1]]
    }

    fn push(&mut self, key: &[u8]) {
        self.bytes.extend_from_slice(key);
        self.ends.push(self.bytes.len());
    }

    fn extend(&mut self, source: &Self, run: Range<usize>) {
        let (start, end) = (source.ends[run.start], source.ends[run.end]);
        let shift = self.bytes.len();
        self.bytes.extend_from_slice(&source.bytes[start..end]);
        self.ends.extend(
            source.ends[run.start + 1..=run.end]
                .iter()
                .map(|end| end - start + shift),
        );
    }

    fn count_while(&self, precedes: impl Fn(&[u8]) -> bool) -> usize {
        self.search(0..self.len(), precedes)
    }

    fn advance(&self, from: usize, precedes: impl Fn(&[u8]) -> bool) -> usize {
        let mut open = from..self.len();
        let mut stride = 1;
        while open.len() >= stride && precedes(self.get(open.start + stride - 1)) {
            open.start += stride;
            stride *= 2;
        }
        self.search(open.start..open.end.min(open.start + stride - 1), precedes)
    }

    fn search(&self, within: Range<usize>, precedes: impl Fn(&[u8]) -> bool) -> usize {
        let mut open = within;
        while !open.is_empty() {
            let middle = open.start + open.len() / 2;
            open = match precedes(self.get(middle)) {
                true => middle + 1..open.end,
                false => open.start..middle,
            };
        }
        open.start
    }

    fn overlapping(&self, interval: Interval) -> Range<usize> {
        let begin = interval.begin();
        let started = match interval.is_empty() {
            true => self.count_while(|key| key < begin),
            false => self.count_while(|key| key <= begin),
        };
        started.saturating_sub(1)..self.advance(started, |key| key < interval.end())
    }
}

struct Edit<'a> {
    key: &'a [u8],
    version: Version,
}

enum Level {
    Leaf,
    Branch(Vec<Node>),
}

struct Node {
    keys: Keys,
    versions: Vec<Version>,
    boundaries: usize,
    level: Level,
}

impl Node {
    fn leaf() -> Self {
        Self::leaf_with_capacity(0, 0)
    }

    fn leaf_with_capacity(boundaries: usize, bytes: usize) -> Self {
        Self {
            keys: Keys::with_capacity(boundaries, bytes),
            versions: Vec::with_capacity(boundaries),
            boundaries: 0,
            level: Level::Leaf,
        }
    }

    fn branch(children: Vec<Self>) -> Self {
        let bytes = children.iter().map(|child| child.keys.get(0).len()).sum();
        let mut keys = Keys::with_capacity(children.len(), bytes);
        children
            .iter()
            .for_each(|child| keys.push(child.keys.get(0)));
        Self {
            keys,
            versions: children.iter().map(Self::newest).collect(),
            boundaries: children.iter().map(|child| child.boundaries).sum(),
            level: Level::Branch(children),
        }
    }

    fn above(nodes: Vec<Self>) -> Self {
        match nodes.len() {
            0 => Self::leaf(),
            1 => nodes.into_iter().next().unwrap_or_else(Self::leaf),
            _ => Self::above(grouped(nodes, FILL)),
        }
    }

    fn newest(&self) -> Version {
        self.versions.iter().copied().max().unwrap_or(NEVER)
    }

    fn changed_since(&self, interval: Interval, since: Version) -> bool {
        let touched = self.keys.overlapping(interval);
        let inside = touched.start + 1..touched.end.saturating_sub(1);
        touched
            .filter(|index| self.versions[*index] > since)
            .any(|index| match &self.level {
                Level::Leaf => true,
                Level::Branch(children) => {
                    inside.contains(&index) || children[index].changed_since(interval, since)
                }
            })
    }

    fn push(&mut self, key: &[u8], version: Version) {
        self.keys.push(key);
        self.versions.push(version);
        self.boundaries += 1;
    }

    fn extend(&mut self, source: &Self, run: Range<usize>) {
        self.boundaries += run.len();
        self.keys.extend(&source.keys, run.clone());
        self.versions.extend_from_slice(&source.versions[run]);
    }

    fn rewrite(self, edits: &[Edit], covered: Version) -> Vec<Self> {
        match (edits, covered) {
            ([], NEVER) => vec![self],
            ([], _) => Vec::new(),
            _ => match self.level {
                Level::Leaf => self.rewrite_entries(edits, covered).divided(CAPACITY),
                Level::Branch(children) => rewrite_children(&self.keys, children, edits, covered),
            },
        }
    }

    fn rewrite_entries(&self, edits: &[Edit], covered: Version) -> Self {
        let mut rewritten = Self::leaf_with_capacity(
            self.versions.len() + edits.len(),
            self.keys.bytes.len() + edits.iter().map(|edit| edit.key.len()).sum::<usize>(),
        );
        let (resumed, covered) = edits.iter().fold((0, covered), |(resumed, covered), edit| {
            let reached = self.keys.advance(resumed, |key| key < edit.key);
            let passed = self.keys.advance(reached, |key| key <= edit.key);
            let beneath = passed
                .checked_sub(1)
                .map_or(NEVER, |index| self.versions[index]);
            rewritten.keep(self, resumed..reached, covered);
            rewritten.push(edit.key, edit.version.max(beneath));
            (passed, edit.version)
        });
        rewritten.keep(self, resumed..self.versions.len(), covered);
        rewritten
    }

    fn keep(&mut self, source: &Self, run: Range<usize>, covered: Version) {
        if covered == NEVER {
            self.extend(source, run);
        }
    }

    fn divided(self, limit: usize) -> Vec<Self> {
        let len = self.boundaries;
        match len.div_ceil(limit) {
            0 => Vec::new(),
            1 => vec![self],
            parts => {
                let size = len.div_ceil(parts);
                (0..len)
                    .step_by(size)
                    .map(|start| {
                        let run = start..len.min(start + size);
                        let mut part = Self::leaf_with_capacity(
                            run.len(),
                            self.keys.ends[run.end] - self.keys.ends[run.start],
                        );
                        part.extend(&self, run);
                        part
                    })
                    .collect()
            }
        }
    }

    fn visit(&self, observe: &mut impl FnMut(&[u8], Version)) {
        match &self.level {
            Level::Leaf => (0..self.versions.len())
                .for_each(|index| observe(self.keys.get(index), self.versions[index])),
            Level::Branch(children) => children.iter().for_each(|child| child.visit(observe)),
        }
    }
}

fn grouped(nodes: Vec<Node>, size: usize) -> Vec<Node> {
    let mut remaining = nodes.into_iter();
    std::iter::from_fn(|| {
        Some(remaining.by_ref().take(size).collect::<Vec<_>>()).filter(|group| !group.is_empty())
    })
    .map(Node::branch)
    .collect()
}

fn rewrite_children(
    keys: &Keys,
    children: Vec<Node>,
    edits: &[Edit],
    covered: Version,
) -> Vec<Node> {
    let last = children.len() - 1;
    let mut remaining = edits;
    let mut covered = covered;
    let rewritten: Vec<_> = children
        .into_iter()
        .enumerate()
        .flat_map(|(index, child)| {
            let count = match index == last {
                true => remaining.len(),
                false => {
                    let next = keys.get(index + 1);
                    remaining.iter().take_while(|edit| edit.key < next).count()
                }
            };
            let (own, later) = remaining.split_at(count);
            let nodes = child.rewrite(own, covered);
            covered = own.last().map_or(covered, |edit| edit.version);
            remaining = later;
            nodes
        })
        .collect();
    let size = rewritten
        .len()
        .div_ceil(rewritten.len().div_ceil(CAPACITY).max(1))
        .max(1);
    grouped(rewritten, size)
}

pub struct Timeline(Node);

impl Default for Timeline {
    fn default() -> Self {
        Self(Node::leaf())
    }
}

impl Timeline {
    pub fn changed_since(&self, interval: Interval, since: Version) -> bool {
        self.0.changed_since(interval, since)
    }

    pub fn record<'a>(&mut self, intervals: impl Iterator<Item = Interval<'a>>, version: Version) {
        let edits: Vec<_> = intervals
            .flat_map(|interval| {
                [(interval.begin(), version), (interval.end(), NEVER)]
                    .map(|(key, version)| Edit { key, version })
            })
            .collect();
        let root = std::mem::replace(&mut self.0, Node::leaf());
        self.0 = Node::above(root.rewrite(&edits, NEVER));
    }

    pub fn forget_before(&mut self, horizon: Version) {
        let mut retained = Node::leaf();
        self.0.visit(&mut |key, version| {
            let version = Some(version)
                .filter(|version| *version >= horizon)
                .unwrap_or(NEVER);
            let previous = retained.versions.last().copied().unwrap_or(NEVER);
            if version != previous {
                retained.push(key, version);
            }
        });
        self.0 = Node::above(retained.divided(FILL));
    }

    pub fn boundaries(&self) -> usize {
        self.0.boundaries
    }
}
