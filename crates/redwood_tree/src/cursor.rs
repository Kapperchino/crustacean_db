use std::{cmp::Ordering, rc::Rc};

use crate::{
    decoded::{DecodeCache, Item, NodeId},
    delta::Presence,
    record::Record,
    tree::{Link, Side, Tree, TreeMut, closest},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Seek {
    LessThan,
    AtMost,
    GreaterThan,
    AtLeast,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Direction {
    Forward,
    Backward,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Placement {
    Placed,
    Refused,
}

#[derive(Clone, Copy)]
struct Found {
    node: NodeId,
    order: Ordering,
    height: usize,
}

pub struct Cursor {
    cache: Rc<DecodeCache>,
    node: Option<NodeId>,
}

impl Clone for Cursor {
    fn clone(&self) -> Self {
        Self {
            cache: self.cache.clone(),
            node: self.node,
        }
    }
}

impl Drop for Cursor {
    fn drop(&mut self) {
        self.cache.publish();
    }
}

impl Cursor {
    pub fn new(cache: Rc<DecodeCache>) -> Self {
        Self { cache, node: None }
    }

    pub fn cache(&self) -> &Rc<DecodeCache> {
        &self.cache
    }

    pub fn publish(&self) {
        self.cache.publish();
    }

    pub fn position(&self) -> Option<NodeId> {
        self.node
    }

    pub fn is_valid(&self) -> bool {
        self.node.is_some()
    }

    pub fn item<'a>(&'a self, tree: Tree<'a>) -> Option<Item<'a>> {
        self.node.map(|node| self.cache.item(tree, node))
    }

    pub fn item_or_upper<'a>(&'a self, tree: Tree<'a>) -> Item<'a> {
        self.item(tree).unwrap_or_else(|| self.cache.upper())
    }

    pub fn decode(&self, tree: Tree<'_>) {
        drop(self.item(tree));
    }

    pub fn following(&self, tree: Tree<'_>) -> Self {
        let mut following = self.clone();
        following.next(tree);
        following
    }

    pub fn value_mut<'a>(&self, tree: &'a mut TreeMut<'_>) -> Option<&'a mut [u8]> {
        self.node
            .and_then(|node| tree.value_mut(self.cache.offset(node)))
    }

    pub fn presence(&self, tree: Tree<'_>) -> Option<Presence> {
        self.node
            .map(|node| tree.delta(self.cache.offset(node)).presence())
    }

    pub fn seek(&mut self, tree: Tree<'_>, sought: Record<'_>, skipped: usize) -> Option<Ordering> {
        let found = self.search(tree, sought, skipped);
        self.node = found.map(|found| found.node);
        found.map(|found| found.order)
    }

    pub fn seek_to(&mut self, tree: Tree<'_>, seek: Seek, sought: Record<'_>, skipped: usize) {
        match (seek, self.seek(tree, sought, skipped)) {
            (Seek::LessThan, Some(Ordering::Less | Ordering::Equal))
            | (Seek::AtMost, Some(Ordering::Less)) => self.step(tree, Side::Left),
            (Seek::GreaterThan, Some(Ordering::Greater | Ordering::Equal))
            | (Seek::AtLeast, Some(Ordering::Greater)) => self.step(tree, Side::Right),
            _ => {}
        }
        self.pass_erased(
            tree,
            match seek {
                Seek::LessThan | Seek::AtMost => Side::Left,
                Seek::GreaterThan | Seek::AtLeast => Side::Right,
            },
        );
    }

    pub fn first(&mut self, tree: Tree<'_>) {
        self.node = self.cache.root(tree);
        self.descend(tree, Side::Left);
        self.pass_erased(tree, Side::Right);
    }

    pub fn last(&mut self, tree: Tree<'_>) {
        self.node = self.cache.root(tree);
        self.descend(tree, Side::Right);
        self.pass_erased(tree, Side::Left);
    }

    pub fn next(&mut self, tree: Tree<'_>) {
        self.step(tree, Side::Right);
        self.pass_erased(tree, Side::Right);
    }

    pub fn previous(&mut self, tree: Tree<'_>) {
        self.step(tree, Side::Left);
        self.pass_erased(tree, Side::Left);
    }

    pub fn advance(&mut self, tree: Tree<'_>, direction: Direction) {
        match (direction, self.is_valid()) {
            (Direction::Forward, true) => self.next(tree),
            (Direction::Forward, false) => self.first(tree),
            (Direction::Backward, true) => self.previous(tree),
            (Direction::Backward, false) => {}
        }
    }

    pub fn erase(&mut self, tree: &mut TreeMut<'_>) {
        if let (Some(node), Some(Presence::Live)) = (self.node, self.presence(tree.view())) {
            tree.set_presence(self.cache.offset(node), Presence::Erased);
        }
        self.next(tree.view());
    }

    pub fn insert(
        &self,
        tree: &mut TreeMut<'_>,
        record: Record<'_>,
        skipped: usize,
        max_height: usize,
    ) -> Placement {
        match self.search(tree.view(), record, skipped) {
            Some(Found {
                node,
                order: Ordering::Equal,
                ..
            }) => self.restore(tree, node),
            Some(found) if found.height <= max_height => self.append(tree, record, skipped, found),
            Some(_) | None => Placement::Refused,
        }
    }

    fn restore(&self, tree: &mut TreeMut<'_>, node: NodeId) -> Placement {
        let offset = self.cache.offset(node);
        match tree.view().delta(offset).presence() {
            Presence::Live => Placement::Refused,
            Presence::Erased => {
                tree.set_presence(offset, Presence::Live);
                Placement::Placed
            }
        }
    }

    fn append(
        &self,
        tree: &mut TreeMut<'_>,
        record: Record<'_>,
        skipped: usize,
        parent: Found,
    ) -> Placement {
        let view = tree.view();
        let ancestors = self.cache.ancestors(parent.node);
        let (side, lower, upper) = match parent.order {
            Ordering::Greater => (Side::Right, Some(parent.node), ancestors.upper),
            Ordering::Less | Ordering::Equal => (Side::Left, ancestors.lower, Some(parent.node)),
        };
        let bound = |ancestor: Option<NodeId>| ancestor.map(|node| self.cache.item(view, node));
        [lower, upper].into_iter().for_each(|ancestor| {
            bound(ancestor);
        });
        let encoding = {
            let lower_item = bound(lower).unwrap_or_else(|| self.cache.lower());
            let upper_item = bound(upper).unwrap_or_else(|| self.cache.upper());
            let (below, above) = (lower_item.record(), upper_item.record());
            let shared = match (lower, upper) {
                (Some(_), Some(_)) => below.shared_prefix(above, skipped),
                _ => 0,
            };
            closest(
                record,
                record.shared_prefix(below, shared),
                record.shared_prefix(above, shared),
            )
        };
        let link = Link {
            parent: self.cache.offset(parent.node),
            side,
            height: parent.height,
        };
        match tree.append(link, &encoding) {
            None => Placement::Refused,
            Some(offset) => {
                self.cache.adopt(parent.node, side, offset, record.key);
                Placement::Placed
            }
        }
    }

    fn search(&self, tree: Tree<'_>, sought: Record<'_>, skipped: usize) -> Option<Found> {
        let visit = |node: NodeId, height: usize| Found {
            node,
            order: sought.compare(self.cache.item(tree, node).record(), skipped),
            height,
        };
        let descend = |found: &Found| {
            let child = match found.order {
                Ordering::Equal => None,
                Ordering::Greater => self.cache.child(tree, found.node, Side::Right),
                Ordering::Less => self.cache.child(tree, found.node, Side::Left),
            };
            child.map(|node| visit(node, found.height + 1))
        };
        std::iter::successors(self.cache.root(tree).map(|node| visit(node, 1)), descend).last()
    }

    fn descend(&mut self, tree: Tree<'_>, side: Side) {
        self.node =
            std::iter::successors(self.node, |node| self.cache.child(tree, *node, side)).last();
    }

    fn step(&mut self, tree: Tree<'_>, side: Side) {
        if let Some(node) = self.node {
            let ancestors = self.cache.ancestors(node);
            let (ancestor, opposite) = match side {
                Side::Left => (ancestors.lower, Side::Right),
                Side::Right => (ancestors.upper, Side::Left),
            };
            match self.cache.child(tree, node, side) {
                None => self.node = ancestor,
                Some(child) => {
                    self.node = Some(child);
                    self.descend(tree, opposite);
                }
            }
        }
    }

    fn pass_erased(&mut self, tree: Tree<'_>, side: Side) {
        while self.presence(tree) == Some(Presence::Erased) {
            self.step(tree, side);
        }
    }
}
