use std::{cmp::Ordering, rc::Rc};

use crustacean_runtime::{fault::Fault, host::Host};

use crate::{
    cursor::{Cursor, Direction, Seek},
    delta::Presence,
    link::Link,
    node::{Kind, LEAF_HEIGHT, LOWEST_BRANCH_HEIGHT, Node},
    pager::{Caching, Observation, Page, Pager, Purpose, Reading, Snapshot, Urgency},
    record::Record,
    shelf::{Entry, Shelf},
    tree::Tree,
};

const USUAL_HEIGHT: usize = 6;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Standing {
    Placed,
    Astray,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Found {
    Near(Ordering),
    Nothing,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Descent {
    Below,
    Done(Found),
}

#[derive(Clone, Copy, Debug)]
pub struct Appetite {
    pub records: i64,
    pub bytes: i64,
}

impl Appetite {
    fn is_below(self, other: Self) -> bool {
        self.records < other.records && self.bytes < other.bytes
    }
}

pub struct Search<H, P: Pager> {
    shelf: Rc<Shelf<H, P>>,
    snapshot: P::Snapshot,
    purpose: Purpose,
    leaves: Caching,
    root_height: u8,
    standing: Standing,
    path: Vec<Entry<P>>,
}

impl<H: Host, P: Pager> Search<H, P> {
    pub fn new(
        shelf: Rc<Shelf<H, P>>,
        snapshot: P::Snapshot,
        purpose: Purpose,
        leaves: Caching,
        root_height: u8,
    ) -> Self {
        Self {
            shelf,
            snapshot,
            purpose,
            leaves,
            root_height,
            standing: Standing::Astray,
            path: Vec::with_capacity(USUAL_HEIGHT),
        }
    }

    pub async fn open(&mut self) -> Result<(), Fault> {
        if let Some(root) = self.snapshot.root()? {
            let page = self
                .snapshot
                .read(&root, self.reading(self.root_height, Caching::Keep))
                .await?;
            let cursor = self.shelf.root_cursor(&page)?;
            self.path.push(Entry { page, cursor });
        }
        Ok(())
    }

    fn reading(&self, height: u8, caching: Caching) -> Reading {
        Reading {
            purpose: self.purpose,
            height,
            urgency: Urgency::HIGHEST,
            caching,
        }
    }

    pub fn observe(&self, observation: Observation) {
        self.shelf.pager.observe(observation);
    }

    pub fn is_placed(&self) -> bool {
        self.standing == Standing::Placed
    }

    pub fn is_in_root(&self) -> bool {
        self.path.len() == 1
    }

    pub fn lowest(&self) -> Option<&Entry<P>> {
        self.path.last()
    }

    pub fn lowest_mut(&mut self) -> Option<&mut Entry<P>> {
        self.path.last_mut()
    }

    pub fn leave_leaf(&mut self) {
        self.path.pop();
    }

    async fn enter_child(&mut self) -> Result<(), Fault> {
        let holder = self.path.last().expect("a search starts at the root");
        let (link, height) = {
            let item = holder.cursor.item(holder.tree());
            let link = item
                .and_then(|item| item.record().value.and_then(Link::from_value))
                .expect("a search follows links");
            (link, holder.node().height() - 1)
        };
        let caching = match height {
            LEAF_HEIGHT => self.leaves,
            _ => Caching::Keep,
        };
        let arriving = self.snapshot.read(&link, self.reading(height, caching));
        holder.cursor.publish();
        let page = arriving.await?;
        let mut entry = Entry {
            cursor: self.shelf.child_cursor(&page, holder)?,
            page,
        };
        self.shelf
            .check(self.snapshot.version(), holder, &mut entry);
        entry.cursor.publish();
        holder.cursor.publish();
        self.path.push(entry);
        Ok(())
    }

    fn descend_toward(&mut self, sought: Record<'_>) -> Descent {
        let entry = self.path.last_mut().expect("a search starts at the root");
        let kind = entry.node().kind();
        let Entry { page, cursor } = entry;
        let tree = Node::new(page.bytes()).tree();
        match kind {
            Kind::Leaf => {
                let order = cursor.seek(tree, sought, 0);
                let is_live = cursor.presence(tree) == Some(Presence::Live);
                Descent::Done(
                    order
                        .filter(|_| is_live)
                        .map_or(Found::Nothing, Found::Near),
                )
            }
            Kind::Branch => {
                let last = Record::new(sought.key, &Link::LAST);
                cursor.seek_to(tree, Seek::LessThan, last, 0);
                let has_link = cursor
                    .item(tree)
                    .is_some_and(|item| item.record().value.is_some());
                match has_link {
                    true => Descent::Below,
                    false => Descent::Done(Found::Nothing),
                }
            }
        }
    }

    pub async fn seek(&mut self, key: &[u8]) -> Result<Found, Fault> {
        match self.path.is_empty() {
            true => Ok(Found::Nothing),
            false => self.seek_from_root(key).await,
        }
    }

    async fn seek_from_root(&mut self, key: &[u8]) -> Result<Found, Fault> {
        self.path.truncate(1);
        let sought = Record::boundary(key);
        let mut descent = self.descend_toward(sought);
        while descent == Descent::Below {
            self.enter_child().await?;
            descent = self.descend_toward(sought);
        }
        let found = match descent {
            Descent::Done(found) => found,
            Descent::Below => Found::Nothing,
        };
        self.standing = match found {
            Found::Near(_) => Standing::Placed,
            Found::Nothing => Standing::Astray,
        };
        Ok(found)
    }

    pub async fn seek_at_least(&mut self, key: &[u8]) -> Result<(), Fault> {
        match self.seek(key).await? {
            Found::Near(Ordering::Less | Ordering::Equal) => Ok(()),
            Found::Near(Ordering::Greater) | Found::Nothing => self.step(Direction::Forward).await,
        }
    }

    pub async fn seek_less_than(&mut self, key: &[u8]) -> Result<(), Fault> {
        match self.seek(key).await? {
            Found::Near(Ordering::Greater) => Ok(()),
            Found::Near(Ordering::Less | Ordering::Equal) | Found::Nothing => {
                self.step(Direction::Backward).await
            }
        }
    }

    pub async fn step(&mut self, direction: Direction) -> Result<(), Fault> {
        while self.path.len() > 1 && !self.steps_within(direction) {
            self.path.pop();
        }
        let is_placed = self.path.len() > 1 || self.steps_within(direction);
        self.standing = Standing::Astray;
        if is_placed {
            self.descend(direction).await?;
            self.standing = Standing::Placed;
        }
        Ok(())
    }

    fn steps_within(&mut self, direction: Direction) -> bool {
        self.path.last_mut().is_some_and(|entry| {
            entry.step(direction);
            let is_gap = entry.node().kind() == Kind::Branch && !entry.has_link();
            if entry.cursor.is_valid() && is_gap {
                entry.step(direction);
            }
            entry.cursor.is_valid()
        })
    }

    async fn descend(&mut self, direction: Direction) -> Result<(), Fault> {
        while self.is_above_leaves() {
            let entry = self.path.last_mut().expect("a search starts at the root");
            if direction == Direction::Backward && !entry.has_link() {
                entry.step(direction);
            }
            self.enter_child().await?;
            let entry = self.path.last_mut().expect("a child was entered");
            let tree = Node::new(entry.page.bytes()).tree();
            match direction {
                Direction::Forward => entry.cursor.first(tree),
                Direction::Backward => entry.cursor.last(tree),
            }
            assert!(entry.cursor.is_valid(), "a linked page has records");
        }
        Ok(())
    }

    fn is_above_leaves(&self) -> bool {
        self.path
            .last()
            .is_some_and(|entry| entry.node().kind() == Kind::Branch)
    }

    pub fn prefetch(
        &self,
        direction: Direction,
        limit: &[u8],
        appetite: Appetite,
    ) -> Result<(), Fault> {
        if let [.., holder, leaf] = self.path.as_slice() {
            match holder.node().height() {
                LOWEST_BRANCH_HEIGHT => Ok(()),
                _ => Err(Fault::violated("a leaf hangs from a lowest branch")),
            }?;
            let records = leaf.tree().len() as i64;
            let block = self.shelf.pager.block_size() as i64;
            let mut expected = Appetite {
                records,
                bytes: leaf.node().record_bytes() as i64,
            };
            let mut nearby = Nearby {
                tree: holder.tree(),
                cursor: holder.cursor.clone(),
                direction,
                limit,
            };
            while expected.is_below(appetite) && nearby.advance() {
                if let Some(link) = nearby.link() {
                    self.snapshot.preload(&link)?;
                    expected.records += records;
                    expected.bytes += link.blocks() as i64 * block;
                }
            }
        }
        Ok(())
    }
}

struct Nearby<'a> {
    tree: Tree<'a>,
    cursor: Cursor,
    direction: Direction,
    limit: &'a [u8],
}

impl Nearby<'_> {
    fn advance(&mut self) -> bool {
        match self.direction {
            Direction::Forward => {
                self.cursor.next(self.tree);
                self.is_within_limit()
            }
            Direction::Backward => {
                let may_advance = self.is_within_limit();
                if may_advance {
                    self.cursor.previous(self.tree);
                }
                may_advance && self.cursor.is_valid()
            }
        }
    }

    fn is_within_limit(&self) -> bool {
        self.cursor
            .item(self.tree)
            .is_some_and(|item| match self.direction {
                Direction::Forward => item.record().key < self.limit,
                Direction::Backward => item.record().key > self.limit,
            })
    }

    fn link(&self) -> Option<Link> {
        self.cursor
            .item(self.tree)
            .and_then(|item| item.record().value.and_then(Link::from_value))
    }
}
