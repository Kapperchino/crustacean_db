use crustacean_runtime::fault::Fault;

use crate::{
    cursor::{Cursor, Placement},
    node::{Node, NodeMut},
    pager::{Domain, Draft, KeyRole, Page, Pager},
    record::{Record, Records},
    tree::Tree,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Approach {
    Edit,
    Rebuild,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Contents {
    Same,
    Altered,
}

pub enum Output {
    Edited,
    Collected(Records),
}

pub struct Edition<P: Pager> {
    page: P::Page,
    copy: Option<P::Draft>,
    output: Output,
    contents: Contents,
    domain: Option<Domain>,
    role: KeyRole,
    tallest: usize,
}

impl<P: Pager> Edition<P> {
    pub fn new(page: P::Page, approach: Approach, role: KeyRole, imbalance: usize) -> Self {
        let tallest = Node::new(page.bytes()).tree().initial_height() + imbalance;
        Self {
            domain: page.domain(),
            page,
            copy: None,
            output: match approach {
                Approach::Edit => Output::Edited,
                Approach::Rebuild => Output::Collected(Records::default()),
            },
            contents: Contents::Same,
            role,
            tallest,
        }
    }

    pub fn contents(&self) -> Contents {
        self.contents
    }

    pub fn approach(&self) -> Approach {
        match self.output {
            Output::Edited => Approach::Edit,
            Output::Collected(_) => Approach::Rebuild,
        }
    }

    pub fn original(&self) -> Tree<'_> {
        Node::new(self.page.bytes()).tree()
    }

    pub fn tree(&self) -> Tree<'_> {
        self.copy
            .as_ref()
            .map_or(self.original(), |copy| Node::new(copy.bytes()).tree())
    }

    pub fn copied(&mut self, pager: &P) -> NodeMut<'_> {
        let page = &self.page;
        NodeMut::new(
            self.copy
                .get_or_insert_with(|| pager.copy(page))
                .bytes_mut(),
        )
    }

    pub fn alter(&mut self) {
        self.contents = Contents::Altered;
    }

    pub fn edit_regardless(&mut self) {
        self.output = Output::Edited;
    }

    pub fn is_empty(&self) -> bool {
        match &self.output {
            Output::Edited => self.tree().is_empty(),
            Output::Collected(records) => records.is_empty(),
        }
    }

    pub fn finish(self, pager: &P) -> Finished<P> {
        match self.output {
            Output::Collected(records) => Finished::Collected(records),
            Output::Edited => Finished::Edited(self.copy.unwrap_or_else(|| pager.copy(&self.page))),
        }
    }

    pub fn erase(&mut self, pager: &P, cursor: &mut Cursor) {
        self.alter();
        let lost = cursor
            .item(self.tree())
            .map_or(0, |item| item.record().bytes());
        let mut node = self.copied(pager);
        node.lose(lost);
        cursor.erase(&mut node.tree());
    }

    pub fn overwrite(&mut self, pager: &P, cursor: &Cursor, value: &[u8]) {
        self.alter();
        let mut node = self.copied(pager);
        if let Some(current) = cursor.value_mut(&mut node.tree()) {
            current.copy_from_slice(value);
        }
    }

    pub fn insert(&mut self, pager: &P, cursor: &Cursor, record: Record<'_>) {
        self.alter();
        let placement = match self.output {
            Output::Edited => self.place(pager, cursor, record),
            Output::Collected(_) => Placement::Refused,
        };
        if placement == Placement::Refused {
            self.collect_before(cursor);
            self.collect(record);
        }
    }

    pub fn collect(&mut self, record: Record<'_>) {
        if let Output::Collected(records) = &mut self.output {
            records.push(record);
        }
    }

    pub fn collect_current(&mut self, cursor: &Cursor) {
        let copy = self.copy.as_ref().map(Draft::bytes);
        let tree = Node::new(copy.unwrap_or(self.page.bytes())).tree();
        if let (Output::Collected(records), Some(item)) = (&mut self.output, cursor.item(tree)) {
            records.push(item.record());
        }
    }

    fn place(&mut self, pager: &P, cursor: &Cursor, record: Record<'_>) -> Placement {
        let (role, tallest) = (self.role, self.tallest);
        let belongs = self
            .domain
            .is_none_or(|domain| pager.admits(domain, record.key, role));
        match belongs {
            false => Placement::Refused,
            true => {
                let mut node = self.copied(pager);
                let placement = cursor.insert(&mut node.tree(), record, 0, tallest);
                if placement == Placement::Placed {
                    node.gain(record.bytes());
                }
                placement
            }
        }
    }

    fn collect_before(&mut self, end: &Cursor) {
        if let Output::Edited = self.output {
            let mut records = Records::default();
            let tree = self.tree();
            let mut cursor = end.clone();
            cursor.first(tree);
            while cursor.position() != end.position() {
                records.extend(cursor.item(tree).iter().map(|item| item.record()));
                cursor.next(tree);
            }
            drop(cursor);
            self.output = Output::Collected(records);
        }
    }

    pub fn keep(&mut self, begin: &Cursor, end: &Cursor) {
        let mut cursor = begin.clone();
        let tree = Node::new(self.page.bytes()).tree();
        if let Output::Collected(records) = &mut self.output {
            while cursor.position() != end.position() {
                records.extend(cursor.item(tree).iter().map(|item| item.record()));
                cursor.next(tree);
            }
        }
    }

    pub fn replace(&mut self, pager: &P, begin: &Cursor, end: &Cursor, records: &Records) {
        self.alter();
        match &mut self.output {
            Output::Collected(collected) => collected.extend(records.iter()),
            Output::Edited => {
                let mut erased = begin.clone();
                while erased.position() != end.position() {
                    self.erase(pager, &mut erased);
                }
                self.insert_all(pager, end, records);
            }
        }
    }

    pub fn insert_all(&mut self, pager: &P, end: &Cursor, records: &Records) {
        let end = end.clone();
        records
            .iter()
            .for_each(|record| self.insert(pager, &end, record));
    }

    pub fn links_mut(
        &mut self,
        pager: &P,
        cursor: &mut Cursor,
        mut visit: impl FnMut(&mut [u8]) -> Result<(), Fault>,
    ) -> Result<(), Fault> {
        match &mut self.output {
            Output::Collected(records) => (0..records.len())
                .try_for_each(|index| records.value_mut(index).map_or(Ok(()), &mut visit)),
            Output::Edited => {
                let mut node = self.copied(pager);
                let mut tree = node.tree();
                cursor.first(tree.view());
                while cursor.is_valid() {
                    cursor.decode(tree.view());
                    cursor.value_mut(&mut tree).map_or(Ok(()), &mut visit)?;
                    cursor.next(tree.view());
                }
                Ok(())
            }
        }
    }
}

pub enum Finished<P: Pager> {
    Edited(P::Draft),
    Collected(Records),
}
