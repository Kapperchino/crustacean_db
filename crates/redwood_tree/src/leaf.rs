use crustacean_runtime::host::Host;

use crate::{
    batch::{Batch, Subtree},
    cursor::{Cursor, Seek},
    edition::{Approach, Contents, Edition},
    mutations::{Edit, Following},
    pager::Pager,
    record::Record,
};

pub struct Leaf<'a, H, P: Pager> {
    batch: &'a Batch<H, P>,
    edition: Edition<P>,
    cursor: &'a mut Cursor,
}

impl<'a, H: Host, P: Pager> Leaf<'a, H, P> {
    pub fn new(batch: &'a Batch<H, P>, edition: Edition<P>, cursor: &'a mut Cursor) -> Self {
        Self {
            batch,
            edition,
            cursor,
        }
    }

    pub fn merged(mut self, subtree: &Subtree<P>) -> Option<Edition<P>> {
        let mutations = &self.batch.mutations;
        self.cursor.first(self.edition.tree());
        subtree.changes.clone().for_each(|index| {
            let mutation = mutations.at(index);
            let starts_below =
                index == subtree.changes.start && *mutation.key != *subtree.span.lower;
            match starts_below {
                true => self.apply(&mutation.key, &Edit::Keep),
                false => self.apply(&mutation.key, &mutation.edit),
            }
            self.pass(Some(&mutations.at(index + 1).key), mutation.following);
        });
        if self.cursor.is_valid() {
            let rest = match mutations.at(subtree.changes.end).edit {
                Edit::Keep => Following::Keep,
                Edit::Clear | Edit::Set(_) => Following::Clear,
            };
            self.pass(None, rest);
        }
        (self.edition.contents() == Contents::Altered).then_some(self.edition)
    }

    fn apply(&mut self, key: &[u8], edit: &Edit) {
        let existing = self
            .cursor
            .item(self.edition.tree())
            .map(|item| (item.record().key == key).then(|| item.record().value_bytes()))
            .unwrap_or_default();
        match (edit, existing, self.edition.approach()) {
            (Edit::Keep | Edit::Clear, None, _) => {}
            (Edit::Keep, Some(_), _) => self.keep_current(),
            (Edit::Clear, Some(_), _) => self.drop_current(),
            (Edit::Set(value), Some(length), Approach::Edit) if value.len() == length => {
                self.edition
                    .overwrite(&self.batch.shelf.pager, self.cursor, value);
                self.cursor.next(self.edition.tree());
            }
            (Edit::Set(value), Some(_), _) => {
                self.drop_current();
                self.insert(Record::new(key, value));
            }
            (Edit::Set(value), None, _) => self.insert(Record::new(key, value)),
        }
    }

    fn pass(&mut self, until: Option<&[u8]>, following: Following) {
        match (following, self.edition.approach()) {
            (Following::Keep, Approach::Edit) => self.skip(until),
            (Following::Clear, Approach::Rebuild) => {
                self.edition.alter();
                self.skip(until);
            }
            (Following::Clear, Approach::Edit) => {
                while self.is_before(until) {
                    self.drop_current();
                }
            }
            (Following::Keep, Approach::Rebuild) => {
                while self.is_before(until) {
                    self.keep_current();
                }
            }
        }
    }

    fn skip(&mut self, until: Option<&[u8]>) {
        if let Some(until) = until {
            self.cursor.seek_to(
                self.edition.tree(),
                Seek::AtLeast,
                Record::boundary(until),
                0,
            );
        }
    }

    fn is_before(&self, until: Option<&[u8]>) -> bool {
        self.cursor
            .item(self.edition.tree())
            .is_some_and(|item| until.is_none_or(|until| item.record().key < until))
    }

    fn insert(&mut self, record: Record<'_>) {
        self.edition
            .insert(&self.batch.shelf.pager, self.cursor, record);
    }

    fn keep_current(&mut self) {
        self.edition.collect_current(self.cursor);
        self.cursor.next(self.edition.tree());
    }

    fn drop_current(&mut self) {
        match self.edition.approach() {
            Approach::Edit => self.edition.erase(&self.batch.shelf.pager, self.cursor),
            Approach::Rebuild => {
                self.edition.alter();
                self.cursor.next(self.edition.tree());
            }
        }
    }
}
