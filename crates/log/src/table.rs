use std::rc::Rc;

use crustacean_core::tag::Tag;

use crate::tag_log::TagLog;

#[derive(Default)]
pub struct Cursor {
    row: usize,
    column: usize,
}

#[derive(Default)]
pub struct Table(Vec<Vec<Option<Rc<TagLog>>>>);

impl Table {
    pub fn get(&self, tag: Tag) -> Option<Rc<TagLog>> {
        self.0
            .get(tag.locality.table_index())?
            .get(usize::from(tag.id))?
            .clone()
    }

    pub fn insert(&mut self, log: TagLog) -> Rc<TagLog> {
        let (row, column) = (log.tag.locality.table_index(), usize::from(log.tag.id));
        let log = Rc::new(log);
        self.0.resize_with(self.0.len().max(row + 1), Vec::new);
        let columns = &mut self.0[row];
        columns.resize(columns.len().max(column + 1), None);
        columns[column] = Some(log.clone());
        log
    }

    pub fn iter(&self) -> impl Iterator<Item = &Rc<TagLog>> {
        self.0.iter().flatten().flatten()
    }

    pub fn advance(&self, cursor: &mut Cursor) -> Option<Rc<TagLog>> {
        let found = self
            .0
            .iter()
            .enumerate()
            .skip(cursor.row)
            .find_map(|(row, columns)| {
                let first = match row == cursor.row {
                    true => cursor.column,
                    false => 0,
                };
                columns
                    .iter()
                    .enumerate()
                    .skip(first)
                    .find_map(|(column, log)| {
                        log.as_ref().map(|log| {
                            let next = Cursor {
                                row,
                                column: column + 1,
                            };
                            (next, log.clone())
                        })
                    })
            });
        found.map(|(next, log)| {
            *cursor = next;
            log
        })
    }
}
