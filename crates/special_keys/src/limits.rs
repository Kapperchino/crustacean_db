use crustacean_backup::database::Row;

const OVERHEAD: i32 = 8;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Limits {
    pub rows: Option<i32>,
    pub least_rows: i32,
    pub bytes: Option<i32>,
}

impl Limits {
    pub const fn rows(rows: i32) -> Self {
        Self {
            rows: Some(rows),
            least_rows: 1,
            bytes: None,
        }
    }

    pub fn after(self, row: &Row) -> Self {
        let size = OVERHEAD + (row.key.len() + row.value.len()) as i32;
        Self {
            rows: self.rows.map(|rows| rows - 1),
            least_rows: (self.least_rows - 1).max(0),
            bytes: self.bytes.map(|bytes| (bytes - size).max(0)),
        }
    }

    pub fn are_reached(self) -> bool {
        self.rows == Some(0) || (self.bytes == Some(0) && self.least_rows == 0)
    }
}
