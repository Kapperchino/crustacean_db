use crustacean_blob::snapshot::Row;

pub const ROW_BYTES: usize = 24;

#[derive(Clone, Copy, Debug)]
struct Extent {
    start: usize,
    value: usize,
    end: usize,
}

#[derive(Clone, Debug, Default)]
pub struct RowPage {
    contents: Vec<u8>,
    extents: Vec<Extent>,
}

impl RowPage {
    pub fn add(&mut self, row: Row) {
        let start = self.contents.len();
        self.contents.extend_from_slice(row.key);
        let value = self.contents.len();
        self.contents.extend_from_slice(row.value);
        let end = self.contents.len();
        self.extents.push(Extent { start, value, end });
    }

    pub fn len(&self) -> usize {
        self.extents.len()
    }

    pub fn is_empty(&self) -> bool {
        self.extents.is_empty()
    }

    pub fn bytes(&self) -> usize {
        self.contents.len() + ROW_BYTES * self.extents.len()
    }

    pub fn get(&self, index: usize) -> Option<Row<'_>> {
        self.extents.get(index).map(|extent| Row {
            key: &self.contents[extent.start..extent.value],
            value: &self.contents[extent.value..extent.end],
        })
    }

    pub fn iter(&self) -> impl Iterator<Item = Row<'_>> {
        (0..self.len()).filter_map(|index| self.get(index))
    }
}

impl<'a> FromIterator<Row<'a>> for RowPage {
    fn from_iter<T: IntoIterator<Item = Row<'a>>>(rows: T) -> Self {
        rows.into_iter().fold(Self::default(), |mut page, row| {
            page.add(row);
            page
        })
    }
}

#[derive(Clone, Debug, Default)]
pub struct Gathered {
    pages: Vec<RowPage>,
    rows: usize,
    bytes: usize,
}

impl Gathered {
    pub fn add(&mut self, page: RowPage) {
        self.rows += page.len();
        self.bytes += page.bytes();
        self.pages.push(page);
    }

    pub fn len(&self) -> usize {
        self.rows
    }

    pub fn is_empty(&self) -> bool {
        self.rows == 0
    }

    pub fn bytes(&self) -> usize {
        self.bytes
    }

    pub fn iter(&self) -> impl Iterator<Item = Row<'_>> {
        self.pages.iter().flat_map(RowPage::iter)
    }

    pub fn middle(&self) -> Option<Row<'_>> {
        self.iter().nth(self.rows / 2)
    }
}
