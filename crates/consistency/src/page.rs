use bytes::Bytes;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Row {
    pub key: Bytes,
    pub value: Bytes,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Extent {
    Complete,
    Partial,
}

#[derive(Clone, Debug)]
pub struct Page {
    pub rows: Vec<Row>,
    pub extent: Extent,
    pub weight: i64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Finds {
    pub count: usize,
    pub last: Bytes,
}

impl Finds {
    fn add(&mut self, row: &Row) {
        self.count += 1;
        self.last = row.key.clone();
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Discrepancy {
    pub extra: Finds,
    pub missing: Finds,
    pub conflicting: Finds,
    pub matching: usize,
}

impl Page {
    pub fn agrees_with(&self, reference: &Self) -> bool {
        self.extent == reference.extent && self.rows == reference.rows
    }

    pub fn compare(&self, reference: &Self) -> Discrepancy {
        let mut discrepancy = Discrepancy::default();
        let (mut ours, mut theirs) = (self.rows.as_slice(), reference.rows.as_slice());
        while let Some(pairing) = Pairing::first_of(ours, theirs) {
            match pairing {
                Pairing::Extra(row) => discrepancy.extra.add(row),
                Pairing::Missing(row) => discrepancy.missing.add(row),
                Pairing::Conflicting(row) => discrepancy.conflicting.add(row),
                Pairing::Matching => discrepancy.matching += 1,
            }
            ours = &ours[pairing.ours_used()..];
            theirs = &theirs[pairing.theirs_used()..];
        }
        discrepancy
    }
}

#[derive(Clone, Copy)]
enum Pairing<'a> {
    Extra(&'a Row),
    Missing(&'a Row),
    Conflicting(&'a Row),
    Matching,
}

impl<'a> Pairing<'a> {
    fn first_of(ours: &'a [Row], theirs: &'a [Row]) -> Option<Self> {
        match (ours.first(), theirs.first()) {
            (None, None) => None,
            (Some(row), None) => Some(Self::Extra(row)),
            (None, Some(row)) => Some(Self::Missing(row)),
            (Some(our), Some(their)) if our.key < their.key => Some(Self::Extra(our)),
            (Some(our), Some(their)) if our.key > their.key => Some(Self::Missing(their)),
            (Some(our), Some(their)) if our.value != their.value => Some(Self::Conflicting(our)),
            (Some(_), Some(_)) => Some(Self::Matching),
        }
    }

    fn ours_used(self) -> usize {
        match self {
            Self::Missing(_) => 0,
            Self::Extra(_) | Self::Conflicting(_) | Self::Matching => 1,
        }
    }

    fn theirs_used(self) -> usize {
        match self {
            Self::Extra(_) => 0,
            Self::Missing(_) | Self::Conflicting(_) | Self::Matching => 1,
        }
    }
}
