const ID_SIZE: usize = 4;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(transparent)]
pub struct PageId(pub u32);

impl PageId {
    pub const NONE: Self = Self(u32::MAX);
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Link(Vec<PageId>);

impl Link {
    pub const LAST: [u8; ID_SIZE] = [0xff; ID_SIZE];

    pub fn new(ids: Vec<PageId>) -> Option<Self> {
        (!ids.is_empty()).then_some(Self(ids))
    }

    pub fn single(id: PageId) -> Self {
        Self(vec![id])
    }

    pub fn from_value(value: &[u8]) -> Option<Self> {
        let (ids, _) = value.as_chunks::<ID_SIZE>();
        Self::new(
            ids.iter()
                .map(|id| PageId(u32::from_le_bytes(*id)))
                .collect(),
        )
    }

    pub fn to_value(&self) -> Vec<u8> {
        self.0.iter().flat_map(|id| id.0.to_le_bytes()).collect()
    }

    pub fn ids(&self) -> &[PageId] {
        &self.0
    }

    pub fn first(&self) -> PageId {
        self.0[0]
    }

    pub fn only(&self) -> Option<PageId> {
        match self.0.as_slice() {
            [id] => Some(*id),
            _ => None,
        }
    }

    pub fn blocks(&self) -> usize {
        self.0.len()
    }
}
