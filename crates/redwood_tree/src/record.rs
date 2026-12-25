use std::cmp::Ordering;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct Record<'a> {
    pub key: &'a [u8],
    pub value: Option<&'a [u8]>,
}

impl<'a> Record<'a> {
    pub fn new(key: &'a [u8], value: &'a [u8]) -> Self {
        Self {
            key,
            value: Some(value),
        }
    }

    pub fn boundary(key: &'a [u8]) -> Self {
        Self { key, value: None }
    }

    pub fn value_bytes(self) -> usize {
        self.value.map_or(0, <[u8]>::len)
    }

    pub fn bytes(self) -> usize {
        self.key.len() + self.value_bytes()
    }

    pub fn compare(self, other: Record<'_>, skipped: usize) -> Ordering {
        let skipped = skipped.min(self.key.len()).min(other.key.len());
        self.key[skipped..]
            .cmp(&other.key[skipped..])
            .then_with(|| self.value.cmp(&other.value))
    }

    pub fn shared_prefix(self, other: Record<'_>, skipped: usize) -> usize {
        let skipped = skipped.min(self.key.len()).min(other.key.len());
        skipped + common_prefix(&self.key[skipped..], &other.key[skipped..])
    }
}

pub fn common_prefix(left: &[u8], right: &[u8]) -> usize {
    let (left_words, _) = left.as_chunks::<8>();
    let (right_words, _) = right.as_chunks::<8>();
    let whole = left_words
        .iter()
        .zip(right_words)
        .take_while(|(left, right)| left == right)
        .count()
        * 8;
    whole
        + left[whole..]
            .iter()
            .zip(&right[whole..])
            .take_while(|(left, right)| left == right)
            .count()
}

#[derive(Clone, Copy, Debug)]
struct Slot {
    start: u32,
    key_end: u32,
    value_end: Option<u32>,
}

#[derive(Clone, Debug, Default)]
pub struct Records {
    bytes: Vec<u8>,
    slots: Vec<Slot>,
}

impl Records {
    pub fn push(&mut self, record: Record<'_>) {
        let start = self.bytes.len() as u32;
        self.bytes.extend_from_slice(record.key);
        let key_end = self.bytes.len() as u32;
        let value_end = record.value.map(|value| {
            self.bytes.extend_from_slice(value);
            self.bytes.len() as u32
        });
        self.slots.push(Slot {
            start,
            key_end,
            value_end,
        });
    }

    pub fn len(&self) -> usize {
        self.slots.len()
    }

    pub fn is_empty(&self) -> bool {
        self.slots.is_empty()
    }

    pub fn get(&self, index: usize) -> Record<'_> {
        self.at(&self.slots[index])
    }

    pub fn value_mut(&mut self, index: usize) -> Option<&mut [u8]> {
        let Slot {
            key_end, value_end, ..
        } = self.slots[index];
        value_end.map(|value_end| &mut self.bytes[key_end as usize..value_end as usize])
    }

    pub fn iter(&self) -> impl DoubleEndedIterator<Item = Record<'_>> + ExactSizeIterator {
        self.slots.iter().map(|slot| self.at(slot))
    }

    fn at(&self, slot: &Slot) -> Record<'_> {
        let key_end = slot.key_end as usize;
        Record {
            key: &self.bytes[slot.start as usize..key_end],
            value: slot
                .value_end
                .map(|value_end| &self.bytes[key_end..value_end as usize]),
        }
    }
}

impl<'a> Extend<Record<'a>> for Records {
    fn extend<I: IntoIterator<Item = Record<'a>>>(&mut self, records: I) {
        records.into_iter().for_each(|record| self.push(record));
    }
}

impl<'a> FromIterator<Record<'a>> for Records {
    fn from_iter<I: IntoIterator<Item = Record<'a>>>(records: I) -> Self {
        let mut collected = Self::default();
        collected.extend(records);
        collected
    }
}
