use std::borrow::Cow;

use crustacean_core::{interval::Interval, system::METADATA_VERSION};

const CONFLICTING_KEYS: &[u8] = b"\xff\xff/transaction/conflicting_keys/";
const CLEAR: u8 = 1;
const STAMP_KEY: u8 = 14;
const OFFSET_BYTES: usize = 4;

pub fn first_overlap<'a>(writes: &[Interval<'a>], reads: &[Interval<'a>]) -> Option<&'a [u8]> {
    let mut rest = (writes, reads);
    let mut overlap = None;
    while let (None, [write, later_writes @ ..], [read, later_reads @ ..]) =
        (overlap, rest.0, rest.1)
    {
        match (write.end() <= read.begin(), read.end() <= write.begin()) {
            (true, _) => rest.0 = later_writes,
            (false, true) => rest.1 = later_reads,
            (false, false) => overlap = Some(write.begin().max(read.begin())),
        }
    }
    overlap
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Operands<'a> {
    pub kind: u8,
    pub first: &'a [u8],
    pub second: &'a [u8],
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Placed<'a> {
    pub first: Cow<'a, [u8]>,
    pub second: Cow<'a, [u8]>,
}

#[derive(Clone, Copy, Debug)]
pub struct TenantSpace<'a>(pub &'a [u8]);

impl TenantSpace<'_> {
    fn key(&self, key: &[u8]) -> Vec<u8> {
        [self.0, key].concat()
    }

    fn stamped(&self, key: &[u8]) -> Vec<u8> {
        let mut key = self.key(key);
        if let Some(offset) = key.last_chunk_mut::<OFFSET_BYTES>() {
            *offset = i32::from_le_bytes(*offset)
                .wrapping_add(self.0.len() as i32)
                .to_le_bytes();
        }
        key
    }

    pub fn mutation<'a>(&self, mutation: Operands<'a>) -> Placed<'a> {
        let Operands {
            kind,
            first,
            second,
        } = mutation;
        match (first == METADATA_VERSION, kind) {
            (true, _) => Placed {
                first: first.into(),
                second: second.into(),
            },
            (false, CLEAR) => Placed {
                first: self.key(first).into(),
                second: self.key(second).into(),
            },
            (false, STAMP_KEY) => Placed {
                first: self.stamped(first).into(),
                second: second.into(),
            },
            (false, _) => Placed {
                first: self.key(first).into(),
                second: second.into(),
            },
        }
    }

    pub fn conflict<'a>(&self, range: Interval<'a>) -> Placed<'a> {
        match range.begin() == METADATA_VERSION {
            true => Placed {
                first: range.begin().into(),
                second: range.end().into(),
            },
            false => Placed {
                first: self.key(range.begin()).into(),
                second: self.key(range.end()).into(),
            },
        }
    }

    pub fn reported(&self, key: &[u8]) -> Vec<u8> {
        [CONFLICTING_KEYS, &key[self.0.len()..]].concat()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn interval<'a>(begin: &'a [u8], end: &'a [u8]) -> Interval<'a> {
        Interval::new(begin, end).unwrap()
    }

    #[test]
    fn the_overlap_starts_at_the_later_begin() {
        let writes = [interval(b"a", b"b"), interval(b"d", b"g")];
        let reads = [interval(b"b", b"c"), interval(b"e", b"f")];
        assert_eq!(first_overlap(&writes, &reads), Some(&b"e"[..]));
        assert_eq!(first_overlap(&reads, &writes), Some(&b"e"[..]));
        assert_eq!(first_overlap(&writes[..1], &reads), None);
        assert_eq!(first_overlap(&[], &reads), None);
    }

    #[test]
    fn a_stamped_key_moves_its_offset_by_the_prefix() {
        let key = [b"key".as_slice(), &2i32.to_le_bytes()].concat();
        let mutation = Operands {
            kind: STAMP_KEY,
            first: &key,
            second: b"value",
        };
        let placed = TenantSpace(b"12345678").mutation(mutation);
        let expected = [b"12345678key".as_slice(), &10i32.to_le_bytes()].concat();
        assert_eq!(placed.first.as_ref(), expected);
        assert_eq!(placed.second.as_ref(), b"value");
    }

    #[test]
    fn only_clears_move_both_operands() {
        let space = TenantSpace(b"t");
        let place = |kind, first| {
            let placed = space.mutation(Operands {
                kind,
                first,
                second: b"z",
            });
            (placed.first.into_owned(), placed.second.into_owned())
        };
        assert_eq!(place(CLEAR, b"a"), (b"ta".to_vec(), b"tz".to_vec()));
        assert_eq!(place(0, b"a"), (b"ta".to_vec(), b"z".to_vec()));
        assert_eq!(
            place(0, METADATA_VERSION),
            (METADATA_VERSION.to_vec(), b"z".to_vec())
        );
    }

    #[test]
    fn reported_conflicts_leave_the_tenant() {
        let reported = TenantSpace(b"t").reported(b"tkey");
        assert_eq!(reported, [CONFLICTING_KEYS, b"key"].concat());
        let global = TenantSpace(b"12345678").reported(METADATA_VERSION);
        assert_eq!(global, [CONFLICTING_KEYS, b"taVersion"].concat());
    }
}
