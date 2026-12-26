use std::ops::RangeInclusive;

use crustacean_core::key::KeyRange;

const PREFIX: usize = size_of::<i64>();
const SYSTEM: &[u8] = b"\x80";

fn padded(key: &[u8]) -> i64 {
    let mut prefix = [0; PREFIX];
    prefix
        .iter_mut()
        .zip(key)
        .for_each(|(place, byte)| *place = *byte);
    i64::from_be_bytes(prefix)
}

pub fn tenants_within(range: &KeyRange) -> Option<RangeInclusive<i64>> {
    let (begin, end) = (range.begin().as_ref(), range.end().as_ref());
    let last = match end {
        end if end >= SYSTEM => i64::MAX,
        end if end.len() > PREFIX => padded(end),
        end => padded(end) - 1,
    };
    (begin < SYSTEM).then(|| padded(begin)..=last)
}

pub fn first_tenant_from(key: &[u8]) -> Option<i64> {
    match key {
        key if key >= SYSTEM => None,
        key if key.len() > PREFIX => padded(key).checked_add(1),
        key => Some(padded(key)),
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;

    fn within(begin: &'static [u8], end: &'static [u8]) -> Option<RangeInclusive<i64>> {
        let range = KeyRange::new(Bytes::from_static(begin), Bytes::from_static(end));
        tenants_within(&range.unwrap())
    }

    #[test]
    fn a_range_reaches_the_tenants_whose_prefixes_it_touches() {
        const SEVEN: &[u8] = b"\0\0\0\0\0\0\0\x07";
        assert_eq!(within(b"", SEVEN), Some(0..=6));
        assert_eq!(within(b"", b"\0\0\0\0\0\0\0\x07a"), Some(0..=7));
        assert_eq!(within(b"\0\0\0\0\0\0\0\x07a", b"\xff"), Some(7..=i64::MAX));
        assert_eq!(within(b"\x01", b"\x02"), Some(1 << 56..=(2 << 56) - 1));
        assert_eq!(within(b"\x80", b"\xff"), None);
    }

    #[test]
    fn the_first_tenant_from_a_key_follows_longer_keys() {
        assert_eq!(first_tenant_from(b""), Some(0));
        assert_eq!(first_tenant_from(b"\0\0\0\0\0\0\0\x07"), Some(7));
        assert_eq!(first_tenant_from(b"\0\0\0\0\0\0\0\x07a"), Some(8));
        assert_eq!(
            first_tenant_from(b"\x7f\xff\xff\xff\xff\xff\xff\xffa"),
            None
        );
        assert_eq!(first_tenant_from(b"\x80"), None);
    }
}
