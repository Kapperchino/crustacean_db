use crate::der::Tag;

const CURVED: &[u8] = &[0x2a, 0x86, 0x48, 0xce, 0x3d, 0x02, 0x01];
const FACTORED: &[u8] = &[0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 0x01, 0x01, 0x01];
const LONG: u8 = 0x80;

struct Part<'a> {
    tag: u8,
    contents: &'a [u8],
    rest: &'a [u8],
}

impl<'a> Part<'a> {
    fn first(encoded: &'a [u8]) -> Option<Self> {
        let (tag, encoded) = encoded.split_first()?;
        let (size, encoded) = encoded.split_first()?;
        let (length, encoded) = match size & LONG {
            0 => (usize::from(*size), encoded),
            _ => {
                let (digits, encoded) = encoded.split_at_checked(usize::from(size & !LONG))?;
                let length = digits
                    .iter()
                    .fold(0, |length, digit| length << 8 | usize::from(*digit));
                (length, encoded)
            }
        };
        let (contents, rest) = encoded.split_at_checked(length)?;
        Some(Self {
            tag: *tag,
            contents,
            rest,
        })
    }

    fn tagged(encoded: &'a [u8], tag: Tag) -> Option<Self> {
        Self::first(encoded).filter(|part| part.tag == tag as u8)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PublicKey {
    Factored(Vec<u8>),
    Curved(Vec<u8>),
}

impl PublicKey {
    pub fn read(encoded: &[u8]) -> Option<Self> {
        let whole = Part::tagged(encoded, Tag::Sequence)?;
        let kind = Part::tagged(whole.contents, Tag::Sequence)?;
        let name = Part::tagged(kind.contents, Tag::Name)?;
        let bits = Part::tagged(kind.rest, Tag::Bits)?;
        let (_, text) = bits.contents.split_first()?;
        match name.contents {
            FACTORED => Some(Self::Factored(text.to_vec())),
            CURVED => Some(Self::Curved(text.to_vec())),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn encoded(name: &[u8], text: &[u8]) -> Vec<u8> {
        let kind = Tag::Sequence.joining([Tag::Name.around(name)]);
        let bits = Tag::Bits.around(&[&[0][..], text].concat());
        Tag::Sequence.joining([kind, bits])
    }

    #[test]
    fn a_key_is_found_in_its_wrapping() {
        let long = vec![9; 300];
        let read = PublicKey::read(&encoded(FACTORED, &long));
        assert_eq!(read, Some(PublicKey::Factored(long)));
        let read = PublicKey::read(&encoded(CURVED, b"point"));
        assert_eq!(read, Some(PublicKey::Curved(b"point".to_vec())));
        assert_eq!(PublicKey::read(&encoded(b"other", b"point")), None);
        assert_eq!(PublicKey::read(&encoded(CURVED, b"point")[..9]), None);
    }
}
