use crustacean_core::number::General;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Truncated;

struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    fn take(&mut self, length: usize) -> Result<&'a [u8], Truncated> {
        let (taken, rest) = self.0.split_at_checked(length).ok_or(Truncated)?;
        self.0 = rest;
        Ok(taken)
    }

    fn array<const SIZE: usize>(&mut self) -> Result<[u8; SIZE], Truncated> {
        self.take(SIZE)?.try_into().map_err(|_| Truncated)
    }

    fn unsigned(&mut self, size: usize) -> Result<u64, Truncated> {
        let digits = self.take(size)?.iter();
        Ok(digits.fold(0, |number, digit| number << 8 | u64::from(*digit)))
    }

    fn signed(&mut self, size: usize) -> Result<i64, Truncated> {
        let unused = 64 - 8 * size as u32;
        Ok((self.unsigned(size)? << unused) as i64 >> unused)
    }

    fn length(&mut self, size: usize) -> Result<usize, Truncated> {
        Ok(self.unsigned(size)? as usize)
    }

    fn text(&mut self, length: usize) -> Result<Vec<u8>, Truncated> {
        let letters = self.take(length)?.iter().flat_map(|byte| escaped(*byte));
        Ok(quoted(letters.collect()))
    }

    fn binary(&mut self, length: usize) -> Result<Vec<u8>, Truncated> {
        Ok(quoted(self.take(length)?.to_vec()))
    }

    fn extension(&mut self, length: usize) -> Result<Vec<u8>, Truncated> {
        self.take(length + 1).map(|_| b"EXT".to_vec())
    }

    fn items(&mut self, count: usize) -> Result<Vec<u8>, Truncated> {
        let items = (0..count).map(|_| self.value());
        let items = items.collect::<Result<Vec<_>, _>>()?.join(&b","[..]);
        Ok([b"[", &items[..], b"]"].concat())
    }

    fn entries(&mut self, count: usize) -> Result<Vec<u8>, Truncated> {
        let entries = (0..count).map(|_| Ok([self.value()?, self.value()?].join(&b":"[..])));
        let entries = entries.collect::<Result<Vec<_>, _>>()?.join(&b","[..]);
        Ok([b"{", &entries[..], b"}"].concat())
    }

    fn value(&mut self) -> Result<Vec<u8>, Truncated> {
        let [head] = self.array()?;
        let low = usize::from(head);
        match head {
            0x00..=0x7f => Ok(head.to_string().into()),
            0x80..=0x8f => self.entries(low & 0x0f),
            0x90..=0x9f => self.items(low & 0x0f),
            0xa0..=0xbf => self.text(low & 0x1f),
            0xc0 => Ok(b"null".to_vec()),
            0xc1 => Err(Truncated),
            0xc2 => Ok(b"false".to_vec()),
            0xc3 => Ok(b"true".to_vec()),
            0xc4..=0xc6 => {
                let length = self.length(1 << (low - 0xc4))?;
                self.binary(length)
            }
            0xc7..=0xc9 => {
                let length = self.length(1 << (low - 0xc7))?;
                self.extension(length)
            }
            0xca => Ok(real(f32::from_be_bytes(self.array()?).into())),
            0xcb => Ok(real(f64::from_be_bytes(self.array()?))),
            0xcc..=0xcf => Ok(self.unsigned(1 << (low - 0xcc))?.to_string().into()),
            0xd0..=0xd3 => Ok(self.signed(1 << (low - 0xd0))?.to_string().into()),
            0xd4..=0xd8 => self.extension(1 << (low - 0xd4)),
            0xd9..=0xdb => {
                let length = self.length(1 << (low - 0xd9))?;
                self.text(length)
            }
            0xdc | 0xdd => {
                let count = self.length(2 << (low - 0xdc))?;
                self.items(count)
            }
            0xde | 0xdf => {
                let count = self.length(2 << (low - 0xde))?;
                self.entries(count)
            }
            0xe0..=0xff => Ok((head as i8).to_string().into()),
        }
    }
}

fn real(number: f64) -> Vec<u8> {
    General::brief(number).to_string().into()
}

fn quoted(text: Vec<u8>) -> Vec<u8> {
    [b"\"", &text[..], b"\""].concat()
}

fn escaped(byte: u8) -> Vec<u8> {
    match byte {
        b'\\' | b'"' | b'/' => vec![b'\\', byte],
        0x08 => b"\\b".to_vec(),
        0x0c => b"\\f".to_vec(),
        b'\n' => b"\\n".to_vec(),
        b'\r' => b"\\r".to_vec(),
        b'\t' => b"\\t".to_vec(),
        0x00..=0x1f | 0x7f => format!("\\u{byte:04x}").into(),
        _ => vec![byte],
    }
}

pub fn described(packed: &[u8]) -> Result<Vec<u8>, Truncated> {
    Reader(packed).value()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(packed: &[u8]) -> String {
        String::from_utf8(described(packed).unwrap()).unwrap()
    }

    #[test]
    fn numbers_keep_their_signs_and_sizes() {
        assert_eq!(text(&[0x7f]), "127");
        assert_eq!(text(&[0xff]), "-1");
        assert_eq!(text(&[0xcd, 1, 0]), "256");
        assert_eq!(text(&[0xd1, 0xff, 0]), "-256");
        assert_eq!(text(&[0xcf; 9]), "14974415777481871311");
        assert_eq!(text(&[0xca, 0x3f, 0, 0, 0]), "0.5");
        assert_eq!(text(&[0xcb, 0x41, 0x2e, 0x84, 0x80, 0, 0, 0, 0]), "1e+06");
    }

    #[test]
    fn collections_are_written_without_spaces() {
        let nested = [0x82, 0xa1, b'a', 0x92, 1, 0xc0, 0xa1, b'b', 0xc3];
        assert_eq!(text(&nested), r#"{"a":[1,null],"b":true}"#);
        assert_eq!(text(&[0xdc, 0, 1, 0x80]), "[{}]");
        assert_eq!(text(&[0xd4, 1, 2]), "EXT");
    }

    #[test]
    fn texts_are_escaped_and_binary_is_not() {
        assert_eq!(text(&[0xa4, b'/', b'"', b'\n', 1]), r#""\/\"\n\u0001""#);
        assert_eq!(text(&[0xc4, 2, b'/', b'a']), r#""/a""#);
    }

    #[test]
    fn a_shortened_value_is_refused() {
        for packed in [&[][..], &[0xa2, b'a'], &[0x91], &[0xcb, 0], &[0xc1]] {
            assert_eq!(described(packed), Err(Truncated));
        }
    }
}
