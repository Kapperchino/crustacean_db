const LONG: u8 = 0x80;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Tag {
    Integer = 0x02,
    Bits = 0x03,
    Octets = 0x04,
    Nothing = 0x05,
    Name = 0x06,
    Sequence = 0x30,
    Curve = 0xa0,
    Point = 0xa1,
}

fn significant(digits: &[u8]) -> &[u8] {
    let zeros = digits.iter().take_while(|digit| **digit == 0).count();
    &digits[zeros..]
}

impl Tag {
    pub fn around(self, contents: &[u8]) -> Vec<u8> {
        let length = contents.len().to_be_bytes();
        let length = significant(&length);
        let head = match contents.len() {
            0..=0x7f => vec![self as u8, contents.len() as u8],
            _ => [&[self as u8, LONG | length.len() as u8], length].concat(),
        };
        [&head, contents].concat()
    }

    pub fn joining<const N: usize>(self, parts: [Vec<u8>; N]) -> Vec<u8> {
        self.around(&parts.concat())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Number(Vec<u8>);

impl From<&[u8]> for Number {
    fn from(digits: &[u8]) -> Self {
        Self(significant(digits).to_vec())
    }
}

impl Number {
    pub fn padded(&self, width: usize) -> Option<Vec<u8>> {
        let missing = width.checked_sub(self.0.len())?;
        Some([vec![0; missing].as_slice(), &self.0].concat())
    }

    pub fn encoded(&self) -> Vec<u8> {
        let sign: &[u8] = match self.0.first() {
            Some(..0x80) => &[],
            Some(_) | None => &[0],
        };
        Tag::Integer.around(&[sign, &self.0].concat())
    }
}
