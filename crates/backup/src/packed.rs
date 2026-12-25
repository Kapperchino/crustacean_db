use bytes::Bytes;
use crustacean_runtime::fault::Fault;

const TEXT: u8 = 0x01;
const ZERO: u8 = 0x14;
const WIDEST: u8 = 8;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Element {
    Number(i64),
    Text(Bytes),
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Packed(pub Vec<Element>);

impl From<i64> for Element {
    fn from(number: i64) -> Self {
        Self::Number(number)
    }
}

impl From<Bytes> for Element {
    fn from(text: Bytes) -> Self {
        Self::Text(text)
    }
}

impl From<&'static [u8]> for Element {
    fn from(text: &'static [u8]) -> Self {
        Self::Text(Bytes::from_static(text))
    }
}

impl Element {
    pub fn number(&self) -> Result<i64, Fault> {
        match self {
            Self::Number(number) => Ok(*number),
            Self::Text(_) => Err(Fault::violated("a packed element is a number")),
        }
    }

    pub fn text(&self) -> Result<&Bytes, Fault> {
        match self {
            Self::Text(text) => Ok(text),
            Self::Number(_) => Err(Fault::violated("a packed element is a text")),
        }
    }

    fn encoded(&self) -> Vec<u8> {
        match self {
            Self::Text(text) => [TEXT]
                .into_iter()
                .chain(text.iter().flat_map(|byte| match byte {
                    0 => vec![0, 0xff],
                    byte => vec![*byte],
                }))
                .chain([0])
                .collect(),
            Self::Number(number) => {
                let sign = Sign::of(*number);
                let digits: Vec<u8> = sign
                    .shifted(*number)
                    .to_be_bytes()
                    .into_iter()
                    .skip_while(|digit| *digit == sign.filler())
                    .collect();
                [sign.code(digits.len() as u8)]
                    .into_iter()
                    .chain(digits)
                    .collect()
            }
        }
    }

    fn decoded(encoded: &[u8]) -> Option<(Self, &[u8])> {
        let (code, body) = encoded.split_first()?;
        match *code {
            TEXT => {
                let (text, rest) = unescaped(body)?;
                Some((Self::Text(text.into()), rest))
            }
            code if code.abs_diff(ZERO) <= WIDEST => {
                let sign = Sign::of(i64::from(code) - i64::from(ZERO));
                let (digits, rest) = body.split_at_checked(usize::from(code.abs_diff(ZERO)))?;
                let mut filled = [sign.filler(); 8];
                filled[8 - digits.len()..].copy_from_slice(digits);
                let number = sign.restored(i64::from_be_bytes(filled));
                Some((Self::Number(number), rest))
            }
            _ => None,
        }
    }
}

#[derive(Clone, Copy)]
enum Sign {
    Negative,
    Other,
}

impl Sign {
    fn of(number: i64) -> Self {
        match number {
            ..0 => Self::Negative,
            _ => Self::Other,
        }
    }

    fn filler(self) -> u8 {
        match self {
            Self::Negative => 0xff,
            Self::Other => 0,
        }
    }

    fn code(self, digits: u8) -> u8 {
        match self {
            Self::Negative => ZERO - digits,
            Self::Other => ZERO + digits,
        }
    }

    fn shifted(self, number: i64) -> i64 {
        match self {
            Self::Negative => number.wrapping_sub(1),
            Self::Other => number,
        }
    }

    fn restored(self, shifted: i64) -> i64 {
        match self {
            Self::Negative => shifted.wrapping_add(1),
            Self::Other => shifted,
        }
    }
}

fn unescaped(body: &[u8]) -> Option<(Vec<u8>, &[u8])> {
    let mut text = Vec::new();
    let mut rest = body;
    while let [0, 0xff, after @ ..] | [1..=0xff, after @ ..] = rest {
        text.push(rest[0]);
        rest = after;
    }
    rest.split_first().map(|(_, rest)| (text, rest))
}

impl From<&Packed> for Bytes {
    fn from(packed: &Packed) -> Self {
        packed.0.iter().flat_map(Element::encoded).collect()
    }
}

impl Packed {
    pub fn element(&self, index: usize) -> Result<&Element, Fault> {
        self.0
            .get(index)
            .ok_or_else(|| Fault::violated("a packed tuple has the element"))
    }
}

impl TryFrom<&Bytes> for Packed {
    type Error = Fault;

    fn try_from(encoded: &Bytes) -> Result<Self, Fault> {
        let mut elements = Vec::new();
        let mut rest = encoded.as_ref();
        while !rest.is_empty() {
            let (element, after) = Element::decoded(rest)
                .ok_or_else(|| Fault::violated("a packed tuple is well formed"))?;
            elements.push(element);
            rest = after;
        }
        Ok(Self(elements))
    }
}
