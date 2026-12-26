use crustacean_core::error::ErrorCode;

const INFINITY: &[u8] = b"infinity";
const SHORT_INFINITY: &[u8] = b"inf";
const NOT_A_NUMBER: &[u8] = b"nan";

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Scanned<'a, T> {
    pub value: T,
    pub rest: &'a [u8],
}

fn is_space(byte: &u8) -> bool {
    byte.is_ascii_whitespace() || *byte == 0x0b
}

fn digits(text: &[u8]) -> usize {
    text.iter().take_while(|byte| byte.is_ascii_digit()).count()
}

fn sign(text: &[u8]) -> usize {
    usize::from(matches!(text.first(), Some(b'+' | b'-')))
}

fn unpadded(text: &[u8]) -> &[u8] {
    &text[text.iter().take_while(|byte| is_space(byte)).count()..]
}

pub fn integer(text: &[u8]) -> Option<Scanned<'_, i64>> {
    let text = unpadded(text);
    let start = sign(text);
    let end = start + digits(&text[start..]);
    (end > start).then(|| {
        let grown = |total: i64, digit: &u8| {
            let digit = i64::from(digit - b'0');
            match text[0] {
                b'-' => total.saturating_mul(10).saturating_sub(digit),
                _ => total.saturating_mul(10).saturating_add(digit),
            }
        };
        Scanned {
            value: text[start..end].iter().fold(0, grown),
            rest: &text[end..],
        }
    })
}

pub fn natural(text: &[u8]) -> Option<Scanned<'_, u64>> {
    let text = unpadded(text);
    let start = sign(text);
    let end = start + digits(&text[start..]);
    let magnitude = text[start..end].iter().try_fold(0_u64, |total, digit| {
        total
            .checked_mul(10)
            .and_then(|total| total.checked_add(u64::from(digit - b'0')))
    });
    (end > start).then(|| Scanned {
        value: match (magnitude, text[0]) {
            (None, _) => u64::MAX,
            (Some(magnitude), b'-') => magnitude.wrapping_neg(),
            (Some(magnitude), _) => magnitude,
        },
        rest: &text[end..],
    })
}

fn word(text: &[u8]) -> Option<usize> {
    let starts = |word: &&[u8]| {
        text.get(..word.len())
            .is_some_and(|start| start.eq_ignore_ascii_case(word))
    };
    [INFINITY, SHORT_INFINITY, NOT_A_NUMBER]
        .iter()
        .find(|word| starts(word))
        .map(|word| word.len())
}

fn exponent(text: &[u8]) -> usize {
    match text.first() {
        Some(b'e' | b'E') => {
            let start = 1 + sign(&text[1..]);
            match digits(&text[start..]) {
                0 => 0,
                count => start + count,
            }
        }
        _ => 0,
    }
}

fn plain(text: &[u8]) -> Option<usize> {
    let before = digits(text);
    let point = usize::from(text.get(before) == Some(&b'.'));
    let after = point * digits(text.get(before + point..).unwrap_or_default());
    let mantissa = before + point + after;
    (before + after > 0).then(|| mantissa + exponent(&text[mantissa..]))
}

pub fn decimal(text: &[u8]) -> Option<Scanned<'_, f64>> {
    let text = unpadded(text);
    let start = sign(text);
    let length = word(&text[start..]).or_else(|| plain(&text[start..]))?;
    let (number, rest) = text.split_at(start + length);
    std::str::from_utf8(number)
        .ok()
        .and_then(|number| number.parse().ok())
        .map(|value| Scanned { value, rest })
}

pub trait Numeric: Sized {
    fn parse(text: &[u8]) -> Result<Self, ErrorCode>;
}

fn entire<T>(scanned: Option<Scanned<'_, T>>) -> Result<T, ErrorCode> {
    scanned
        .filter(|scanned| scanned.rest.is_empty())
        .map(|scanned| scanned.value)
        .ok_or(ErrorCode::ATTRIBUTE_NOT_FOUND)
}

impl Numeric for i64 {
    fn parse(text: &[u8]) -> Result<Self, ErrorCode> {
        entire(integer(text))
    }
}

impl Numeric for u64 {
    fn parse(text: &[u8]) -> Result<Self, ErrorCode> {
        entire(natural(text))
    }
}

impl Numeric for i32 {
    fn parse(text: &[u8]) -> Result<Self, ErrorCode> {
        i64::parse(text)?
            .try_into()
            .map_err(|_| ErrorCode::ATTRIBUTE_TOO_LARGE)
    }
}

impl Numeric for f64 {
    fn parse(text: &[u8]) -> Result<Self, ErrorCode> {
        entire(decimal(text))
    }
}
