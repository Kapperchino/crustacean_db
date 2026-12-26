#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Prefix<'a> {
    value: i64,
    rest: &'a [u8],
}

fn is_space(byte: &u8) -> bool {
    matches!(byte, b' ' | b'\t'..=b'\r')
}

fn prefix(text: &[u8]) -> Option<Prefix<'_>> {
    let start = text.iter().position(|byte| !is_space(byte))?;
    let (sign, digits) = match text[start] {
        b'-' => (-1, start + 1),
        b'+' => (1, start + 1),
        _ => (1, start),
    };
    let end = text[digits..]
        .iter()
        .position(|byte| !byte.is_ascii_digit())
        .map_or(text.len(), |length| digits + length);
    (end > digits).then(|| Prefix {
        value: text[digits..end].iter().fold(0i64, |value, digit| {
            value
                .saturating_mul(10)
                .saturating_add(sign * i64::from(digit - b'0'))
        }),
        rest: &text[end..],
    })
}

pub fn leading(text: &[u8]) -> Option<i64> {
    prefix(text).map(|number| number.value)
}

pub fn whole(text: &[u8]) -> Option<i64> {
    prefix(text)
        .filter(|number| number.rest.is_empty())
        .map(|number| number.value)
}

pub fn lenient(text: &[u8]) -> i32 {
    leading(text).unwrap_or_default() as i32
}
