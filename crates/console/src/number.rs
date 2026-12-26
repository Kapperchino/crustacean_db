fn text(word: &[u8]) -> Option<&str> {
    Some(std::str::from_utf8(word).ok()?.trim_ascii_start())
}

pub fn whole(word: &[u8]) -> Option<i64> {
    let digits = text(word)?.trim_start_matches(['+', '-']);
    let is_long = digits.len() > 36 && digits.bytes().all(|digit| digit.is_ascii_digit());
    let limited = |number: i128| number.clamp(i64::MIN.into(), i64::MAX.into()) as i64;
    match (is_long, text(word)?.starts_with('-')) {
        (true, true) => Some(i64::MIN),
        (true, false) => Some(i64::MAX),
        (false, _) => text(word)?.parse().ok().map(limited),
    }
}

pub fn leading(word: &[u8]) -> Option<i64> {
    let text = String::from_utf8_lossy(word);
    let text = text.trim_ascii_start();
    let sign = usize::from(text.starts_with(['+', '-']));
    let digits = text[sign..].bytes().take_while(u8::is_ascii_digit).count();
    text[..sign + digits].parse().ok()
}

pub fn real(word: &[u8]) -> Option<f64> {
    text(word)?.parse().ok()
}

pub fn leading_real(word: &[u8]) -> Option<f64> {
    let text = String::from_utf8_lossy(word);
    let text = text.trim_ascii_start();
    let parts = (1..=text.len()).rev().filter_map(|end| text.get(..end));
    let (part, number) = parts
        .filter_map(|part| Some((part, part.parse::<f64>().ok()?)))
        .next()?;
    let is_spelled_out = part.contains(['i', 'I', 'n', 'N']);
    (number.is_finite() || is_spelled_out).then_some(number)
}

pub fn unsigned(word: &str) -> Option<u64> {
    let (sign, digits): (i64, &str) = match word.trim_ascii_start() {
        text if text.starts_with('-') => (-1, &text[1..]),
        text => (1, text.strip_prefix('+').unwrap_or(text)),
    };
    let is_number = !digits.is_empty() && digits.bytes().all(|digit| digit.is_ascii_digit());
    match (word.is_empty(), is_number, digits.parse::<u64>()) {
        (true, _, _) => Some(0),
        (false, false, _) => None,
        (false, true, Ok(number)) => Some(number.wrapping_mul(sign as u64)),
        (false, true, Err(_)) => Some(u64::MAX),
    }
}
