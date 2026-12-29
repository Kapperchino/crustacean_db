const DIGITS: usize = 6;

fn trimmed(text: &str) -> &str {
    match text.contains('.') {
        true => text.trim_end_matches('0').trim_end_matches('.'),
        false => text,
    }
}

pub fn general(number: f64) -> String {
    match number {
        number if number.is_nan() => "nan".to_owned(),
        number if number.is_infinite() && number > 0.0 => "inf".to_owned(),
        number if number.is_infinite() => "-inf".to_owned(),
        number => finite(number),
    }
}

fn finite(number: f64) -> String {
    let scientific = format!("{number:.*e}", DIGITS - 1);
    let (digits, exponent) = scientific.split_once('e').unwrap_or((&scientific, "0"));
    let exponent: i32 = exponent.parse().unwrap_or_default();
    match exponent {
        -4..6 => {
            let decimals = (DIGITS as i32 - 1 - exponent) as usize;
            trimmed(&format!("{number:.decimals$}")).to_owned()
        }
        _ => {
            let sign = if exponent < 0 { '-' } else { '+' };
            format!("{}e{sign}{:02}", trimmed(digits), exponent.abs())
        }
    }
}
