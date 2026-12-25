pub fn general(number: f64) -> String {
    let scientific = format!("{number:.5e}");
    let parts = scientific.split_once('e').and_then(|(digits, exponent)| {
        let exponent: i32 = exponent.parse().ok()?;
        Some((digits, exponent))
    });
    match parts {
        None => scientific.to_lowercase(),
        Some((_, exponent @ -4..=5)) => {
            let decimals = (5 - exponent) as usize;
            shortest(&format!("{number:.decimals$}")).to_owned()
        }
        Some((digits, exponent)) => format!("{}e{exponent:+03}", shortest(digits)),
    }
}

fn shortest(number: &str) -> &str {
    match number.contains('.') {
        true => number.trim_end_matches('0').trim_end_matches('.'),
        false => number,
    }
}
