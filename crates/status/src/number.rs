use std::fmt;

const SIGNIFICANT: i32 = 6;
const LAST_PLACE: i32 = SIGNIFICANT - 1;
const SMALLEST_PLAIN: i32 = -4;
const LARGEST_PLAIN: i32 = LAST_PLACE;

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct General(pub f64);

fn without_trailing_zeros(digits: &str) -> &str {
    match digits.contains('.') {
        true => digits.trim_end_matches('0').trim_end_matches('.'),
        false => digits,
    }
}

impl fmt::Display for General {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let scientific = format!("{:.*e}", LAST_PLACE as usize, self.0);
        let (mantissa, exponent) = scientific.split_once('e').unwrap_or((&scientific, "0"));
        let exponent: i32 = exponent.parse().map_err(|_| fmt::Error)?;
        match exponent {
            SMALLEST_PLAIN..=LARGEST_PLAIN => {
                let plain = format!("{:.*}", (LAST_PLACE - exponent) as usize, self.0);
                formatter.write_str(without_trailing_zeros(&plain))
            }
            _ => write!(
                formatter,
                "{}e{}{:02}",
                without_trailing_zeros(mantissa),
                match exponent {
                    ..0 => '-',
                    _ => '+',
                },
                exponent.abs()
            ),
        }
    }
}
