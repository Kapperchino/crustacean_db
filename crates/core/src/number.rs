use std::fmt::{Display, Error, Formatter, Result};

const SMALLEST_PLAIN: i32 = -4;

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct General {
    number: f64,
    last_place: i32,
}

fn without_trailing_zeros(digits: &str) -> &str {
    match digits.contains('.') {
        true => digits.trim_end_matches('0').trim_end_matches('.'),
        false => digits,
    }
}

impl General {
    pub fn brief(number: f64) -> Self {
        Self {
            number,
            last_place: 5,
        }
    }

    pub fn exact(number: f64) -> Self {
        Self {
            number,
            last_place: 16,
        }
    }

    fn write_finite(&self, formatter: &mut Formatter<'_>) -> Result {
        let scientific = format!("{:.*e}", self.last_place as usize, self.number);
        let (mantissa, exponent) = scientific.split_once('e').ok_or(Error)?;
        let exponent: i32 = exponent.parse().map_err(|_| Error)?;
        match (SMALLEST_PLAIN..=self.last_place).contains(&exponent) {
            true => {
                let decimals = (self.last_place - exponent) as usize;
                formatter.write_str(without_trailing_zeros(&format!(
                    "{:.*}",
                    decimals, self.number
                )))
            }
            false => {
                let mantissa = without_trailing_zeros(mantissa);
                write!(formatter, "{mantissa}e{exponent:+03}")
            }
        }
    }
}

impl Display for General {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> Result {
        match (self.number.is_nan(), self.number.is_finite()) {
            (true, _) => formatter.write_str("nan"),
            (false, true) => self.write_finite(formatter),
            (false, false) => write!(formatter, "{}", self.number),
        }
    }
}
