#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Scanned {
    Nothing,
    Blank,
    Number(i64),
}

impl Scanned {
    pub fn wide(text: &str) -> Self {
        let text = text.trim_ascii_start();
        let length = Self::digits_end(text);
        match (text.is_empty(), text[..length].parse::<i128>()) {
            (true, _) => Self::Blank,
            (false, Err(_)) => Self::Nothing,
            (false, Ok(number)) => {
                Self::Number(number.clamp(i64::MIN.into(), i64::MAX.into()) as i64)
            }
        }
    }

    pub fn narrow(text: &str) -> Self {
        match Self::wide(text) {
            Self::Number(number) => Self::Number(i64::from(number as i32)),
            other => other,
        }
    }

    pub fn or_blank(self, blank: i64) -> Option<i64> {
        match self {
            Self::Nothing => None,
            Self::Blank => Some(blank),
            Self::Number(number) => Some(number),
        }
    }

    fn digits_end(text: &str) -> usize {
        let sign = usize::from(text.starts_with(['+', '-']));
        let digits = text[sign..].bytes().take_while(u8::is_ascii_digit);
        sign + digits.take(36).count()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ByteCount(pub u64);

struct Measured<'a> {
    number: u64,
    unit: &'a str,
}

impl<'a> Measured<'a> {
    fn read(text: &'a str, default_unit: &'a str) -> Option<Self> {
        let trimmed = text.trim_ascii_start();
        let end = Scanned::digits_end(trimmed);
        let number: i128 = trimmed[..end].parse().ok()?;
        let number = match number.unsigned_abs() > u128::from(u64::MAX) {
            true => u64::MAX,
            false => number as u64,
        };
        let unit = match &trimmed[end..] {
            "" => default_unit,
            unit => unit,
        };
        Some(Self { number, unit })
    }

    fn scaled(&self, factor: u64) -> u64 {
        self.number.wrapping_mul(factor)
    }
}

impl ByteCount {
    pub fn parse(text: &str, default_unit: &str) -> Option<Self> {
        let measured = Measured::read(text, default_unit)?;
        let factor = match measured.unit {
            "B" => Some(1),
            "KB" => Some(1_000),
            "KiB" => Some(1 << 10),
            "MB" => Some(1_000_000),
            "MiB" => Some(1 << 20),
            "GB" => Some(1_000_000_000),
            "GiB" => Some(1 << 30),
            "TB" => Some(1_000_000_000_000),
            "TiB" => Some(1 << 40),
            _ => None,
        }?;
        Some(Self(measured.scaled(factor)))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Seconds(pub u64);

impl Seconds {
    pub fn parse(text: &str) -> Option<Self> {
        let measured = Measured::read(text, "")?;
        let factor = match measured.unit {
            "s" => Some(1),
            "m" => Some(60),
            "h" => Some(60 * 60),
            "d" => Some(24 * 60 * 60),
            _ => None,
        }?;
        Some(Self(measured.scaled(factor)))
    }
}

pub fn suffix_of<'a>(option: &str, text: &'a str) -> Option<std::borrow::Cow<'a, str>> {
    let suffix = text.strip_prefix(option)?;
    let suffix = suffix.strip_prefix(['-', '_'])?;
    Some(suffix.replace('-', "_").into())
}
