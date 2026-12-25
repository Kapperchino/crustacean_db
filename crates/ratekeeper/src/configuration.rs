use crate::cluster::{Row, Section};

pub const CONFIGURATION: Section = Section {
    begin: b"\xff/conf/",
    end: b"\xff/conf0",
};
pub const CONFIGURATION_SIGNALS: [&[u8]; 5] = [
    b"\xff/moveKeysLock/Owner",
    b"\xff/conf/excluded",
    b"\xff/conf/failed",
    b"\xff/conf/excluded_locality",
    b"\xff/conf/failed_locality",
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BlobGranules {
    Disabled,
    Enabled,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Configuration {
    pub storage_team_size: i32,
    pub blob_granules: BlobGranules,
}

impl Default for Configuration {
    fn default() -> Self {
        Self {
            storage_team_size: -1,
            blob_granules: BlobGranules::Disabled,
        }
    }
}

impl Configuration {
    pub fn spared_machines(self, most: i32) -> usize {
        (self.storage_team_size - 1).min(most) as usize
    }

    fn with(self, row: &Row) -> Self {
        match row.key.strip_prefix(CONFIGURATION.begin) {
            Some(b"storage_replicas") => Self {
                storage_team_size: leading_number(&row.value),
                ..self
            },
            Some(b"blob_granules_enabled") => Self {
                blob_granules: match leading_number(&row.value) {
                    0 => BlobGranules::Disabled,
                    _ => BlobGranules::Enabled,
                },
                ..self
            },
            _ => self,
        }
    }
}

impl<'a> FromIterator<&'a Row> for Configuration {
    fn from_iter<I: IntoIterator<Item = &'a Row>>(rows: I) -> Self {
        rows.into_iter()
            .fold(Self::default(), |configuration, row| {
                configuration.with(row)
            })
    }
}

pub fn leading_number(text: &[u8]) -> i32 {
    let text = text.trim_ascii_start();
    let (sign, digits) = match text {
        [b'-', digits @ ..] => (-1, digits),
        [b'+', digits @ ..] => (1, digits),
        digits => (1, digits),
    };
    digits
        .iter()
        .take_while(|digit| digit.is_ascii_digit())
        .fold(0_i32, |number, digit| {
            number
                .wrapping_mul(10)
                .wrapping_add(sign * i32::from(digit - b'0'))
        })
}
