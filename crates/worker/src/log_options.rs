use crustacean_core::error::ErrorCode;
use crustacean_log::generation::SpillType;
use crustacean_runtime::fault::Fault;
use crustacean_storage::checksum::Checksum;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[repr(u32)]
pub enum LogVersion {
    V5 = 5,
    V6 = 6,
    V7 = 7,
}

impl LogVersion {
    const ALL: [Self; 3] = [Self::V5, Self::V6, Self::V7];

    fn named(digit: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|version| (*version as u32).to_string() == digit)
    }
}

impl TryFrom<u32> for LogVersion {
    type Error = Fault;

    fn try_from(code: u32) -> Result<Self, Fault> {
        Self::ALL
            .into_iter()
            .find(|version| *version as u32 == code)
            .ok_or_else(|| Fault::violated("a log server has a known version"))
    }
}

pub const RETIRED: Fault = Fault::genuine(ErrorCode::UNSUPPORTED_FORMAT_VERSION);
const RETIRED_VERSIONS: [&str; 3] = ["2", "3", "4"];

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum LogLabel {
    Readable(LogOptions),
    Retired,
    Malformed,
}

#[derive(Clone, Copy, Debug)]
pub struct LogOptions {
    pub version: LogVersion,
    pub spill: Option<SpillType>,
}

impl PartialEq for LogOptions {
    fn eq(&self, other: &Self) -> bool {
        self.version == other.version
    }
}

impl LogOptions {
    const USUAL: Self = Self {
        version: LogVersion::V6,
        spill: None,
    };

    fn amended(self, label: &str) -> LogLabel {
        let (key, rest) = eaten(label);
        let (value, rest) = eaten(rest);
        match (key, rest) {
            ("", "") => LogLabel::Readable(self),
            ("V", _) => match LogVersion::named(value) {
                Some(version) => Self { version, ..self }.amended(rest),
                None if RETIRED_VERSIONS.contains(&value) => LogLabel::Retired,
                None => LogLabel::Malformed,
            },
            ("LS", _) => spill_named(value).map_or(LogLabel::Malformed, |spill| {
                Self {
                    spill: Some(spill),
                    ..self
                }
                .amended(rest)
            }),
            _ => LogLabel::Malformed,
        }
    }

    pub fn prefix(self) -> String {
        format!("V_{}-", self.version as u32)
    }

    pub fn checksum(self) -> Checksum {
        match self.version {
            LogVersion::V5 | LogVersion::V6 => Checksum::Crc32c,
            LogVersion::V7 => Checksum::Xxh3,
        }
    }
}

impl From<&str> for LogLabel {
    fn from(label: &str) -> Self {
        LogOptions::USUAL.amended(label)
    }
}

fn eaten(text: &str) -> (&str, &str) {
    text.split_once('_').unwrap_or((text, ""))
}

fn spill_named(digit: &str) -> Option<SpillType> {
    [SpillType::Value, SpillType::Reference]
        .into_iter()
        .find(|spill| (*spill as u32).to_string() == digit)
}
