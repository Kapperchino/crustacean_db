use crustacean_log::generation::SpillType;
use crustacean_runtime::fault::Fault;
use crustacean_storage::checksum::Checksum;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[repr(u32)]
pub enum LogVersion {
    V2 = 2,
    V3 = 3,
    V4 = 4,
    V5 = 5,
    V6 = 6,
    V7 = 7,
}

impl LogVersion {
    const ALL: [Self; 6] = [Self::V2, Self::V3, Self::V4, Self::V5, Self::V6, Self::V7];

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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum LogServer {
    Before61,
    Before63,
    Current,
}

#[derive(Clone, Copy, Debug)]
pub struct LogOptions {
    pub version: LogVersion,
    pub spill: Option<SpillType>,
}

impl PartialEq for LogOptions {
    fn eq(&self, other: &Self) -> bool {
        self.version == other.version
            && (self.spill == other.spill || self.version >= LogVersion::V5)
    }
}

impl LogOptions {
    const USUAL: Self = Self {
        version: LogVersion::V6,
        spill: None,
    };

    pub const UNVERSIONED: Self = Self {
        version: LogVersion::V2,
        spill: Some(SpillType::Value),
    };

    pub fn parse(label: &str) -> Option<Self> {
        Self::USUAL.amended(label)
    }

    fn amended(self, label: &str) -> Option<Self> {
        let (key, rest) = eaten(label);
        let (value, rest) = eaten(rest);
        match (key, rest) {
            ("", "") => Some(self),
            ("V", _) => {
                LogVersion::named(value).and_then(|version| Self { version, ..self }.amended(rest))
            }
            ("LS", _) => spill_named(value).and_then(|spill| {
                Self {
                    spill: Some(spill),
                    ..self
                }
                .amended(rest)
            }),
            _ => None,
        }
    }

    pub fn prefix(self) -> String {
        let version = self.version as u32;
        match self.version {
            LogVersion::V2 => String::new(),
            LogVersion::V3 | LogVersion::V4 => {
                let spill = self.spill.map_or(0, |spill| spill as u32);
                format!("V_{version}_LS_{spill}-")
            }
            LogVersion::V5 | LogVersion::V6 | LogVersion::V7 => format!("V_{version}-"),
        }
    }

    pub fn checksum(self) -> Checksum {
        match self.version {
            LogVersion::V2 => Checksum::Lookup3,
            LogVersion::V3 | LogVersion::V4 | LogVersion::V5 | LogVersion::V6 => Checksum::Crc32c,
            LogVersion::V7 => Checksum::Xxh3,
        }
    }

    pub fn server(self) -> Result<LogServer, Fault> {
        match (self.version, self.spill) {
            (LogVersion::V2, Some(SpillType::Reference)) => Err(Fault::violated(
                "a log server of version 2 does not spill by reference",
            )),
            (LogVersion::V2, _) | (LogVersion::V3 | LogVersion::V4, Some(SpillType::Value)) => {
                Ok(LogServer::Before61)
            }
            (LogVersion::V3 | LogVersion::V4, _) => Ok(LogServer::Before63),
            (LogVersion::V5 | LogVersion::V6 | LogVersion::V7, _) => Ok(LogServer::Current),
        }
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
