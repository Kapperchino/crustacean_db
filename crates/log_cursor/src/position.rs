use std::fmt::{Display, Formatter, Result};

use crustacean_core::version::Version;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct LogVersion {
    pub version: Version,
    pub sub: u32,
}

impl LogVersion {
    pub const fn start_of(version: Version) -> Self {
        Self { version, sub: 0 }
    }

    pub const fn successor(self) -> Self {
        Self {
            version: self.version,
            sub: self.sub + 1,
        }
    }
}

impl Display for LogVersion {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> Result {
        write!(formatter, "{}.{}", self.version.0, self.sub)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Position {
    Message(LogVersion),
    Clear(LogVersion),
}

impl Position {
    pub fn version(self) -> LogVersion {
        match self {
            Self::Message(version) | Self::Clear(version) => version,
        }
    }

    pub fn has_message(self) -> bool {
        matches!(self, Self::Message(_))
    }

    pub fn has_moved_past(self, start: LogVersion) -> bool {
        self.has_message() || self.version() > start
    }
}
