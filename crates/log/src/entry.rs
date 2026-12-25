use bytes::{Buf, Bytes, TryGetError};
use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_runtime::{
    event::{Event, Reporter, Severity},
    fault::Fault,
    host::Host,
};

use crustacean_storage::excerpt::Extent;

use crate::{identity::LogId, queue::Queue};

const VALID: u8 = 1;
const INCOMPATIBLE: Fault = Fault::genuine(ErrorCode::INCOMPATIBLE_PROTOCOL_VERSION);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Unreadable {
    Malformed,
    Invalid { protocol: u64 },
    Future { protocol: u64 },
}

impl Unreadable {
    pub fn report(self, host: &impl Host) -> Fault {
        let refuse = |severity, kind, protocol: u64| {
            host.report(
                Event::new(severity, kind)
                    .by(Reporter::Nobody)
                    .because(INCOMPATIBLE)
                    .detail(c"Version", format!("{protocol:x}")),
            );
            INCOMPATIBLE
        };
        match self {
            Self::Malformed => Fault::violated("a queue entry is complete"),
            Self::Invalid { protocol } => {
                refuse(Severity::Alarm, c"InvalidSerializationVersion", protocol)
            }
            Self::Future { protocol } => {
                refuse(Severity::Error, c"FutureProtocolVersion", protocol)
            }
        }
    }
}

impl From<TryGetError> for Unreadable {
    fn from(_: TryGetError) -> Self {
        Self::Malformed
    }
}

struct Protocol(u64);

impl Protocol {
    const WRITTEN: Self = Self(0x0FDB_00B0_6201_0001);
    const WITHOUT_FLAGS: u64 = 0x0FFF_FFFF_FFFF_FFFF;
    const FIRST_VALID: u64 = 0x0FDB_00A2_0006_0001;
    const FIRST_UNKNOWN: u64 = 0x0FDB_00B0_7500_0000;
}

impl TryFrom<u64> for Protocol {
    type Error = Unreadable;

    fn try_from(protocol: u64) -> Result<Self, Unreadable> {
        match protocol & Self::WITHOUT_FLAGS {
            ..Self::FIRST_VALID => Err(Unreadable::Invalid { protocol }),
            Self::FIRST_VALID..Self::FIRST_UNKNOWN => Ok(Self(protocol)),
            Self::FIRST_UNKNOWN.. => Err(Unreadable::Future { protocol }),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Entry {
    pub version: Version,
    pub messages: Bytes,
    pub known_committed: Version,
    pub id: LogId,
}

impl Entry {
    pub const PREFIX_BYTES: usize = size_of::<u32>();
    const FIXED_BYTES: usize =
        2 * size_of::<u64>() + size_of::<u32>() + size_of::<i64>() + LogId::ENCODED_SIZE;

    fn header(&self) -> Vec<u8> {
        let payload = Self::FIXED_BYTES + self.messages.len();
        [
            (payload as u32).to_le_bytes().as_slice(),
            &Protocol::WRITTEN.0.to_le_bytes(),
            &self.version.0.to_le_bytes(),
            &(self.messages.len() as u32).to_le_bytes(),
        ]
        .concat()
    }

    fn footer(&self) -> Vec<u8> {
        [
            self.known_committed.0.to_le_bytes().as_slice(),
            &self.id.encoded(),
            &[VALID],
        ]
        .concat()
    }

    pub fn from_payload(mut payload: Bytes) -> Result<Self, Unreadable> {
        Protocol::try_from(payload.try_get_u64_le()?)?;
        let version = Version(payload.try_get_i64_le()?);
        let length = payload.try_get_u32_le()? as usize;
        let messages = (length <= payload.len())
            .then(|| payload.split_to(length))
            .ok_or(Unreadable::Malformed)?;
        let known_committed = Version(payload.try_get_i64_le()?);
        let (id, rest) = payload.split_first_chunk().ok_or(Unreadable::Malformed)?;
        (rest.last() == Some(&VALID))
            .then_some(Self {
                version,
                messages,
                known_committed,
                id: LogId::from(*id),
            })
            .ok_or(Unreadable::Malformed)
    }

    pub fn append_to(&self, queue: &dyn Queue) -> Extent {
        let start = queue.next_push();
        queue.append(&self.header());
        queue.append(&self.messages);
        Extent {
            start,
            end: queue.append(&self.footer()),
        }
    }
}

impl TryFrom<Bytes> for Entry {
    type Error = Unreadable;

    fn try_from(mut framed: Bytes) -> Result<Self, Unreadable> {
        let payload = framed.try_get_u32_le()? as usize;
        match framed.len() == payload + 1 {
            true => Self::from_payload(framed),
            false => Err(Unreadable::Malformed),
        }
    }
}
