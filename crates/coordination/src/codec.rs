use bytes::Bytes;
use crustacean_core::error::ErrorCode;
pub use crustacean_runtime::codec::Coded;
use crustacean_runtime::{
    event::{Event, Reporter, Severity},
    fault::Fault,
    host::Host,
};

const VERSION_BITS: u64 = 0x0fff_ffff_ffff_ffff;
const FIRST_READABLE: u64 = 0x0fdb_00a2_0006_0001;
const FIRST_UNREADABLE: u64 = 0x0fdb_00b0_7500_0000;
const INCOMPATIBLE: Fault = Fault::genuine(ErrorCode::INCOMPATIBLE_PROTOCOL_VERSION);

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct ProtocolVersion(u64);

impl ProtocolVersion {
    pub const MOVABLE_STATE: Self = Self(0x0fdb_00a2_000d_0000);
    pub const REGISTER: Self = Self(0x0fdb_00b0_6201_0001);
    pub const MOVABLE_STATE_V2: Self = Self(0x0fdb_00b0_6201_0001);
    pub const CURRENT: Self = Self(0x0fdb_00b0_7300_0000);

    pub fn encoded(self) -> Vec<u8> {
        self.0.encoded()
    }

    fn readable(flagged: u64, host: &impl Host) -> Result<Self, Fault> {
        let refuse = |complaint: Event| {
            host.report(
                complaint
                    .by(Reporter::Nobody)
                    .because(INCOMPATIBLE)
                    .detail(c"Version", format!("{flagged:x}")),
            );
            Err(INCOMPATIBLE)
        };
        match flagged & VERSION_BITS {
            ..FIRST_READABLE => refuse(Event::new(Severity::Alarm, c"InvalidSerializationVersion")),
            FIRST_UNREADABLE.. => refuse(Event::error(c"FutureProtocolVersion")),
            version => Ok(Self(version)),
        }
    }
}

#[derive(Clone, Debug)]
pub struct Document {
    pub version: ProtocolVersion,
    pub body: Bytes,
}

impl Document {
    pub fn containing(version: ProtocolVersion, value: &impl Coded) -> Bytes {
        let mut output = version.encoded();
        value.write(&mut output);
        output.into()
    }

    pub fn open(mut contents: Bytes, host: &impl Host) -> Result<Self, Fault> {
        Ok(Self {
            version: ProtocolVersion::readable(u64::read(&mut contents)?, host)?,
            body: contents,
        })
    }
}
