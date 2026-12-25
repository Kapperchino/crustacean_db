use bytes::{Buf, Bytes};
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    event::{Event, Reporter, Severity},
    fault::Fault,
    host::{Host, Setting},
};
use crustacean_wire::greeting::ProtocolVersion;

pub const IDENTITY_FILES: ProtocolVersion = ProtocolVersion(0x0FDB_00B0_6201_0001);
const OLDEST: u64 = 0x0FDB_00A2_0006_0001;
const TOO_NEW: u64 = 0x0FDB_00B0_7500_0000;

enum Age {
    Unknown,
    Readable,
    Future,
}

impl Age {
    fn of(protocol: ProtocolVersion) -> Self {
        match protocol.version() {
            ..OLDEST => Self::Unknown,
            OLDEST..TOO_NEW => Self::Readable,
            TOO_NEW.. => Self::Future,
        }
    }
}

pub fn stamped(protocol: ProtocolVersion, contents: &[u8]) -> Vec<u8> {
    [&protocol.0.to_le_bytes(), contents].concat()
}

pub fn opened(host: &impl Host, mut file: Bytes) -> Result<Bytes, Fault> {
    let protocol = ProtocolVersion(u64::from_le_bytes(taken(host, &mut file)?));
    let refused = |event: Event| {
        let fault = Fault::genuine(ErrorCode::INCOMPATIBLE_PROTOCOL_VERSION);
        host.report(
            event
                .by(Reporter::Nobody)
                .because(fault)
                .detail(c"Version", format!("{:x}", protocol.0)),
        );
        Err(fault)
    };
    match Age::of(protocol) {
        Age::Readable => Ok(file),
        Age::Unknown => refused(Event::new(Severity::Alarm, c"InvalidSerializationVersion")),
        Age::Future => refused(Event::error(c"FutureProtocolVersion")),
    }
}

pub fn taken<const N: usize>(host: &impl Host, file: &mut Bytes) -> Result<[u8; N], Fault> {
    let taken = file
        .first_chunk()
        .copied()
        .ok_or_else(|| match host.setting() {
            Setting::Simulated => Fault::violated("a stamped file holds all of its fields"),
            Setting::Real => {
                host.report(Event::info(c"SerializationFailed").by(Reporter::Nobody));
                Fault::genuine(ErrorCode::SERIALIZATION_FAILED)
            }
        })?;
    file.advance(N);
    Ok(taken)
}
