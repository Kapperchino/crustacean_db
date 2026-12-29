use crustacean_core::{address::Ip, error::ErrorCode};
use crustacean_runtime::fault::Fault;
use crustacean_wire::greeting::ProtocolVersion;

const LENGTH: usize = 4;
const LONGEST: u32 = 40;
const IPV6: u16 = 1;
const UNREADABLE: Fault = Fault::genuine(ErrorCode::SERIALIZATION_FAILED);

pub const SHORTEST: usize = 14;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Introduction {
    pub protocol: ProtocolVersion,
    pub port: u16,
    pub connection: u64,
    pub ip: Ip,
}

fn part<const N: usize>(bytes: &[u8], at: usize) -> Result<[u8; N], Fault> {
    bytes
        .get(at..)
        .and_then(|rest| rest.first_chunk())
        .copied()
        .ok_or_else(|| Fault::violated("a connection opens with a whole introduction"))
}

impl Introduction {
    pub fn len(bytes: &[u8]) -> Result<i32, Fault> {
        let length = u32::from_le_bytes(part(bytes, 0)?);
        Ok(length.wrapping_add(LENGTH as u32) as i32)
    }

    pub fn parse(bytes: &[u8]) -> Result<Self, Fault> {
        let length = u32::from_le_bytes(part(bytes, 0)?);
        Some(length)
            .filter(|length| *length <= LONGEST)
            .ok_or(UNREADABLE)?;
        let protocol = ProtocolVersion(u64::from_le_bytes(part(bytes, 4)?));
        let flags = match protocol.has_ipv6() {
            true => u16::from_le_bytes(part(bytes, 26)?),
            false => 0,
        };
        Ok(Self {
            protocol,
            port: u16::from_le_bytes(part(bytes, 12)?),
            connection: u64::from_le_bytes(part(bytes, 14)?),
            ip: match flags & IPV6 {
                0 => Ip::Four(u32::from_le_bytes(part(bytes, 22)?)),
                _ => Ip::Six(part(bytes, 28)?),
            },
        })
    }

    pub fn encoded(&self) -> Vec<u8> {
        let (four, flags, six) = match self.ip {
            Ip::Four(four) => (four, 0, [0; 16]),
            Ip::Six(six) => (0, IPV6, six),
        };
        [
            LONGEST.to_le_bytes().as_slice(),
            &self.protocol.0.to_le_bytes(),
            &self.port.to_le_bytes(),
            &self.connection.to_le_bytes(),
            &four.to_le_bytes(),
            &flags.to_le_bytes(),
            &six,
        ]
        .concat()
    }
}
