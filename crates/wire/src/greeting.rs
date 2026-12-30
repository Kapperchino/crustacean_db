use std::net::{IpAddr, Ipv4Addr, SocketAddr};

use anyhow::{Context, Result};
use tokio::io::{AsyncRead, AsyncReadExt};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ProtocolVersion(pub u64);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Compatibility {
    Compatible,
    Incompatible,
}

impl ProtocolVersion {
    pub const PLAIN: Self = Self(0x0FDB_00B0_7300_0000);
    pub const CURRENT: Self = Self(Self::PLAIN.0 | Self::OBJECT_SERIALIZER);
    pub const FUTURE: Self = Self(0x0FDB_00B0_7400_0000);
    const OLDEST: u64 = 0x0FDB_00A2_0006_0001;
    const UNREADABLE: u64 = 0x0FDB_00B0_7500_0000;
    const OBJECT_SERIALIZER: u64 = 0x1000_0000_0000_0000;
    const FLAGS: u64 = 0xF000_0000_0000_0000;
    const COMPATIBLE: u64 = 0xFFFF_FFFF_FFFF_0000;
    const IPV6: u64 = 0x0FDB_00B0_6103_0000;
    const STABLE_INTERFACES: u64 = 0x0FDB_00B0_7001_0000;
    const INEXPENSIVE_CLIENTS: u64 = 0x0FDB_00A5_5100_0000;

    pub fn version(self) -> u64 {
        self.0 & !Self::FLAGS
    }

    pub fn is_readable(self) -> bool {
        (Self::OLDEST..Self::UNREADABLE).contains(&self.version())
    }

    pub fn for_objects(self) -> Self {
        Self(self.0 | Self::OBJECT_SERIALIZER)
    }

    pub fn is_for_objects(self) -> bool {
        self.0 & Self::OBJECT_SERIALIZER != 0
    }

    pub fn is_compatible_with(self, other: Self) -> bool {
        self.version() & Self::COMPATIBLE == other.version() & Self::COMPATIBLE
    }

    pub fn has_ipv6(self) -> bool {
        self.version() >= Self::IPV6
    }

    pub fn has_stable_interfaces(self) -> bool {
        self.version() >= Self::STABLE_INTERFACES
    }

    pub fn has_inexpensive_clients(self) -> bool {
        self.version() >= Self::INEXPENSIVE_CLIENTS
    }

    pub fn compatibility(self) -> Compatibility {
        match self.0 & Self::COMPATIBLE == Self::CURRENT.0 & Self::COMPATIBLE {
            true => Compatibility::Compatible,
            false => Compatibility::Incompatible,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Greeting {
    pub protocol: ProtocolVersion,
    pub address: SocketAddr,
    pub connection: u64,
}

impl Greeting {
    pub const LEN: u32 = 40;
    const SHORTEST: usize = 10;
    const IPV6: u16 = 1;

    pub fn encoded(&self) -> Vec<u8> {
        let (ipv4, flags, ipv6) = match self.address.ip() {
            IpAddr::V4(address) => (u32::from(address), 0, [0; 16]),
            IpAddr::V6(address) => (0, Self::IPV6, address.octets()),
        };
        [
            Self::LEN.to_le_bytes().as_slice(),
            &self.protocol.0.to_le_bytes(),
            &self.address.port().to_le_bytes(),
            &self.connection.to_le_bytes(),
            &ipv4.to_le_bytes(),
            &flags.to_le_bytes(),
            &ipv6,
        ]
        .concat()
    }

    pub async fn receive(stream: &mut (impl AsyncRead + Unpin)) -> Result<Self> {
        let len = stream.read_u32_le().await? as usize;
        let mut body = [0; Self::LEN as usize];
        let received = body
            .get_mut(..len)
            .filter(|_| len >= Self::SHORTEST)
            .context("a connection opens with an unknown greeting")?;
        stream.read_exact(received).await?;
        Ok(Self::parse(&body))
    }

    fn parse(body: &[u8; Self::LEN as usize]) -> Self {
        let [port, ipv4_low, ipv4_high, flags] = [8, 18, 20, 22]
            .map(|at: usize| u16::from_le_bytes(std::array::from_fn(|index| body[at + index])));
        let [protocol, connection] = [0, 10]
            .map(|at: usize| u64::from_le_bytes(std::array::from_fn(|index| body[at + index])));
        let ip = match flags & Self::IPV6 {
            0 => IpAddr::V4(Ipv4Addr::from(
                u32::from(ipv4_high) << 16 | u32::from(ipv4_low),
            )),
            _ => IpAddr::from(std::array::from_fn::<u8, 16, _>(|index| body[24 + index])),
        };
        Self {
            protocol: ProtocolVersion(protocol),
            address: SocketAddr::new(ip, port),
            connection,
        }
    }
}
