use std::{
    cmp::Ordering,
    collections::BTreeSet,
    fmt::{Display, Formatter, Result},
    net::{IpAddr, Ipv4Addr, Ipv6Addr},
    str::FromStr,
};

use crate::chained::Scatter;

pub const PRIVATE: u16 = 1;
pub const ENCRYPTED: u16 = 2;
const ENCRYPTED_ENDING: &str = ":tls";
const HOSTNAME_ENDING: &str = "(fromHostname)";

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Ip {
    Four(u32),
    Six([u8; 16]),
}

impl From<IpAddr> for Ip {
    fn from(ip: IpAddr) -> Self {
        match ip {
            IpAddr::V4(ip) => Self::Four(ip.to_bits()),
            IpAddr::V6(ip) => Self::Six(ip.octets()),
        }
    }
}

impl Display for Ip {
    fn fmt(&self, formatter: &mut Formatter) -> Result {
        match self {
            Self::Four(bits) => write!(formatter, "{}", Ipv4Addr::from(*bits)),
            Self::Six(octets) => write!(formatter, "[{}]", Ipv6Addr::from(*octets)),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Origin {
    Literal,
    Hostname,
}

#[derive(Clone, Copy, Debug)]
pub struct Address {
    pub flags: u16,
    pub ip: Ip,
    pub port: u16,
    pub origin: Origin,
}

pub const UNKNOWN: Address = Address {
    flags: PRIVATE,
    ip: Ip::Four(0),
    port: 0,
    origin: Origin::Literal,
};

impl Address {
    pub fn is_public(&self) -> bool {
        self.flags & PRIVATE == 0
    }

    pub fn is_encrypted(&self) -> bool {
        self.flags & ENCRYPTED != 0
    }
}

impl Ord for Address {
    fn cmp(&self, other: &Self) -> Ordering {
        (self.flags, self.ip, self.port).cmp(&(other.flags, other.ip, other.port))
    }
}

impl PartialOrd for Address {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for Address {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}

impl Eq for Address {}

impl Scatter for Address {
    fn scatter(&self) -> u64 {
        let host = match self.ip {
            Ip::Four(bits) => u64::from(bits),
            Ip::Six(octets) => octets[10..]
                .chunks_exact(2)
                .map(|pair| u64::from(u16::from_le_bytes([pair[0], pair[1]])))
                .fold(0, |host, part| host << 16 | part),
        };
        (host << 16) + u64::from(self.port)
    }
}

impl Display for Address {
    fn fmt(&self, formatter: &mut Formatter) -> Result {
        let encryption = match self.is_encrypted() {
            false => "",
            true => ENCRYPTED_ENDING,
        };
        let origin = match self.origin {
            Origin::Literal => "",
            Origin::Hostname => HOSTNAME_ENDING,
        };
        write!(formatter, "{}:{}{encryption}{origin}", self.ip, self.port)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Unreadable;

impl FromStr for Address {
    type Err = Unreadable;

    fn from_str(text: &str) -> std::result::Result<Self, Unreadable> {
        let (text, origin) = match text.split_once(HOSTNAME_ENDING) {
            Some((text, _)) => (text, Origin::Hostname),
            None => (text, Origin::Literal),
        };
        let (text, flags) = match text.strip_suffix(ENCRYPTED_ENDING) {
            Some(text) => (text, ENCRYPTED),
            None => (text, 0),
        };
        let (host, port) = text.rsplit_once(':').ok_or(Unreadable)?;
        let bracketed = host
            .strip_prefix('[')
            .and_then(|host| host.strip_suffix(']'));
        let ip = match bracketed {
            Some(host) => host.parse::<Ipv6Addr>().map(|ip| Ip::Six(ip.octets())),
            None => host.parse::<Ipv4Addr>().map(|ip| Ip::Four(ip.to_bits())),
        };
        Ok(Self {
            flags,
            ip: ip.map_err(|_| Unreadable)?,
            port: port.parse().map_err(|_| Unreadable)?,
            origin,
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Contact {
    pub primary: Address,
    pub secondary: Option<Address>,
}

pub const NOWHERE: Contact = Contact {
    primary: Address {
        flags: 0,
        ..UNKNOWN
    },
    secondary: None,
};

impl Contact {
    pub fn stable(&self) -> Address {
        let mut places = [Some(self.primary), self.secondary].into_iter().flatten();
        places.find(Address::is_encrypted).unwrap_or(self.primary)
    }

    pub fn facing(self, own: &Self) -> Self {
        let is_encrypted = self.primary.is_encrypted();
        let is_awkward = match own.secondary {
            None => is_encrypted != own.primary.is_encrypted(),
            Some(_) => !is_encrypted,
        };
        match self.secondary.filter(|_| is_awkward) {
            Some(secondary) => Self {
                primary: secondary,
                secondary: Some(self.primary),
            },
            None => self,
        }
    }
}

impl Display for Contact {
    fn fmt(&self, formatter: &mut Formatter) -> Result {
        write!(formatter, "{}", self.primary)?;
        self.secondary
            .iter()
            .try_for_each(|secondary| write!(formatter, ", {secondary}"))
    }
}

pub type Servers = BTreeSet<Address>;
