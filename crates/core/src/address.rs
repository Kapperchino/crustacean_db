use std::{
    cmp::Ordering,
    collections::BTreeSet,
    fmt::{Display, Formatter, Result},
    net::{Ipv4Addr, Ipv6Addr},
};

pub const ENCRYPTED: u16 = 2;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Ip {
    Four(u32),
    Six([u8; 16]),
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

impl Display for Address {
    fn fmt(&self, formatter: &mut Formatter) -> Result {
        let encryption = match self.flags & ENCRYPTED {
            0 => "",
            _ => ":tls",
        };
        let origin = match self.origin {
            Origin::Literal => "",
            Origin::Hostname => "(fromHostname)",
        };
        write!(formatter, "{}:{}{encryption}{origin}", self.ip, self.port)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Contact {
    pub primary: Address,
    pub secondary: Option<Address>,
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
