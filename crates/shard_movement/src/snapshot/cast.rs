use std::{
    collections::{BTreeMap, BTreeSet},
    fmt::{Display, Formatter},
    net::{IpAddr, SocketAddr},
};

const ENCRYPTED: u16 = 2;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Address {
    pub flags: u16,
    pub host: IpAddr,
    pub port: u16,
}

impl Display for Address {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        let suffix = match self.flags & ENCRYPTED {
            0 => "",
            _ => ":tls",
        };
        write!(
            formatter,
            "{}{suffix}",
            SocketAddr::new(self.host, self.port)
        )
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[repr(i32)]
pub enum Part {
    Storage,
    Log,
    Coordinator,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Calling {
    Storage,
    Log,
    Other,
}

impl Calling {
    pub fn part(self) -> Option<Part> {
        match self {
            Self::Storage => Some(Part::Storage),
            Self::Log => Some(Part::Log),
            Self::Other => None,
        }
    }
}

#[derive(Clone, Debug)]
struct Member<W> {
    worker: W,
    parts: BTreeSet<Part>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Player<W> {
    pub address: Address,
    pub worker: W,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Billing {
    Joined,
    Known,
}

#[derive(Clone, Debug)]
pub struct Cast<W> {
    members: BTreeMap<Address, Member<W>>,
}

impl<W> Default for Cast<W> {
    fn default() -> Self {
        Self {
            members: BTreeMap::new(),
        }
    }
}

impl<W: Clone> Cast<W> {
    pub fn give(&mut self, address: Address, worker: &W, part: Part) {
        let member = self.members.entry(address).or_insert_with(|| Member {
            worker: worker.clone(),
            parts: BTreeSet::new(),
        });
        member.parts.insert(part);
    }

    pub fn billing(&self, address: Address) -> Billing {
        match self.members.contains_key(&address) {
            true => Billing::Known,
            false => Billing::Joined,
        }
    }

    pub fn playing(&self, part: Part) -> Vec<Player<W>> {
        let members = self.members.iter();
        members
            .filter(|(_, member)| member.parts.contains(&part))
            .map(|(address, member)| Player {
                address: *address,
                worker: member.worker.clone(),
            })
            .collect()
    }
}
