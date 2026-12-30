use std::{
    fmt::{self, Display, Formatter},
    io,
    net::{IpAddr, SocketAddr, ToSocketAddrs, UdpSocket},
    str::FromStr,
};

use bytes::Bytes;
use crustacean_core::{
    address::{Address, Unreadable},
    hostname::{Hostname, Protection},
};
use crustacean_wire::{
    address::NetworkAddress, domain::Flag, interface::coordination::Hostname as WireHostname,
};

use crate::socket::{
    socket,
    wire::{address, network_address},
};

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Coordinator {
    Address(Address),
    Name(Hostname),
}

impl Coordinator {
    pub fn address(&self) -> Option<Address> {
        match self {
            Self::Address(address) => Some(*address),
            Self::Name(_) => None,
        }
    }

    pub fn name(&self) -> Option<&Hostname> {
        match self {
            Self::Address(_) => None,
            Self::Name(name) => Some(name),
        }
    }

    pub fn is_encrypted(&self) -> bool {
        match self {
            Self::Address(address) => address.is_encrypted(),
            Self::Name(name) => name.protection == Protection::Sealed,
        }
    }
}

impl FromStr for Coordinator {
    type Err = Unreadable;

    fn from_str(text: &str) -> Result<Self, Unreadable> {
        let name = text.parse().map(Self::Name);
        name.or_else(|_| text.parse().map(Self::Address))
    }
}

impl Display for Coordinator {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        match self {
            Self::Address(address) => write!(formatter, "{address}"),
            Self::Name(name) => write!(formatter, "{name}"),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Cluster {
    pub key: String,
    addresses: Vec<Address>,
    names: Vec<Hostname>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Malformed;

fn source_towards(target: SocketAddr) -> io::Result<IpAddr> {
    let own = match target {
        SocketAddr::V4(_) => "0.0.0.0:0",
        SocketAddr::V6(_) => "[::]:0",
    };
    let probe = UdpSocket::bind(own)?;
    probe.connect(target)?;
    probe.local_addr().map(|address| address.ip())
}

fn has_twins<T: Ord>(places: &[T]) -> bool {
    let mut places: Vec<&T> = places.iter().collect();
    places.sort();
    places.windows(2).any(|pair| pair[0] == pair[1])
}

impl FromStr for Cluster {
    type Err = Malformed;

    fn from_str(text: &str) -> Result<Self, Malformed> {
        let line = text
            .lines()
            .map(|line| line.split('#').next().unwrap_or_default().trim())
            .find(|line| !line.is_empty())
            .ok_or(Malformed)?;
        let (key, places) = line.split_once('@').ok_or(Malformed)?;
        let (name, id) = key.split_once(':').ok_or(Malformed)?;
        let coordinators: Result<Vec<Coordinator>, _> = places.split(',').map(str::parse).collect();
        let cluster = Self::new(key.to_owned(), coordinators.map_err(|_| Malformed)?);
        cluster
            .filter(|_| !name.is_empty() && !id.is_empty())
            .ok_or(Malformed)
    }
}

impl Display for Cluster {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        let addresses = self.addresses.iter().map(Address::to_string);
        let names = self.names.iter().map(Hostname::to_string);
        let places: Vec<String> = addresses.chain(names).collect();
        write!(formatter, "{}@{}", self.key, places.join(","))
    }
}

impl Cluster {
    pub fn new(key: String, coordinators: Vec<Coordinator>) -> Option<Self> {
        let cluster = Self::found(key, coordinators);
        let is_sound = !has_twins(&cluster.addresses) && !has_twins(&cluster.names);
        is_sound.then_some(cluster)
    }

    pub fn found(key: String, coordinators: Vec<Coordinator>) -> Self {
        let names = coordinators.iter().filter_map(Coordinator::name);
        Self {
            key,
            addresses: coordinators
                .iter()
                .filter_map(Coordinator::address)
                .collect(),
            names: names.cloned().collect(),
        }
    }

    pub fn name(&self) -> &str {
        self.key.split(':').next().unwrap_or_default()
    }

    pub fn len(&self) -> usize {
        self.addresses.len() + self.names.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn addresses(&self) -> &[Address] {
        &self.addresses
    }

    pub fn names(&self) -> &[Hostname] {
        &self.names
    }

    pub fn located(&self) -> impl Iterator<Item = SocketAddr> {
        let addresses = self.addresses.iter().map(|address| socket(*address));
        let names = self.names.iter().filter_map(|name| {
            let place = format!("{}:{}", name.host, name.service);
            place.to_socket_addrs().ok()?.next()
        });
        addresses.chain(names)
    }

    pub fn source_ip(&self) -> Option<IpAddr> {
        self.located()
            .find_map(|target| source_towards(target).ok())
    }

    pub fn coordinators(&self) -> Vec<Coordinator> {
        let names = self.names.iter().cloned().map(Coordinator::Name);
        let addresses = self.addresses.iter().copied().map(Coordinator::Address);
        names.chain(addresses).collect()
    }

    pub fn has_same_places(&self, other: &Self) -> bool {
        self.addresses == other.addresses && self.names == other.names
    }

    pub fn sorted(mut self) -> Self {
        self.addresses.sort();
        self.names.sort();
        self
    }

    pub fn keyed(self, key: String) -> Self {
        Self { key, ..self }
    }

    pub fn with(mut self, coordinator: Coordinator) -> Self {
        match coordinator {
            Coordinator::Address(address) => self.addresses.push(address),
            Coordinator::Name(name) => self.names.push(name),
        }
        self
    }

    pub fn connection(&self) -> Bytes {
        self.to_string().into()
    }

    pub fn wire_addresses(&self) -> Vec<NetworkAddress> {
        self.addresses
            .iter()
            .copied()
            .map(network_address)
            .collect()
    }

    pub fn wire_names(&self) -> Vec<WireHostname> {
        let wire = |name: &Hostname| WireHostname {
            host: name.host.clone(),
            service: name.service.clone(),
            tls: match name.protection {
                Protection::Plain => Flag::Off,
                Protection::Sealed => Flag::On,
            },
        };
        self.names.iter().map(wire).collect()
    }

    pub fn heard(key: String, addresses: Vec<NetworkAddress>, names: Vec<WireHostname>) -> Self {
        let name = |name: WireHostname| Hostname {
            host: name.host,
            service: name.service,
            protection: match name.tls {
                Flag::Off => Protection::Plain,
                Flag::On => Protection::Sealed,
            },
        };
        Self {
            key,
            addresses: addresses.into_iter().map(address).collect(),
            names: names.into_iter().map(name).collect(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_connection_names_addresses_and_hosts() {
        let same = [
            "asdf:2345@1.1.1.1:345",
            "a:b@[::1]:1234,[::1]:1235:tls",
            "a:b@localhost:34534,host-name_part1.host-name_part2:1234:tls",
            "a:b@1.1.1.1:1,localhost:1",
        ];
        same.iter().for_each(|text| {
            assert_eq!(text.parse::<Cluster>().unwrap().to_string(), *text);
        });
        let mixed: Cluster = "# note\na:b@localhost:1,1.1.1.1:1 # more".parse().unwrap();
        assert_eq!(mixed.to_string(), "a:b@1.1.1.1:1,localhost:1");
        let coordinators = mixed.coordinators();
        let coordinators: Vec<String> = coordinators.iter().map(ToString::to_string).collect();
        assert_eq!(coordinators, ["localhost:1", "1.1.1.1:1"]);
    }

    #[test]
    fn twins_and_nonsense_are_refused() {
        let wrong = [
            "a:b@1.1.1.1:1,1.1.1.1:1",
            "a:b@localhost:1,localhost:1",
            "a:b@",
            "a:b",
            "a@localhost:1",
            "a:b@local host:1",
        ];
        wrong.iter().for_each(|text| {
            assert_eq!(text.parse::<Cluster>(), Err(Malformed), "{text}");
        });
    }
}
