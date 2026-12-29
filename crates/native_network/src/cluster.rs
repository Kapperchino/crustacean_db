use std::str::FromStr;

use bytes::Bytes;
use crustacean_core::address::{Address, Contact};
use crustacean_wire::{address::NetworkAddress, uid::Uid};

use crate::{service::Place, socket::wire::network_address};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Cluster {
    pub key: String,
    pub coordinators: Vec<Address>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Malformed;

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
        let coordinators: Result<Vec<Address>, _> = places.split(',').map(str::parse).collect();
        (!name.is_empty() && !id.is_empty())
            .then_some(Self {
                key: key.to_owned(),
                coordinators: coordinators.map_err(|_| Malformed)?,
            })
            .ok_or(Malformed)
    }
}

impl std::fmt::Display for Cluster {
    fn fmt(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
        let places: Vec<String> = self.coordinators.iter().map(Address::to_string).collect();
        write!(formatter, "{}@{}", self.key, places.join(","))
    }
}

impl Cluster {
    pub fn name(&self) -> &str {
        self.key.split(':').next().unwrap_or_default()
    }

    pub fn connection(&self) -> Bytes {
        self.to_string().into()
    }

    pub fn network_addresses(&self) -> Vec<NetworkAddress> {
        self.coordinators
            .iter()
            .copied()
            .map(network_address)
            .collect()
    }
}

pub fn well_known(address: Address, token: u64) -> Place {
    Place {
        contact: Contact {
            primary: address,
            secondary: None,
        },
        token: Uid::well_known(token),
    }
}
