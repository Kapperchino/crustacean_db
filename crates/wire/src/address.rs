use std::net::{IpAddr, SocketAddr};

use anyhow::{Context, Result};

use crate::{
    builder::Slots,
    domain::Flag,
    layout::Shape,
    message::Fields,
    table,
    uid::Uid,
    value::{Member, Value, choose, chosen},
};

impl Member for IpAddr {
    const SHAPES: &'static [Shape] = Shape::UNION;

    fn save(&self, slots: &mut Slots<'_>) {
        match self {
            Self::V4(address) => choose(slots, 0, &u32::from(*address)),
            Self::V6(address) => choose(slots, 1, &address.octets().to_vec()),
        }
    }

    fn load(fields: &mut Fields<'_>) -> Result<Self> {
        let choice = chosen(fields)?;
        match choice.alternative.context("an address holds nothing")? {
            0 => u32::fetch(fields.message(), choice.at).map(|bits| Self::V4(bits.into())),
            _ => Vec::<u8>::fetch(fields.message(), choice.at)?
                .first_chunk::<16>()
                .map(|octets| Self::V6((*octets).into()))
                .context("an address holds too few octets"),
        }
    }
}

table!(streamed Host => { ip: IpAddr });

table!(streamed NetworkAddress => { host: Host, port: u16, flags: u16, from_hostname: Flag });

impl NetworkAddress {
    const PUBLIC: u16 = 0;

    pub fn public(address: SocketAddr) -> Self {
        Self {
            host: Host { ip: address.ip() },
            port: address.port(),
            flags: Self::PUBLIC,
            from_hostname: Flag::Off,
        }
    }
}

table!(streamed AddressList => { primary: NetworkAddress, secondary: Option<NetworkAddress> });

table!(streamed Endpoint = 10618805 => { addresses: AddressList, token: Uid });

table!(streamed RequestStream => { endpoint: Endpoint });

impl RequestStream {
    pub fn at(address: SocketAddr, token: Uid) -> Self {
        Self {
            endpoint: Endpoint {
                addresses: AddressList {
                    primary: NetworkAddress::public(address),
                    secondary: None,
                },
                token,
            },
        }
    }

    pub fn adjusted(&self, index: u32) -> Self {
        Self {
            endpoint: Endpoint {
                addresses: self.endpoint.addresses.clone(),
                token: self.endpoint.token.adjusted(index),
            },
        }
    }
}

#[macro_export]
macro_rules! endpoints {
    ($interface:ident.$base:ident => { $($stream:ident: $index:literal),* $(,)? }) => {
        impl $interface {
            $(pub fn $stream(&self) -> $crate::address::RequestStream {
                self.$base.adjusted($index)
            })*
        }
    };
}
