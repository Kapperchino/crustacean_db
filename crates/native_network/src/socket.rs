use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

use crustacean_core::{
    address::{Address, ENCRYPTED, Ip, Origin, PRIVATE, UNKNOWN},
    hostname::Protection,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Standing {
    Public,
    Private,
}

pub fn socket(address: Address) -> SocketAddr {
    let ip = match address.ip {
        Ip::Four(bits) => IpAddr::V4(Ipv4Addr::from(bits)),
        Ip::Six(octets) => IpAddr::V6(Ipv6Addr::from(octets)),
    };
    SocketAddr::new(ip, address.port)
}

pub fn address(socket: SocketAddr, standing: Standing, like: Address) -> Address {
    Address {
        flags: like.flags & ENCRYPTED
            | match standing {
                Standing::Public => 0,
                Standing::Private => PRIVATE,
            },
        ip: match socket.ip() {
            IpAddr::V4(address) => Ip::Four(address.to_bits()),
            IpAddr::V6(address) => Ip::Six(address.octets()),
        },
        port: socket.port(),
        origin: Origin::Literal,
    }
}

pub fn named(socket: SocketAddr, protection: Protection) -> Address {
    let like = Address {
        flags: match protection {
            Protection::Plain => 0,
            Protection::Sealed => ENCRYPTED,
        },
        ..UNKNOWN
    };
    Address {
        origin: Origin::Hostname,
        ..address(socket, Standing::Public, like)
    }
}

pub mod wire {
    use crustacean_core::address::{Address, Contact, Ip, Origin};
    use crustacean_wire::{
        address::{AddressList, Host, NetworkAddress},
        domain::Flag,
    };

    pub fn address(place: NetworkAddress) -> Address {
        Address {
            flags: place.flags,
            ip: match place.host.ip {
                std::net::IpAddr::V4(address) => Ip::Four(address.to_bits()),
                std::net::IpAddr::V6(address) => Ip::Six(address.octets()),
            },
            port: place.port,
            origin: match place.from_hostname {
                Flag::On => Origin::Hostname,
                Flag::Off => Origin::Literal,
            },
        }
    }

    pub fn network_address(address: Address) -> NetworkAddress {
        NetworkAddress {
            host: Host {
                ip: super::socket(address).ip(),
            },
            port: address.port,
            flags: address.flags,
            from_hostname: match address.origin {
                Origin::Hostname => Flag::On,
                Origin::Literal => Flag::Off,
            },
        }
    }

    pub fn contact(places: AddressList) -> Contact {
        Contact {
            primary: address(places.primary),
            secondary: places.secondary.map(address),
        }
    }
}
