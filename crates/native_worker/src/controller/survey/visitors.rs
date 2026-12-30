use std::collections::BTreeMap;

use bytes::Bytes;
use crustacean_core::address::{Address, Ip};
use crustacean_native_network::socket::wire::address;
use crustacean_status::clients::{Client, Named, Sample, Samples, Supported, Version};
use crustacean_wire::interface::coordination::{ClientInfoRequest, ClientSamples};

struct Visit {
    at: f64,
    request: ClientInfoRequest,
}

#[derive(Default)]
pub struct Visitors(BTreeMap<Address, Visit>);

fn rank(address: &Address) -> Bytes {
    let Address {
        flags, ip, port, ..
    } = address;
    match ip {
        Ip::Four(bits) => format!("{flags:04x}0{bits:08x}{port:04x}"),
        Ip::Six(octets) => {
            let octets: String = octets.iter().map(|octet| format!("{octet:02x}")).collect();
            format!("{flags:04x}1{octets}{port:04x}")
        }
    }
    .into()
}

fn samples(told: &ClientSamples) -> Samples {
    let clients = told.clients.iter().map(|client| {
        let address = address(client.address.clone());
        Sample {
            rank: rank(&address),
            log_group: client.trace_log_group.clone(),
            address: address.to_string().into(),
            host: Address {
                flags: 0,
                ..address
            }
            .to_string()
            .into(),
        }
    });
    Samples {
        count: told.count,
        samples: clients.collect(),
    }
}

fn client(request: &ClientInfoRequest) -> Client {
    let versions = request.versions.iter().map(|supported| Supported {
        version: Version {
            protocol: supported.version.protocol.clone(),
            client: supported.version.client.clone(),
            source: supported.version.source.clone(),
        },
        samples: samples(&supported.samples),
    });
    let protocols = request.protocols.iter().map(|supported| Named {
        name: supported.protocol.clone(),
        samples: samples(&supported.samples),
    });
    Client {
        count: request.clients,
        versions: versions.collect(),
        protocols: protocols.collect(),
    }
}

impl Visitors {
    pub fn welcome(&mut self, address: Address, at: f64, request: ClientInfoRequest) {
        self.0.insert(address, Visit { at, request });
    }

    pub fn forget_before(&mut self, moment: f64) {
        self.0.retain(|_, visit| visit.at > moment);
    }

    pub fn clients(&self) -> Vec<Client> {
        let visits = self.0.values();
        visits.map(|visit| client(&visit.request)).collect()
    }

    pub fn issues(&self) -> Vec<Named> {
        let issues = self.0.values().flat_map(|visit| &visit.request.issues);
        issues
            .map(|issue| Named {
                name: issue.issue.clone(),
                samples: samples(&issue.samples),
            })
            .collect()
    }
}
