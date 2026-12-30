use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use bytes::Bytes;
use crustacean_backup::{
    uid::Uid as OfficialId,
    wire::{Reader, Writer},
};
use crustacean_runtime::fault::Fault;
use crustacean_wire::{
    address::{AddressList, Endpoint, Host, NetworkAddress, RequestStream},
    domain::Flag,
    interface::restore::RestoreWorkerInterface,
};

use crate::blob_manager::peers::{official, wire};

const FORMAT: u64 = 0x0FDB_00B0_6301_0000;
const NO: u8 = 0;
const YES: u8 = 1;

pub fn with_address(writer: Writer, place: &NetworkAddress) -> Writer {
    let writer = match place.host.ip {
        IpAddr::V4(ip) => writer.bytes(&[NO]).bytes(&ip.to_bits().to_le_bytes()),
        IpAddr::V6(ip) => writer.bytes(&[YES]).bytes(&ip.octets()),
    };
    writer
        .bytes(&place.port.to_le_bytes())
        .bytes(&place.flags.to_le_bytes())
}

fn with_stream(writer: Writer, stream: &RequestStream) -> Writer {
    let Endpoint { addresses, token } = &stream.endpoint;
    let writer = with_address(writer, &addresses.primary);
    let writer = match &addresses.secondary {
        None => writer.bytes(&[NO]),
        Some(place) => with_address(writer.bytes(&[YES]), place),
    };
    writer.bytes(&official(*token).bytes())
}

fn address(reader: &mut Reader<'_>) -> Result<NetworkAddress, Fault> {
    let ip = match reader.array()? {
        [NO] => IpAddr::V4(Ipv4Addr::from(u32::from_le_bytes(reader.array()?))),
        [_] => IpAddr::V6(Ipv6Addr::from(reader.array::<16>()?)),
    };
    Ok(NetworkAddress {
        host: Host { ip },
        port: u16::from_le_bytes(reader.array()?),
        flags: u16::from_le_bytes(reader.array()?),
        from_hostname: Flag::Off,
    })
}

fn stream(reader: &mut Reader<'_>) -> Result<RequestStream, Fault> {
    let primary = address(reader)?;
    let secondary = match reader.array()? {
        [NO] => None,
        [_] => Some(address(reader)?),
    };
    Ok(RequestStream {
        endpoint: Endpoint {
            addresses: AddressList { primary, secondary },
            token: wire(OfficialId::read(reader)?),
        },
    })
}

pub struct StoredWorker(pub RestoreWorkerInterface);

impl From<&StoredWorker> for Bytes {
    fn from(StoredWorker(worker): &StoredWorker) -> Self {
        let writer = Writer::starting_with(&FORMAT.to_le_bytes());
        let writer = writer.bytes(&official(worker.id).bytes());
        [&worker.heartbeat, &worker.recruit_role, &worker.terminate]
            .into_iter()
            .fold(writer, with_stream)
            .finish()
    }
}

impl TryFrom<&Bytes> for StoredWorker {
    type Error = Fault;

    fn try_from(stored: &Bytes) -> Result<Self, Fault> {
        let mut reader = Reader::versioned(stored)?;
        Ok(Self(RestoreWorkerInterface {
            id: wire(OfficialId::read(&mut reader)?),
            heartbeat: stream(&mut reader)?,
            recruit_role: stream(&mut reader)?,
            terminate: stream(&mut reader)?,
        }))
    }
}

#[cfg(test)]
mod tests {
    use crustacean_wire::uid::Uid;

    use super::*;

    fn told(port: u16, secondary: Option<NetworkAddress>, token: u64) -> RequestStream {
        let primary = NetworkAddress::public(([127, 0, 0, 1], port).into());
        RequestStream {
            endpoint: Endpoint {
                addresses: AddressList { primary, secondary },
                token: Uid {
                    first: token,
                    second: 9,
                },
            },
        }
    }

    #[test]
    fn a_worker_survives_storing() {
        let second = NetworkAddress::public((Ipv6Addr::LOCALHOST, 4501).into());
        let worker = RestoreWorkerInterface {
            id: Uid {
                first: 1,
                second: 2,
            },
            heartbeat: told(4500, None, 3),
            recruit_role: told(4500, Some(second), 4),
            terminate: told(4500, None, 5),
        };
        let stored = Bytes::from(&StoredWorker(worker.clone()));
        let one_address = 1 + 4 + 2 + 2;
        let two_addresses = one_address + 1 + 16 + 2 + 2;
        assert_eq!(
            stored.len(),
            8 + 16 + 2 * (one_address + 1 + 16) + two_addresses + 1 + 16
        );
        assert_eq!(StoredWorker::try_from(&stored).unwrap().0, worker);
    }
}
