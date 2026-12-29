use bytes::Bytes;
use crustacean_backup::{uid::Uid, wire::Reader};
use crustacean_core::{
    address::{Address, Contact, Ip, NOWHERE, Origin},
    error::ErrorCode,
    tuple::printable,
};
use crustacean_management::staff::{Class, Worker};
use crustacean_native_network::socket::wire::contact;
use crustacean_runtime::fault::Fault;
use crustacean_wire::{
    greeting::ProtocolVersion,
    interface::storage::StorageServerInterface,
    packet::{decode, encode},
};

const VERSION: usize = 8;
const HOSTNAME_FLAG_PROTOCOL: u64 = 0x0FDB_00B0_7101_0000;
const PROTOCOL_BITS: u64 = 0x0FFF_FFFF_FFFF_FFFF;
const SIX: u8 = 1;
const PRESENT: u8 = 1;
const PROCESS: &[u8] = b"processid";
const STORING_CLASSES: [i16; 4] = [0, 1, 2, 8];

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Attribute {
    pub name: Bytes,
    pub value: Option<Bytes>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Process {
    attributes: Vec<Attribute>,
    class: Class,
    address: Address,
}

fn address(reader: &mut Reader<'_>, protocol: u64) -> Result<Address, Fault> {
    let [family] = reader.array()?;
    let ip = match family {
        SIX => Ip::Six(reader.array()?),
        _ => Ip::Four(u32::from_le_bytes(reader.array()?)),
    };
    let port = u16::from_le_bytes(reader.array()?);
    let flags = u16::from_le_bytes(reader.array()?);
    let origin = match protocol & PROTOCOL_BITS >= HOSTNAME_FLAG_PROTOCOL {
        true => match reader.array()? {
            [0] => Origin::Literal,
            _ => Origin::Hostname,
        },
        false => Origin::Literal,
    };
    Ok(Address {
        flags,
        ip,
        port,
        origin,
    })
}

fn attribute(reader: &mut Reader<'_>) -> Result<Attribute, Fault> {
    let name = Bytes::copy_from_slice(reader.text()?);
    let value = match reader.array()? {
        [PRESENT] => Some(Bytes::copy_from_slice(reader.text()?)),
        _ => None,
    };
    Ok(Attribute { name, value })
}

impl TryFrom<&[u8]> for Process {
    type Error = Fault;

    fn try_from(listing: &[u8]) -> Result<Self, Fault> {
        let mut reader = Reader::new(listing);
        let protocol = reader.u64()?;
        let count = reader.u64()?;
        let attributes = (0..count).map(|_| attribute(&mut reader));
        let attributes = attributes.collect::<Result<_, _>>()?;
        let mut half = || reader.array().map(i16::from_le_bytes);
        let class = Class {
            kind: half()?,
            source: half()?,
        };
        Ok(Self {
            attributes,
            class,
            address: address(&mut reader, protocol)?,
        })
    }
}

impl Process {
    pub fn locality(&self) -> String {
        described(&self.attributes)
    }
}

pub fn described(attributes: &[Attribute]) -> String {
    let mut attributes: Vec<&Attribute> = attributes.iter().collect();
    attributes.sort_by(|left, right| right.name.cmp(&left.name));
    let shown = attributes.iter().map(|attribute| {
        let value = attribute.value.as_ref();
        let value = value.map_or_else(|| "[unset]".to_owned(), |value| printable(value));
        format!("{}={value}", printable(&attribute.name))
    });
    shown.collect::<Vec<_>>().join(" ")
}

pub fn server_locality(server: &StorageServerInterface) -> String {
    let entries = server.locality.entries.iter();
    let attributes: Vec<Attribute> = entries
        .map(|entry| Attribute {
            name: entry.key.clone(),
            value: entry.value.clone(),
        })
        .collect();
    described(&attributes)
}

impl Worker for Process {
    fn address(&self) -> Address {
        self.address
    }

    fn process(&self) -> Option<Bytes> {
        self.attribute(PROCESS)
    }

    fn attribute(&self, name: &[u8]) -> Option<Bytes> {
        let mut attributes = self.attributes.iter();
        let found = attributes.find(|attribute| attribute.name == name);
        found.and_then(|attribute| attribute.value.clone())
    }

    fn class(&self) -> Class {
        self.class
    }

    fn appoint(self, class: Class) -> Self {
        Self { class, ..self }
    }

    fn suits_storage(&self) -> bool {
        STORING_CLASSES.contains(&self.class.kind)
    }
}

pub fn server(listing: &[u8]) -> Result<StorageServerInterface, Fault> {
    let unreadable = Fault::genuine(ErrorCode::SERIALIZATION_FAILED);
    let body = listing.get(VERSION..).ok_or(unreadable)?;
    decode(Bytes::copy_from_slice(body)).map_err(|_| unreadable)
}

pub fn listing(server: &StorageServerInterface) -> Bytes {
    let version = ProtocolVersion::CURRENT.0.to_le_bytes();
    [&version[..], &encode(server).finish()].concat().into()
}

pub fn server_attribute(server: &StorageServerInterface, name: &[u8]) -> Option<Bytes> {
    let mut entries = server.locality.entries.iter();
    let found = entries.find(|entry| entry.key == name);
    found.and_then(|entry| entry.value.clone())
}

pub fn server_contact(server: &StorageServerInterface) -> Contact {
    contact(server.get_value.endpoint.addresses.clone()).facing(&NOWHERE)
}

pub fn logs(listing: &[u8]) -> Result<Vec<Address>, Fault> {
    let mut reader = Reader::new(listing);
    let protocol = reader.u64()?;
    let mut generation = || {
        let count = reader.i32()?;
        (0..count)
            .map(|_| {
                Uid::read(&mut reader)?;
                address(&mut reader, protocol)
            })
            .collect::<Result<Vec<_>, Fault>>()
    };
    Ok([generation()?, generation()?].concat())
}
