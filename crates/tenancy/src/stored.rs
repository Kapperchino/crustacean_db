use bytes::{BufMut, Bytes, BytesMut};
use crustacean_core::tuple;
use crustacean_runtime::fault::Fault;
use crustacean_wire::{
    greeting::ProtocolVersion,
    identity::Identified,
    packet::{decode, encode},
    value::Member,
};

const VERSION: usize = size_of::<u64>();

pub fn stored<M: Identified + Member>(value: &Bytes) -> Result<M, Fault> {
    value
        .len()
        .checked_sub(VERSION)
        .and_then(|_| decode(value.slice(VERSION..)).ok())
        .ok_or_else(|| Fault::violated("a stored entry is readable"))
}

pub fn storable<M: Identified + Member>(entry: &M) -> Bytes {
    let entry = encode(entry).finish();
    let mut value = BytesMut::with_capacity(VERSION + entry.len());
    value.put_u64_le(ProtocolVersion::PLAIN.0);
    value.put(entry);
    value.freeze()
}

pub fn elements(packed: Bytes) -> Result<Vec<Bytes>, Fault> {
    tuple::elements(&packed).ok_or_else(|| Fault::violated("a stored tuple is readable"))
}

pub fn integer(element: &[u8]) -> Result<i64, Fault> {
    tuple::integer(element).ok_or_else(|| Fault::violated("a stored number is readable"))
}

pub fn text(element: &Bytes) -> Result<Bytes, Fault> {
    tuple::text(element)
        .map(Bytes::from)
        .ok_or_else(|| Fault::violated("a stored text is readable"))
}

pub fn amount(value: &[u8]) -> Result<i64, Fault> {
    value
        .try_into()
        .map(i64::from_le_bytes)
        .map_err(|_| Fault::violated("a stored amount has eight bytes"))
}
