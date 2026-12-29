use bytes::Bytes;
use crustacean_backup::database::Row;
use crustacean_core::key::KeyRange;

use crate::{
    draft::{Change, row_within},
    session::Session,
};

pub const OPTIONS: &[u8] = b"\xff\xff/management/options/";
pub const NAMES: [&[u8]; 5] = [
    b"excluded/force",
    b"excluded_locality/force",
    b"failed/force",
    b"failed_locality/force",
    b"worker_interfaces/verify",
];

pub fn read(session: &impl Session, range: &KeyRange) -> Vec<Row> {
    NAMES
        .iter()
        .map(|name| Bytes::from([OPTIONS, name].concat()))
        .filter(|key| matches!(session.draft(key), Some(Change::Set(_))))
        .filter_map(|key| row_within(range, key, Bytes::new()))
        .collect()
}
