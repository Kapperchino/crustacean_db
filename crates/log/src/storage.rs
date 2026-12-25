use std::ffi::CStr;

use bytes::Bytes;
use crustacean_core::key::KeyRange;
use crustacean_runtime::host::Operation;
use crustacean_storage::table::{Limits, Row};

#[derive(Clone, Copy, Debug)]
pub struct Deadline {
    pub seconds: f64,
    pub activity: &'static CStr,
}

pub trait Storage {
    fn set(&self, key: &[u8], value: &[u8]);
    fn clear(&self, range: &KeyRange);
    fn commit(&self) -> Operation<()>;
    fn commit_within(&self, deadline: Deadline) -> Operation<()>;
    fn read(&self, key: &[u8]) -> Operation<Option<Bytes>>;
    fn scan(&self, range: &KeyRange, limits: Limits) -> Operation<Vec<Row>>;
}
