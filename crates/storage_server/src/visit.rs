use std::{ffi::CStr, ops::Deref};

use bytes::Bytes;
use crustacean_core::{
    key::KeyRange,
    mapper::Shape,
    selector::{Anchor, KeySelector},
    version::Version,
};
use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_storage::table::{Extent, Order};

use crate::{
    clock::{Clock, Wanted},
    gather::Limits,
    scan::{Allowance, Gap, Run, Stored},
    window::Window,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Subject {
    User,
    System,
}

impl From<&Bytes> for Subject {
    fn from(key: &Bytes) -> Self {
        match key.first() {
            Some(0xff) => Self::System,
            _ => Self::User,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Sampling {
    Off,
    AtLeast(i64),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Tuning {
    pub sampling: Sampling,
    pub search_bytes: i32,
    pub least_search_bytes: i32,
    pub page_bytes: i32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Epoch(pub u64);

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Bill {
    pub bytes: i64,
    pub farthest_offset: u32,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Found<V> {
    Nothing,
    Recent(Bytes),
    Stored(V),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Reached {
    pub key: Bytes,
    pub anchor: Anchor,
    pub offset: i32,
}

pub trait Rows {
    type Row: Stored;
    fn rows(&self) -> &[Self::Row];
    fn extent(&self) -> Extent;
}

impl Rows for crustacean_storage::table::Scan {
    type Row = crustacean_storage::table::Row;

    fn rows(&self) -> &[Self::Row] {
        &self.rows
    }

    fn extent(&self) -> Extent {
        self.extent
    }
}

pub trait Tray {
    type Row: Stored;
    type Rows: Rows;
    fn rows(&self) -> &[Self::Row];
    fn keep(&mut self, stored: &Self::Rows);
    fn receive(&mut self, stored: &Self::Rows, run: Run);
    fn close(&mut self, version: Version, extent: Extent);
}

pub trait Visit: Clock {
    type Permit;
    type Value: AsRef<[u8]>;
    type Tray: Tray;
    fn tuning(&self) -> Tuning;
    fn window(&self) -> impl Deref<Target = Window>;
    fn may_shrink_search(&self) -> bool;
    fn stored_value(&self, key: &Bytes) -> Operation<Option<Self::Value>>;
    fn loaded(&self, bytes: i64);
    fn stored_rows(
        &self,
        gap: &Gap,
        order: Order,
        allowance: Allowance,
    ) -> Operation<<Self::Tray as Tray>::Rows>;
    fn scanned(&self, stored: &<Self::Tray as Tray>::Rows, allowance: Allowance) -> i64;
    fn gathered(&self, range: &KeyRange, volume: i64, rows: usize);
    fn tray(&self, range: &KeyRange, hidden_prefix: usize) -> Self::Tray;
    fn sample_read(&self, key: &Bytes, bytes: i64);
}

pub trait Request: Visit {
    fn wanted(&self) -> Wanted;
    fn tenant(&self) -> Option<Bytes>;
    fn enter(&self, subject: Subject);
    fn turn(&self) -> Operation<()>;
    fn permit(&self) -> Operation<Self::Permit>;
    fn mark(&self, stage: &'static CStr);
    fn left_queue(&self);
    fn got_version(&self);
    fn admit_tenant(&self, version: Version) -> Result<(), Fault>;
    fn admit_ends(&self, _ends: [&Bytes; 2]) -> Result<(), Fault> {
        Ok(())
    }
    fn epoch(&self) -> Epoch;
    fn serves(&self, key: &Bytes) -> bool;
    fn served_around(&self, selector: &KeySelector) -> Result<KeyRange, Fault>;
    fn key_stayed(&self, since: Epoch, key: &Bytes) -> Result<(), Fault>;
    fn range_stayed(&self, since: Epoch, range: &KeyRange) -> Result<(), Fault>;
    fn refuse(&self, fault: Fault) -> Result<(), Fault>;
    fn tally(&self, rows: usize, bytes: i64);
    fn charge(&self, bytes: i64);
    fn leave(&self, bill: Bill);
}

pub trait ValueRequest: Request {
    fn answer(&self, key: &Bytes, found: Found<Self::Value>);
}

pub trait KeyRequest: Request {
    fn answer(&self, found: &Bytes, reached: Reached);
}

pub trait RangeRequest: Request {
    fn started_reading(&self);
    fn finished_reading(&self);
    fn answer(&self, tray: Self::Tray);
    fn answer_empty(&self, version: Version);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Enforcement {
    PerBatch,
    PerRow,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Mapping {
    pub index_share: f64,
    pub parallel: usize,
    pub enforcement: Enforcement,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Untupled {
    Mapper,
    Key,
    Value,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Whereabouts {
    Here,
    Elsewhere,
}

pub trait MappedRequest: Request {
    fn mapping(&self) -> Mapping;
    fn mapper(&self) -> Bytes;
    fn report_untupled(&self, untupled: Untupled, text: &Bytes);
    fn receive(&self, tray: &Self::Tray, parallel: usize);
    fn clear(&self, place: usize);
    fn begin(&self, place: usize, shape: Shape, mapped: &Bytes) -> Result<(), Fault>;
    fn whereabouts(&self, place: usize) -> Whereabouts;
    fn ask_here(&self, place: usize) -> Operation<Whereabouts>;
    fn ask_elsewhere(&self, place: usize) -> Option<Operation<()>>;
    fn finish(&self, place: usize, row: usize);
    fn end(&self, place: usize);
    fn take(&self, place: usize, row: usize) -> i32;
    fn conclude(&self, taken: usize, extent: Extent);
    fn report_failure(&self, fault: &Fault);
    fn tally_mapped(&self, rows: usize, bytes: i64);
    fn answer(&self);
    fn answer_empty(&self, version: Version);
}

pub trait StreamRequest: Request {
    fn ready(&self) -> Operation<()>;
    fn may_shrink_page(&self) -> bool;
    fn report_page(&self, limits: Limits, range: &KeyRange);
    fn answer(&self, tray: Self::Tray) -> Result<(), Fault>;
    fn answer_empty(&self, version: Version) -> Result<(), Fault>;
    fn end(&self) -> Result<(), Fault>;
}
