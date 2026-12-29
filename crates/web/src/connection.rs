use std::{ffi::CStr, fmt};

use bytes::Bytes;
use crustacean_runtime::{
    event::Value,
    fault::Fault,
    host::{Host, Operation},
};

use crate::destination::{Destination, Security};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum PartialContent {
    Checked,
    Trusted,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[repr(i32)]
pub enum Verbosity {
    Silent,
    Outcomes,
    Requests,
    Everything,
}

impl From<i32> for Verbosity {
    fn from(level: i32) -> Self {
        match level {
            ..1 => Self::Silent,
            1 => Self::Outcomes,
            2 => Self::Requests,
            3.. => Self::Everything,
        }
    }
}

#[derive(Clone, Debug)]
pub struct WireKnobs {
    pub read_bytes: usize,
    pub send_bytes: usize,
    pub connect_tries: i64,
    pub verbosity: Verbosity,
    pub partial_content: PartialContent,
    pub request_id: Bytes,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Pace {
    Hurried,
    Usual,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WireId(pub [u64; 2]);

impl fmt::Display for WireId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let [first, second] = self.0;
        write!(formatter, "{first:016x}{second:016x}")
    }
}

impl From<WireId> for Value {
    fn from(WireId([first, _]): WireId) -> Self {
        Self::from(format!("{first:016x}"))
    }
}

pub trait Note {
    fn write(&mut self, name: &'static CStr, value: Value);
    fn blame(&mut self, fault: Fault);
}

pub trait Letter {
    fn is_sent(&self) -> bool;
}

pub trait Connection: Clone + 'static {
    type Letter: Letter;

    fn id(&self) -> WireId;
    fn peer(&self) -> String;
    fn read(&self, limit: usize) -> Result<Bytes, Fault>;
    fn readable(&self) -> Operation<()>;
    fn write(&self, header: &Bytes, content: &Bytes) -> Self::Letter;
    fn send(&self, letter: &Self::Letter, limit: usize) -> Result<usize, Fault>;
    fn writable(&self) -> Operation<()>;
    fn greet(&self) -> Operation<()>;
    fn close(&self);
}

pub trait Network: Clone + 'static {
    type Host: Host;
    type Connection: Connection;
    type Address: 'static;
    type Note: Note;

    fn host(&self) -> &Self::Host;
    fn knobs(&self) -> &WireKnobs;
    fn pace(&self) -> Pace;
    fn unique_id(&self) -> String;
    fn begin_note(&self, kind: &'static CStr) -> Self::Note;
    fn connect(&self, to: &Destination, security: Security) -> Operation<Self::Connection>;
    fn resolve(&self, destination: &Destination) -> Operation<Vec<Self::Address>>;
    fn secure(
        &self,
        tunnel: Self::Connection,
        address: Self::Address,
    ) -> Operation<Self::Connection>;
}
