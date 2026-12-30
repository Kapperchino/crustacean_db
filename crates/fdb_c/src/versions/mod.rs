use std::ffi::c_int;

use bytes::Bytes;

use crate::{exports::Api, future::FdbFuture};

pub mod calls;
pub mod gate;
pub mod hub;
pub mod lodging;
pub mod quest;
pub mod relay;
pub mod sharing;
pub mod signal;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Chosen {
    pub code: c_int,
    pub value: Option<Bytes>,
}

pub trait Station {
    type Handle;

    fn ask(
        &self,
        call: impl FnOnce(&Api, *mut Self::Handle) -> Option<*mut FdbFuture>,
    ) -> *mut FdbFuture;
}
