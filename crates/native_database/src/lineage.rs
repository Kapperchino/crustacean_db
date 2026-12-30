use std::cell::{Cell, RefCell};

use crustacean_core::error::ErrorCode;
use crustacean_native_client::client_settings::Tracer;
use crustacean_native_network::station::Native;
use crustacean_runtime::{event::Event, fault::Fault, host::Host};
use crustacean_wire::{greeting::ProtocolVersion, interface::common::SpanContext, uid::Uid};

use crate::{database::NativeDatabase, message::fresh_token};

const LOCATION: &str = "Transaction";
const NO_ADDRESS: &str = "0.0.0.0:0";
const SAMPLED: u8 = 1;
const SERVER: i64 = 2;
const FINISHED: i64 = 1;
const BAD_LENGTH: Fault = Fault::genuine(ErrorCode::INVALID_OPTION_VALUE);
const BAD_VERSION: Fault = Fault::genuine(ErrorCode::INCOMPATIBLE_PROTOCOL_VERSION);

#[derive(Clone, Debug, PartialEq)]
pub struct Parent(SpanContext);

impl TryFrom<&[u8]> for Parent {
    type Error = Fault;

    fn try_from(packed: &[u8]) -> Result<Self, Fault> {
        let (version, rest) = packed.split_first_chunk().ok_or(BAD_LENGTH)?;
        let version = ProtocolVersion(u64::from_le_bytes(*version));
        version.is_readable().then_some(()).ok_or(BAD_VERSION)?;
        let (trace, rest) = rest.split_first_chunk().ok_or(BAD_LENGTH)?;
        let (span, flags) = rest.split_first_chunk().ok_or(BAD_LENGTH)?;
        Ok(Self(SpanContext {
            trace: Uid::from_bytes(*trace),
            span: u64::from_le_bytes(*span),
            flags: *flags.first().ok_or(BAD_LENGTH)?,
        }))
    }
}

pub struct Lineage {
    host: Native,
    tracer: Tracer,
    began: Cell<f64>,
    parent: RefCell<Option<Parent>>,
}

impl Lineage {
    pub fn new(database: &NativeDatabase) -> Self {
        let host = database.host().clone();
        Self {
            began: Cell::new(host.now()),
            host,
            tracer: database.tracer(),
            parent: RefCell::default(),
        }
    }

    pub fn adopt(&self, parent: Parent) {
        self.parent.replace(Some(parent));
    }

    pub fn finish(&self) {
        let began = self.began.replace(self.host.now());
        let parent = self.parent.take();
        let sampled = parent.filter(|Parent(parent)| parent.flags & SAMPLED == SAMPLED);
        if let (Tracer::LogFile, Some(Parent(parent))) = (self.tracer, sampled) {
            let trace = [parent.trace.first, parent.trace.second];
            let address = Event::info(c"TracingSpanTag").about(trace);
            self.host.report(
                address
                    .detail(c"Key", "address")
                    .detail(c"Value", NO_ADDRESS),
            );
            let span = Event::info(c"TracingSpan").about(trace);
            self.host.report(
                span.detail(c"SpanID", fresh_token().to_string())
                    .detail(c"Location", LOCATION)
                    .detail(c"Begin", format!("{began:.6}"))
                    .detail(c"End", format!("{:.6}", self.began.get()))
                    .detail(c"Kind", SERVER)
                    .detail(c"Status", FINISHED)
                    .detail(c"ParentSpanID", parent.span.to_string()),
            );
        }
    }
}

impl Drop for Lineage {
    fn drop(&mut self) {
        self.finish();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn packed(version: u64) -> Vec<u8> {
        let numbers = [version, 1, 2, 3].map(u64::to_le_bytes).concat();
        [&numbers[..], &[1]].concat()
    }

    #[test]
    fn a_parent_is_read_only_in_a_known_version() {
        let parent = Parent(SpanContext {
            trace: Uid {
                first: 1,
                second: 2,
            },
            span: 3,
            flags: 1,
        });
        let read = |version| Parent::try_from(&packed(version)[..]);
        assert_eq!(read(ProtocolVersion::CURRENT.0), Ok(parent.clone()));
        assert_eq!(read(ProtocolVersion::FUTURE.0), Ok(parent));
        assert_eq!(read(0), Err(BAD_VERSION));
        assert_eq!(read(0x0FDB_00B0_7500_0000), Err(BAD_VERSION));
    }
}
