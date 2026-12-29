use crustacean_exported::exported;
use crustacean_telemetry::{
    packing::Packable,
    span::{Attribute, Attributes, Context, Moment, Span},
};

use crate::memory::{Collector, Items};

#[repr(C)]
pub struct RawAttribute {
    key: Items<u8>,
    value: Items<u8>,
}

#[repr(C)]
pub struct RawMoment {
    name: Items<u8>,
    time: f64,
    attributes: Items<RawAttribute>,
}

#[repr(C)]
pub struct RawSpan {
    context: Context,
    parent: u64,
    name: Items<u8>,
    begin: f64,
    end: f64,
    kind: u8,
    status: u8,
    links: Items<Context>,
    moments: Items<RawMoment>,
    attributes: Items<RawAttribute>,
}

unsafe fn attributes(raw: &Items<RawAttribute>) -> Attributes {
    let attributes = unsafe { raw.as_slice() }.iter();
    let attributes = attributes.map(|attribute| unsafe {
        Attribute {
            key: attribute.key.to_bytes(),
            value: attribute.value.to_bytes(),
        }
    });
    Attributes(attributes.collect())
}

impl RawSpan {
    unsafe fn span(&self) -> Span {
        let moments = unsafe { self.moments.as_slice() }.iter();
        Span {
            context: self.context,
            parent: self.parent,
            name: unsafe { self.name.to_bytes() },
            begin: self.begin,
            end: self.end,
            kind: self.kind,
            status: self.status,
            links: unsafe { self.links.as_slice() }.to_vec(),
            moments: moments
                .map(|moment| unsafe {
                    Moment {
                        name: moment.name.to_bytes(),
                        time: moment.time,
                        attributes: attributes(&moment.attributes),
                    }
                })
                .collect(),
            attributes: unsafe { attributes(&self.attributes) },
        }
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_span_pack(span: &RawSpan, packet: Collector<Items<u8>>) {
    let mut packed = Vec::new();
    unsafe { span.span() }.pack(&mut packed);
    packet.extend([Items::from(&packed[..])]);
}
