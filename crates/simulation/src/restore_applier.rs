use std::{ffi::c_void, ptr::NonNull};

use bytes::Bytes;
use crustacean_backup::{
    change::{Change, Kind},
    messages::Moment,
    restore::{
        applier::{Applier, Chore, Contents, Delivered, Knobs, Shipment},
        role::{Tenure, Title},
    },
    uid::Uid,
};
use crustacean_core::version::Version;
use crustacean_exported::exported;
use crustacean_runtime::fault::Fault;
use futures::FutureExt;

use crate::{
    database::FlowDatabase,
    flow::{Outcome, RawCompletion},
    host::FlowHost,
    memory::Items,
    restore::{FlowSurroundings, RawAsset, RawDated, RawReply},
};

type FlowApplier = Applier<FlowSurroundings>;

#[repr(C)]
struct RawDelivered {
    dated: RawDated,
    bytes: i64,
}

#[repr(C)]
pub struct RawShipment {
    asset: RawAsset,
    index: i64,
    changes: Items<RawDelivered>,
    batch: i32,
    contents: Contents,
}

unsafe fn gathered(raw: &[RawDelivered]) -> Vec<Delivered> {
    let texts: Vec<&[u8]> = raw
        .iter()
        .flat_map(|delivered| [&delivered.dated.first, &delivered.dated.second])
        .map(|text| unsafe { text.as_slice() })
        .collect();
    let mut buffer = Bytes::from(texts.concat());
    let mut lengths = texts.iter().map(|text| text.len());
    let mut next = || buffer.split_to(lengths.next().expect("every change has two texts"));
    raw.iter()
        .map(|delivered| Delivered {
            at: Moment {
                version: Version(delivered.dated.version),
                sub: delivered.dated.sub,
            },
            change: Change {
                kind: Kind(delivered.dated.kind as u8),
                first: next(),
                second: next(),
            },
            bytes: delivered.bytes,
        })
        .collect()
}

impl RawShipment {
    unsafe fn to_shipment(&self) -> Result<Shipment, Fault> {
        unsafe {
            Ok(Shipment {
                batch: self.batch,
                asset: self.asset.to_asset()?,
                index: self.index,
                changes: gathered(self.changes.as_slice()),
                contents: self.contents,
            })
        }
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_applier_new(
    id: Uid,
    database: NonNull<c_void>,
    knobs: Knobs,
) -> *mut FlowApplier {
    let surroundings = FlowSurroundings {
        title: Title::Applier,
        id,
        host: FlowHost { id: id.0 },
        database: unsafe { FlowDatabase::retained(database) },
    };
    Box::into_raw(Box::new(Applier::new(surroundings, id, knobs)))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_applier_drop(applier: *mut FlowApplier) {
    drop(unsafe { Box::from_raw(applier) });
}

#[exported]
pub extern "C-unwind" fn crustacean_applier_perform(
    applier: &FlowApplier,
    chore: Chore,
    completion: RawCompletion,
) -> u64 {
    completion.run(applier.clone().perform(chore).boxed_local())
}

#[exported]
pub extern "C-unwind" fn crustacean_applier_heartbeat(
    applier: &FlowApplier,
    reply: RawReply,
    completion: RawCompletion,
) -> u64 {
    let answered = applier.clone().answer_heartbeat(reply.with_novelty());
    completion.run(answered.boxed_local())
}

#[exported]
pub extern "C-unwind" fn crustacean_applier_initialize(
    applier: &FlowApplier,
    batch: i32,
    reply: RawReply,
    completion: RawCompletion,
) -> u64 {
    let initialized = applier.clone().initialize(batch, reply.with_novelty());
    completion.run(initialized.boxed_local())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_applier_receive(
    applier: &FlowApplier,
    shipment: RawShipment,
    reply: RawReply,
    completion: RawCompletion,
) -> u64 {
    let shipment = unsafe { shipment.to_shipment() };
    let applier = applier.clone();
    let received = async move { applier.receive(shipment?, reply.with_novelty()).await };
    completion.run(received.boxed_local())
}

#[exported]
pub extern "C-unwind" fn crustacean_applier_write(
    applier: &FlowApplier,
    batch: i32,
    reply: RawReply,
    completion: RawCompletion,
) -> u64 {
    let written = applier.clone().write(batch, reply.with_novelty());
    completion.run(written.boxed_local())
}

#[exported]
pub extern "C-unwind" fn crustacean_applier_adjust_rate(
    applier: &FlowApplier,
    batch: i32,
    megabytes: f64,
    reply: RawReply,
) -> Outcome {
    applier
        .adjust_rate(batch, megabytes, reply.with_number())
        .into()
}

#[exported]
pub extern "C-unwind" fn crustacean_applier_finish(
    applier: &FlowApplier,
    tenure: Tenure,
    reply: RawReply,
) {
    applier.finish(tenure, reply.with_novelty());
}
