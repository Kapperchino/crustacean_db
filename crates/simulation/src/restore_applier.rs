use std::{ffi::c_void, rc::Rc};

use bytes::Bytes;
use crustacean_backup::{
    change::{Change, Kind},
    messages::Moment,
    restore::{
        applier::{Applier, ApplierLetter, Contents, Delivered, Knobs, Rate, Shipment},
        duty::Mailbox,
        role::{Tenure, Title},
        worker::Post,
    },
    uid::Uid,
};
use crustacean_core::version::Version;
use crustacean_runtime::{fault::Fault, host::Operation};
use futures::{FutureExt, TryFutureExt};

use crate::{
    database::FlowDatabase,
    flow::{RawOperation, started},
    host::FlowHost,
    memory::Items,
    restore::{FlowSurroundings, RawAsset, RawDated, RawReply},
};

pub type FlowApplier = Applier<FlowSurroundings>;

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

type RawPost = c_void;
type RawLetter = c_void;

#[derive(Clone, Copy)]
#[repr(i32)]
#[allow(dead_code)]
enum Topic {
    Heartbeat,
    Ship,
    Write,
    Rate,
    Initialize,
    Finish,
}

#[repr(C)]
struct RawPage {
    topic: Topic,
    batch: i32,
    tenure: Tenure,
    megabytes: f64,
    reply: RawReply,
    shipment: RawShipment,
}

unsafe extern "C-unwind" {
    fn crustacean_applier_knobs() -> Knobs;
    fn crustacean_applier_id(post: *const RawPost) -> Uid;
    fn crustacean_applier_next(post: *const RawPost) -> *mut RawOperation;
    fn crustacean_applier_open(post: *const RawPost, letter: *mut RawLetter) -> RawPage;
    fn crustacean_applier_letter_drop(letter: *mut RawLetter);
    fn crustacean_applier_drop(post: *mut RawPost);
}

struct Letter(*mut RawLetter);

impl Drop for Letter {
    fn drop(&mut self) {
        unsafe { crustacean_applier_letter_drop(self.0) };
    }
}

struct Owned(*mut RawPost);

impl Drop for Owned {
    fn drop(&mut self) {
        unsafe { crustacean_applier_drop(self.0) };
    }
}

#[derive(Clone)]
pub struct FlowApplierMail(Rc<Owned>);

impl FlowApplierMail {
    pub fn hired(post: *mut RawPost, database: FlowDatabase) -> Post<FlowApplier, Self> {
        let id = unsafe { crustacean_applier_id(post) };
        let surroundings = FlowSurroundings {
            title: Title::Applier,
            id,
            host: FlowHost { id: id.0 },
            database,
        };
        Post {
            role: Applier::new(surroundings, id, unsafe { crustacean_applier_knobs() }),
            mail: Self(Rc::new(Owned(post))),
        }
    }

    fn open(&self, letter: u64) -> ApplierLetter {
        let letter = Letter(letter as *mut RawLetter);
        let page = unsafe { crustacean_applier_open(self.0.0, letter.0) };
        match page.topic {
            Topic::Heartbeat => ApplierLetter::Heartbeat(page.reply.with_novelty()),
            Topic::Ship => {
                let shipment = unsafe { page.shipment.to_shipment() };
                ApplierLetter::Ship(shipment, page.reply.with_novelty())
            }
            Topic::Write => ApplierLetter::Write(page.batch, page.reply.with_novelty()),
            Topic::Rate => ApplierLetter::Rate(Rate {
                batch: page.batch,
                megabytes: page.megabytes,
                reply: page.reply.with_number(),
            }),
            Topic::Initialize => ApplierLetter::Initialize(page.batch, page.reply.with_novelty()),
            Topic::Finish => ApplierLetter::Finish(page.tenure, page.reply.with_novelty()),
        }
    }
}

impl Mailbox for FlowApplierMail {
    type Letter = ApplierLetter;

    fn next(&self) -> Operation<ApplierLetter> {
        let mail = self.clone();
        started(unsafe { crustacean_applier_next(self.0.0) })
            .map_ok(move |letter| mail.open(letter))
            .boxed_local()
    }
}
