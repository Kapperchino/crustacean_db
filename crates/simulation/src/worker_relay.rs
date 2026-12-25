use std::{ffi::c_void, ptr::NonNull};

use bytes::Bytes;
use crustacean_core::address::Contact;
use crustacean_exported::exported;
use crustacean_runtime::host::{Host, Operation};
use crustacean_worker::{
    database_info::{Edition, Receipt, Roll},
    relay::{Answer, Endpoint, Post, Relay},
};
use futures::{FutureExt, TryFutureExt};

use crate::{
    flow::{Delivery, RawCompletion, RawOperation, Text, started},
    host::FlowHost,
    memory::{Items, amount},
    warden::RawContact,
    worker::RawUid,
};

const HOST: FlowHost = FlowHost { id: [0; 2] };

unsafe extern "C-unwind" {
    fn crustacean_worker_courier_forward(
        courier: *mut c_void,
        recipient: &RawEndpoint,
        followers: Items<RawEndpoint>,
    ) -> *mut RawOperation;
    fn crustacean_worker_courier_destroy(courier: *mut c_void);
}

#[repr(C)]
pub struct RawEndpoint {
    token: RawUid,
    contact: RawContact,
    reserved: i32,
}

impl From<&Endpoint> for RawEndpoint {
    fn from(endpoint: &Endpoint) -> Self {
        Self {
            token: endpoint.token.into(),
            contact: endpoint.contact.into(),
            reserved: 0,
        }
    }
}

impl From<&RawEndpoint> for Endpoint {
    fn from(raw: &RawEndpoint) -> Self {
        Self {
            contact: Contact::from(&raw.contact),
            token: raw.token.into(),
        }
    }
}

fn raw(endpoints: &[Endpoint]) -> Vec<RawEndpoint> {
    endpoints.iter().map(RawEndpoint::from).collect()
}

struct Missed(Vec<Endpoint>);

impl Missed {
    fn received(text: u64) -> Self {
        let text = Text::received(text as *mut c_void);
        let endpoints = unsafe { text.unpacked::<RawEndpoint>() };
        Self(endpoints.map(|raw| Endpoint::from(&raw)).collect())
    }
}

impl Delivery for Missed {
    fn deliver(self, completion: &RawCompletion) -> u64 {
        let raw = raw(&self.0);
        let packed =
            unsafe { std::slice::from_raw_parts(raw.as_ptr().cast(), size_of_val(raw.as_slice())) };
        Bytes::copy_from_slice(packed).deliver(completion)
    }
}

struct Courier(NonNull<c_void>);

impl Drop for Courier {
    fn drop(&mut self) {
        unsafe { crustacean_worker_courier_destroy(self.0.as_ptr()) };
    }
}

impl Post for Courier {
    fn forward(&self, recipient: &Endpoint, followers: &[Endpoint]) -> Operation<Answer> {
        let followers = raw(followers);
        started(unsafe {
            crustacean_worker_courier_forward(
                self.0.as_ptr(),
                &recipient.into(),
                Items::from(followers.as_slice()),
            )
        })
        .map_ok(|answer| match answer {
            0 => Answer::Unreachable,
            missed => Answer::Missed(Missed::received(missed).0),
        })
        .boxed_local()
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_worker_relay(
    courier: NonNull<c_void>,
    recipients: Items<RawEndpoint>,
    behind: Option<&RawEndpoint>,
    parts: i32,
    completion: RawCompletion,
) -> u64 {
    let recipients = unsafe { recipients.as_slice() };
    let relay = Relay {
        post: Courier(courier),
        recipients: recipients.iter().map(Endpoint::from).collect(),
        behind: behind.map(Endpoint::from),
        amount: amount(parts),
    };
    completion.run(relay.run().map_ok(Missed))
}

#[repr(C)]
pub struct RawEdition {
    generation: i64,
    controller: RawUid,
}

impl From<&RawEdition> for Edition {
    fn from(raw: &RawEdition) -> Self {
        Self {
            generation: raw.generation,
            controller: raw.controller.into(),
        }
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_worker_receive(
    received: &RawEdition,
    held: &RawEdition,
    controller: Option<&RawUid>,
) -> Receipt {
    Edition::from(received).received(held.into(), controller.copied().map(RawUid::into))
}

#[repr(C)]
pub struct RawRoll {
    generation: i64,
    change: RawUid,
    master: RawUid,
    ratekeeper: RawUid,
    data_distributor: RawUid,
    blob_manager: RawUid,
    blob_migrator: RawUid,
    encrypt_key_proxy: RawUid,
}

impl From<&RawRoll> for Roll {
    fn from(raw: &RawRoll) -> Self {
        Self {
            change: raw.change.into(),
            generation: raw.generation,
            master: raw.master.into(),
            ratekeeper: raw.ratekeeper.into(),
            data_distributor: raw.data_distributor.into(),
            blob_manager: raw.blob_manager.into(),
            blob_migrator: raw.blob_migrator.into(),
            encrypt_key_proxy: raw.encrypt_key_proxy.into(),
        }
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_worker_announce(roll: &RawRoll) {
    HOST.report(Roll::from(roll).announced());
}
