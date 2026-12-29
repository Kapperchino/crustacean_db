use std::{
    ffi::{CStr, c_char, c_void},
    rc::Rc,
};

use bytes::Bytes;
use crustacean_backup::uid::Uid;
use crustacean_runtime::{
    event::{Detail, Value},
    fault::Fault,
    host::Operation,
};
use crustacean_web::{
    allowance::Allowance,
    connection::{
        Connection, Letter, Network, Note, Pace, PartialContent, Verbosity, WireId, WireKnobs,
    },
    destination::{Destination, Security},
};
use futures::{FutureExt, TryFutureExt};

use crate::{
    file_backup::lossy,
    flow::{Outcome, RawOperation, finished, started},
    host::{FlowHost, FlowNote, RawNote},
    memory::Items,
};

pub type RawWire = c_void;
type RawLetter = c_void;
type RawAddresses = c_void;

#[repr(C)]
struct RawWireKnobs {
    read_bytes: usize,
    send_bytes: usize,
    connect_tries: i64,
    verbosity: i32,
    partial_content: PartialContent,
    request_id: Items<u8>,
}

unsafe extern "C-unwind" {
    fn crustacean_unique_id() -> Uid;
    fn crustacean_web_knobs() -> RawWireKnobs;
    fn crustacean_web_is_hurried() -> i32;
    fn crustacean_web_note_begin(kind: *const c_char) -> *mut RawNote;
    fn crustacean_web_note_blame(note: *mut RawNote, outcome: Outcome);
    fn crustacean_web_connect(
        host: Items<u8>,
        service: Items<u8>,
        security: Security,
    ) -> *mut RawOperation;
    fn crustacean_web_resolve(host: Items<u8>, service: Items<u8>) -> *mut RawOperation;
    fn crustacean_web_addresses_count(addresses: *const RawAddresses) -> usize;
    fn crustacean_web_addresses_drop(addresses: *mut RawAddresses);
    fn crustacean_web_secure(
        tunnel: *mut RawWire,
        addresses: *const RawAddresses,
        chosen: usize,
    ) -> *mut RawOperation;
    fn crustacean_wire_release(wire: *mut RawWire);
    fn crustacean_wire_id(wire: *const RawWire) -> Uid;
    fn crustacean_wire_peer(wire: *const RawWire) -> *mut c_void;
    fn crustacean_wire_read(wire: *mut RawWire, target: *mut u8, limit: usize) -> Outcome;
    fn crustacean_wire_readable(wire: *mut RawWire) -> *mut RawOperation;
    fn crustacean_wire_writable(wire: *mut RawWire) -> *mut RawOperation;
    fn crustacean_wire_greet(wire: *mut RawWire) -> *mut RawOperation;
    fn crustacean_wire_close(wire: *mut RawWire);
    fn crustacean_letter_write(header: Items<u8>, content: Items<u8>) -> *mut RawLetter;
    fn crustacean_letter_send(letter: *mut RawLetter, wire: *mut RawWire, limit: usize) -> Outcome;
    fn crustacean_letter_is_sent(letter: *const RawLetter) -> i32;
    fn crustacean_letter_drop(letter: *mut RawLetter);
    fn crustacean_rate_allow(rate: *mut c_void, units: u32) -> *mut RawOperation;
    fn crustacean_rate_give_back(rate: *mut c_void, units: i32);
    fn crustacean_rate_release(rate: *mut c_void);
}

struct OwnedWire(*mut RawWire);

impl Drop for OwnedWire {
    fn drop(&mut self) {
        unsafe { crustacean_wire_release(self.0) };
    }
}

#[derive(Clone)]
pub struct FlowWire(Rc<OwnedWire>);

impl FlowWire {
    pub fn received(wire: *mut RawWire) -> Self {
        Self(Rc::new(OwnedWire(wire)))
    }

    fn raw(&self) -> *mut RawWire {
        self.0.0
    }
}

pub struct FlowLetter(*mut RawLetter);

impl Drop for FlowLetter {
    fn drop(&mut self) {
        unsafe { crustacean_letter_drop(self.0) };
    }
}

impl Letter for FlowLetter {
    fn is_sent(&self) -> bool {
        unsafe { crustacean_letter_is_sent(self.0) != 0 }
    }
}

impl Connection for FlowWire {
    type Letter = FlowLetter;

    fn id(&self) -> WireId {
        let Uid(id) = unsafe { crustacean_wire_id(self.raw()) };
        WireId(id)
    }

    fn peer(&self) -> String {
        lossy(unsafe { crustacean_wire_peer(self.raw()) })
    }

    fn read(&self, limit: usize) -> Result<Bytes, Fault> {
        let mut received = vec![0; limit];
        let target = received.as_mut_ptr();
        let bytes = unsafe { crustacean_wire_read(self.raw(), target, limit) }.result()?;
        received.truncate(bytes as usize);
        Ok(received.into())
    }

    fn readable(&self) -> Operation<()> {
        finished(unsafe { crustacean_wire_readable(self.raw()) })
    }

    fn write(&self, header: &Bytes, content: &Bytes) -> FlowLetter {
        let (header, content) = (header.as_ref().into(), content.as_ref().into());
        FlowLetter(unsafe { crustacean_letter_write(header, content) })
    }

    fn send(&self, letter: &FlowLetter, limit: usize) -> Result<usize, Fault> {
        unsafe { crustacean_letter_send(letter.0, self.raw(), limit) }
            .result()
            .map(|sent| sent as usize)
    }

    fn writable(&self) -> Operation<()> {
        finished(unsafe { crustacean_wire_writable(self.raw()) })
    }

    fn greet(&self) -> Operation<()> {
        finished(unsafe { crustacean_wire_greet(self.raw()) })
    }

    fn close(&self) {
        unsafe { crustacean_wire_close(self.raw()) };
    }
}

impl Note for FlowNote {
    fn write(&mut self, name: &'static CStr, value: Value) {
        self.write(Detail {
            name: name.into(),
            value,
        });
    }

    fn blame(&mut self, fault: Fault) {
        unsafe { crustacean_web_note_blame(self.raw(), fault.into()) };
    }
}

struct Addresses(*mut RawAddresses);

impl Drop for Addresses {
    fn drop(&mut self) {
        unsafe { crustacean_web_addresses_drop(self.0) };
    }
}

pub struct FlowAddress {
    addresses: Rc<Addresses>,
    chosen: usize,
}

#[derive(Clone)]
pub struct FlowNetwork {
    host: FlowHost,
    knobs: Rc<WireKnobs>,
}

impl FlowNetwork {
    pub fn open() -> Self {
        let raw = unsafe { crustacean_web_knobs() };
        Self {
            host: FlowHost { id: [0; 2] },
            knobs: Rc::new(WireKnobs {
                read_bytes: raw.read_bytes,
                send_bytes: raw.send_bytes,
                connect_tries: raw.connect_tries,
                verbosity: Verbosity::from(raw.verbosity),
                partial_content: raw.partial_content,
                request_id: unsafe { raw.request_id.to_bytes() },
            }),
        }
    }
}

fn wired(connected: *mut RawOperation) -> Operation<FlowWire> {
    started(connected)
        .map_ok(|wire| FlowWire::received(wire as *mut RawWire))
        .boxed_local()
}

impl Network for FlowNetwork {
    type Host = FlowHost;
    type Connection = FlowWire;
    type Address = FlowAddress;
    type Note = FlowNote;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn knobs(&self) -> &WireKnobs {
        &self.knobs
    }

    fn pace(&self) -> Pace {
        match unsafe { crustacean_web_is_hurried() } {
            0 => Pace::Usual,
            _ => Pace::Hurried,
        }
    }

    fn unique_id(&self) -> String {
        unsafe { crustacean_unique_id() }.to_string()
    }

    fn begin_note(&self, kind: &'static CStr) -> FlowNote {
        FlowNote::begun(unsafe { crustacean_web_note_begin(kind.as_ptr()) })
    }

    fn connect(&self, to: &Destination, security: Security) -> Operation<FlowWire> {
        let (host, service) = (to.host.as_bytes().into(), to.service.as_bytes().into());
        wired(unsafe { crustacean_web_connect(host, service, security) })
    }

    fn resolve(&self, destination: &Destination) -> Operation<Vec<FlowAddress>> {
        let Destination { host, service } = destination;
        let (host, service) = (host.as_bytes().into(), service.as_bytes().into());
        started(unsafe { crustacean_web_resolve(host, service) })
            .map_ok(|addresses| {
                let addresses = Rc::new(Addresses(addresses as *mut RawAddresses));
                let count = unsafe { crustacean_web_addresses_count(addresses.0) };
                (0..count)
                    .map(|chosen| FlowAddress {
                        addresses: addresses.clone(),
                        chosen,
                    })
                    .collect()
            })
            .boxed_local()
    }

    fn secure(&self, tunnel: FlowWire, address: FlowAddress) -> Operation<FlowWire> {
        let FlowAddress { addresses, chosen } = address;
        wired(unsafe { crustacean_web_secure(tunnel.raw(), addresses.0, chosen) })
    }
}

pub struct FlowRate(*mut c_void);

impl FlowRate {
    pub fn received(rate: *mut c_void) -> Self {
        Self(rate)
    }
}

impl Drop for FlowRate {
    fn drop(&mut self) {
        unsafe { crustacean_rate_release(self.0) };
    }
}

impl Allowance for FlowRate {
    fn allow(&self, units: i64) -> Option<Operation<()>> {
        Some(finished(unsafe {
            crustacean_rate_allow(self.0, units as u32)
        }))
    }

    fn give_back(&self, units: i64) {
        unsafe { crustacean_rate_give_back(self.0, units as i32) };
    }
}
