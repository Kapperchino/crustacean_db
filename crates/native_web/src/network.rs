use std::{ffi::CStr, rc::Rc};

use bytes::Bytes;
use crustacean_core::{
    address::Address,
    error::ErrorCode,
    hostname::{Hostname, Protection},
};
use crustacean_native_network::{seat::addresses, station::Native};
use crustacean_runtime::{
    event::{Event, Severity, Value},
    fault::Fault,
    host::{Host, Operation},
};
use crustacean_transport::station::Station;
use crustacean_web::{
    connection::{Network, Note, Pace, PartialContent, Verbosity, WireId, WireKnobs},
    destination::{Destination, Security},
};
use futures::FutureExt;

use crate::wire::NativeWire;

const UNKNOWN_NAME: Fault = Fault::genuine(ErrorCode::LOOKUP_FAILED);

pub static WIRE_KNOBS: WireKnobs = WireKnobs {
    read_bytes: 128 * 1024,
    send_bytes: 32 * 1024,
    connect_tries: 10,
    verbosity: Verbosity::Silent,
    partial_content: PartialContent::Checked,
    request_id: Bytes::new(),
};

pub struct NativeNote {
    host: Native,
    event: Option<Event>,
}

impl Note for NativeNote {
    fn write(&mut self, name: &'static CStr, value: Value) {
        self.event = self.event.take().map(|event| event.detail(name, value));
    }

    fn blame(&mut self, fault: Fault) {
        self.event = self.event.take().map(|event| event.because(fault));
    }
}

impl Drop for NativeNote {
    fn drop(&mut self) {
        self.event
            .take()
            .into_iter()
            .for_each(|event| self.host.report(event));
    }
}

fn hostname(destination: &Destination, security: Security) -> Hostname {
    let service = match destination.service.as_str() {
        "http" => "80",
        "https" => "443",
        service => service,
    };
    Hostname {
        host: destination.host.clone(),
        service: service.to_owned(),
        protection: match security {
            Security::Open => Protection::Plain,
            Security::Encrypted => Protection::Sealed,
        },
    }
}

#[derive(Clone)]
pub struct NativeWeb {
    pub host: Native,
    pub knobs: Rc<WireKnobs>,
}

impl Network for NativeWeb {
    type Host = Native;
    type Connection = NativeWire;
    type Address = Address;
    type Note = NativeNote;

    fn host(&self) -> &Native {
        &self.host
    }

    fn knobs(&self) -> &WireKnobs {
        &self.knobs
    }

    fn pace(&self) -> Pace {
        Pace::Usual
    }

    fn unique_id(&self) -> String {
        let id = self.host.random_id();
        WireId([id.first, id.second]).to_string()
    }

    fn begin_note(&self, kind: &'static CStr) -> NativeNote {
        NativeNote {
            host: self.host.clone(),
            event: Some(Event::new(Severity::Debug, kind)),
        }
    }

    fn connect(&self, to: &Destination, security: Security) -> Operation<NativeWire> {
        let (host, name) = (self.host.clone(), hostname(to, security));
        async move {
            let found = addresses(&host, &name).await?;
            let chosen = match found.len() {
                0 => Err(UNKNOWN_NAME),
                count => Ok(found[host.between(0..count as i64) as usize]),
            };
            host.dial(chosen?).await.map(NativeWire)
        }
        .boxed_local()
    }

    fn resolve(&self, destination: &Destination) -> Operation<Vec<Address>> {
        let (host, name) = (
            self.host.clone(),
            hostname(destination, Security::Encrypted),
        );
        async move { addresses(&host, &name).await }.boxed_local()
    }

    fn secure(&self, tunnel: NativeWire, address: Address) -> Operation<NativeWire> {
        let (host, NativeWire(link)) = (self.host.clone(), tunnel);
        async move { host.seal(&link, address).map(NativeWire) }.boxed_local()
    }
}
