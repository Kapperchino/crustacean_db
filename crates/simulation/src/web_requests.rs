use std::{cell::Cell, ffi::c_void, rc::Rc};

use bytes::Bytes;
use crustacean_backup::wire::Writer;
use crustacean_core::version::Version;
use crustacean_exported::exported;
use crustacean_web::{
    exchange::Line,
    message::{Headers, Request, Response, Verb},
    rest::{
        client::{RestKnobs, read_url},
        url::RestUrl,
    },
};

use crate::{
    flow::{Outcome, RawCompletion},
    host::FlowHost,
    memory::Items,
    web::{FlowNetwork, FlowRate, FlowWire, RawWire},
};

#[repr(C)]
pub struct RawRequest {
    verb: Items<u8>,
    resource: Items<u8>,
    headers: Items<Items<u8>>,
    content: Items<u8>,
}

impl RawRequest {
    unsafe fn to_request(&self) -> Request {
        let parts = unsafe { self.headers.to_keys() };
        let (pairs, _) = parts.as_chunks();
        let headers = pairs
            .iter()
            .fold(Headers::default(), |mut headers, [name, value]| {
                headers.set(name.clone(), value.clone());
                headers
            });
        Request {
            verb: Verb::parse(unsafe { self.verb.as_slice() }).unwrap_or(Verb::Get),
            resource: unsafe { self.resource.to_bytes() },
            headers,
            content: unsafe { self.content.to_bytes() },
        }
    }
}

fn written(response: &Response) -> Bytes {
    let headers: Vec<(&Bytes, &Bytes)> = response.headers.iter().collect();
    let writer = Writer::default()
        .i32(response.status)
        .version(Version(response.bytes))
        .i32(headers.len() as i32);
    headers
        .into_iter()
        .fold(writer, |writer, (name, value)| {
            writer.text(name).text(value)
        })
        .text(&response.content)
        .finish()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_web_exchange(
    wire: *mut RawWire,
    request: RawRequest,
    rate: *mut c_void,
    sent: *mut i64,
    completion: RawCompletion,
) -> u64 {
    let request = unsafe { request.to_request() };
    let count = Rc::new(Cell::new(0));
    let line = Line {
        network: FlowNetwork::open(),
        connection: FlowWire::received(wire),
        allowance: Rc::new(FlowRate::received(rate)),
        sent: count.clone(),
    };
    completion.run(async move {
        let answer = line.exchange(request).await;
        if let Some(sent) = unsafe { sent.as_mut() } {
            *sent += count.get();
        }
        answer.map(|response| written(&response))
    })
}

#[repr(C)]
pub struct RawRestUrl {
    is_secure: i32,
    host: Items<u8>,
    service: Items<u8>,
    resource: Items<u8>,
    parameters: Items<u8>,
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_rest_url_read(
    url: Items<u8>,
    knobs: RestKnobs,
    take: extern "C-unwind" fn(*mut c_void, RawRestUrl),
    context: *mut c_void,
) -> Outcome {
    let url = String::from_utf8_lossy(unsafe { url.as_slice() }).into_owned();
    read_url(&FlowHost { id: [0; 2] }, &url, knobs)
        .map(|url| {
            let RestUrl {
                security,
                destination,
                resource,
                parameters,
            } = &url;
            let raw = RawRestUrl {
                is_secure: *security as i32,
                host: destination.host.as_bytes().into(),
                service: destination.service.as_bytes().into(),
                resource: resource.as_bytes().into(),
                parameters: parameters.as_bytes().into(),
            };
            take(context, raw);
        })
        .into()
}
