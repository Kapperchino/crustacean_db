use crustacean_exported::exported;
use std::{ffi::c_void, rc::Rc};

use bytes::Bytes;
use crustacean_encryption::{
    inquiry::{KmsRequest, UniqueId},
    key::CheckValue,
    rest::{
        connector::{
            LineEnding, Outside, Policy, Presence, Renewal, RestConnector, Sourcing, TextFile,
            Verbosity,
        },
        letter::{Question, UrlRefresh},
        reading::Response,
    },
};
use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_storage::host::File;
use crustacean_web::{
    message::Headers,
    rest::client::{Posting, RestClient, RestKnobs},
};
use futures::{FutureExt, TryFutureExt};

use crate::{
    flow::{Outcome, RawCompletion, RawOperation, fetched, started},
    host::{FlowFile, FlowHost, RawFile},
    inquiry::{Outline, RawGrant, RawId, RawInquiry, RawMetadata, Received, received},
    keys::unique_id,
    memory::Items,
    queue::shared,
    web::FlowNetwork,
};

type RawPort = c_void;
type Connector = RestConnector<FlowHost, FlowOutside>;

#[repr(C)]
struct RawPolicy {
    urls_file: Items<u8>,
    tokens: Items<u8>,
    known_keys_endpoint: Items<u8>,
    latest_keys_endpoint: Items<u8>,
    metadata_endpoint: Items<u8>,
    token_limit: i64,
    tokens_limit: i64,
    longest_key: i64,
    renewal_interval: f64,
    from_files: i32,
    strips_newlines: i32,
    renews: i32,
    key_version: i32,
    newest_key_version: i32,
    metadata_version: i32,
    newest_metadata_version: i32,
}

impl RawPolicy {
    unsafe fn to_policy(&self) -> Policy {
        let bytes = |items: &Items<u8>| -> Bytes { unsafe { items.to_bytes() } };
        Policy {
            sourcing: match self.from_files {
                0 => Sourcing::Unknown,
                _ => Sourcing::Files,
            },
            urls_file: bytes(&self.urls_file),
            tokens: bytes(&self.tokens),
            token_limit: self.token_limit,
            tokens_limit: self.tokens_limit,
            line_ending: match self.strips_newlines {
                0 => LineEnding::Kept,
                _ => LineEnding::Stripped,
            },
            renewal: match self.renews {
                0 => Renewal::Never,
                _ => Renewal::Every(self.renewal_interval),
            },
            key_version: self.key_version,
            newest_key_version: self.newest_key_version,
            metadata_version: self.metadata_version,
            newest_metadata_version: self.newest_metadata_version,
            longest_key: self.longest_key as usize,
            known_keys_endpoint: bytes(&self.known_keys_endpoint),
            latest_keys_endpoint: bytes(&self.latest_keys_endpoint),
            metadata_endpoint: bytes(&self.metadata_endpoint),
        }
    }
}

#[repr(C)]
pub struct RawResponse {
    status: i64,
    content: Items<u8>,
}

impl RawResponse {
    unsafe fn to_response(&self) -> Response {
        Response {
            status: self.status,
            content: unsafe { self.content.as_slice() }.to_vec(),
        }
    }
}

#[repr(C)]
pub struct RawUrl {
    address: Items<u8>,
    requests: u64,
    failed_responses: u64,
    malformed_responses: u64,
}

#[repr(C)]
pub struct RawToken {
    name: Items<u8>,
    value: Items<u8>,
    path: Items<u8>,
    read_at: f64,
}

unsafe extern "C-unwind" {
    fn crustacean_rest_port_drop(port: *mut RawPort);
    fn crustacean_rest_port_next(port: *const RawPort) -> *mut RawOperation;
    fn crustacean_rest_port_policy() -> RawPolicy;
    fn crustacean_rest_port_log_level() -> i32;
    fn crustacean_rest_port_presence(path: Items<u8>) -> i32;
    fn crustacean_rest_port_open(path: Items<u8>) -> *mut RawOperation;
    fn crustacean_rest_port_read(file: *mut RawFile, bytes: i64) -> *mut RawOperation;
    fn crustacean_rest_knobs() -> RestKnobs;
}

pub struct RestFile(FlowFile);

impl TextFile for RestFile {
    fn size(&self) -> Operation<i64> {
        File::size(&self.0)
    }

    fn read(&self, bytes: i64) -> Operation<Vec<u8>> {
        fetched(unsafe { crustacean_rest_port_read(self.0.as_ptr(), bytes) })
    }
}

pub struct FlowOutside {
    port: *mut RawPort,
    client: Rc<RestClient<FlowNetwork>>,
}

impl FlowOutside {
    fn new(port: *mut RawPort) -> Self {
        let knobs = unsafe { crustacean_rest_knobs() };
        Self {
            port,
            client: Rc::new(RestClient::new(FlowNetwork::open(), knobs)),
        }
    }
}

impl Outside for FlowOutside {
    type File = RestFile;

    fn next_request(&self) -> Operation<KmsRequest> {
        received(unsafe { crustacean_rest_port_next(self.port) })
    }

    fn policy(&self) -> Policy {
        unsafe { crustacean_rest_port_policy().to_policy() }
    }

    fn verbosity(&self) -> Verbosity {
        Verbosity::from(unsafe { crustacean_rest_port_log_level() })
    }

    fn presence(&self, path: &[u8]) -> Presence {
        match unsafe { crustacean_rest_port_presence(Items::from(path)) } {
            0 => Presence::Absent,
            _ => Presence::Present,
        }
    }

    fn open(&self, path: &[u8]) -> Operation<RestFile> {
        started(unsafe { crustacean_rest_port_open(Items::from(path)) })
            .map(|opened| FlowFile::received(opened?).map(RestFile))
            .boxed_local()
    }

    fn post(&self, url: &[u8], body: &[u8]) -> Operation<Response> {
        let mut headers = Headers::default();
        headers.set("Content-type", "application/json");
        headers.set("Accept", "application/json");
        let posting = Posting {
            url: String::from_utf8_lossy(url).into_owned(),
            headers,
            body: Bytes::copy_from_slice(body),
        };
        self.client
            .clone()
            .post(posting)
            .map_ok(|answer| Response {
                status: answer.status.into(),
                content: answer.content.to_vec(),
            })
            .boxed_local()
    }

    fn check_value(&self, secret: &[u8]) -> Result<CheckValue, Fault> {
        Ok(crustacean_cipher::digest::check_value(secret))
    }

    fn unique_id(&self) -> UniqueId {
        unique_id()
    }
}

impl Drop for FlowOutside {
    fn drop(&mut self) {
        unsafe { crustacean_rest_port_drop(self.port) };
    }
}

fn connect(port: *mut RawPort, id: RawId) -> Rc<Connector> {
    let UniqueId(id) = id.unique_id();
    RestConnector::new(FlowHost { id }, FlowOutside::new(port))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_rest_open(
    port: *mut RawPort,
    id: RawId,
) -> *const Connector {
    Rc::into_raw(connect(port, id))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_rest_close(connector: *const Connector) {
    drop(unsafe { Rc::from_raw(connector) });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_rest_serve(
    port: *mut RawPort,
    id: RawId,
    completion: RawCompletion,
) -> u64 {
    completion.run(connect(port, id).serve())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_rest_discover(
    connector: *const Connector,
    path: Items<u8>,
    completion: RawCompletion,
) -> u64 {
    let (connector, path) = unsafe { (shared(connector), path.to_bytes()) };
    completion.run(async move { connector.discover_in(&path).await })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_rest_procure(
    connector: *const Connector,
    details: Items<u8>,
    completion: RawCompletion,
) -> u64 {
    let (connector, details) = unsafe { (shared(connector), details.to_bytes()) };
    completion.run(async move { connector.procure_tokens_in(&details).await })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_rest_letter(
    connector: &Connector,
    inquiry: *const RawInquiry,
    refresh: i32,
    context: *mut c_void,
    visit: extern "C-unwind" fn(*mut c_void, Items<u8>),
) {
    let refresh = match refresh {
        0 => UrlRefresh::Unwanted,
        _ => UrlRefresh::Wanted,
    };
    let letter = |question, trace| connector.letter(question, refresh, trace);
    let letter = match KmsRequest::from(Received::new(inquiry)) {
        KmsRequest::KnownKeys(inquiry) => {
            letter(Question::KnownKeys(&inquiry.wanted), inquiry.trace)
        }
        KmsRequest::LatestKeys(inquiry) => {
            letter(Question::LatestKeys(&inquiry.wanted), inquiry.trace)
        }
        KmsRequest::Metadata(inquiry) => letter(Question::Metadata(&inquiry.wanted), inquiry.trace),
    };
    visit(context, Items::from(letter.as_slice()));
}

fn settled<T>(read: Result<T, Fault>, take: impl FnOnce(T)) -> Outcome {
    Outcome::from(read.map(|read| {
        take(read);
        0
    }))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_rest_read_grants(
    connector: &Connector,
    response: RawResponse,
    context: *mut c_void,
    visit: extern "C-unwind" fn(*mut c_void, Items<RawGrant>),
) -> Outcome {
    let response = unsafe { response.to_response() };
    settled(connector.read_grants(&response), |grants| {
        let grants: Vec<RawGrant> = grants.iter().map(RawGrant::from).collect();
        visit(context, Items::from(grants.as_slice()));
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_rest_read_metadata(
    connector: &Connector,
    response: RawResponse,
    context: *mut c_void,
    visit: extern "C-unwind" fn(*mut c_void, Items<RawMetadata>),
) -> Outcome {
    let response = unsafe { response.to_response() };
    settled(connector.read_metadata(&response), |items| {
        let outlines: Vec<Outline<'_>> = items.iter().map(Outline::from).collect();
        let items: Vec<RawMetadata> = outlines.iter().map(RawMetadata::from).collect();
        visit(context, Items::from(items.as_slice()));
    })
}

#[exported]
pub extern "C-unwind" fn crustacean_rest_urls(
    connector: &Connector,
    context: *mut c_void,
    visit: extern "C-unwind" fn(*mut c_void, RawUrl),
) {
    connector.urls().iter().for_each(|url| {
        let raw = RawUrl {
            address: Items::from(url.address.as_ref()),
            requests: url.requests,
            failed_responses: url.failed_responses,
            malformed_responses: url.malformed_responses,
        };
        visit(context, raw);
    });
}

#[exported]
pub extern "C-unwind" fn crustacean_rest_forget_urls(connector: &Connector) {
    connector.forget_urls();
}

#[exported]
pub extern "C-unwind" fn crustacean_rest_tokens(
    connector: &Connector,
    context: *mut c_void,
    visit: extern "C-unwind" fn(*mut c_void, RawToken),
) {
    connector.tokens().iter().for_each(|(name, token)| {
        let raw = RawToken {
            name: Items::from(name.as_ref()),
            value: Items::from(token.value.as_ref()),
            path: Items::from(token.path.as_ref()),
            read_at: token.read_at,
        };
        visit(context, raw);
    });
}
