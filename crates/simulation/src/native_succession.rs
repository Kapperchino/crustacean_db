use crustacean_exported::exported;
use crustacean_native_client::{
    census::{Census, Client, ClientVersion, Topic},
    connection::connection_text,
    succession::{Acquaintance, Enquiry, Relay, Succession, enquire, relay, succeed},
};
use crustacean_runtime::host::{Hosted, Operation};
use futures::TryFutureExt;

use crate::{
    desk::{RawDesk, Seat},
    flow::{RawCompletion, RawOperation, finished},
    host::FlowHost,
    memory::{Collector, Items},
};

unsafe extern "C-unwind" {
    fn crustacean_succession_drop(desk: *mut RawDesk);
    fn crustacean_succession_generation(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_succession_replaced(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_succession_restart(desk: *mut RawDesk);
    fn crustacean_relay_drop(desk: *mut RawDesk);
    fn crustacean_relay_receive(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_relay_changed(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_relay_pass_on(desk: *mut RawDesk);
    fn crustacean_enquiry_drop(desk: *mut RawDesk);
    fn crustacean_enquiry_ask(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_enquiry_leader_changed(desk: *mut RawDesk) -> *mut RawOperation;
}

fn perhaps(operation: *mut RawOperation) -> Option<Operation<()>> {
    (!operation.is_null()).then(|| finished(operation))
}

#[derive(Clone)]
struct FlowSuccession(Seat);

impl Hosted for FlowSuccession {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Succession for FlowSuccession {
    fn generation(&self) -> Operation<()> {
        finished(unsafe { crustacean_succession_generation(self.0.raw()) })
    }

    fn replaced(&self) -> Option<Operation<()>> {
        perhaps(unsafe { crustacean_succession_replaced(self.0.raw()) })
    }

    fn restart(&self) {
        unsafe { crustacean_succession_restart(self.0.raw()) };
    }
}

#[derive(Clone)]
struct FlowRelay(Seat);

impl Hosted for FlowRelay {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Relay for FlowRelay {
    fn receive(&self) -> Operation<()> {
        finished(unsafe { crustacean_relay_receive(self.0.raw()) })
    }

    fn changed(&self) -> Operation<()> {
        finished(unsafe { crustacean_relay_changed(self.0.raw()) })
    }

    fn pass_on(&self) {
        unsafe { crustacean_relay_pass_on(self.0.raw()) };
    }
}

#[derive(Clone)]
struct FlowEnquiry(Seat);

impl Hosted for FlowEnquiry {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Enquiry for FlowEnquiry {
    fn ask(&self) -> Option<Operation<()>> {
        perhaps(unsafe { crustacean_enquiry_ask(self.0.raw()) })
    }

    fn leader_changed(&self) -> Operation<()> {
        finished(unsafe { crustacean_enquiry_leader_changed(self.0.raw()) })
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_succession_run(
    desk: *mut RawDesk,
    completion: RawCompletion,
) -> u64 {
    let desk = FlowSuccession(Seat::taken(desk, crustacean_succession_drop));
    completion.run(succeed(desk).map_ok(|_| ()))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_relay_run(
    desk: *mut RawDesk,
    completion: RawCompletion,
) -> u64 {
    let desk = FlowRelay(Seat::taken(desk, crustacean_relay_drop));
    completion.run(relay(desk).map_ok(|_| ()))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_enquiry_run(
    desk: *mut RawDesk,
    completion: RawCompletion,
) -> u64 {
    let desk = FlowEnquiry(Seat::taken(desk, crustacean_enquiry_drop));
    completion.run(enquire(desk))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_proxies_acquaintance(
    proxies: Items<[u64; 2]>,
    known: Items<[u64; 2]>,
    most: usize,
) -> Acquaintance {
    unsafe { Acquaintance::with(proxies.as_slice(), known.as_slice(), most) }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_connection_written(
    key: Items<u8>,
    coordinators: Items<Items<u8>>,
    collector: Collector<Items<u8>>,
) {
    let coordinators: Vec<&[u8]> = unsafe { coordinators.as_slice() }
        .iter()
        .map(|coordinator| unsafe { coordinator.as_slice() })
        .collect();
    let text = connection_text(unsafe { key.as_slice() }, &coordinators);
    collector.extend([Items::from(text.as_ref())]);
}

#[repr(C)]
pub struct RawClientVersion {
    client: Items<u8>,
    source: Items<u8>,
    protocol: Items<u8>,
}

impl RawClientVersion {
    unsafe fn version(&self) -> ClientVersion<'_> {
        unsafe {
            ClientVersion {
                client: self.client.as_slice(),
                source: self.source.as_slice(),
                protocol: self.protocol.as_slice(),
            }
        }
    }
}

impl From<ClientVersion<'_>> for RawClientVersion {
    fn from(version: ClientVersion<'_>) -> Self {
        Self {
            client: Items::from(version.client),
            source: Items::from(version.source),
            protocol: Items::from(version.protocol),
        }
    }
}

#[repr(C)]
pub struct RawSurveyedClient {
    issues: Items<Items<u8>>,
    versions: Items<RawClientVersion>,
}

struct Surveyed<'a> {
    issues: Vec<&'a [u8]>,
    versions: Vec<ClientVersion<'a>>,
}

impl<'a> From<&'a RawSurveyedClient> for Surveyed<'a> {
    fn from(raw: &'a RawSurveyedClient) -> Self {
        let (issues, versions) = unsafe { (raw.issues.as_slice(), raw.versions.as_slice()) };
        Self {
            issues: issues
                .iter()
                .map(|issue| unsafe { issue.as_slice() })
                .collect(),
            versions: versions
                .iter()
                .map(|version| unsafe { version.version() })
                .collect(),
        }
    }
}

#[derive(Clone, Copy)]
#[repr(i32)]
pub enum RawTopic {
    Issue,
    Supported,
    NewestProtocol,
}

#[repr(C)]
pub struct RawSamples {
    topic: RawTopic,
    count: i32,
    text: Items<u8>,
    version: RawClientVersion,
    members: Items<usize>,
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_clients_surveyed(
    clients: Items<RawSurveyedClient>,
    most: usize,
    collector: Collector<RawSamples>,
) -> i32 {
    let clients: Vec<Surveyed<'_>> = unsafe { clients.as_slice() }
        .iter()
        .map(Surveyed::from)
        .collect();
    let census = Census::of(
        clients.iter().map(|client| Client {
            issues: &client.issues,
            versions: &client.versions,
        }),
        most,
    );
    collector.extend(census.topics.iter().map(|(topic, samples)| {
        let (kind, text, version) = match *topic {
            Topic::Issue(text) => (RawTopic::Issue, text, ClientVersion::UNKNOWN),
            Topic::Supported(version) => (RawTopic::Supported, &b""[..], version),
            Topic::NewestProtocol(text) => (RawTopic::NewestProtocol, text, ClientVersion::UNKNOWN),
        };
        RawSamples {
            topic: kind,
            count: samples.count,
            text: Items::from(text),
            version: version.into(),
            members: Items::from(samples.members.as_slice()),
        }
    }));
    census.clients
}
