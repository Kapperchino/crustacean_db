use bytes::Bytes;
use crustacean_coordination::{
    ask::{Ask, Reply},
    chamber::Call,
    election::{Candidacy, ElectionRequest, Forward, Inquiry, Lookup, Pulse, Visit},
    register::Snapshot,
    registry::{ReadRegister, RegisterRequest, WriteRegister},
};
use crustacean_native_network::{
    cluster::Cluster,
    service::{Asked, Caller, Inbox},
    station::NativeNetwork,
};
use crustacean_runtime::{fault::Fault, priority::Priority};
use crustacean_wire::{
    address::NetworkAddress,
    domain::Flag,
    identity::Identified,
    interface::{
        common::Void,
        coordination::{
            CandidacyRequest, DescriptorMutableReply, DescriptorMutableRequest,
            ElectionResultRequest, ForwardRequest, GetLeaderRequest, HeartbeatReply,
            HeartbeatRequest, Hostname, OpenDatabaseRequest, RegisterReadRequest,
            RegisterWriteRequest,
        },
    },
    reply::Request,
    uid::Uid,
    value::Value,
};
use futures::{
    Stream, StreamExt,
    stream::{LocalBoxStream, select_all, unfold},
};

use crate::{
    audience::NativeVisitor,
    office::NativeOffice,
    translation::{code, generation, identity, leader, nomination, register, unique},
};

const NOMINEE: u64 = 3;
const VISIT: u64 = 4;
pub const CANDIDACY: u64 = 5;
const ELECTION: u64 = 6;
pub const HEARTBEAT: u64 = 7;
pub const FORWARD: u64 = 8;
pub const REGISTER_READ: u64 = 9;
pub const REGISTER_WRITE: u64 = 11;
const MUTABILITY: u64 = 12;

pub type Calls<T> = LocalBoxStream<'static, Result<T, Fault>>;
type OfficeCall = Call<NativeOffice>;

pub fn door<Q: Request + 'static, T: 'static>(
    network: &NativeNetwork,
    token: u64,
    translate: impl Fn(Asked<Q>) -> T + 'static,
) -> Result<Calls<T>, Fault> {
    let inbox = Inbox::well_known(network, Uid::well_known(token), Priority::COORDINATION)?;
    Ok(arrivals(inbox, translate))
}

pub fn arrivals<Q: Request + 'static, T: 'static>(
    inbox: Inbox<Q>,
    translate: impl Fn(Asked<Q>) -> T + 'static,
) -> Calls<T> {
    let asked = unfold(inbox, |inbox| async move {
        let asked = inbox.next().await;
        Some((asked, inbox))
    });
    asked.map(move |asked| asked.map(&translate)).boxed_local()
}

pub fn reply<A: 'static, T: Identified + Value + 'static>(
    caller: Caller<T>,
    translate: impl FnOnce(A) -> T + 'static,
) -> Reply<A> {
    Reply::new(move |outcome: Result<A, Fault>| {
        caller.answer(outcome.map(translate).map_err(code));
    })
}

fn heartbeat(is_leader: bool) -> HeartbeatReply {
    HeartbeatReply {
        is_leader: match is_leader {
            true => Flag::On,
            false => Flag::Off,
        },
    }
}

fn mutability(is_mutable: bool) -> DescriptorMutableReply {
    DescriptorMutableReply {
        mutable: match is_mutable {
            true => Flag::On,
            false => Flag::Off,
        },
    }
}

fn contacts(key: &Bytes, places: Vec<NetworkAddress>, names: Vec<Hostname>) -> Cluster {
    Cluster::heard(String::from_utf8_lossy(key).into_owned(), places, names)
}

fn visit(Asked { request, caller }: Asked<OpenDatabaseRequest>) -> OfficeCall {
    Call::Election(ElectionRequest::Visit(Visit {
        lookup: Lookup {
            key: request.cluster_key.clone(),
            known: identity(request.known_client_info),
        },
        contacts: contacts(
            &request.cluster_key,
            request.coordinators,
            request.hostnames,
        ),
        visitor: NativeVisitor { caller },
    }))
}

fn inquire(Asked { request, caller }: Asked<ElectionResultRequest>) -> OfficeCall {
    Call::Election(ElectionRequest::Inquiry(Inquiry {
        lookup: Lookup {
            key: request.key.clone(),
            known: identity(request.known_leader),
        },
        contacts: contacts(&request.key, request.coordinators, request.hostnames),
        reply: reply(caller, nomination),
    }))
}

fn nominee(Asked { request, caller }: Asked<GetLeaderRequest>) -> OfficeCall {
    Call::Election(ElectionRequest::Nominee(Ask {
        question: Lookup {
            key: request.key,
            known: identity(request.known_leader),
        },
        reply: reply(caller, nomination),
    }))
}

fn stand(Asked { request, caller }: Asked<CandidacyRequest>) -> OfficeCall {
    Call::Election(ElectionRequest::Candidacy(Ask {
        question: Candidacy {
            key: request.key,
            candidate: leader(request.candidate),
            known: identity(request.known_leader),
            previous: identity(request.previous),
        },
        reply: reply(caller, nomination),
    }))
}

fn beat(Asked { request, caller }: Asked<HeartbeatRequest>) -> OfficeCall {
    Call::Election(ElectionRequest::Pulse(Ask {
        question: Pulse {
            key: request.key,
            leader: leader(request.leader),
            previous: identity(request.previous),
        },
        reply: reply(caller, heartbeat),
    }))
}

fn forward(Asked { request, caller }: Asked<ForwardRequest>) -> OfficeCall {
    Call::Election(ElectionRequest::Forward(Ask {
        question: Forward {
            key: request.key,
            connection: request.connection,
        },
        reply: reply(caller, |()| Void {}),
    }))
}

pub fn office_calls(
    network: &NativeNetwork,
) -> Result<impl Stream<Item = Result<OfficeCall, Fault>> + Unpin + use<>, Fault> {
    let mutable = |Asked { caller, .. }: Asked<DescriptorMutableRequest>| {
        Call::Mutability(reply(caller, mutability))
    };
    Ok(select_all([
        door(network, MUTABILITY, mutable)?,
        door(network, VISIT, visit)?,
        door(network, ELECTION, inquire)?,
        door(network, NOMINEE, nominee)?,
        door(network, CANDIDACY, stand)?,
        door(network, HEARTBEAT, beat)?,
        door(network, FORWARD, forward)?,
    ]))
}

fn sender<T: Identified + Value>(caller: &Caller<T>) -> Bytes {
    let place = caller.place();
    let sender = place.map(|place| place.contact.primary.to_string());
    sender.unwrap_or_default().into()
}

pub fn register_calls(
    network: &NativeNetwork,
) -> Result<impl Stream<Item = Result<RegisterRequest, Fault>> + Unpin + use<>, Fault> {
    let read = |Asked { request, caller }: Asked<RegisterReadRequest>| {
        RegisterRequest::Read(Ask {
            question: ReadRegister {
                key: request.key,
                generation: generation(request.generation),
                sender: sender(&caller),
            },
            reply: reply(caller, |Snapshot(found)| register(found)),
        })
    };
    let write = |Asked { request, caller }: Asked<RegisterWriteRequest>| {
        RegisterRequest::Write(Ask {
            question: WriteRegister {
                key: request.row.key,
                value: request.row.value,
                generation: generation(request.generation),
                sender: sender(&caller),
            },
            reply: reply(caller, unique),
        })
    };
    Ok(select_all([
        door(network, REGISTER_READ, read)?,
        door(network, REGISTER_WRITE, write)?,
    ]))
}
