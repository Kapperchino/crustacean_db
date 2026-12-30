use std::rc::Rc;

use bytes::Bytes;
use crustacean_configuration::{
    archive::Enrolment,
    dialect::Dialect,
    enrolment::{BroadcastRequest, Readiness, Registration},
    follower::{Contents, FollowerRequest, Quorum, Rollforward, Snapshot, Standing, Wanted},
    generation::Generation,
    key::ConfigKey,
    mutation::{Annotation, Change, Changes, Knob, Mutation, Versioned},
    node::Node,
    station::{Station, Tally},
    transactions::{ClassListing, Commit, Lookup, Opening, Session, TransactionRequest},
};
use crustacean_coordination::ask::Ask;
use crustacean_core::error::ErrorCode;
use crustacean_native_network::{
    service::{Asked, Inbox},
    station::{Native, NativeNetwork},
};
use crustacean_runtime::{fault::Fault, priority::Priority};
use crustacean_transport::station::Station as Transport;
use crustacean_wire::{
    address::RequestStream,
    domain::Flag,
    interface::{common::Void, configuration as wire},
    uid::Uid,
};
use futures::stream::select_all;
use wire::Document;

use crate::{
    requests::{Calls, arrivals, door, reply},
    store::LocalStore,
};

const GENERATION: u64 = 13;
const KNOB: u64 = 14;
const NAMES: u64 = 16;
const COMMIT: u64 = 17;
const CONTENTS: u64 = 18;
const CHANGES: u64 = 19;
const COMPACT: u64 = 20;
const ROLLFORWARD: u64 = 21;
const STANDING: u64 = 22;
const LOCK: u64 = 24;

const UNREADABLE: Fault = Fault::genuine(ErrorCode::SERIALIZATION_FAILED);

pub struct Archive {
    pub host: Native,
    pub store: LocalStore,
}

fn read<T: Document>(document: &Bytes) -> Result<T, Fault> {
    T::read(document).map_err(|_| UNREADABLE)
}

fn knob(stored: &wire::StoredKnob) -> Knob {
    Knob {
        document: stored.document(),
        text: stored.value.to_string().into(),
    }
}

fn stored(knob: &Knob) -> wire::StoredKnob {
    read(&knob.document).unwrap_or(wire::StoredKnob {
        value: wire::KnobValue::Text(knob.document.clone()),
    })
}

fn key(key: wire::KnobKey) -> ConfigKey {
    ConfigKey {
        class: key.class,
        knob: key.knob,
    }
}

fn wire_key(key: &ConfigKey) -> wire::KnobKey {
    wire::KnobKey {
        class: key.class.clone(),
        knob: key.knob.clone(),
    }
}

pub fn mutation(mutation: wire::KnobMutation) -> Mutation {
    Mutation {
        document: mutation.document(),
        change: mutation
            .value
            .as_ref()
            .map_or(Change::Clear, |value| Change::Set(knob(value))),
        key: key(mutation.key),
    }
}

pub fn wire_mutation(mutation: &Mutation) -> wire::KnobMutation {
    wire::KnobMutation {
        key: wire_key(&mutation.key),
        value: match &mutation.change {
            Change::Set(knob) => Some(stored(knob)),
            Change::Clear => None,
        },
    }
}

pub fn changes(
    mutations: Vec<wire::VersionedMutation>,
    annotations: Vec<wire::VersionedAnnotation>,
) -> Changes {
    Changes {
        mutations: mutations
            .into_iter()
            .map(|versioned| Versioned {
                version: versioned.version,
                content: mutation(versioned.mutation),
            })
            .collect(),
        annotations: annotations
            .into_iter()
            .map(|versioned| Versioned {
                version: versioned.version,
                content: annotation(versioned.annotation),
            })
            .collect(),
    }
}

fn annotation(annotation: wire::CommitAnnotation) -> Annotation {
    Annotation {
        timestamp: annotation.timestamp,
        description: annotation.description,
    }
}

pub fn changes_reply(changes: &Changes) -> wire::ChangesReply {
    let annotation = |versioned: &Versioned<Annotation>| wire::VersionedAnnotation {
        version: versioned.version,
        annotation: wire::CommitAnnotation {
            timestamp: versioned.content.timestamp,
            description: versioned.content.description.clone(),
        },
    };
    let mutation = |versioned: &Versioned<Mutation>| wire::VersionedMutation {
        version: versioned.version,
        mutation: wire_mutation(&versioned.content),
    };
    wire::ChangesReply {
        changes: changes.mutations.iter().map(mutation).collect(),
        annotations: changes.annotations.iter().map(annotation).collect(),
    }
}

pub fn entries(Snapshot(snapshot): &Snapshot) -> Vec<wire::SnapshotEntry> {
    let entry = |(key, knob)| wire::SnapshotEntry {
        key: wire_key(key),
        value: stored(knob),
    };
    snapshot.iter().map(entry).collect()
}

pub fn snapshot(entries: Vec<wire::SnapshotEntry>) -> Snapshot {
    let pairs = entries
        .into_iter()
        .map(|entry| (key(entry.key), knob(&entry.value)));
    Snapshot(pairs.collect())
}

fn session(coordinators: u64, generation: wire::ConfigGeneration) -> Session {
    Session {
        coordinators,
        generation: Generation {
            committed: generation.committed,
            live: generation.live,
        },
    }
}

impl Dialect for Archive {
    fn knob(&self, document: Bytes) -> Result<Knob, Fault> {
        let stored: wire::StoredKnob = read(&document)?;
        Ok(Knob {
            text: stored.value.to_string().into(),
            document,
        })
    }
}

impl Station for Archive {
    type Host = Native;
    type Store = LocalStore;

    fn host(&self) -> &Native {
        &self.host
    }

    fn store(&self) -> &LocalStore {
        &self.store
    }

    fn mutation(&self, document: Bytes) -> Result<Mutation, Fault> {
        read(&document).map(mutation)
    }

    fn count(&self, _: Tally) {}
}

fn open(Asked { request, caller }: Asked<wire::GenerationRequest>) -> TransactionRequest {
    TransactionRequest::Open(Ask {
        question: Opening {
            coordinators: request.coordinators,
            seen: request.last_seen,
        },
        reply: reply(caller, |generation: Generation| wire::GenerationReply {
            generation: wire::ConfigGeneration {
                committed: generation.committed,
                live: generation.live,
            },
        }),
    })
}

fn look_up(Asked { request, caller }: Asked<wire::KnobRequest>) -> TransactionRequest {
    TransactionRequest::Get(Ask {
        question: Lookup {
            session: session(request.coordinators, request.generation),
            key: key(request.key),
        },
        reply: reply(caller, |found: Option<Knob>| wire::KnobReply {
            value: found.as_ref().map(stored),
        }),
    })
}

fn list_names(Asked { request, caller }: Asked<wire::KnobNamesRequest>) -> TransactionRequest {
    TransactionRequest::Knobs(Ask {
        question: ClassListing {
            session: session(request.coordinators, request.generation),
            class: request.class,
        },
        reply: reply(caller, |names| wire::KnobNamesReply { names }),
    })
}

fn commit(Asked { request, caller }: Asked<wire::KnobCommitRequest>) -> TransactionRequest {
    TransactionRequest::Commit(Ask {
        question: Commit {
            session: session(request.coordinators, request.generation),
            mutations: request.mutations.into_iter().map(mutation).collect(),
            annotation: annotation(request.annotation),
        },
        reply: reply(caller, |()| Void {}),
    })
}

fn contents(Asked { request, caller }: Asked<wire::SnapshotAndChangesRequest>) -> FollowerRequest {
    FollowerRequest::Contents(Ask {
        question: request.most_recent.0,
        reply: reply(caller, |contents: Contents| {
            let wire::ChangesReply {
                changes,
                annotations,
            } = changes_reply(&contents.changes);
            wire::SnapshotAndChangesReply {
                version: contents.version,
                snapshot: entries(&contents.snapshot),
                changes,
                annotations,
            }
        }),
    })
}

fn list_changes(Asked { request, caller }: Asked<wire::ChangesRequest>) -> FollowerRequest {
    FollowerRequest::Changes(Ask {
        question: Wanted {
            seen: request.last_seen,
            until: request.most_recent,
        },
        reply: reply(caller, |changes: Changes| changes_reply(&changes)),
    })
}

fn roll_forward(Asked { request, caller }: Asked<wire::RollforwardRequest>) -> FollowerRequest {
    FollowerRequest::Rollforward(Ask {
        question: Rollforward {
            rollback: request.rollback,
            known: request.last_known,
            target: request.target,
            changes: changes(request.mutations, request.annotations),
            quorum: match request.special_zero_quorum {
                Flag::On => Quorum::SpecialZero,
                Flag::Off => Quorum::Usual,
            },
        },
        reply: reply(caller, |()| Void {}),
    })
}

fn stand(Asked { caller, .. }: Asked<wire::CommittedVersionRequest>) -> FollowerRequest {
    FollowerRequest::Standing(Ask {
        question: (),
        reply: reply(caller, |standing: Standing| wire::CommittedVersionReply {
            registered: Flag::from(standing.enrolment == Enrolment::Registered),
            last_compacted: standing.compacted,
            last_live: standing.generation.live,
            last_committed: standing.generation.committed,
        }),
    })
}

fn lock(Asked { request, caller }: Asked<wire::LockRequest>) -> FollowerRequest {
    FollowerRequest::Lock(Ask {
        question: request.coordinators,
        reply: reply(caller, |()| Void {}),
    })
}

fn compact(Asked { request, caller }: Asked<wire::CompactRequest>) -> Ask<i64, ()> {
    Ask {
        question: request.version.0,
        reply: reply(caller, |()| Void {}),
    }
}

fn register(Asked { caller, .. }: Asked<wire::RegisteredRequest>) -> BroadcastRequest {
    BroadcastRequest::Registered(Ask {
        question: (),
        reply: reply(caller, |registration: Registration| wire::RegisteredReply {
            registered: Flag::from(registration.enrolment == Enrolment::Registered),
            last_seen: registration.seen,
        }),
    })
}

fn ready(Asked { request, caller }: Asked<wire::ReadyRequest>) -> BroadcastRequest {
    BroadcastRequest::Ready(Ask {
        question: Readiness {
            coordinators: request.coordinators,
            snapshot: snapshot(request.snapshot),
            version: request.snapshot_version,
            live: request.live_version,
        },
        reply: reply(caller, |()| wire::ReadyReply {}),
    })
}

pub struct Broadcasts {
    pub interface: wire::BroadcastInterface,
    registered: Inbox<wire::RegisteredRequest>,
    ready: Inbox<wire::ReadyRequest>,
    snapshots: Inbox<wire::KnobSnapshotRequest>,
    changes: Inbox<wire::KnobChangesRequest>,
}

impl Broadcasts {
    pub fn open(network: &NativeNetwork, stream: impl Fn(Uid) -> RequestStream) -> Self {
        let priority = Priority::DEFAULT_ENDPOINT;
        let (registered, ready) = (
            Inbox::open(network, priority),
            Inbox::open(network, priority),
        );
        let (snapshots, changes) = (
            Inbox::open(network, priority),
            Inbox::open(network, priority),
        );
        Self {
            interface: wire::BroadcastInterface {
                id: network.station().random_id(),
                snapshot: stream(snapshots.token()),
                changes: stream(changes.token()),
                registered: stream(registered.token()),
                ready: stream(ready.token()),
            },
            registered,
            ready,
            snapshots,
            changes,
        }
    }
}

async fn acknowledge_snapshots(inbox: Inbox<wire::KnobSnapshotRequest>) -> Result<(), Fault> {
    loop {
        let asked = inbox.next().await?;
        asked.caller.answer(Ok(wire::KnobSnapshotReply {}));
    }
}

async fn acknowledge_changes(inbox: Inbox<wire::KnobChangesRequest>) -> Result<(), Fault> {
    loop {
        let asked = inbox.next().await?;
        asked.caller.answer(Ok(wire::KnobChangesReply {}));
    }
}

pub async fn serve(
    network: NativeNetwork,
    store: LocalStore,
    broadcasts: Broadcasts,
) -> Result<(), Fault> {
    let node = Node::new(Archive {
        host: network.station().clone(),
        store,
    });
    let Broadcasts {
        registered,
        ready: readied,
        snapshots,
        changes,
        ..
    } = broadcasts;
    let network = &network;
    let transactions: [Calls<TransactionRequest>; 4] = [
        door(network, GENERATION, open)?,
        door(network, KNOB, look_up)?,
        door(network, COMMIT, commit)?,
        door(network, NAMES, list_names)?,
    ];
    let follows: [Calls<FollowerRequest>; 5] = [
        door(network, CONTENTS, contents)?,
        door(network, CHANGES, list_changes)?,
        door(network, ROLLFORWARD, roll_forward)?,
        door(network, STANDING, stand)?,
        door(network, LOCK, lock)?,
    ];
    let compactions: Calls<Ask<i64, ()>> = door(network, COMPACT, compact)?;
    let admissions = select_all([arrivals(registered, register), arrivals(readied, ready)]);
    let serving = Rc::clone(&node).serve(
        admissions,
        select_all(transactions),
        select_all(follows),
        compactions,
    );
    futures::try_join!(
        serving,
        acknowledge_snapshots(snapshots),
        acknowledge_changes(changes),
    )
    .map(drop)
}
