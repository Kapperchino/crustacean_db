use std::rc::Rc;

use crustacean_backup::uid::Uid as OfficialId;
use crustacean_blob::{evaluation::Stamp, lineage::GranuleId};
use crustacean_core::{address::Address, tuple::printable};
use crustacean_granules::{
    manager::world::{Candidate, Keeping, Order, Peer, Residence, Statuses},
    worker::world::{
        After, Assigning, Assignment, Encryption, FlushRequest, Held, Notice, Pace, Revocation,
        Status,
    },
};
use crustacean_native_network::{
    service::{Interface, Remote},
    station::NativeNetwork,
    streaming::Streaming,
};
use crustacean_runtime::{
    host::{Host, Operation},
    priority::Priority,
};
use crustacean_wire::{
    address::RequestStream,
    domain::Flag,
    interface::{
        blob_worker::{
            AssignBlobRangeRequest, AssignmentKind, BlobWorkerInterface, FlushGranuleRequest,
            GranuleAssignment, GranuleAssignmentsRequest, GranuleStatusReply,
            GranuleStatusStreamRequest, HaltBlobWorkerRequest, RevokeBlobRangeRequest,
        },
        common::LocalityEntry,
        recruitment::InitializeBlobWorkerRequest,
        settings::{EncryptionKind, EncryptionMode, StoreKind, StoreType},
        worker::WorkerInterface,
    },
    reply::{ReplyPromise, Request},
    uid::Uid,
};
use futures::{
    FutureExt, TryFutureExt,
    future::{Either, select},
};

use crate::insistence::{insist, unless_gone, until_failed};

const PATIENCE: f64 = 10.0;

pub fn official(Uid { first, second }: Uid) -> OfficialId {
    OfficialId([first, second])
}

pub fn wire(OfficialId([first, second]): OfficialId) -> Uid {
    Uid { first, second }
}

fn flag(is_raised: bool) -> Flag {
    match is_raised {
        true => Flag::On,
        false => Flag::Off,
    }
}

pub struct NativeStatuses(Rc<Streaming<GranuleStatusReply>>);

fn status(reply: GranuleStatusReply) -> Status {
    let is_raised = |flag: Flag| flag == Flag::On;
    let notice = match (
        is_raised(reply.merge_candidate),
        is_raised(reply.initial_split_too_big),
        is_raised(reply.write_hot_split),
    ) {
        (true, _, _) => Notice::Mergeable,
        (_, true, _) => Notice::TooBig,
        (_, _, true) => Notice::Split(Pace::WriteHot),
        _ => Notice::Split(Pace::Usual),
    };
    Status {
        range: reply.range,
        granule: GranuleId([reply.granule.first, reply.granule.second]),
        notice,
        continued: Stamp {
            epoch: reply.continue_epoch,
            seqno: reply.continue_sequence,
        },
        original: Stamp {
            epoch: reply.original_epoch,
            seqno: reply.original_sequence,
        },
        since: reply.start_version,
        blocked: reply.blocked_version,
        proposed_split: reply.proposed_split_key,
    }
}

impl Statuses for NativeStatuses {
    fn next(&self) -> Operation<Status> {
        let statuses = self.0.clone();
        async move { statuses.next().await.map(status) }.boxed_local()
    }
}

struct Contact {
    network: NativeNetwork,
    interface: BlobWorkerInterface,
}

#[derive(Clone)]
pub struct NativePeer(Rc<Contact>);

impl NativePeer {
    pub fn new(network: &NativeNetwork, interface: BlobWorkerInterface) -> Self {
        Self(Rc::new(Contact {
            network: network.clone(),
            interface,
        }))
    }

    pub fn interface(&self) -> &BlobWorkerInterface {
        &self.0.interface
    }

    fn told<Q: Request + 'static>(
        &self,
        door: &RequestStream,
        request: impl Fn(ReplyPromise<Q::Reply>) -> Q + 'static,
    ) -> Operation<Q::Reply>
    where
        Q::Reply: Clone + 'static,
    {
        let network = self.0.network.clone();
        let place = network.station().place(door);
        insist(network, place, request).boxed_local()
    }
}

fn held(assignment: &GranuleAssignment) -> Held {
    Held {
        range: assignment.range.clone(),
        stamp: Stamp {
            epoch: assignment.epoch,
            seqno: assignment.sequence,
        },
    }
}

impl Peer for NativePeer {
    type Statuses = NativeStatuses;

    fn id(&self) -> OfficialId {
        official(self.0.interface.id)
    }

    fn home(&self) -> Address {
        let stream = &self.0.interface.wait_failure;
        self.0.network.station().place(stream).contact.stable()
    }

    fn address(&self) -> Address {
        let stream = &self.0.interface.wait_failure;
        self.0.network.station().place(stream).contact.primary
    }

    fn failure(&self) -> Operation<()> {
        let network = self.0.network.clone();
        let place = network.station().place(&self.0.interface.wait_failure);
        until_failed(network, place, PATIENCE).boxed_local()
    }

    fn assign(&self, assignment: &Assignment) -> Operation<()> {
        let (range, stamp) = (assignment.range.clone(), assignment.stamp);
        let kind = match assignment.assigning {
            Assigning::Normal => AssignmentKind::Normal,
            Assigning::Continue => AssignmentKind::Continue,
        };
        let door = self.0.interface.assign_range();
        let told = self.told(&door, move |reply| AssignBlobRangeRequest {
            range: range.clone(),
            manager_epoch: stamp.epoch,
            manager_sequence: stamp.seqno,
            kind,
            reply,
        });
        told.map_ok(drop).boxed_local()
    }

    fn revoke(&self, revocation: &Revocation, keeping: Keeping) -> Operation<()> {
        let (range, stamp) = (revocation.range.clone(), revocation.stamp);
        let door = self.0.interface.revoke_range();
        let told = self.told(&door, move |reply| RevokeBlobRangeRequest {
            range: range.clone(),
            manager_epoch: stamp.epoch,
            manager_sequence: stamp.seqno,
            dispose: flag(keeping == Keeping::Disposed),
            reply,
        });
        told.map_ok(drop).boxed_local()
    }

    fn halt(&self, epoch: i64, by: OfficialId) -> Operation<()> {
        let told = self.told(&self.0.interface.halt(), move |reply| {
            HaltBlobWorkerRequest {
                manager_epoch: epoch,
                requester: wire(by),
                reply,
            }
        });
        told.map_ok(drop).boxed_local()
    }

    fn follow(&self, epoch: i64) -> NativeStatuses {
        let network = &self.0.network;
        let place = network
            .station()
            .place(&self.0.interface.stream_granule_status());
        let interface = Rc::new(Interface::at(network, place));
        let request = |reply| GranuleStatusStreamRequest {
            manager_epoch: epoch,
            reply,
        };
        NativeStatuses(Rc::new(Streaming::open(&interface, 0, request)))
    }

    fn holdings(&self, epoch: i64) -> Operation<Option<Vec<Held>>> {
        let door = self.0.interface.get_granule_assignments();
        let asked = self.told(&door, move |reply| GranuleAssignmentsRequest {
            manager_epoch: epoch,
            reply,
        });
        let host = self.0.network.station().clone();
        async move {
            let late = host.pause(PATIENCE, Priority::DEFAULT_DELAY).boxed_local();
            let answered = async { unless_gone(asked.await).await }.boxed_local();
            match select(answered, late).await {
                Either::Left((reply, _)) => {
                    let assignments = reply?.assignments;
                    Ok(Some(assignments.iter().map(held).collect()))
                }
                Either::Right((passed, _)) => passed.map(|()| None),
            }
        }
        .boxed_local()
    }

    fn flush(&self, request: &FlushRequest) -> Operation<()> {
        let request = request.clone();
        let network = self.0.network.clone();
        let place = network.station().place(&self.0.interface.flush_granule());
        async move {
            let remote: Remote<FlushGranuleRequest> = Remote::at(&network, place);
            let flushed = remote.ask(|reply| FlushGranuleRequest {
                manager_epoch: request.epoch,
                range: request.range,
                flush_version: request.version,
                compact_after: flag(request.after == After::Compaction),
                reply,
            });
            flushed.await.map(drop)
        }
        .boxed_local()
    }
}

struct Applicant {
    network: NativeNetwork,
    worker: WorkerInterface,
}

#[derive(Clone)]
pub struct NativeCandidate(Rc<Applicant>);

impl NativeCandidate {
    pub fn new(network: &NativeNetwork, worker: WorkerInterface) -> Self {
        Self(Rc::new(Applicant {
            network: network.clone(),
            worker,
        }))
    }
}

fn described(places: &[LocalityEntry]) -> String {
    let described = places.iter().rev().map(|LocalityEntry { key, value }| {
        let value = value.as_ref();
        let value = value.map_or_else(|| "[unset]".to_owned(), |value| printable(value));
        format!("{}={value}", printable(key))
    });
    described.collect::<Vec<_>>().join(" ")
}

fn mode(encryption: Encryption) -> EncryptionMode {
    EncryptionMode {
        kind: match encryption {
            Encryption::Disabled => EncryptionKind::Disabled,
            Encryption::DomainAware => EncryptionKind::DomainAware,
            Encryption::ClusterAware => EncryptionKind::ClusterAware,
        },
    }
}

impl Candidate for NativeCandidate {
    type Peer = NativePeer;

    fn residence(&self) -> Residence {
        let Applicant { network, worker } = &*self.0;
        let contact = network.station().place(&worker.log).contact;
        Residence {
            worker: official(worker.log.endpoint.token),
            locality: described(&worker.locality.entries),
            home: contact.stable(),
            address: contact.primary,
        }
    }

    fn employ(&self, order: Order) -> Operation<NativePeer> {
        let network = self.0.network.clone();
        let place = network.station().place(&self.0.worker.blob_worker);
        async move {
            let remote: Remote<InitializeBlobWorkerRequest> = Remote::at(&network, place);
            let hired = remote.ask(|reply| InitializeBlobWorkerRequest {
                id: wire(order.request),
                interface: wire(order.worker),
                store_type: StoreType {
                    kind: StoreKind::SsdRedwoodV1,
                },
                reply,
                encryption: mode(order.encryption),
            });
            let interface = hired.await?.interface;
            Ok(NativePeer::new(&network, interface))
        }
        .boxed_local()
    }
}
