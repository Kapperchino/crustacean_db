use std::rc::Rc;

use crustacean_encryption::{
    inquiry::{Halt, Health, Inquiry, KeyRing, ProxyRequest, Reach, Reply, UniqueId},
    key::{DatedKey, DomainId, KeyAddress, KeyId},
    metadata::Metadata,
    proxy::Duty,
};
use crustacean_native_network::{
    service::{Asked, Inbox, Vacancy},
    station::NativeNetwork,
};
use crustacean_runtime::{fault::Fault, host::Operation, priority::Priority};
use crustacean_wire::{
    domain::Flag,
    interface::{
        common::Void,
        encryption::{
            BaseCipherDetails, BaseCipherKeysByIdsReply, BaseCipherKeysByIdsRequest,
            BlobMetadataDetails, HaltEncryptKeyProxyRequest, KeyManagementHealth,
            KeyManagementHealthRequest, LatestBaseCipherKeysReply, LatestBaseCipherKeysRequest,
            LatestBlobMetadataReply, LatestBlobMetadataRequest,
        },
    },
    reply::ReplyPromise,
    uid::Uid,
};
use futures::{FutureExt, future::select_all};

use crate::voice::Voice;

struct Inboxes {
    _unserved_failure: Inbox<ReplyPromise<Void>>,
    halts: Inbox<HaltEncryptKeyProxyRequest>,
    known: Inbox<BaseCipherKeysByIdsRequest>,
    latest: Inbox<LatestBaseCipherKeysRequest>,
    metadata: Inbox<LatestBlobMetadataRequest>,
    health: Inbox<KeyManagementHealthRequest>,
}

pub struct Counter {
    pub voice: Voice,
    pub duty: Duty,
    pub first: Uid,
    inboxes: Rc<Inboxes>,
}

fn trace(id: Option<Uid>) -> Option<UniqueId> {
    id.map(|id| UniqueId([id.first, id.second]))
}

fn details(dated: DatedKey) -> BaseCipherDetails {
    let DatedKey { key, validity } = dated;
    BaseCipherDetails {
        domain: key.address.domain.0,
        id: key.address.key.0,
        key: key.secret,
        check_value: key.check.0,
        refresh_at: validity.refresh_at,
        expire_at: validity.expire_at,
    }
}

fn described(metadata: Metadata) -> BlobMetadataDetails {
    BlobMetadataDetails {
        domain: metadata.domain.0,
        base: metadata.base,
        partitions: metadata.partitions,
        refresh_at: metadata.refresh_at,
        expire_at: metadata.expire_at,
    }
}

fn known(asked: Asked<BaseCipherKeysByIdsRequest>) -> ProxyRequest {
    let Asked { request, caller } = asked;
    let wanted = request.ciphers.iter().map(|cipher| KeyAddress {
        domain: DomainId(cipher.domain),
        key: KeyId(cipher.id),
    });
    ProxyRequest::KnownKeys(Inquiry {
        wanted: wanted.collect(),
        trace: trace(request.debug_id),
        reply: Reply::through(move |outcome: Result<KeyRing, Fault>| {
            let error = outcome.as_ref().err().map(|fault| fault.code);
            let ring = outcome.ok();
            caller.answer(Ok(BaseCipherKeysByIdsReply {
                hits: ring.as_ref().map_or(0, |ring| ring.hits as i32),
                keys: ring.map_or_else(Vec::new, |ring| {
                    ring.keys.into_iter().map(details).collect()
                }),
                error,
            }));
        }),
    })
}

fn latest(asked: Asked<LatestBaseCipherKeysRequest>) -> ProxyRequest {
    let Asked { request, caller } = asked;
    ProxyRequest::LatestKeys(Inquiry {
        wanted: request.domains.iter().copied().map(DomainId).collect(),
        trace: trace(request.debug_id),
        reply: Reply::through(move |outcome: Result<KeyRing, Fault>| {
            let error = outcome.as_ref().err().map(|fault| fault.code);
            let ring = outcome.ok();
            caller.answer(Ok(LatestBaseCipherKeysReply {
                hits: ring.as_ref().map_or(0, |ring| ring.hits as i32),
                keys: ring.map_or_else(Vec::new, |ring| {
                    ring.keys.into_iter().map(details).collect()
                }),
                error,
            }));
        }),
    })
}

fn metadata(asked: Asked<LatestBlobMetadataRequest>) -> ProxyRequest {
    let Asked { request, caller } = asked;
    ProxyRequest::Metadata(Inquiry {
        wanted: request.domains.iter().copied().map(DomainId).collect(),
        trace: trace(request.debug_id),
        reply: Reply::through(move |outcome: Result<Vec<Metadata>, Fault>| {
            let found = outcome.map(|found| LatestBlobMetadataReply {
                details: found.into_iter().map(described).collect(),
            });
            caller.answer(found.map_err(|fault| fault.code));
        }),
    })
}

fn halt(asked: Asked<HaltEncryptKeyProxyRequest>) -> ProxyRequest {
    let Asked { request, caller } = asked;
    ProxyRequest::Halt(Halt {
        requester: UniqueId([request.requester.first, request.requester.second]),
        reply: Reply::through(move |outcome: Result<(), Fault>| {
            caller.answer(outcome.map(|()| Void {}).map_err(|fault| fault.code));
        }),
    })
}

fn flag(reach: Reach) -> Flag {
    match reach {
        Reach::Connected => Flag::On,
        Reach::Unreachable => Flag::Off,
    }
}

fn health(asked: Asked<KeyManagementHealthRequest>) -> ProxyRequest {
    let caller = asked.caller;
    ProxyRequest::Health(Reply::through(move |outcome: Result<Health, Fault>| {
        let told = outcome.map(|health| KeyManagementHealth {
            can_connect_to_service: flag(health.kms),
            can_connect_to_proxy: flag(health.proxy),
            last_updated: health.updated,
        });
        caller.answer(told.map_err(|fault| fault.code));
    }))
}

impl Inboxes {
    async fn next(self: Rc<Self>) -> Result<ProxyRequest, Fault> {
        let asked = [
            async { self.known.next().await.map(known) }.boxed_local(),
            async { self.latest.next().await.map(latest) }.boxed_local(),
            async { self.metadata.next().await.map(metadata) }.boxed_local(),
            async { self.halts.next().await.map(halt) }.boxed_local(),
            async { self.health.next().await.map(health) }.boxed_local(),
        ];
        let (request, ..) = select_all(asked).await;
        request
    }
}

impl Counter {
    pub fn open(voice: Voice, network: &NativeNetwork, duty: Duty) -> Self {
        let usual = Priority::DEFAULT_ENDPOINT;
        let failure = Vacancy::new(network, usual);
        let halts = Vacancy::new(network, usual);
        let known = Vacancy::new(network, usual);
        let latest = Vacancy::new(network, usual);
        let metadata = Vacancy::new(network, usual);
        let health = Vacancy::new(network, usual);
        let first = network.insert_adjacent(&[
            failure.stream,
            halts.stream,
            known.stream,
            latest.stream,
            metadata.stream,
            health.stream,
        ])[0];
        Self {
            duty,
            inboxes: Rc::new(Inboxes {
                _unserved_failure: failure.at(first),
                halts: halts.at(first.adjusted(1)),
                known: known.at(first.adjusted(2)),
                latest: latest.at(first.adjusted(3)),
                metadata: metadata.at(first.adjusted(4)),
                health: health.at(first.adjusted(5)),
            }),
            first,
            voice,
        }
    }

    pub fn next(&self) -> Operation<ProxyRequest> {
        self.inboxes.clone().next().boxed_local()
    }
}
