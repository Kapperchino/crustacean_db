use std::rc::Rc;

use crustacean_granules::{
    manager::world::{Call, Safety},
    worker::world::Answer,
};
use crustacean_management::exclusion::Exclusion;
use crustacean_native_network::{
    service::{Asked, Caller, Inbox},
    socket,
    station::NativeNetwork,
};
use crustacean_runtime::{fault::Fault, host::Operation, priority::Priority};
use crustacean_wire::{
    domain::Flag,
    interface::{
        blob_manager::{
            BlobManagerBlockedReply, BlobManagerBlockedRequest, BlobManagerExclusionSafetyReply,
            BlobManagerExclusionSafetyRequest, HaltBlobGranulesRequest, HaltBlobManagerRequest,
        },
        common::Void,
    },
    reply::ReplyPromise,
    uid::Uid,
};
use futures::{FutureExt, future::select_all};

use super::{NativeBlobManager, peers::official};

pub struct Done(Caller<Void>);
pub struct Judged(Caller<BlobManagerExclusionSafetyReply>);
pub struct Counted(Caller<BlobManagerBlockedReply>);

impl Answer<()> for Done {
    fn send(self, _outcome: Result<(), Fault>) {
        self.0.answer(Ok(Void {}));
    }
}

impl Answer<Safety> for Judged {
    fn send(self, outcome: Result<Safety, Fault>) {
        let safe = match outcome {
            Ok(Safety::Safe) => Flag::On,
            _ => Flag::Off,
        };
        self.0.answer(Ok(BlobManagerExclusionSafetyReply { safe }));
    }
}

impl Answer<i64> for Counted {
    fn send(self, outcome: Result<i64, Fault>) {
        let assignments = outcome.unwrap_or_default();
        self.0.answer(Ok(BlobManagerBlockedReply { assignments }));
    }
}

type Told = Call<NativeBlobManager>;

fn halt(asked: Asked<HaltBlobManagerRequest>) -> Told {
    Call::Halt(official(asked.request.requester), Done(asked.caller))
}

fn halt_granules(asked: Asked<HaltBlobGranulesRequest>) -> Told {
    Call::HaltGranules(official(asked.request.requester), Done(asked.caller))
}

fn judge(asked: Asked<BlobManagerExclusionSafetyRequest>) -> Told {
    let places = asked.request.exclusions.iter();
    let places = places.map(|place| Exclusion {
        ip: socket::wire::ip(&place.ip),
        port: place.port as u16,
    });
    Call::Exclude(places.collect(), Judged(asked.caller))
}

fn count(asked: Asked<BlobManagerBlockedRequest>) -> Told {
    Call::CountBlocked(Counted(asked.caller))
}

struct Inboxes {
    halts: Inbox<HaltBlobManagerRequest>,
    granule_halts: Inbox<HaltBlobGranulesRequest>,
    exclusions: Inbox<BlobManagerExclusionSafetyRequest>,
    counts: Inbox<BlobManagerBlockedRequest>,
}

impl Inboxes {
    async fn next(self: Rc<Self>) -> Result<Told, Fault> {
        let calls = [
            async { self.halts.next().await.map(halt) }.boxed_local(),
            async { self.granule_halts.next().await.map(halt_granules) }.boxed_local(),
            async { self.exclusions.next().await.map(judge) }.boxed_local(),
            async { self.counts.next().await.map(count) }.boxed_local(),
        ];
        select_all(calls).await.0
    }
}

#[derive(Clone)]
pub struct Calls(Rc<Inboxes>);

impl Calls {
    pub fn next(&self) -> Operation<Told> {
        self.0.clone().next().boxed_local()
    }
}

pub struct Tokens {
    pub failure: Uid,
    pub halt: Uid,
    pub halt_granules: Uid,
    pub exclusions: Uid,
    pub counts: Uid,
}

pub struct Reception {
    pub tokens: Tokens,
    pub failure: Inbox<ReplyPromise<Void>>,
    pub calls: Calls,
}

impl Reception {
    pub fn open(network: &NativeNetwork) -> Self {
        let usual = Priority::DEFAULT_ENDPOINT;
        let failure = Inbox::open(network, usual);
        let halts = Inbox::open(network, usual);
        let granule_halts = Inbox::open(network, usual);
        let exclusions = Inbox::open(network, usual);
        let counts = Inbox::open(network, usual);
        Self {
            tokens: Tokens {
                failure: failure.token(),
                halt: halts.token(),
                halt_granules: granule_halts.token(),
                exclusions: exclusions.token(),
                counts: counts.token(),
            },
            failure,
            calls: Calls(Rc::new(Inboxes {
                halts,
                granule_halts,
                exclusions,
                counts,
            })),
        }
    }
}
