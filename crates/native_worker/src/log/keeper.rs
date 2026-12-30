use std::fmt::{Display, Formatter};

use bytes::Bytes;
use crustacean_core::{address::Address, tag::Tag};
use crustacean_log_cursor::{
    message::Page,
    network::{
        self, Door, Emptiness, Health, Identity, LogNetwork, LogServer, Request, Signal, Stream,
        Turn,
    },
    reader::{Known, Reply, Spill},
};
use crustacean_log_system::{
    history::Uid as LogId,
    pops::{Goal, Log},
};
use crustacean_native_network::{service::Place, station::NativeNetwork};
use crustacean_runtime::{
    fault::Fault,
    host::{Hosted, Operation},
    priority::Priority,
    promise::Promised,
};
use crustacean_transport::station::Availability;
use crustacean_wire::{
    domain::Flag,
    interface::log::{PeekSequence, TLogInterface, TLogPeekRequest, TLogPopRequest},
    interface::log_system::KnownTLog,
    uid::Uid,
};
use futures::{FutureExt, future::pending};

use crate::{insistence::insist, voice::Voice};

#[derive(Clone)]
pub struct Sheet(Bytes);

impl Sheet {
    pub fn share(&self, part: &[u8]) -> Bytes {
        self.0.slice_ref(part)
    }
}

impl Page for Sheet {
    fn compose(contents: &[u8]) -> Self {
        Self(Bytes::copy_from_slice(contents))
    }

    fn bytes(&self) -> &[u8] {
        &self.0
    }
}

pub struct Unchanging;

impl Signal for Unchanging {
    fn wait(&self) -> Operation<()> {
        pending().boxed_local()
    }
}

pub struct NoStream;

impl Stream<Sheet> for NoStream {
    fn next(&self) -> Operation<Reply<Sheet>> {
        pending().boxed_local()
    }
}

pub struct Residence {
    network: NativeNetwork,
    address: Address,
}

impl Display for Residence {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        self.address.fmt(formatter)
    }
}

impl network::Address for Residence {
    fn reset_connection(&self) {
        self.network.reset(self.address);
    }
}

#[derive(Clone, Copy)]
pub struct Counter {
    id: Uid,
    peeks: Place,
    streams: Place,
    pops: Place,
    pub locks: Place,
}

impl Counter {
    pub fn of(network: &NativeNetwork, log: &TLogInterface) -> Self {
        let station = network.station();
        Self {
            id: log.id,
            peeks: station.place(&log.peek),
            streams: station.place(&log.peek_stream()),
            pops: station.place(&log.pop()),
            locks: station.place(&log.lock()),
        }
    }
}

#[derive(Clone)]
pub struct Keeper {
    pub network: NativeNetwork,
    pub id: Uid,
    pub counter: Option<Counter>,
}

impl Keeper {
    pub fn of(network: &NativeNetwork, log: &KnownTLog) -> Self {
        let interface = log.interface.as_ref();
        Self {
            network: network.clone(),
            id: log.id,
            counter: interface.map(|interface| Counter::of(network, interface)),
        }
    }

    pub fn nobody(network: &NativeNetwork) -> Self {
        Self {
            network: network.clone(),
            id: Uid::default(),
            counter: None,
        }
    }

    fn present(&self) -> Result<Counter, Fault> {
        self.counter
            .ok_or_else(|| Fault::violated("a log that is asked is known"))
    }

    fn door(&self, door: Door) -> Result<Place, Fault> {
        self.present().map(|counter| match door {
            Door::Requests => counter.peeks,
            Door::Streams => counter.streams,
        })
    }
}

fn asked(
    request: Request,
) -> impl Fn(crustacean_wire::reply::ReplyPromise<Answer>) -> TLogPeekRequest {
    move |reply| TLogPeekRequest {
        begin: request.begin,
        tag: request.tag,
        return_if_blocked: match request.emptiness {
            Emptiness::Reported => Flag::On,
            Emptiness::Awaited => Flag::Off,
        },
        only_spilled: match request.spill {
            Spill::Only => Flag::On,
            Spill::Partial => Flag::Off,
        },
        sequence: request.turn.map(|Turn { cursor, sequence }| PeekSequence {
            peeker: Uid {
                first: cursor.0[0],
                second: cursor.0[1],
            },
            number: sequence,
        }),
        reply,
    }
}

type Answer = crustacean_wire::interface::log::TLogPeekReply;

fn received(answer: Answer) -> Reply<Sheet> {
    Reply {
        page: Sheet(answer.messages),
        begin: answer.begin,
        end: answer.end,
        popped: answer.popped,
        known: Known {
            latest: answer.max_known,
            committed: answer.minimum_known_committed,
        },
        spill: match answer.only_spilled {
            Flag::On => Spill::Only,
            Flag::Off => Spill::Partial,
        },
    }
}

impl LogServer for Keeper {
    type Page = Sheet;
    type Signal = Unchanging;
    type Stream = NoStream;
    type Address = Residence;

    fn identity(&self) -> Option<Identity> {
        self.counter
            .map(|counter| Identity([counter.id.first, counter.id.second]))
    }

    fn next_change(&self) -> Unchanging {
        Unchanging
    }

    fn address(&self, door: Door) -> Result<Residence, Fault> {
        self.door(door).map(|place| Residence {
            network: self.network.clone(),
            address: place.contact.primary,
        })
    }

    fn request(&self, request: Request, _priority: Priority) -> Operation<Reply<Sheet>> {
        match self.present() {
            Err(fault) => Promised::settled(Err(fault)).boxed_local(),
            Ok(counter) => {
                let network = self.network.clone();
                async move {
                    let answer = insist(network, counter.peeks, asked(request)).await?;
                    Ok(received(answer))
                }
                .boxed_local()
            }
        }
    }

    fn open_stream(&self, _request: Request) -> Result<NoStream, Fault> {
        Err(Fault::violated("a native log peeks by requests"))
    }

    fn health(&self, door: Door) -> Health {
        let place = self.door(door);
        let known = place.map(|place| self.network.failures().of_endpoint(place.endpoint()));
        match known {
            Ok(Availability::Available) => Health::Available,
            Ok(Availability::Failed) | Err(_) => Health::Failed,
        }
    }

    fn becomes(&self, door: Door, health: Health) -> Operation<()> {
        let wanted = match health {
            Health::Available => Availability::Available,
            Health::Failed => Availability::Failed,
        };
        match self.door(door) {
            Err(fault) => Promised::settled(Err(fault)).boxed_local(),
            Ok(place) => {
                let failures = self.network.failures().clone();
                failures.until(place.endpoint(), wanted).boxed_local()
            }
        }
    }
}

impl Log for Keeper {
    fn id(&self) -> LogId {
        LogId([self.id.first, self.id.second])
    }

    fn pop(&self, tag: Tag, goal: Goal) -> Option<Operation<()>> {
        let counter = self.counter?;
        let request = move |reply| TLogPopRequest {
            to: goal.up_to,
            durable_known_committed: goal.known_committed,
            tag,
            reply,
        };
        let popped = insist(self.network.clone(), counter.pops, request);
        Some(async move { popped.await.map(drop) }.boxed_local())
    }
}

#[derive(Clone)]
pub struct Rails {
    pub voice: Voice,
    pub network: NativeNetwork,
}

impl Hosted for Rails {
    type Host = Voice;

    fn host(&self) -> &Voice {
        &self.voice
    }
}

impl LogNetwork for Rails {
    type Page = Sheet;
    type Server = Keeper;

    fn random_identity(&self) -> Identity {
        let Uid { first, second } = Uid::random();
        Identity([first, second])
    }

    fn partitions_end(&self) -> f64 {
        f64::INFINITY
    }
}
