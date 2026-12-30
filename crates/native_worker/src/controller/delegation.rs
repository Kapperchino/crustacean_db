use std::rc::Rc;

use bytes::Bytes;
use crustacean_cluster_controller::induction::{
    Bandwidth, Envoy, Induction, Milestone, Passage, Position,
};
use crustacean_commit_proxy::relay::{Broadcast, Receipt, Relay, broadcast};
use crustacean_core::{key::KeyRange, protocol::Row, version::Version};
use crustacean_native_network::station::NativeNetwork;
use crustacean_runtime::{event::Event, fault::Fault, host::Operation};
use crustacean_storage::table::{Limits, Order};
use crustacean_wire::{
    address::{Endpoint, RequestStream},
    domain::Flag,
    interface::{
        common::SpanContext,
        resolver::{ResolveBatchRequest, TransactionStateRequest},
    },
    uid::Uid,
};
use futures::FutureExt;

use super::dominion::Dominion;
use crate::{
    insistence::{insist, unless_gone},
    voice::Voice,
};

const BANDWIDTH: Bandwidth = Bandwidth {
    rows: 150_000,
    outstanding: 10_000_000,
};
const PIECE: i64 = 150_000;
const FANOUT: usize = 4;
const END: &[u8] = b"\xff\xff";

struct NativeEnvoy(Rc<Dominion>);

struct NativePassage(Rc<Vec<Row>>);

struct Dispatch {
    network: NativeNetwork,
    rows: Rc<Vec<Row>>,
    sequence: u64,
    last: Flag,
    audience: Vec<Endpoint>,
}

fn after(key: Option<Bytes>) -> Bytes {
    key.map_or(Bytes::new(), |key| [&key[..], &[0]].concat().into())
}

impl Passage for NativePassage {
    fn last_key(&self) -> Option<Bytes> {
        self.0.last().map(|row| row.key.clone())
    }

    fn weight(&self) -> i64 {
        let rows = self.0.iter();
        let bytes: usize = rows.map(|row| row.key.len() + row.value.len()).sum();
        (FANOUT * bytes) as i64
    }
}

impl Broadcast for Dispatch {
    fn listeners(&self) -> usize {
        self.audience.len()
    }

    fn send(&self, Relay { to, onwards }: Relay) -> Operation<()> {
        let endpoint = self.audience[to].clone();
        let place = self.network.station().place(&RequestStream { endpoint });
        let (network, rows) = (self.network.clone(), self.rows.clone());
        let (sequence, last) = (self.sequence, self.last);
        let onwards = self.audience[onwards].to_vec();
        async move {
            let answer = insist(network, place, |reply| TransactionStateRequest {
                rows: Vec::clone(&rows),
                sequence,
                last,
                broadcast: onwards.clone(),
                reply,
            });
            unless_gone(answer.await).await.map(drop)
        }
        .boxed_local()
    }

    fn acknowledge(&self) {}
}

impl Envoy for NativeEnvoy {
    type Host = Voice;
    type Passage = NativePassage;

    fn host(&self) -> &Voice {
        &self.0.voice
    }

    fn version(&self) -> Version {
        self.0.bounds.get().first
    }

    fn read(&self, key: Option<Bytes>, rows: usize) -> Result<NativePassage, Fault> {
        let range = KeyRange::new(after(key), Bytes::from_static(END));
        let range = range.unwrap_or_else(|_| KeyRange::until_key(Bytes::new()));
        let limits = Limits { rows, bytes: PIECE };
        let store = self.0.metadata()?.world.store;
        let found = store.scan(&range, limits, Order::Ascending).rows;
        let rows = found.into_iter().map(|row| Row {
            key: row.key,
            value: row.value,
        });
        Ok(NativePassage(Rc::new(rows.collect())))
    }

    fn send(&self, passage: &NativePassage, sequence: i64, position: Position) -> Operation<()> {
        let frontends = self.0.frontends.borrow();
        let proxies = frontends.commit_proxies.iter();
        let dispatch = Dispatch {
            network: self.0.network().clone(),
            rows: passage.0.clone(),
            sequence: sequence as u64,
            last: match position {
                Position::Last => Flag::On,
                Position::Middle => Flag::Off,
            },
            audience: proxies
                .map(|proxy| proxy.transaction_state().endpoint)
                .collect(),
        };
        broadcast(dispatch, FANOUT, Receipt::Omitted).boxed_local()
    }

    fn mark(&self, milestone: Milestone) {
        let step = match milestone {
            Milestone::StateSent => "SentTxnStateStoreToCommitProxies",
            Milestone::ResolversReady => "InitializedAllResolvers",
        };
        let bounds = self.0.bounds.get();
        self.0.report(
            Event::info(c"RecoveryInternal")
                .detail(c"RecoveryTxnVersion", bounds.first.0)
                .detail(c"LastEpochEnd", bounds.end.0)
                .detail(c"Step", step),
        );
    }

    fn resolvers(&self) -> usize {
        self.0.frontends.borrow().resolvers.len()
    }

    fn prime(&self, resolver: usize) -> Operation<()> {
        let network = self.0.network().clone();
        let resolve = self.0.frontends.borrow().resolvers[resolver]
            .resolve
            .clone();
        let place = network.station().place(&resolve);
        let end = self.0.bounds.get().end;
        async move {
            let answer = insist(network, place, |reply| ResolveBatchRequest {
                previous_version: Version(-1),
                version: end,
                last_received_version: Version(-1),
                transactions: Vec::new(),
                state_transactions: Vec::new(),
                reply,
                debug_id: None,
                written_tags: Vec::new(),
                span: SpanContext {
                    trace: Uid::default(),
                    span: 0,
                    flags: 0,
                },
            });
            unless_gone(answer.await).await.map(drop)
        }
        .boxed_local()
    }
}

pub async fn induct(dominion: Rc<Dominion>) -> Result<(), Fault> {
    let induction = Induction {
        envoy: NativeEnvoy(dominion),
        bandwidth: BANDWIDTH,
    };
    induction.run().await
}
