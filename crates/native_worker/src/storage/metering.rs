use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use bytes::Bytes;
use crustacean_core::{
    error::ErrorCode,
    key::{KeyRange, prefixed},
    protocol::Continuation,
    version::Version,
};
use crustacean_native_network::service::{Asked, Caller};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
    promise::Promised,
};
use crustacean_storage_server::{
    division::{Division, Outcome, Tail, WriteSplits},
    load::Load,
    meters::Measured,
    metrics_desk::{MetricsDesk, Question},
    metrics_watch::{Bounds, LoadWatch, watch_load},
};
use crustacean_wire::{
    domain::Flag,
    interface::{
        log::StorageBytes,
        storage::{
            ReadHotRange, ReadHotRangesReply, ReadHotRangesRequest, SplitMetricsReply,
            SplitMetricsRequest, SplitRangeReply, SplitRangeRequest, StorageMetrics,
            StorageMetricsReply, StorageMetricsRequest, WaitMetricsRequest,
        },
    },
};
use futures::FutureExt;

use crate::voice::Voice;

use super::{
    desks::Desks,
    gauges::Listening,
    ledger::Count,
    server::{Access, Server},
    state::every_key,
    tenants::tenant_key,
};

const PATIENCE: f64 = 600.0;
const DENIAL_CHANCE: f64 = 0.1;
const EXPIRY_INTERVAL: f64 = 1.0;
const LEAST_SHARD_BYTES: i32 = 10_000_000;
const JITTER: f64 = 0.05;
const MOST_SPLITS: usize = 10_000;
const LONGEST_SPLIT_KEY: usize = 5_000;
const UNLIMITED: i64 = 1 << 60;
const OPERATIONS_CAPACITY: i64 = 10_000_000;
const BYTES_CAPACITY: i64 = 100_000_000_000;

enum Inquiry {
    Watch(Asked<WaitMetricsRequest>),
    Split(Asked<SplitMetricsRequest>),
    Report(Asked<StorageMetricsRequest>),
    HotRanges(Asked<ReadHotRangesRequest>),
    SplitPoints(Asked<SplitRangeRequest>),
}

pub struct Meterman {
    pub server: Rc<Server<Voice>>,
    pub desks: Rc<Desks>,
    inquiry: Rc<RefCell<Option<Inquiry>>>,
}

pub fn load(metrics: &StorageMetrics) -> Load {
    Load {
        bytes: metrics.bytes,
        written: metrics.bytes_written_per_ksecond,
        operations: metrics.ios_per_ksecond,
        read: metrics.bytes_read_per_ksecond,
        reads: metrics.operations_read_per_ksecond,
    }
}

pub fn metrics(load: Load) -> StorageMetrics {
    StorageMetrics {
        bytes: load.bytes,
        bytes_written_per_ksecond: load.written,
        ios_per_ksecond: load.operations,
        bytes_read_per_ksecond: load.read,
        operations_read_per_ksecond: load.reads,
    }
}

fn capacity(bytes: i64) -> StorageMetrics {
    StorageMetrics {
        bytes,
        bytes_written_per_ksecond: BYTES_CAPACITY,
        ios_per_ksecond: OPERATIONS_CAPACITY,
        bytes_read_per_ksecond: BYTES_CAPACITY,
        operations_read_per_ksecond: 0,
    }
}

impl Meterman {
    pub fn new(server: &Rc<Server<Voice>>, desks: &Rc<Desks>) -> Self {
        Self {
            server: server.clone(),
            desks: desks.clone(),
            inquiry: Rc::default(),
        }
    }

    fn serves(&self, range: &KeyRange) -> bool {
        self.server.state.ground.is_readable(range)
    }

    fn load_within(&self, range: &KeyRange) -> Load {
        let meters = self.server.state.vault.gauges.meters();
        meters.load(range.begin(), range.end())
    }

    fn watch(&self, asked: Asked<WaitMetricsRequest>) {
        let tenant = asked.request.tenant.id;
        match tenant >= 0 || self.serves(&asked.request.range) {
            true => {
                let server = self.server.clone();
                let crew = &self.server.state.crew;
                crew.rely_on(async move { follow(server, asked).await });
            }
            false => asked.caller.answer(Err(ErrorCode::WRONG_SHARD_SERVER)),
        }
    }

    fn split(&self, asked: Asked<SplitMetricsRequest>) {
        let Asked { request, caller } = asked;
        let division = Division {
            limits: load(&request.limits),
            unlimited: UNLIMITED,
            used: load(&request.used),
            estimated: load(&request.estimated),
            least_bytes: request
                .minimum_split_bytes
                .unwrap_or(LEAST_SHARD_BYTES)
                .into(),
            write_splits: WriteSplits::Never,
            tail: match request.is_last_shard {
                Flag::On => Tail::LastShard,
                Flag::Off => Tail::MoreShards,
            },
            jitter: JITTER,
            most_splits: MOST_SPLITS,
            longest_key: LONGEST_SPLIT_KEY,
            range: request.range,
        };
        let state = &self.server.state;
        let splits = match self.serves(&division.range) {
            true => division.split(&state.vault.gauges.meters(), || state.host.uniform()),
            false => Err(Fault::genuine(ErrorCode::WRONG_SHARD_SERVER)),
        };
        caller.answer(splits.map_err(|fault| fault.code).map(|splits| {
            let (used, more) = match splits.outcome {
                Outcome::Complete(used) => (used, Continuation::Exhausted),
                Outcome::More => (Load::default(), Continuation::More),
            };
            SplitMetricsReply {
                splits: splits.keys,
                used: metrics(used),
                more,
            }
        }));
    }

    fn report(&self, asked: Asked<StorageMetricsRequest>, space: StorageBytes) {
        let ledger = &self.server.state.vault.ledger;
        let reading = &self.server.reading;
        asked.caller.answer(Ok(StorageMetricsReply {
            load: metrics(self.load_within(&every_key())),
            available: capacity(space.available),
            capacity: capacity(space.total),
            bytes_input_rate: ledger.rate(Count::BytesInput),
            version_lag: reading.lag.get(),
            last_update: reading.last_update.get(),
            bytes_durable: ledger.total(Count::BytesDurable),
            bytes_input: ledger.total(Count::BytesInput),
        }));
    }

    fn hot_ranges(&self, asked: Asked<ReadHotRangesRequest>) {
        let ReadHotRangesRequest {
            range,
            kind,
            chunk_count,
            ..
        } = asked.request;
        let measured = match kind {
            0 => Measured::Bytes,
            1 => Measured::Read,
            _ => Measured::Reads,
        };
        let meters = self.server.state.vault.gauges.meters();
        let hot = meters.hot_ranges(&range, chunk_count, measured).into_iter();
        let ranges = hot.filter_map(|hot| {
            Some(ReadHotRange {
                range: KeyRange::new(hot.begin, hot.end).ok()?,
                density: hot.read / hot.bytes.max(1) as f64,
                read_bandwidth: hot.read,
                bytes: hot.bytes,
                read_operations: hot.reads,
            })
        });
        let ranges = ranges.collect();
        asked.caller.answer(Ok(ReadHotRangesReply { ranges }));
    }

    fn split_points(&self, asked: Asked<SplitRangeRequest>) {
        let Asked { request, caller } = asked;
        let tenant = (request.tenant.id >= 0).then_some(request.tenant.id);
        let version = self.server.state.versions.current.get();
        let admitted = match self.serves(&request.range) {
            true => self
                .server
                .admit_tenant(tenant, version, Access::DespiteLocks),
            false => Err(Fault::genuine(ErrorCode::WRONG_SHARD_SERVER)),
        };
        let prefix = tenant.map(|tenant| Bytes::copy_from_slice(&tenant_key(tenant)));
        let prefix = prefix.unwrap_or_default();
        let range = request.range.prefixed(&prefix);
        let meters = self.server.state.vault.gauges.meters();
        caller.answer(admitted.map_err(|fault| fault.code).map(|()| {
            let points = meters.bytes.split_points(&range, request.chunk_size);
            let points = points.into_iter().map(|point| point.slice(prefix.len()..));
            SplitRangeReply {
                split_points: points.collect(),
            }
        }));
    }
}

impl MetricsDesk for Meterman {
    fn prepared(&self) -> Option<Operation<()>> {
        let gauges = &self.server.state.vault.gauges;
        Some(gauges.restored().boxed_local())
    }

    fn open(&self) {}

    fn asked(&self, question: Question) -> Operation<()> {
        let (desks, slot) = (self.desks.clone(), self.inquiry.clone());
        async move {
            let inquiry = match question {
                Question::Watch => Inquiry::Watch(desks.loads.next().await?),
                Question::Split => Inquiry::Split(desks.splits.next().await?),
                Question::Report => Inquiry::Report(desks.metrics.next().await?),
                Question::HotRanges => Inquiry::HotRanges(desks.hot_ranges.next().await?),
                Question::SplitPoints => Inquiry::SplitPoints(desks.split_points.next().await?),
            };
            slot.replace(Some(inquiry));
            Ok(())
        }
        .boxed_local()
    }

    fn answer(&self, _: Question) {
        let inquiry = self.inquiry.take();
        inquiry.into_iter().for_each(|inquiry| match inquiry {
            Inquiry::Watch(asked) => self.watch(asked),
            Inquiry::Split(asked) => self.split(asked),
            Inquiry::Report(asked) => self.report(asked, self.desks.space()),
            Inquiry::HotRanges(asked) => self.hot_ranges(asked),
            Inquiry::SplitPoints(asked) => self.split_points(asked),
        });
    }

    fn expire(&self) {
        let state = &self.server.state;
        state.vault.gauges.expire(state.host.now());
    }

    fn next_expiry(&self) -> Operation<()> {
        let host = &self.server.state.host;
        host.pause(EXPIRY_INTERVAL, Priority::DEFAULT_DELAY)
    }
}

async fn follow(server: Rc<Server<Voice>>, asked: Asked<WaitMetricsRequest>) -> Result<(), Fault> {
    let Asked { request, caller } = asked;
    let tenant = (request.tenant.id >= 0).then_some(request.tenant.id);
    let least = tenant.map_or(Version(0), |_| request.minimum_version);
    let current = server.state.versions.current.at_least(least);
    current.await?;
    let prefix = tenant.map(|tenant| Bytes::copy_from_slice(&tenant_key(tenant)));
    let prefix = prefix.unwrap_or_default();
    let range = KeyRange::new(
        prefixed(&prefix, request.range.begin()),
        prefixed(&prefix, request.range.end()),
    )
    .map_err(Fault::genuine)?;
    let entered = server.admit_tenant(tenant, Version::LAST, Access::DespiteLocks);
    let entered = entered.and_then(|()| match server.state.ground.is_readable(&range) {
        true => Ok(()),
        false => Err(Fault::genuine(ErrorCode::WRONG_SHARD_SERVER)),
    });
    match entered {
        Err(fault) => {
            caller.answer(Err(fault.code));
            Ok(())
        }
        Ok(()) => {
            let host = server.state.host.clone();
            let bounds = Bounds {
                least: load(&request.minimum),
                most: load(&request.maximum),
            };
            watch_load(Follower {
                patience: Promised::launch(
                    &host,
                    host.pause_about(PATIENCE, Priority::DEFAULT_DELAY),
                ),
                host,
                server,
                range,
                bounds,
                caller: RefCell::new(Some(caller)),
                listening: Rc::default(),
                change: Rc::default(),
            })
            .await
        }
    }
}

struct Follower {
    host: Voice,
    server: Rc<Server<Voice>>,
    range: KeyRange,
    bounds: Bounds,
    patience: Promised<()>,
    caller: RefCell<Option<Caller<StorageMetrics>>>,
    listening: Rc<RefCell<Option<Listening>>>,
    change: Rc<Cell<Load>>,
}

impl Follower {
    fn send(&self, outcome: Result<StorageMetrics, ErrorCode>) {
        let caller = self.caller.take();
        caller
            .into_iter()
            .for_each(|caller| caller.answer(outcome.clone()));
    }
}

impl LoadWatch for Follower {
    type Host = Voice;

    fn host(&self) -> &Voice {
        &self.host
    }

    fn bounds(&self) -> Bounds {
        self.bounds
    }

    fn load(&self) -> Load {
        let meters = self.server.state.vault.gauges.meters();
        meters.load(self.range.begin(), self.range.end())
    }

    fn start(&self) {
        let gauges = &self.server.state.vault.gauges;
        self.listening.replace(Some(gauges.listen(&self.range)));
    }

    fn changed(&self) -> Operation<()> {
        let (listening, change) = (self.listening.clone(), self.change.clone());
        async move {
            let mut taken = next_change(&listening);
            while taken.is_none() {
                arrival(&listening).await?;
                taken = next_change(&listening);
            }
            change.set(taken.unwrap_or_default());
            Ok(())
        }
        .boxed_local()
    }

    fn change(&self) -> Load {
        self.change.take()
    }

    fn expired(&self) -> Operation<()> {
        self.patience.clone().boxed_local()
    }

    fn denial_chance(&self) -> f64 {
        DENIAL_CHANCE
    }

    fn reply(&self, load: Load) {
        self.send(Ok(metrics(load)));
    }

    fn deny(&self) {
        self.send(Err(ErrorCode::WRONG_SHARD_SERVER));
    }

    fn stop(&self) {
        drop(self.listening.take());
    }
}

fn next_change(listening: &RefCell<Option<Listening>>) -> Option<Load> {
    let listening = listening.borrow();
    listening.as_ref()?.mailbox().take()
}

fn arrival(listening: &RefCell<Option<Listening>>) -> Promised<()> {
    let listening = listening.borrow();
    let arrived = listening
        .as_ref()
        .map(|listening| listening.mailbox().arrived().next());
    arrived.unwrap_or_else(Promised::never)
}
