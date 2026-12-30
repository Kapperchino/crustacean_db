use std::{any::Any, rc::Rc};

use crustacean_blob::migration::Remainder;
use crustacean_core::{error::ErrorCode, protocol::Continuation, version::Version};
use crustacean_granules::migrating::{Halt, Question, Refusal, Reply, SplitAnswer, Unsupported};
use crustacean_native_network::service::{Asked, Caller, Inbox, Vacancy};
use crustacean_runtime::{fault::Fault, host::Operation, priority::Priority};
use crustacean_wire::{
    domain::Flag,
    interface::{
        audit::AuditStorageRequest,
        blob_manager::{BlobMigratorInterface, HaltBlobMigratorRequest},
        checkpoint::{
            FetchCheckpointKeyValuesRequest, FetchCheckpointRequest, GetCheckpointRequest,
        },
        common::Void,
        feeds::{
            ChangeFeedPopRequest, ChangeFeedStreamRequest, ChangeFeedVersionUpdateRequest,
            OverlappingChangeFeedsRequest,
        },
        settings::{StoreKind, StoreType},
        storage::{
            GetKeyRequest, GetKeyValuesRequest, GetMappedKeyValuesRequest, GetValueRequest,
            KeyValuesStreamRequest, ReadHotRangesRequest, SplitMetricsReply, SplitMetricsRequest,
            SplitRangeRequest, StorageMetrics, StorageMetricsReply, StorageMetricsRequest,
            StorageServerInterface, WaitMetricsRequest, WatchValueRequest,
        },
        storage_state::{
            GetHotShardsRequest, GetShardStateReply, GetShardStateRequest,
            GetStorageCheckSumRequest, StorageQueuingMetricsRequest, UpdateCommitCostRequest,
        },
    },
    reply::{ReplyPromise, Request},
    uid::Uid,
};
use futures::{FutureExt, future::select_all};

use crate::{blob_manager::peers::official, doors::Doors};

const NOTHING: StorageMetrics = StorageMetrics {
    bytes: 0,
    bytes_written_per_ksecond: 0,
    ios_per_ksecond: 0,
    bytes_read_per_ksecond: 0,
    operations_read_per_ksecond: 0,
};

pub struct Total {
    caller: Caller<StorageMetricsReply>,
    now: f64,
}

pub enum NativeReply {
    Shards(Caller<GetShardStateReply>),
    Load(Caller<StorageMetrics>),
    Splits(Caller<SplitMetricsReply>),
    Total(Total),
    Engine(Caller<StoreType>),
    Halt(Caller<Void>),
    Other(Box<dyn FnOnce(ErrorCode)>),
}

impl NativeReply {
    fn turn_away(self, refusal: Refusal) {
        let code = match refusal {
            Refusal::Elsewhere => ErrorCode::BROKEN_PROMISE,
            Refusal::Unsupported | Refusal::Delayed => ErrorCode::UNSUPPORTED_OPERATION,
        };
        match self {
            Self::Shards(caller) => caller.answer(Err(code)),
            Self::Load(caller) => caller.answer(Err(code)),
            Self::Splits(caller) => caller.answer(Err(code)),
            Self::Total(Total { caller, .. }) => caller.answer(Err(code)),
            Self::Engine(caller) => caller.answer(Err(code)),
            Self::Halt(caller) => caller.answer(Err(code)),
            Self::Other(refuse) => refuse(code),
        }
    }
}

impl Reply<Version> for NativeReply {
    fn send(self, version: Version) {
        if let Self::Shards(caller) = self {
            caller.answer(Ok(GetShardStateReply {
                first: version,
                second: version,
                shards: Vec::new(),
            }));
        }
    }

    fn refuse(self, refusal: Refusal) {
        self.turn_away(refusal);
    }
}

impl Reply<i64> for NativeReply {
    fn send(self, bytes: i64) {
        let load = StorageMetrics { bytes, ..NOTHING };
        match self {
            Self::Load(caller) => caller.answer(Ok(load)),
            Self::Total(Total { caller, now }) => caller.answer(Ok(StorageMetricsReply {
                load,
                available: NOTHING,
                capacity: NOTHING,
                bytes_input_rate: 0.0,
                version_lag: 0,
                last_update: now,
                bytes_durable: 0,
                bytes_input: 0,
            })),
            _ => {}
        }
    }

    fn refuse(self, refusal: Refusal) {
        self.turn_away(refusal);
    }
}

impl Reply<SplitAnswer> for NativeReply {
    fn send(self, SplitAnswer { keys, remainder }: SplitAnswer) {
        if let Self::Splits(caller) = self {
            caller.answer(Ok(SplitMetricsReply {
                splits: keys,
                used: NOTHING,
                more: match remainder {
                    Remainder::More => Continuation::More,
                    Remainder::None => Continuation::Exhausted,
                },
            }));
        }
    }

    fn refuse(self, refusal: Refusal) {
        self.turn_away(refusal);
    }
}

impl Reply<()> for NativeReply {
    fn send(self, (): ()) {
        match self {
            Self::Engine(caller) => caller.answer(Ok(StoreType {
                kind: StoreKind::Memory,
            })),
            Self::Halt(caller) => caller.answer(Ok(Void {})),
            _ => {}
        }
    }

    fn refuse(self, refusal: Refusal) {
        self.turn_away(refusal);
    }
}

type Refused = Unsupported<NativeReply>;
type Refusals = Rc<dyn Fn() -> Operation<Refused>>;

fn refusing<Q: Request + 'static>(inbox: Inbox<Q>, refusal: Refusal) -> Refusals {
    let inbox = Rc::new(inbox);
    Rc::new(move || {
        let inbox = inbox.clone();
        async move {
            let Asked { caller, .. } = inbox.next().await?;
            Ok(Unsupported {
                refusal,
                reply: NativeReply::Other(Box::new(move |code| caller.answer(Err(code)))),
            })
        }
        .boxed_local()
    })
}

struct Inboxes {
    halts: Inbox<HaltBlobMigratorRequest>,
    shards: Inbox<GetShardStateRequest>,
    loads: Inbox<WaitMetricsRequest>,
    splits: Inbox<SplitMetricsRequest>,
    totals: Inbox<StorageMetricsRequest>,
    engines: Inbox<ReplyPromise<StoreType>>,
    refusals: Vec<Refusals>,
    _unread: Vec<Box<dyn Any>>,
}

#[derive(Clone)]
pub struct Calls(Rc<Inboxes>);

impl Calls {
    pub fn next_halt(&self) -> Operation<Halt<NativeReply>> {
        let inboxes = self.0.clone();
        async move {
            let Asked { request, caller } = inboxes.halts.next().await?;
            Ok(Halt {
                by: official(request.requester),
                reply: NativeReply::Halt(caller),
            })
        }
        .boxed_local()
    }

    pub fn next_question(
        &self,
        now: impl Fn() -> f64 + 'static,
    ) -> Operation<Question<NativeReply>> {
        let inboxes = self.0.clone();
        async move {
            let questions = [
                async {
                    let asked = inboxes.shards.next().await?;
                    Ok(Question::Shards(NativeReply::Shards(asked.caller)))
                }
                .boxed_local(),
                async {
                    let Asked { request, caller } = inboxes.loads.next().await?;
                    Ok(Question::Load(request.range, NativeReply::Load(caller)))
                }
                .boxed_local(),
                async {
                    let Asked { request, caller } = inboxes.splits.next().await?;
                    let reply = NativeReply::Splits(caller);
                    Ok(Question::Splits(request.range, request.limits.bytes, reply))
                }
                .boxed_local(),
                async {
                    let Asked { caller, .. } = inboxes.totals.next().await?;
                    let total = Total { caller, now: now() };
                    Ok(Question::Total(NativeReply::Total(total)))
                }
                .boxed_local(),
                async {
                    let asked = inboxes.engines.next().await?;
                    Ok(Question::Engine(NativeReply::Engine(asked.caller)))
                }
                .boxed_local(),
            ];
            let asked: Result<_, Fault> = select_all(questions).await.0;
            asked
        }
        .boxed_local()
    }

    pub fn next_unsupported(&self) -> Operation<Refused> {
        let asked = self.0.refusals.iter().map(|refused| refused());
        select_all(asked.collect::<Vec<_>>())
            .map(|(asked, ..)| asked)
            .boxed_local()
    }
}

pub struct Reception {
    pub interface: BlobMigratorInterface,
    pub storage: StorageServerInterface,
    pub failure: Inbox<ReplyPromise<Void>>,
    pub calls: Calls,
}

impl Reception {
    pub fn open(doors: &Doors, id: Uid) -> Self {
        let network = &doors.0.network;
        let usual = Priority::DEFAULT_ENDPOINT;
        let reads = Priority::LOAD_BALANCED_ENDPOINT;
        let failure = Inbox::open(network, usual);
        let halts = Inbox::open(network, usual);
        let values = Vacancy::<GetValueRequest>::new(network, reads);
        let keys = Vacancy::<GetKeyRequest>::new(network, reads);
        let ranges = Vacancy::<GetKeyValuesRequest>::new(network, reads);
        let shards = Vacancy::new(network, usual);
        let loads = Vacancy::new(network, usual);
        let splits = Vacancy::new(network, usual);
        let totals = Vacancy::new(network, usual);
        let quiet = Vacancy::<ReplyPromise<Void>>::new(network, usual);
        let watches = Vacancy::<WatchValueRequest>::new(network, usual);
        let mapped = Vacancy::<GetMappedKeyValuesRequest>::new(network, reads);
        let feed_streams = Vacancy::<ChangeFeedStreamRequest>::new(network, usual);
        let feeds = Vacancy::<OverlappingChangeFeedsRequest>::new(network, usual);
        let feed_pops = Vacancy::<ChangeFeedPopRequest>::new(network, usual);
        let feed_versions = Vacancy::<ChangeFeedVersionUpdateRequest>::new(network, usual);
        let audits = Vacancy::<AuditStorageRequest>::new(network, usual);
        let hot_shards = Vacancy::<GetHotShardsRequest>::new(network, usual);
        let check_sums = Vacancy::<GetStorageCheckSumRequest>::new(network, usual);
        let queues = Vacancy::<StorageQueuingMetricsRequest>::new(network, usual);
        let engines = Vacancy::new(network, usual);
        let hot_ranges = Vacancy::<ReadHotRangesRequest>::new(network, usual);
        let points = Vacancy::<SplitRangeRequest>::new(network, usual);
        let streams = Vacancy::<KeyValuesStreamRequest>::new(network, reads);
        let checkpoints = Vacancy::<GetCheckpointRequest>::new(network, usual);
        let fetches = Vacancy::<FetchCheckpointRequest>::new(network, usual);
        let row_fetches = Vacancy::<FetchCheckpointKeyValuesRequest>::new(network, usual);
        let costs = Vacancy::<UpdateCommitCostRequest>::new(network, usual);
        let first = network.insert_adjacent(&[
            values.stream,
            keys.stream,
            ranges.stream,
            shards.stream,
            loads.stream,
            splits.stream,
            totals.stream,
            quiet.stream,
            queues.stream,
            engines.stream,
            watches.stream,
            hot_ranges.stream,
            points.stream,
            streams.stream,
            mapped.stream,
            feed_streams.stream,
            feeds.stream,
            feed_pops.stream,
            feed_versions.stream,
            checkpoints.stream,
            fetches.stream,
            row_fetches.stream,
            costs.stream,
            audits.stream,
            hot_shards.stream,
            check_sums.stream,
        ])[0];
        let at = |place: u32| first.adjusted(place);
        let refusals = vec![
            refusing(points.at(at(12)), Refusal::Elsewhere),
            refusing(queues.at(at(8)), Refusal::Delayed),
            refusing(hot_ranges.at(at(11)), Refusal::Unsupported),
            refusing(streams.at(at(13)), Refusal::Unsupported),
            refusing(keys.at(at(1)), Refusal::Unsupported),
            refusing(ranges.at(at(2)), Refusal::Elsewhere),
            refusing(values.at(first), Refusal::Unsupported),
            refusing(checkpoints.at(at(19)), Refusal::Unsupported),
            refusing(fetches.at(at(20)), Refusal::Unsupported),
            refusing(costs.at(at(22)), Refusal::Unsupported),
            refusing(row_fetches.at(at(21)), Refusal::Unsupported),
        ];
        let unread: Vec<Box<dyn Any>> = vec![
            Box::new(quiet.at(at(7))),
            Box::new(watches.at(at(10))),
            Box::new(mapped.at(at(14))),
            Box::new(feed_streams.at(at(15))),
            Box::new(feeds.at(at(16))),
            Box::new(feed_pops.at(at(17))),
            Box::new(feed_versions.at(at(18))),
            Box::new(audits.at(at(23))),
            Box::new(hot_shards.at(at(24))),
            Box::new(check_sums.at(at(25))),
        ];
        let locality = doors.0.locality.clone();
        Self {
            interface: BlobMigratorInterface {
                locality: locality.clone(),
                id,
                halt: doors.at(halts.token()),
                wait_failure: doors.at(failure.token()),
            },
            storage: StorageServerInterface {
                id,
                locality,
                get_value: doors.at(first),
                testing_pair: None,
                accepting_requests: Flag::Off,
            },
            failure,
            calls: Calls(Rc::new(Inboxes {
                halts,
                shards: shards.at(at(3)),
                loads: loads.at(at(4)),
                splits: splits.at(at(5)),
                totals: totals.at(at(6)),
                engines: engines.at(at(9)),
                refusals,
                _unread: unread,
            })),
        }
    }
}
