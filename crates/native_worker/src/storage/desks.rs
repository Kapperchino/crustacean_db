use std::{cell::RefCell, rc::Rc};

use crustacean_core::error::ErrorCode;
use crustacean_native_network::service::{Inbox, Vacancy};
use crustacean_native_vitals::drive::Space;
use crustacean_runtime::{
    event::{Event, Severity},
    host::Host,
    priority::Priority,
};
use crustacean_wire::{
    domain::Flag,
    interface::{
        audit::AuditStorageRequest,
        checkpoint::{
            FetchCheckpointKeyValuesRequest, FetchCheckpointRequest, GetCheckpointRequest,
        },
        common::Void,
        feeds::{
            ChangeFeedPopRequest, ChangeFeedStreamRequest, ChangeFeedVersionUpdateRequest,
            OverlappingChangeFeedsRequest,
        },
        log::StorageBytes,
        settings::StoreType,
        storage::{
            GetKeyRequest, GetKeyValuesRequest, GetMappedKeyValuesRequest, GetValueRequest,
            KeyValuesStreamRequest, ReadHotRangesRequest, SplitMetricsRequest, SplitRangeRequest,
            StorageMetricsRequest, StorageServerInterface, WaitMetricsRequest, WatchValueRequest,
        },
        storage_state::{
            GetHotShardsRequest, GetShardStateRequest, GetStorageCheckSumRequest,
            StorageQueuingMetricsRequest, UpdateCommitCostRequest,
        },
    },
    reply::{ReplyPromise, Request},
    uid::Uid,
};

use crate::{doors::Doors, log::desks::Slot, voice::Voice};

use super::state::State;

pub struct Desks {
    pub values: Inbox<GetValueRequest>,
    pub keys: Inbox<GetKeyRequest>,
    pub ranges: Inbox<GetKeyValuesRequest>,
    pub shard_states: Slot<GetShardStateRequest>,
    pub loads: Inbox<WaitMetricsRequest>,
    pub splits: Inbox<SplitMetricsRequest>,
    pub metrics: Inbox<StorageMetricsRequest>,
    pub failures: RefCell<Option<Inbox<ReplyPromise<Void>>>>,
    pub queues: Slot<StorageQueuingMetricsRequest>,
    pub engines: Slot<ReplyPromise<StoreType>>,
    pub watches: Inbox<WatchValueRequest>,
    pub hot_ranges: Inbox<ReadHotRangesRequest>,
    pub split_points: Inbox<SplitRangeRequest>,
    pub costs: Slot<UpdateCommitCostRequest>,
    refusals: RefCell<Vec<Refusal>>,
    folder: String,
    used: Box<dyn Fn() -> i64>,
}

type Refusing = dyn FnOnce(&State<Voice>);

struct Refusal(Box<Refusing>);

pub struct Opened {
    pub interface: StorageServerInterface,
    pub desks: Rc<Desks>,
}

fn refusing<Q: Request + 'static>(
    service: &'static str,
    inbox: Inbox<Q>,
    code: ErrorCode,
) -> Refusal {
    Refusal(Box::new(move |state| {
        let host = state.host.clone();
        state.crew.rely_on(async move {
            loop {
                let asked = inbox.next().await?;
                host.report(
                    Event::new(Severity::Alarm, c"StorageRequestRefused")
                        .detail(c"Request", service)
                        .once_per_second(),
                );
                asked.caller.answer(Err(code));
            }
        });
    }))
}

impl Desks {
    pub fn open(doors: &Doors, id: Uid, used: impl Fn() -> i64 + 'static) -> Opened {
        let network = &doors.0.network;
        let usual = Priority::DEFAULT_ENDPOINT;
        let reads = Priority::LOAD_BALANCED_ENDPOINT;
        let values = Vacancy::new(network, reads);
        let keys = Vacancy::new(network, reads);
        let ranges = Vacancy::new(network, reads);
        let shard_states = Vacancy::new(network, usual);
        let loads = Vacancy::new(network, usual);
        let splits = Vacancy::new(network, usual);
        let metrics = Vacancy::new(network, usual);
        let failures = Vacancy::new(network, usual);
        let queues = Vacancy::new(network, usual);
        let engines = Vacancy::new(network, usual);
        let watches = Vacancy::new(network, usual);
        let hot_ranges = Vacancy::new(network, usual);
        let split_points = Vacancy::new(network, usual);
        let streams = Vacancy::<KeyValuesStreamRequest>::new(network, reads);
        let mapped = Vacancy::<GetMappedKeyValuesRequest>::new(network, reads);
        let feed_streams = Vacancy::<ChangeFeedStreamRequest>::new(network, usual);
        let feeds = Vacancy::<OverlappingChangeFeedsRequest>::new(network, usual);
        let feed_pops = Vacancy::<ChangeFeedPopRequest>::new(network, usual);
        let feed_versions = Vacancy::<ChangeFeedVersionUpdateRequest>::new(network, usual);
        let checkpoints = Vacancy::<GetCheckpointRequest>::new(network, usual);
        let fetches = Vacancy::<FetchCheckpointRequest>::new(network, usual);
        let row_fetches = Vacancy::<FetchCheckpointKeyValuesRequest>::new(network, usual);
        let costs = Vacancy::new(network, usual);
        let audits = Vacancy::<AuditStorageRequest>::new(network, usual);
        let hot_shards = Vacancy::<GetHotShardsRequest>::new(network, usual);
        let check_sums = Vacancy::<GetStorageCheckSumRequest>::new(network, usual);
        let first = network.insert_adjacent(&[
            values.stream,
            keys.stream,
            ranges.stream,
            shard_states.stream,
            loads.stream,
            splits.stream,
            metrics.stream,
            failures.stream,
            queues.stream,
            engines.stream,
            watches.stream,
            hot_ranges.stream,
            split_points.stream,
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
            refusing(
                "GetKeyValuesStream",
                streams.at(at(13)),
                ErrorCode::UNSUPPORTED_OPERATION,
            ),
            refusing(
                "GetMappedKeyValues",
                mapped.at(at(14)),
                ErrorCode::UNSUPPORTED_OPERATION,
            ),
            refusing(
                "ChangeFeedStream",
                feed_streams.at(at(15)),
                ErrorCode::UNSUPPORTED_OPERATION,
            ),
            refusing(
                "OverlappingChangeFeeds",
                feeds.at(at(16)),
                ErrorCode::UNSUPPORTED_OPERATION,
            ),
            refusing(
                "ChangeFeedPop",
                feed_pops.at(at(17)),
                ErrorCode::UNSUPPORTED_OPERATION,
            ),
            refusing(
                "ChangeFeedVersionUpdate",
                feed_versions.at(at(18)),
                ErrorCode::UNSUPPORTED_OPERATION,
            ),
            refusing(
                "Checkpoint",
                checkpoints.at(at(19)),
                ErrorCode::UNSUPPORTED_OPERATION,
            ),
            refusing(
                "FetchCheckpoint",
                fetches.at(at(20)),
                ErrorCode::UNSUPPORTED_OPERATION,
            ),
            refusing(
                "FetchCheckpointKeyValues",
                row_fetches.at(at(21)),
                ErrorCode::UNSUPPORTED_OPERATION,
            ),
            refusing(
                "AuditStorage",
                audits.at(at(23)),
                ErrorCode::NOT_IMPLEMENTED,
            ),
            refusing(
                "GetHotShards",
                hot_shards.at(at(24)),
                ErrorCode::NOT_IMPLEMENTED,
            ),
            refusing(
                "GetCheckSum",
                check_sums.at(at(25)),
                ErrorCode::NOT_IMPLEMENTED,
            ),
        ];
        let desks = Self {
            values: values.at(first),
            keys: keys.at(at(1)),
            ranges: ranges.at(at(2)),
            shard_states: Slot::new(shard_states.at(at(3))),
            loads: loads.at(at(4)),
            splits: splits.at(at(5)),
            metrics: metrics.at(at(6)),
            failures: RefCell::new(Some(failures.at(at(7)))),
            queues: Slot::new(queues.at(at(8))),
            engines: Slot::new(engines.at(at(9))),
            watches: watches.at(at(10)),
            hot_ranges: hot_ranges.at(at(11)),
            split_points: split_points.at(at(12)),
            costs: Slot::new(costs.at(at(22))),
            refusals: RefCell::new(refusals),
            folder: doors.0.folder.path().to_string(),
            used: Box::new(used),
        };
        Opened {
            interface: StorageServerInterface {
                id,
                locality: doors.0.locality.clone(),
                get_value: doors.at(first),
                testing_pair: None,
                accepting_requests: Flag::Off,
            },
            desks: Rc::new(desks),
        }
    }

    pub fn refuse(&self, state: &State<Voice>) {
        let refusals = self.refusals.take();
        refusals.into_iter().for_each(|Refusal(begin)| begin(state));
    }

    pub fn space(&self) -> StorageBytes {
        let space = Space::around(self.folder.as_ref()).unwrap_or(Space { total: 0, free: 0 });
        let free = space.free as i64;
        StorageBytes {
            free,
            total: space.total as i64,
            used: (self.used)(),
            available: free,
        }
    }
}
