use std::{cell::RefCell, rc::Rc};

use bytes::Bytes;
use crustacean_backup::database::{
    Database, Dialect, Privilege, Transaction as Transacting, transact,
};
use crustacean_core::{key::KeyRange, version::Version};
use crustacean_knobs::table;
use crustacean_native_database::{
    database::NativeDatabase,
    listing::{server, server_attribute, server_locality},
    transaction::NativeTransaction,
};
use crustacean_native_network::{
    service::{Asked, Inbox, Place, Remote},
    station::NativeNetwork,
};
use crustacean_ratekeeper::{
    backlog::{DiskSpace, QueueReport},
    blob::Released,
    cluster::{Cluster, Imposition, Row, Section, Transaction},
    counter::BusyTag,
    ledger::{THROTTLES, ThrottleKey, ThrottleValue},
    limit::{ClientLimits, Urgency},
    rate::{Figures, Supply},
    tag::Tag,
    throttler::Census,
    throttles::Automation,
    uid::Uid as Id,
    world::{
        Access, Admission, BatchSupply, BlobRanges, BlobWorker, CostReport, Detail, Fleet,
        HaltRequest, Locality, LogReport, LogServer, Pace, RateGrant, RateRequest, Role,
        ServerCost, Service, StorageReport, StorageServer, Survey, TagRequests, Throttling, View,
        World, WriteBill, WriteCost,
    },
};
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
    shared::Shared,
};
use crustacean_transport::station::Availability;
use crustacean_wire::{
    domain::Flag,
    interface::{
        blob_manager::BlobManagerBlockedRequest,
        blob_worker::{BlobWorkerInterface, MinimumBlobVersionRequest},
        common::Void,
        database_info::RecoveryState,
        log::{StorageBytes, TLogInterface, TLogQueuingMetricsRequest},
        proxy::{TagThrottle, ThrottleLimits},
        ratekeeper::{
            HaltRatekeeperRequest, HealthMetrics, LogQueue, PriorityThrottles, RateInfoReply,
            RateInfoRequest, ReportCommitCostsRequest, ServerHealth, StorageHealth, TagRate,
            TransactionPriority,
        },
        storage::StorageServerInterface,
        storage_state::{StorageQueuingMetricsRequest, UpdateCommitCostRequest},
    },
    packet::decode,
    reply::ReplyPromise,
    uid::Uid,
};
use futures::{
    FutureExt,
    future::{Either, select},
};

use crate::{
    booth::tag,
    employment::{await_failure, refresh},
    household::Household,
    insistence::{begun, insist, unless_gone},
    voice::Voice,
};

const SERVERS: Section = Section {
    begin: b"\xff/serverList/",
    end: b"\xff/serverList0",
};
const BLOB_RANGES: Section = Section {
    begin: b"\xff\x02/blobRange/",
    end: b"\xff\x02/blobRange0",
};
const BLOB_WORKERS: Section = Section {
    begin: b"\xff\x02/bwList/",
    end: b"\xff\x02/bwList0",
};
const MOST_ROWS: usize = 1_000_000;
const PROTOCOL: usize = 8;

fn id(Uid { first, second }: Uid) -> Id {
    Id([first, second])
}

fn uid(Id([first, second]): Id) -> Uid {
    Uid { first, second }
}

fn space(storage: &StorageBytes) -> DiskSpace {
    DiskSpace {
        free: storage.free,
        total: storage.total,
        used: storage.used,
        available: storage.available,
    }
}

fn keys(section: Section) -> Result<KeyRange, Fault> {
    let [begin, end] = [section.begin, section.end].map(Bytes::from_static);
    KeyRange::new(begin, end).map_err(Fault::genuine)
}

async fn until_available(network: NativeNetwork, place: Place) -> Result<(), Fault> {
    let failures = network.failures().clone();
    failures
        .until(place.endpoint(), Availability::Available)
        .await
}

#[derive(Clone)]
pub struct NativeStorage {
    voice: Voice,
    network: NativeNetwork,
    interface: Rc<StorageServerInterface>,
}

impl NativeStorage {
    fn metrics(&self) -> Place {
        self.network
            .station()
            .place(&self.interface.get_queuing_metrics())
    }
}

impl StorageServer for NativeStorage {
    fn id(&self) -> Id {
        id(self.interface.id)
    }

    fn role(&self) -> Role {
        match self.interface.testing_pair {
            Some(_) => Role::Testing,
            None => Role::Primary,
        }
    }

    fn admission(&self) -> Admission {
        match self.interface.accepting_requests {
            Flag::On => Admission::Open,
            Flag::Off => Admission::Closed,
        }
    }

    fn locality(&self) -> Locality {
        Locality {
            zone: server_attribute(&self.interface, b"zoneid"),
            datacenter: server_attribute(&self.interface, b"dcid"),
        }
    }

    fn locality_text(&self) -> Bytes {
        server_locality(&self.interface).into()
    }

    fn is_reached_like(&self, other: &Self) -> bool {
        self.interface.get_value.endpoint == other.interface.get_value.endpoint
    }

    fn report(&self) -> Operation<Option<StorageReport>> {
        let remote: Remote<StorageQueuingMetricsRequest> =
            Remote::at(&self.network, self.metrics());
        async move {
            let reply = remote.attempt(|reply| StorageQueuingMetricsRequest { reply });
            Ok(reply.await.ok().map(|reply| StorageReport {
                queue: QueueReport {
                    instance: reply.instance,
                    durable: reply.bytes_durable,
                    input: reply.bytes_input,
                    space: space(&reply.storage),
                },
                version: reply.version.0,
                durable_version: reply.durable_version.0,
                processor_usage: reply.cpu_usage,
                disk_usage: reply.disk_usage,
                busiest: reply
                    .busiest_tags
                    .iter()
                    .map(|busy| BusyTag {
                        tag: tag(&busy.tag),
                        rate: busy.rate,
                        busyness: busy.fractional_busyness,
                    })
                    .collect(),
            }))
        }
        .boxed_local()
    }

    fn recovery(&self) -> Operation<()> {
        until_available(self.network.clone(), self.metrics()).boxed_local()
    }

    fn charge(&self, ratekeeper: Id, bill: &WriteBill) -> Operation<()> {
        let place = self
            .network
            .station()
            .place(&self.interface.update_commit_cost());
        let busiest = bill.busiest.as_ref();
        let cost = busiest.map_or_else(WriteCost::default, |busiest| busiest.cost);
        let busiest_tag = busiest.map(|busiest| busiest.tag.text().clone());
        let busiest_tag = busiest_tag.unwrap_or_default();
        let (elapsed, total) = (bill.elapsed, bill.total_cost);
        let reported = match bill.significance {
            crustacean_ratekeeper::world::Significance::Major => Flag::On,
            crustacean_ratekeeper::world::Significance::Minor => Flag::Off,
        };
        let post_time = self.voice.now();
        let network = self.network.clone();
        let charged = async move {
            let charged = insist(network, place, |reply| UpdateCommitCostRequest {
                ratekeeper: uid(ratekeeper),
                post_time,
                elapsed,
                busiest_tag: busiest_tag.clone(),
                operations: cost.operations,
                cost: cost.cost,
                total_write_costs: total,
                reported,
                reply,
            });
            charged.await.map(drop)
        };
        begun(charged.boxed_local())
    }
}

#[derive(Clone)]
pub struct NativeLog {
    network: NativeNetwork,
    interface: Rc<TLogInterface>,
}

impl NativeLog {
    fn metrics(&self) -> Place {
        self.network
            .station()
            .place(&self.interface.get_queuing_metrics())
    }
}

impl LogServer for NativeLog {
    fn id(&self) -> Id {
        id(self.interface.id)
    }

    fn report(&self) -> Operation<Option<LogReport>> {
        let remote: Remote<TLogQueuingMetricsRequest> = Remote::at(&self.network, self.metrics());
        async move {
            let reply = remote.attempt(|reply| TLogQueuingMetricsRequest { reply });
            Ok(reply.await.ok().map(|reply| LogReport {
                queue: QueueReport {
                    instance: reply.instance,
                    durable: reply.bytes_durable,
                    input: reply.bytes_input,
                    space: space(&reply.storage),
                },
                version: reply.version.0,
            }))
        }
        .boxed_local()
    }

    fn recovery(&self) -> Operation<()> {
        until_available(self.network.clone(), self.metrics()).boxed_local()
    }
}

async fn within<T>(
    voice: Voice,
    patience: f64,
    work: impl Future<Output = Result<T, Fault>>,
) -> Result<Option<T>, Fault> {
    let late = voice.pause(patience, Priority::DEFAULT_DELAY);
    match select(Box::pin(work), late).await {
        Either::Left((answer, _)) => answer.map(Some),
        Either::Right((late, _)) => late.map(|()| None),
    }
}

pub struct NativeBlobWorker {
    voice: Voice,
    patience: f64,
    network: NativeNetwork,
    interface: BlobWorkerInterface,
}

impl BlobWorker for NativeBlobWorker {
    fn id(&self) -> Id {
        id(self.interface.id)
    }

    fn oldest_version(&self, latest: i64) -> Operation<Option<i64>> {
        let place = self
            .network
            .station()
            .place(&self.interface.get_minimum_version());
        let (network, voice) = (self.network.clone(), self.voice.clone());
        let patience = self.patience;
        async move {
            let asked = async {
                let reply = insist(network, place, |reply| MinimumBlobVersionRequest {
                    read_version: Version(latest),
                    reply,
                });
                unless_gone(reply.await).await.map(|reply| reply.version.0)
            };
            within(voice, patience, asked).await
        }
        .boxed_local()
    }
}

pub struct Ledger {
    database: NativeDatabase,
    transaction: RefCell<Rc<NativeTransaction>>,
}

impl Ledger {
    fn over(database: &NativeDatabase) -> Self {
        Self {
            database: database.clone(),
            transaction: RefCell::new(Rc::new(database.begin(Dialect::ReadsItsWrites))),
        }
    }

    fn current(&self) -> Rc<NativeTransaction> {
        self.transaction.borrow().clone()
    }

    fn renew(&self) {
        let fresh = self.database.begin(Dialect::ReadsItsWrites);
        self.transaction.replace(Rc::new(fresh));
    }

    fn claim(&self, privileges: &[Privilege]) {
        let transaction = self.current();
        privileges.iter().for_each(|privilege| {
            let claimed = transaction.claim(*privilege);
            claimed.expect("a fresh transaction takes every privilege");
        });
    }

    fn rows(&self, section: Section, most: usize) -> Operation<Vec<Row>> {
        let transaction = self.current();
        async move {
            let rows = transaction.scan(&keys(section)?, most).await?;
            let rows = rows.every().into_iter().map(|row| Row {
                key: row.key,
                value: row.value,
            });
            Ok(rows.collect())
        }
        .boxed_local()
    }

    fn retry(&self, fault: Fault) -> Operation<()> {
        self.current().recover(fault)
    }
}

impl Transaction for Ledger {
    fn restart(&self) {
        self.renew();
    }

    fn prepare(&self) {
        self.claim(&[
            Privilege::SystemKeys,
            Privilege::FirstInLine,
            Privilege::LockAware,
        ]);
    }

    fn get(&self, key: &[u8]) -> Operation<Option<Bytes>> {
        self.current().get(key)
    }

    fn scan(&self, section: Section) -> Operation<Vec<Row>> {
        self.rows(section, MOST_ROWS)
    }

    fn set(&self, key: &[u8], value: &[u8]) -> Result<(), Fault> {
        self.current().set(key, value)
    }

    fn watch(&self, key: &[u8]) -> Operation<()> {
        self.current().watch(key)
    }

    fn commit(&self) -> Operation<()> {
        self.current().commit()
    }

    fn recover(&self, fault: Fault) -> Operation<()> {
        self.retry(fault)
    }
}

pub struct NativeSurvey {
    voice: Voice,
    network: NativeNetwork,
    ledger: Ledger,
}

impl Survey for NativeSurvey {
    type Server = NativeStorage;

    fn restart(&self) {
        self.ledger.renew();
    }

    fn prepare(&self, access: Access) {
        match access {
            Access::Urgent | Access::Privileged => self.ledger.claim(&[
                Privilege::FirstInLine,
                Privilege::ReadSystemKeys,
                Privilege::LockAware,
            ]),
        }
    }

    fn servers(&self) -> Operation<Vec<NativeStorage>> {
        let rows = self.ledger.rows(SERVERS, MOST_ROWS);
        let (voice, network) = (self.voice.clone(), self.network.clone());
        async move {
            let rows = rows.await?;
            let servers = rows.iter().map(|row| {
                Ok(NativeStorage {
                    voice: voice.clone(),
                    network: network.clone(),
                    interface: Rc::new(server(&row.value)?),
                })
            });
            servers.collect()
        }
        .boxed_local()
    }

    fn blob_ranges(&self) -> Operation<BlobRanges> {
        let transaction = self.ledger.current();
        async move {
            let rows = transaction.scan(&keys(BLOB_RANGES)?, 1).await?;
            let rows: Vec<_> = rows.into();
            Ok(match rows.is_empty() {
                true => BlobRanges::Absent,
                false => BlobRanges::Present,
            })
        }
        .boxed_local()
    }

    fn recover(&self, fault: Fault) -> Operation<()> {
        self.ledger.retry(fault)
    }
}

pub struct Desks {
    pub rates: Inbox<RateInfoRequest>,
    pub halts: Inbox<HaltRatekeeperRequest>,
    pub costs: Inbox<ReportCommitCostsRequest>,
    pub failure: RefCell<Option<Inbox<ReplyPromise<Void>>>>,
}

#[derive(Clone)]
pub struct NativeWorld {
    pub household: Rc<Household>,
    pub voice: Voice,
    pub database: NativeDatabase,
    pub desks: Rc<Desks>,
}

impl Cluster for NativeWorld {
    type Transaction = Ledger;

    fn transaction(&self) -> Ledger {
        Ledger::over(&self.database)
    }

    fn tag(&self, text: Bytes) -> Tag {
        tag(&text)
    }

    fn impose(&self, imposition: Imposition<'_>) -> Result<Operation<()>, Fault> {
        let key = ThrottleKey::place(
            crustacean_ratekeeper::ledger::Origin::Automatic,
            Urgency::Default,
            imposition.tag.as_bytes(),
        );
        let value = ThrottleValue {
            rate: imposition.rate,
            expiration: imposition.expiration,
            duration: imposition.duration,
            cause: imposition.cause.into(),
        };
        let database = self.database.clone();
        let written = Shared::launch(async move {
            let value = value.encoded();
            let written = transact(&database, async |transaction| {
                transaction.claim(Privilege::SystemKeys)?;
                transaction.claim(Privilege::LockAware)?;
                transaction.set(&key, &value)
            });
            written.await
        });
        Ok(written.promised().boxed_local())
    }

    fn expire_throttles(&self) {
        let (database, voice) = (self.database.clone(), self.voice.clone());
        self.voice.spawn(Box::pin(async move {
            let expired = transact(&database, async |transaction| {
                transaction.claim(Privilege::SystemKeys)?;
                transaction.claim(Privilege::LockAware)?;
                let rows = transaction.scan(&keys(THROTTLES)?, MOST_ROWS).await?;
                let now = voice.now();
                let rows = rows.every();
                let old = rows.iter().filter(|row| {
                    let throttle = ThrottleValue::try_from(&row.value);
                    throttle.is_ok_and(|throttle| {
                        throttle.expiration != 0.0 && throttle.expiration <= now
                    })
                });
                let mut old = old.map(|row| KeyRange::single(row.key.clone()));
                old.try_for_each(|key| transaction.clear(&key))
            });
            expired.await.unwrap_or_default();
        }));
    }
}

fn health(grant: &RateGrant) -> HealthMetrics {
    let worst = grant.health.worst;
    let storage = grant.health.storage.iter();
    let log_queues = grant.health.log_queues.iter();
    HealthMetrics {
        worst_storage_queue: worst.storage_queue,
        worst_storage_durability_lag: worst.durability_lag,
        worst_log_queue: worst.log_queue,
        tps_limit: grant.limit,
        batch_limited: match grant.batch_supply {
            BatchSupply::Limited => Flag::On,
            BatchSupply::Ample => Flag::Off,
        },
        storage: storage
            .map(|(server, health)| ServerHealth {
                server: uid(*server),
                health: StorageHealth {
                    storage_queue: health.queue,
                    durability_lag: health.durability_lag,
                    disk_usage: health.disk_usage,
                    cpu_usage: health.processor_usage,
                },
            })
            .collect(),
        log_queues: log_queues
            .map(|(log, bytes)| LogQueue {
                log: uid(*log),
                bytes: *bytes,
            })
            .collect(),
        limiting_storage_queue: worst.limiting_storage_queue,
        limiting_storage_durability_lag: worst.limiting_durability_lag,
    }
}

fn throttles(clients: &[ClientLimits], now: f64) -> Vec<PriorityThrottles> {
    let priorities = [
        (Urgency::Batch, TransactionPriority::Batch),
        (Urgency::Default, TransactionPriority::Default),
        (Urgency::Immediate, TransactionPriority::Immediate),
    ];
    let throttles = priorities.map(|(urgency, priority)| PriorityThrottles {
        priority,
        throttles: clients
            .iter()
            .filter_map(|client| {
                let limit = client.limits.get(&urgency)?;
                Some(TagThrottle {
                    tag: client.tag.text().clone(),
                    limits: ThrottleLimits {
                        tps_rate: limit.rate,
                        expiration: limit.expiration - now,
                    },
                })
            })
            .collect(),
    });
    let present = throttles.into_iter();
    present
        .filter(|throttled| !throttled.throttles.is_empty())
        .collect()
}

fn granted(grant: &RateGrant, now: f64) -> RateInfoReply {
    RateInfoReply {
        transaction_rate: grant.rate,
        batch_transaction_rate: grant.batch_rate,
        lease_duration: grant.lease,
        health: health(grant),
        client_throttles: match &grant.throttling {
            Throttling::Clients(clients) => Some(throttles(clients, now)),
            Throttling::Proxies(_) | Throttling::Unchanged => None,
        },
        proxy_throttles: match &grant.throttling {
            Throttling::Proxies(quotas) => Some(
                quotas
                    .iter()
                    .map(|quota| TagRate {
                        tag: quota.tag.text().clone(),
                        rate: quota.rate,
                    })
                    .collect(),
            ),
            Throttling::Clients(_) | Throttling::Unchanged => None,
        },
    }
}

impl World for NativeWorld {
    type Storage = NativeStorage;
    type Log = NativeLog;
    type Blob = NativeBlobWorker;
    type Survey = NativeSurvey;

    fn survey(&self) -> NativeSurvey {
        NativeSurvey {
            voice: self.voice.clone(),
            network: self.household.network.clone(),
            ledger: Ledger::over(&self.database),
        }
    }

    fn blank_survey(&self) -> NativeSurvey {
        self.survey()
    }

    fn view(&self) -> View<NativeLog> {
        let news = self.household.news.get();
        let logs = news.as_ref().map(|news| news.0.log_system.log_sets.clone());
        let sets = logs.unwrap_or_default();
        let local = sets.iter().filter(|set| set.is_local == Flag::On);
        let logs = local.flat_map(|set| &set.logs);
        let logs = logs.filter_map(|log| log.interface.clone());
        let distant = sets.iter().filter(|set| set.is_local == Flag::Off);
        let mut distant = distant.flat_map(|set| &set.logs);
        let remote = distant.find_map(|log| log.interface.as_ref());
        let remote = remote.and_then(|log| {
            let mut places = log.locality.entries.iter();
            let place = places.find(|entry| entry.key == b"dcid"[..])?;
            place.value.clone()
        });
        let is_accepting = news.is_some_and(|news| {
            news.0.recovery_state as i32 >= RecoveryState::AcceptingCommits as i32
        });
        View {
            logs: logs
                .map(|log| NativeLog {
                    network: self.household.network.clone(),
                    interface: Rc::new(log),
                })
                .collect(),
            remote,
            service: match is_accepting {
                true => Service::Accepting,
                false => Service::Recovering,
            },
        }
    }

    fn change(&self) -> Operation<()> {
        self.household.news.next_change().boxed_local()
    }

    fn rate_request(&self) -> Operation<RateRequest> {
        let (desks, voice) = (self.desks.clone(), self.voice.clone());
        async move {
            let Asked { request, caller } = desks.rates.next().await?;
            Ok(RateRequest {
                requester: id(request.requester),
                released: Released {
                    total: request.released_transactions,
                    batch: request.released_batch_transactions,
                },
                version: request.version.0,
                tags: request
                    .throttled_tags
                    .iter()
                    .map(|counted| TagRequests {
                        tag: tag(&counted.tag),
                        count: counted.count as i32,
                    })
                    .collect(),
                detail: match request.detailed {
                    Flag::On => Detail::Complete,
                    Flag::Off => Detail::Summary,
                },
                reply: Box::new(move |grant| {
                    caller.answer(Ok(granted(&grant, voice.now())));
                }),
            })
        }
        .boxed_local()
    }

    fn halt_request(&self) -> Operation<HaltRequest> {
        let desks = self.desks.clone();
        async move {
            let Asked { request, caller } = desks.halts.next().await?;
            Ok(HaltRequest {
                requester: id(request.requester),
                reply: Box::new(move |()| caller.answer(Ok(Void {}))),
            })
        }
        .boxed_local()
    }

    fn cost_report(&self) -> Operation<CostReport> {
        let desks = self.desks.clone();
        async move {
            let Asked { request, caller } = desks.costs.next().await?;
            let costs = request.costs.iter().flat_map(|costs| {
                costs.tags.iter().map(|charged| ServerCost {
                    server: id(costs.server),
                    tag: tag(&charged.tag),
                    cost: WriteCost {
                        operations: charged.cost.operations,
                        cost: charged.cost.cost,
                    },
                })
            });
            Ok(CostReport {
                costs: costs.collect(),
                reply: Box::new(move |()| caller.answer(Ok(Void {}))),
            })
        }
        .boxed_local()
    }

    fn answer_health_checks(&self) -> Operation<()> {
        let inbox = self.desks.failure.take();
        async move {
            let inbox = inbox.ok_or(Fault::INTERNAL)?;
            await_failure(inbox).await
        }
        .boxed_local()
    }

    fn announce_role(&self) -> Operation<()> {
        let role = crustacean_worker::role::Role::Ratekeeper;
        refresh(self.voice.host.clone(), role, self.voice.id).boxed_local()
    }

    fn blob_fleet(&self) -> Operation<Fleet<NativeBlobWorker>> {
        let (database, voice) = (self.database.clone(), self.voice.clone());
        let network = self.household.network.clone();
        let patience = self.household.knobs.get(&table::BLOB_WORKER_TIMEOUT);
        async move {
            let read = transact(&database, async |transaction| {
                transaction.claim(Privilege::FirstInLine)?;
                transaction.claim(Privilege::ReadSystemKeys)?;
                transaction.claim(Privilege::LockAware)?;
                let rows = transaction.scan(&keys(BLOB_WORKERS)?, MOST_ROWS).await?;
                Ok((rows.every(), transaction.read_version().await?))
            });
            let (rows, version) = read.await?;
            let workers = rows.iter().map(|row| {
                let listed = row.value.slice(PROTOCOL.min(row.value.len())..);
                let interface = decode(listed)
                    .map_err(|_| Fault::violated("a listed blob worker can be read"))?;
                Ok(NativeBlobWorker {
                    voice: voice.clone(),
                    patience,
                    network: network.clone(),
                    interface,
                })
            });
            Ok(Fleet {
                workers: workers.collect::<Result<_, Fault>>()?,
                version: version.0,
            })
        }
        .boxed_local()
    }

    fn blocked_assignments(&self) -> Option<Operation<Option<i64>>> {
        let news = self.household.news.get()?;
        let manager = news.0.blob_manager.as_ref()?;
        let place = self.household.network.station().place(&manager.get_blocked);
        let (network, voice) = (self.household.network.clone(), self.voice.clone());
        let patience = self.household.knobs.get(&table::BLOB_WORKER_TIMEOUT);
        let asked = async move {
            let asked = async {
                let reply = insist(network, place, |reply| BlobManagerBlockedRequest { reply });
                unless_gone(reply.await)
                    .await
                    .map(|reply| reply.assignments)
            };
            within(voice, patience, asked).await
        };
        Some(asked.boxed_local())
    }

    fn pace(&self) -> Pace {
        Pace::Ordinary
    }

    fn discard_id(&self) {}

    fn publish_throughput(&self, _transactions: f64) {}

    fn publish_limit(&self, _figures: &Figures, _unbounded: f64) {}

    fn publish_figures(&self, figures: &Figures, census: &Census, batch_throughput: f64) {
        let kind = match figures.supply {
            Supply::Normal => c"RkUpdate",
            Supply::Batch => c"RkUpdateBatch",
        };
        let culprit = match figures.culprit {
            Id::NONE => String::new(),
            culprit => culprit.brief(),
        };
        let update = Event::info(kind)
            .detail(c"TPSLimit", figures.tps_limit)
            .detail(c"Reason", figures.reason as i64)
            .detail(c"ReasonServerID", culprit)
            .detail(c"ReleasedTPS", figures.released_tps)
            .detail(c"ReleasedBatchTPS", batch_throughput)
            .detail(c"TPSBasis", figures.tps_basis)
            .detail(c"StorageServers", i64::from(figures.storage_servers))
            .detail(c"GrvProxies", figures.grv_proxies as i64)
            .detail(c"TLogs", i64::from(figures.logs))
            .detail(
                c"WorstFreeSpaceStorageServer",
                figures.worst_free_space_storage,
            )
            .detail(c"WorstFreeSpaceTLog", figures.worst_free_space_log)
            .detail(c"WorstStorageServerQueue", figures.worst_storage_queue)
            .detail(
                c"LimitingStorageServerQueue",
                figures.limiting_storage_queue,
            )
            .detail(c"WorstTLogQueue", figures.worst_log_queue)
            .detail(c"TotalDiskUsageBytes", figures.disk_usage)
            .detail(c"WorstStorageServerVersionLag", figures.worst_version_lag)
            .detail(
                c"LimitingStorageServerVersionLag",
                figures.limiting_version_lag,
            )
            .detail(
                c"WorstStorageServerDurabilityLag",
                figures.worst_durability_lag,
            )
            .detail(
                c"LimitingStorageServerDurabilityLag",
                figures.limiting_durability_lag,
            )
            .detail(c"TagsAutoThrottled", census.automatic)
            .detail(c"TagsAutoThrottledBusyRead", i64::from(census.busy_reads))
            .detail(c"TagsAutoThrottledBusyWrite", i64::from(census.busy_writes))
            .detail(c"TagsManuallyThrottled", census.manual)
            .detail(
                c"AutoThrottlingEnabled",
                i64::from(census.automation == Automation::Enabled),
            )
            .tracked(kind.to_string_lossy().into_owned());
        self.voice.report(update);
    }
}
