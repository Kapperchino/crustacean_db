use std::{collections::HashSet, rc::Rc};

use bytes::Bytes;
use crustacean_commit_proxy::{
    batching::{Batch, BatchDesk, Lever},
    books::Books,
    catalog::Catalog,
    correspondence::{CostDesk, QuotaDesk},
    distribution::MetricsDesk,
    expiry::{IdempotencyDesk, IdempotencyKey, Notice, Tidings},
    granules::GranuleDesk,
    locations::LocationDesk,
    metadata::Occasion,
    pops::{Recruitment, RemoteDesk, RemoteLogs},
    proxy::{Burstiness, Meter, Pace, Proxy, Recovery, Tuning},
    rejoin::RejoinDesk,
    relay::{Receipt, broadcast},
    restoration::{Readiness, Restored, StateDesk},
    snapshots::SnapDesk,
    tenant_ids::TenantDesk,
    uid::Uid as Id,
    world::Row,
};
use crustacean_core::{key::KeyRange, tag::Locality, version::Version};
use crustacean_encryption::key::DomainId;
use crustacean_knobs::table;
use crustacean_native_network::{service::Remote, station::NativeNetwork};
use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_storage::table::Limits;
use crustacean_wire::interface::settings::EncryptionKind;
use crustacean_wire::{
    domain::Flag,
    interface::{
        blob_worker::BlobWorkerInterface,
        distributor::{DistributorSnapshotRequest, TenantsOverQuotaRequest},
        log::{TLogInterface, TLogQueuingMetricsRequest},
        proxy::{ExpireIdempotencyId, MutationRecord, TenantIdRequest},
        ratekeeper::ReportCommitCostsRequest,
    },
    packet::decode,
};
use futures::{FutureExt, future::pending};

use crate::{
    commit_call::CommitCall,
    copies::identity_key,
    granule_map::NativeGranuleMap,
    insistence::{begun, insist, unless_gone},
    key_ring::{Usage, ring},
    proxy_data::{Dispatched, ProxyData},
    proxy_queries::{
        GranuleCall, LocationCall, MetricsCall, Query, RejoinCall, Relayed, StatePiece, over_quota,
    },
    state_world::{StateWorld, proxy_id, wire_id},
    traces::trace,
    voice::Voice,
};

const PROTOCOL: usize = 8;
const STATE_END: &[u8] = b"\xff\xff";

#[derive(Clone)]
pub struct FrontDesk(pub Rc<ProxyData>);

impl Proxy for FrontDesk {
    type Host = Voice;
    type World = StateWorld;

    fn host(&self) -> &Voice {
        &self.0.voice
    }

    fn tuning(&self) -> Tuning {
        let knobs = &self.0.household.knobs;
        Tuning {
            tenants_waiting: knobs.get(&table::TENANT_ID_REQUEST_MAX_QUEUE_SIZE),
            locations_waiting: knobs.get(&table::KEY_LOCATION_MAX_QUEUE_SIZE),
            granules_waiting: knobs.get(&table::BLOB_GRANULE_LOCATION_MAX_QUEUE_SIZE),
            longest_wait: knobs.get(&table::FUTURE_VERSION_DELAY),
            remote_log_interval: knobs.get(&table::UPDATE_REMOTE_LOG_VERSION_INTERVAL),
            cost_report_interval: knobs.get(&table::REPORT_TRANSACTION_COST_ESTIMATION_DELAY),
            quota_interval: knobs.get(&table::CP_FETCH_TENANTS_OVER_STORAGE_QUOTA_INTERVAL) as f64,
            idempotency_lifetime: knobs.get(&table::IDEMPOTENCY_ID_IN_MEMORY_LIFETIME),
            burstiness_interval: knobs.get(&table::BURSTINESS_METRICS_LOG_INTERVAL),
            snapshot_backoff: knobs.get(&table::PREVENT_FAST_SPIN_DELAY),
            distribution_limit: knobs.get(&table::STORAGE_METRICS_SHARD_LIMIT) as i32,
            granule_limit: knobs.get(&table::BG_TOO_MANY_GRANULES) as i32,
            snapshot_retries: knobs.get(&table::SNAP_NETWORK_FAILURE_RETRY_LIMIT) as i32,
            restored_rows: knobs.get(&table::BUGGIFIED_ROW_LIMIT) as i32,
            restored_bytes: knobs.get(&table::APPLY_MUTATION_BYTES) as i32,
            burstiness: match knobs.get(&table::BURSTINESS_METRICS_ENABLED) {
                true => Burstiness::Logged,
                false => Burstiness::Ignored,
            },
        }
    }

    fn pace(&self) -> Pace {
        Pace::Hurried
    }

    fn books(&self) -> &Books {
        &self.0.books
    }

    fn recovery(&self) -> Recovery {
        let news = self.0.news.get();
        Recovery(news.map_or(0, |news| news.0.recovery_state as i32))
    }

    fn changed(&self) -> Operation<()> {
        self.0.news.next_change().boxed_local()
    }

    fn store(&self) -> StateWorld {
        self.0.world.clone()
    }

    fn consult<T>(&self, read: impl FnOnce(&Catalog<StateWorld>) -> T) -> T {
        read(&self.0.catalog.borrow())
    }

    fn ready(&self) -> Operation<()> {
        self.0.restored.promised().boxed_local()
    }

    fn last_assigned(&self) -> Version {
        self.0.stats.last_assigned.get()
    }

    fn version(&self) -> Version {
        self.0.stats.version.get()
    }

    fn reached(&self, version: Version) -> Operation<()> {
        self.0.stats.version.at_least(version).boxed_local()
    }

    fn request_commit(&self) {
        self.0.lever.set(Lever::Pulled);
    }

    fn count(&self, meter: Meter) {
        self.0.stats.add(meter.into(), 1);
    }

    fn total(&self, meter: Meter) -> i64 {
        self.0.stats.total(meter.into())
    }

    fn adopt(&self, work: Operation<()>) {
        self.0.crew.add(work);
    }
}

impl BatchDesk for FrontDesk {
    type Query = CommitCall;

    fn next_commit(&self) -> Operation<CommitCall> {
        let data = self.0.clone();
        async move {
            let asked = data.inboxes.commits.next().await?;
            Ok(CommitCall::new(&data.voice, asked))
        }
        .boxed_local()
    }

    fn batch_interval(&self) -> f64 {
        self.0.interval.get()
    }

    fn held_bytes(&self) -> i64 {
        self.0.stats.held_bytes.get()
    }

    fn hold(&self, bytes: i64) {
        let held = &self.0.stats.held_bytes;
        held.set(held.get() + bytes);
    }

    fn welcome(&self, call: &CommitCall) {
        call.request.debug_id.into_iter().for_each(|id| {
            let location = "CommitProxyServer.batcher";
            trace(&self.0.voice, c"CommitDebug", id, location);
        });
    }

    fn lever(&self) -> Lever {
        self.0.lever.get()
    }

    fn lever_moved(&self) -> Operation<()> {
        self.0.lever.next_change().boxed_local()
    }

    fn reset_lever(&self) {
        self.0.lever.set(Lever::Resting);
    }

    fn commit(&self, batch: Batch<CommitCall>) {
        self.0.batches.put(Dispatched {
            bytes: batch.bytes(),
            calls: batch.into_queries(),
        });
    }
}

impl TenantDesk for FrontDesk {
    type Query = Query<TenantIdRequest>;

    fn next_tenant_query(&self) -> Operation<Self::Query> {
        let data = self.0.clone();
        async move { data.inboxes.tenants.next().await.map(Query) }.boxed_local()
    }
}

impl LocationDesk for FrontDesk {
    type Query = LocationCall;

    fn next_location_query(&self) -> Operation<LocationCall> {
        let data = self.0.clone();
        async move { data.inboxes.locations.next().await.map(LocationCall::from) }.boxed_local()
    }
}

impl GranuleDesk for FrontDesk {
    type Query = GranuleCall;
    type Map = NativeGranuleMap;

    fn next_granule_query(&self) -> Operation<GranuleCall> {
        let data = self.0.clone();
        async move {
            let asked = data.inboxes.granules.next().await?;
            Ok(GranuleCall::new(&data, asked))
        }
        .boxed_local()
    }

    fn closed_map(&self) -> NativeGranuleMap {
        NativeGranuleMap::closed(self.0.database.clone())
    }

    fn knows_worker(&self, id: Id) -> bool {
        self.0.blob_workers.borrow().contains_key(&id)
    }

    fn meet_worker(&self, listing: &[u8]) -> Result<(), Fault> {
        let listing = listing.get(PROTOCOL..).unwrap_or_default();
        let worker: BlobWorkerInterface = decode(Bytes::copy_from_slice(listing))
            .map_err(|_| Fault::violated("a listed blob worker is readable"))?;
        let id = proxy_id(worker.id);
        self.0.blob_workers.borrow_mut().insert(id, worker);
        Ok(())
    }
}

impl RejoinDesk for FrontDesk {
    type Query = RejoinCall;

    fn next_rejoin_query(&self) -> Operation<RejoinCall> {
        let data = self.0.clone();
        async move {
            let asked = data.inboxes.rejoins.next().await?;
            Ok(RejoinCall::new(&data, asked))
        }
        .boxed_local()
    }
}

impl MetricsDesk for FrontDesk {
    type Query = MetricsCall;

    fn next_metrics_query(&self) -> Operation<MetricsCall> {
        let data = self.0.clone();
        async move {
            let asked = data.inboxes.metrics.next().await?;
            Ok(MetricsCall::new(&data, asked))
        }
        .boxed_local()
    }
}

pub struct RemoteCrew {
    network: NativeNetwork,
    logs: Vec<Option<TLogInterface>>,
}

impl RemoteLogs for RemoteCrew {
    fn recruitment(&self) -> Recruitment {
        match self.logs.iter().all(Option::is_some) {
            true => Recruitment::Complete,
            false => Recruitment::Partial,
        }
    }

    fn versions(&self) -> Vec<Operation<Version>> {
        let logs = self.logs.iter().flatten();
        logs.map(|log| {
            let network = self.network.clone();
            let place = network.station().place(&log.get_queuing_metrics());
            let asked = async move {
                let asked = insist(network, place, |reply| TLogQueuingMetricsRequest { reply });
                unless_gone(asked.await).await.map(|reply| reply.version)
            };
            begun(asked.boxed_local())
        })
        .collect()
    }
}

impl RemoteDesk for FrontDesk {
    type Logs = RemoteCrew;

    fn remote_logs(&self) -> Option<RemoteCrew> {
        let news = self.0.news.get()?;
        let mut sets = news.0.log_system.log_sets.iter();
        let remote = sets.find(|set| set.is_local == Flag::Off)?;
        Some(RemoteCrew {
            network: self.0.network().clone(),
            logs: remote
                .logs
                .iter()
                .map(|log| log.interface.clone())
                .collect(),
        })
    }

    fn pop_remotely(&self, through: Version) {
        let logs = self.0.log_system();
        logs.pop_state(through, Locality::REMOTE_LOG);
    }
}

impl CostDesk for FrontDesk {
    fn ratekeeper(&self) -> Option<Id> {
        let news = self.0.news.get()?;
        let ratekeeper = news.0.ratekeeper.as_ref();
        ratekeeper.map(|ratekeeper| proxy_id(ratekeeper.id))
    }

    fn report_costs(&self) -> Operation<()> {
        let news = self.0.news.get();
        let ratekeeper = news.and_then(|news| news.0.ratekeeper.clone());
        let network = self.0.network().clone();
        let costs = self.0.take_bill();
        ratekeeper.map_or(pending().boxed_local(), |ratekeeper| {
            let place = network.station().place(&ratekeeper.report_commit_costs);
            async move {
                let asked = insist(network, place, |reply| ReportCommitCostsRequest {
                    costs: costs.clone(),
                    reply,
                });
                unless_gone(asked.await).await.map(drop)
            }
            .boxed_local()
        })
    }
}

impl QuotaDesk for FrontDesk {
    fn distributor(&self) -> Option<Id> {
        let news = self.0.news.get()?;
        let distributor = news.0.distributor.as_ref();
        distributor.map(|distributor| proxy_id(distributor.id))
    }

    fn tenants_over_quota(&self) -> Operation<HashSet<i64>> {
        let news = self.0.news.get();
        let distributor = news.and_then(|news| news.0.distributor.clone());
        let network = self.0.network().clone();
        distributor.map_or(pending().boxed_local(), |distributor| {
            let place = network.station().place(&distributor.get_tenants_over_quota);
            async move {
                let asked = insist(network, place, |reply| TenantsOverQuotaRequest { reply });
                let reply = unless_gone(asked.await).await?;
                Ok(over_quota(reply.tenants))
            }
            .boxed_local()
        })
    }
}

impl IdempotencyDesk for FrontDesk {
    fn next_expired(&self) -> Operation<Tidings> {
        let data = self.0.clone();
        async move {
            let ExpireIdempotencyId {
                commit_version,
                batch_high_byte,
                ..
            } = data.inboxes.expired.next().await?;
            Ok(Tidings {
                key: IdempotencyKey {
                    version: commit_version,
                    batch: batch_high_byte,
                },
                notice: Notice::Expired,
            })
        }
        .boxed_local()
    }

    fn next_expected(&self) -> Operation<Tidings> {
        let data = self.0.clone();
        async move { data.expected.next().await }.boxed_local()
    }

    fn clear_idempotency_ids(&self, IdempotencyKey { version, batch }: IdempotencyKey) {
        let range = KeyRange::single(identity_key(version, batch));
        let clear = MutationRecord::clear(&range).expanded();
        self.0.idempotency_clears.borrow_mut().push(clear);
    }
}

impl SnapDesk for FrontDesk {
    fn distribute_snapshot(&self, payload: &[u8], id: Id) -> Option<Operation<()>> {
        let news = self.0.news.get()?;
        let network = self.0.network();
        let door = &news.0.distributor.as_ref()?.snapshot;
        let remote = Remote::at(network, network.station().place(door));
        let command = Bytes::copy_from_slice(payload);
        let asked = async move {
            let request = |reply| DistributorSnapshotRequest {
                command,
                id: wire_id(id),
                reply,
                debug_id: None,
            };
            remote.attempt(request).await.map(drop)
        };
        Some(asked.boxed_local())
    }
}

impl StateDesk for FrontDesk {
    type Part = StatePiece;

    fn readiness(&self) -> Readiness {
        match self.0.restored.is_settled() {
            true => Readiness::Ready,
            false => Readiness::Unready,
        }
    }

    fn keep(&self, part: &StatePiece) {
        self.0.world.set_all(part.rows());
        self.0.crew.add(self.0.world.store.clone().commit());
    }

    fn pass_on(&self, part: StatePiece) {
        let relayed = Relayed::new(self.0.network(), part);
        let fanout = self.0.knob(&table::TXN_STATE_SEND_AMOUNT) as usize;
        let passed = broadcast(relayed, fanout, Receipt::Expected);
        self.0.crew.add(passed);
    }

    fn system_ciphers(&self) -> Option<Operation<()>> {
        let ring = ring(&self.0.household, Usage::Log);
        match self.0.terms.encryption.kind {
            EncryptionKind::Disabled => None,
            EncryptionKind::DomainAware | EncryptionKind::ClusterAware => {
                Some(async move { ring.latest(&[DomainId::SYSTEM]).await.map(drop) }.boxed_local())
            }
        }
    }

    fn rows_from(&self, begin: &[u8]) -> Vec<Row> {
        let limits = Limits {
            rows: self.0.knob(&table::BUGGIFIED_ROW_LIMIT) as usize,
            bytes: self.0.knob(&table::APPLY_MUTATION_BYTES),
        };
        let keys = KeyRange::new(Bytes::copy_from_slice(begin), Bytes::from_static(STATE_END));
        let keys = keys.unwrap_or_else(|_| KeyRange::until_key(Bytes::new()));
        self.0.world.scan_some(&keys, limits)
    }

    fn restore(&self, rows: &[Row]) -> Result<(), Fault> {
        let rows = rows.iter();
        let sets = rows.map(|row| MutationRecord::set(row.key.clone(), row.value.clone()));
        let sets: Vec<MutationRecord> = sets.collect();
        let recovered = self.0.apply(&sets, Occasion::Recovery, Version(0), None);
        recovered.map(drop)
    }

    fn restored(&self, restored: Restored) {
        self.0.standing.replace(restored);
        self.0.world.store.start_journaling();
    }
}
