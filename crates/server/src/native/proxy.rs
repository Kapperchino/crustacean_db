use std::{
    collections::HashMap,
    net::SocketAddr,
    sync::{Arc, Mutex, PoisonError},
};

use bytes::Bytes;
use crustacean_core::{
    error::ErrorCode,
    key::KeyRange,
    mutation::{Mutation, Operation},
    protocol::{CommitRequest, Continuation, Outcome, Row},
    system::{DATABASE_LOCKED, GLOBAL_CONFIG, METADATA_VERSION, TENANT_NAMES},
    tuple,
    version::Version,
};
use crustacean_wire::{
    domain::Flag,
    interface::{
        common::{NO_TENANT, RangeResult, VersionVector, Void},
        proxy::{
            CommitId, CommitTransactionRequest, ExclusionSafetyReply, ExclusionSafetyRequest,
            ExpireIdempotencyId, GetReadVersionReply, GetReadVersionRequest, GlobalConfigReply,
            GlobalConfigRequest, HealthMetricsReply, HealthMetricsRequest, KeyLocationsReply,
            KeyLocationsRequest, MutationRecord, Shard, SnapshotRequest, TenantIdReply,
            TenantIdRequest,
        },
    },
};

use crate::{
    engine::{Guard, Proposal},
    idempotency::{IdempotencyId, RECORD_HEADER, record_key, recorded_ids},
    native::{
        cluster::{Cluster, Settings},
        scene::{Scene, tenant_record},
    },
    service::Service,
};

const LOCK_AWARE: u32 = 1;
const UNREPORTED_VERSION: Version = Version(-1);

#[derive(Clone)]
pub struct Proxy {
    service: Service,
    cluster: Cluster,
    expired: Arc<Mutex<HashMap<Bytes, usize>>>,
}

fn detached(record: &MutationRecord) -> MutationRecord {
    MutationRecord {
        kind: record.kind,
        first: Bytes::copy_from_slice(&record.first),
        second: Bytes::copy_from_slice(&record.second),
    }
}

impl Proxy {
    pub fn new(service: Service, cluster: Cluster) -> Self {
        Self {
            service,
            cluster,
            expired: Arc::default(),
        }
    }

    pub async fn read_version(
        &self,
        _: GetReadVersionRequest,
    ) -> Result<GetReadVersionReply, ErrorCode> {
        let moment = self.service.now()?;
        Ok(GetReadVersionReply {
            process_busy_time: 0,
            version: moment.version,
            locked: Flag::raised_by(moment.snapshot.get(DATABASE_LOCKED)),
            metadata_version: moment.snapshot.get(METADATA_VERSION).cloned(),
            tag_throttles: Vec::new(),
            mid_shard_size: 0,
            default_throttled: Flag::Off,
            batch_throttled: Flag::Off,
            version_vector: VersionVector {
                newest: UNREPORTED_VERSION,
            },
            proxy: self.cluster.grv_proxy,
            tag_throttled_duration: 0.0,
        })
    }

    pub async fn health(&self, _: HealthMetricsRequest) -> Result<HealthMetricsReply, ErrorCode> {
        Ok(HealthMetricsReply::idle())
    }

    pub async fn global_config(
        &self,
        request: GlobalConfigRequest,
    ) -> Result<GlobalConfigReply, ErrorCode> {
        let snapshot = self.service.now()?.snapshot;
        let entries = KeyRange::starting_with(Bytes::from_static(GLOBAL_CONFIG));
        Some(Settings::read(&snapshot).global_config_version())
            .filter(|version| request.last_known <= *version)
            .map(|version| GlobalConfigReply {
                entries: RangeResult {
                    rows: snapshot.within(&entries).map(Row::from).collect(),
                    more: Continuation::Exhausted,
                    read_through: None,
                    read_to_begin: Flag::Off,
                    read_through_end: Flag::Off,
                },
                version,
            })
            .ok_or(ErrorCode::FUTURE_VERSION)
    }

    pub async fn locate(
        &self,
        address: SocketAddr,
        request: KeyLocationsRequest,
    ) -> Result<KeyLocationsReply, ErrorCode> {
        let moment = self
            .service
            .reaching(request.minimum_tenant_version)
            .await?;
        let scene = Scene::new(moment, &request.tenant)?;
        Ok(KeyLocationsReply {
            shards: vec![Shard {
                range: scene.territory().clone(),
                servers: vec![self.cluster.storage_server(address)],
            }],
            testing_pairs: Vec::new(),
            server_tags: Vec::new(),
        })
    }

    pub async fn tenant_id(&self, request: TenantIdRequest) -> Result<TenantIdReply, ErrorCode> {
        let moment = self
            .service
            .reaching(request.minimum_tenant_version)
            .await?;
        moment
            .snapshot
            .get(&[TENANT_NAMES, &tuple::bytes(&request.name)].concat())
            .and_then(|id| tuple::integer(id))
            .map(|id| TenantIdReply { id })
            .ok_or(ErrorCode::TENANT_NOT_FOUND)
    }

    pub async fn exclusion_safety(
        &self,
        _: ExclusionSafetyRequest,
    ) -> Result<ExclusionSafetyReply, ErrorCode> {
        Ok(ExclusionSafetyReply { safe: Flag::Off })
    }

    pub async fn snapshot(&self, _: SnapshotRequest) -> Result<Void, ErrorCode> {
        Err(ErrorCode::SNAP_PATH_NOT_WHITELISTED)
    }

    pub async fn commit(&self, request: CommitTransactionRequest) -> Result<CommitId, ErrorCode> {
        let transaction = &request.transaction;
        let lock = (request.flags & LOCK_AWARE == 0).then(Guard::unlocked);
        let tenant = Some(request.tenant.id)
            .filter(|id| *id != NO_TENANT)
            .map(|id| Guard::present(tenant_record(id), ErrorCode::TENANT_NOT_FOUND));
        let outcome = self
            .service
            .commit(Proposal {
                request: CommitRequest {
                    read_version: transaction.read_snapshot,
                    reads: transaction.read_conflicts.clone(),
                    writes: transaction.write_conflicts.clone(),
                    operations: transaction
                        .mutations
                        .iter()
                        .map(|record| detached(record).operation())
                        .collect::<Result<_, _>>()?,
                },
                guards: lock.into_iter().chain(tenant).collect(),
                idempotency: IdempotencyId::new(&request.idempotency_id),
            })
            .await?;
        match (outcome, transaction.report_conflicting_keys) {
            (Outcome::Committed(stamp), _) => Ok(CommitId {
                version: stamp.version,
                batch: stamp.batch,
                metadata_version: self
                    .service
                    .at(stamp.version)
                    .await?
                    .get(METADATA_VERSION)
                    .cloned(),
                conflicting_ranges: None,
            }),
            (Outcome::Conflicted(_), Flag::Off) => Err(ErrorCode::NOT_COMMITTED),
            (Outcome::Conflicted(ranges), Flag::On) => Ok(CommitId {
                version: UNREPORTED_VERSION,
                batch: 0,
                metadata_version: None,
                conflicting_ranges: Some(
                    transaction
                        .read_conflicts
                        .iter()
                        .enumerate()
                        .filter(|(_, range)| ranges.contains(range))
                        .map(|(index, _)| index as i32)
                        .collect(),
                ),
            }),
            (Outcome::Rejected(error), _) => Err(error),
        }
    }

    pub async fn expire(&self, request: ExpireIdempotencyId) -> Result<(), ErrorCode> {
        let key = record_key(request.commit_version, request.batch_high_byte);
        let recorded = self
            .service
            .at(request.commit_version)
            .await?
            .get(&key)
            .and_then(|record| record.get(RECORD_HEADER..))
            .map_or(0, recorded_ids);
        match self.count_expired(&key) < recorded {
            true => Ok(()),
            false => {
                self.forget_expired(&key);
                self.service.commit(clearing(key)).await.map(|_| ())
            }
        }
    }

    fn count_expired(&self, key: &Bytes) -> usize {
        let mut expired = self.expired.lock().unwrap_or_else(PoisonError::into_inner);
        let count = expired.entry(key.clone()).or_default();
        *count += 1;
        *count
    }

    fn forget_expired(&self, key: &Bytes) {
        self.expired
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(key);
    }
}

fn clearing(key: Bytes) -> Proposal {
    Proposal {
        request: CommitRequest {
            read_version: Version::default(),
            reads: Vec::new(),
            writes: vec![KeyRange::single(key.clone())],
            operations: vec![Operation::Plain(Mutation::ClearRange(KeyRange::single(
                key,
            )))],
        },
        guards: Vec::new(),
        idempotency: None,
    }
}
