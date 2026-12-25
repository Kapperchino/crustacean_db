use bytes::Bytes;
use crustacean_core::{error::ErrorCode, protocol::Continuation};
use crustacean_wire::interface::{
    common::{NO_TENANT, TenantInfo},
    proxy::{ShardMetrics, ShardMetricsReply, ShardMetricsRequest},
    storage::{
        ReadHotRangesReply, ReadHotRangesRequest, SplitMetricsReply, SplitMetricsRequest,
        SplitRangeReply, SplitRangeRequest, StorageMetrics, StorageMetricsReply,
        StorageMetricsRequest, WaitMetricsRequest,
    },
};

use crate::{native::scene::Scene, service::Service};

const SMALLEST_SPLIT: i32 = 200_000;
const CAPACITY: i64 = 1 << 40;
const NO_TENANCY: TenantInfo = TenantInfo {
    id: NO_TENANT,
    token: None,
};

#[derive(Clone)]
pub struct Surveyor {
    service: Service,
}

fn of_bytes(bytes: i64) -> StorageMetrics {
    StorageMetrics {
        bytes,
        bytes_written_per_ksecond: 0,
        ios_per_ksecond: 0,
        bytes_read_per_ksecond: 0,
        operations_read_per_ksecond: 0,
    }
}

impl Surveyor {
    pub fn new(service: Service) -> Self {
        Self { service }
    }

    fn scene(&self) -> Result<Scene, ErrorCode> {
        self.service
            .now()
            .and_then(|moment| Scene::new(moment, &NO_TENANCY))
    }

    pub async fn wait(&self, request: WaitMetricsRequest) -> Result<StorageMetrics, ErrorCode> {
        let accepted = request.minimum.bytes..=request.maximum.bytes;
        self.service
            .until(|moment| {
                Scene::new(moment.clone(), &request.tenant)
                    .map(|scene| {
                        let bytes = scene.size(&scene.within(&request.range));
                        (!accepted.contains(&bytes)).then(|| of_bytes(bytes))
                    })
                    .transpose()
            })
            .await?
    }

    pub async fn split_points(
        &self,
        request: SplitRangeRequest,
    ) -> Result<SplitRangeReply, ErrorCode> {
        let scene = Scene::new(self.service.now()?, &request.tenant)?;
        Ok(SplitRangeReply {
            split_points: scene.split_points(
                &scene.within(&request.range),
                usize::try_from(request.chunk_size).unwrap_or(1),
            ),
        })
    }

    pub async fn split(
        &self,
        request: SplitMetricsRequest,
    ) -> Result<SplitMetricsReply, ErrorCode> {
        let scene = self.scene()?;
        let smallest = request.minimum_split_bytes.unwrap_or(SMALLEST_SPLIT);
        let chunk = request.limits.bytes.max(i64::from(smallest));
        let splits = scene.split_points(&request.range, usize::try_from(chunk).unwrap_or(1));
        let last = splits.last().unwrap_or(request.range.begin()).clone();
        Ok(SplitMetricsReply {
            used: of_bytes(scene.size(&request.range.since(&last))),
            splits,
            more: Continuation::Exhausted,
        })
    }

    pub async fn hot_ranges(
        &self,
        _: ReadHotRangesRequest,
    ) -> Result<ReadHotRangesReply, ErrorCode> {
        Ok(ReadHotRangesReply { ranges: Vec::new() })
    }

    pub async fn storage(
        &self,
        _: StorageMetricsRequest,
    ) -> Result<StorageMetricsReply, ErrorCode> {
        let scene = self.scene()?;
        let bytes = scene.size(scene.territory());
        Ok(StorageMetricsReply {
            load: of_bytes(bytes),
            available: of_bytes(CAPACITY - bytes),
            capacity: of_bytes(CAPACITY),
            bytes_input_rate: 0.0,
            version_lag: 0,
            last_update: 0.0,
            bytes_durable: bytes,
            bytes_input: bytes,
        })
    }

    pub async fn shards(&self, _: ShardMetricsRequest) -> Result<ShardMetricsReply, ErrorCode> {
        let scene = self.scene()?;
        Ok(ShardMetricsReply {
            shards: vec![ShardMetrics {
                bytes: scene.size(scene.territory()),
                begin: Bytes::new(),
                bytes_per_ksecond: 0,
            }],
        })
    }
}
