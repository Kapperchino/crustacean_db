use std::time::Duration;

use anyhow::Result;
use bytes::Bytes;
use crustacean_core::{
    error::ErrorCode,
    mapper::{Mapper, Target},
    protocol::{Continuation, Row},
    selector::KeySelector,
    version::Version,
};
use crustacean_wire::{
    domain::Flag,
    interface::{
        common::{RangeResult, Rows, TenantInfo},
        storage::{
            GetKeyReply, GetKeyRequest, GetKeyValuesReply, GetKeyValuesRequest,
            GetMappedKeyValuesReply, GetMappedKeyValuesRequest, GetValueReply, GetValueRequest,
            KeyValuesStreamRequest, Mapped, MappedRange, MappedRow, MappedValue, WatchValueReply,
            WatchValueRequest,
        },
    },
    peer::Peer,
};
use tokio::time::timeout;

use crate::{
    native::{
        scene::{Limits, Scene},
        streaming::RangeStream,
    },
    query::Page,
    service::{Moment, Service},
};

const LATEST: Version = Version(-2);
const PENALTY: f64 = 1.0;
const PART_BYTES: usize = 80_000;
const LOOKUP_ROWS: i32 = 2_000;
const LOOKUP_BYTES: usize = 10_000_000;
const PARALLEL_LOOKUPS: usize = 10;
const INDEX_SHARE: usize = 5;
const WATCH_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Clone)]
pub struct StorageServer {
    service: Service,
}

struct Lookup {
    mapped: Mapped,
    size: usize,
}

impl StorageServer {
    pub fn new(service: Service) -> Self {
        Self { service }
    }

    async fn scene(&self, version: Version, tenant: &TenantInfo) -> Result<Scene, ErrorCode> {
        let moment = match version {
            LATEST => self.service.now(),
            version => self
                .service
                .at(version)
                .await
                .map(|snapshot| Moment { version, snapshot }),
        }?;
        Scene::new(moment, tenant)
    }

    pub async fn get(&self, request: GetValueRequest) -> Result<GetValueReply, ErrorCode> {
        let scene = self.scene(request.version, &request.tenant).await?;
        Ok(GetValueReply::found(scene.get(&request.key).cloned()))
    }

    pub async fn resolve(&self, request: GetKeyRequest) -> Result<GetKeyReply, ErrorCode> {
        let scene = self.scene(request.version, &request.tenant).await?;
        Ok(GetKeyReply::found(scene.resolve(&request.selector)))
    }

    pub async fn range(
        &self,
        request: GetKeyValuesRequest,
    ) -> Result<GetKeyValuesReply, ErrorCode> {
        let scene = self.scene(request.version, &request.tenant).await?;
        let range = scene.between(&request.begin, &request.end)?;
        let limits = Limits::new(
            request.limit,
            usize::try_from(request.byte_limit).unwrap_or(0),
        );
        let Page { rows, continuation } = scene.page(&range, limits);
        Ok(GetKeyValuesReply {
            penalty: PENALTY,
            error: None,
            rows: Rows(scene.relative_rows(rows)),
            version: scene.version,
            more: continuation,
            cached: Flag::Off,
        })
    }

    pub async fn stream(&self, peer: Peer, request: KeyValuesStreamRequest) -> Result<()> {
        let scene = self.scene(request.version, &request.tenant).await;
        let opening = scene.and_then(|scene| {
            let range = scene.between(&request.begin, &request.end)?;
            Ok((scene, range))
        });
        match opening {
            Err(error) => peer.answer(request.reply, Err(error)).await,
            Ok((scene, range)) => {
                RangeStream {
                    peer,
                    reply: request.reply,
                    scene,
                    limits: Limits::new(request.limit, PART_BYTES),
                }
                .run(range)
                .await
            }
        }
    }

    pub async fn mapped_range(
        &self,
        request: GetMappedKeyValuesRequest,
    ) -> Result<GetMappedKeyValuesReply, ErrorCode> {
        let scene = self.scene(request.version, &request.tenant).await?;
        let range = scene.between(&request.begin, &request.end)?;
        let byte_limit = usize::try_from(request.byte_limit).unwrap_or(0);
        let index = match scene.meets_foreign_tenants(&range) {
            true => Err(ErrorCode::TENANT_NAME_REQUIRED),
            false => Ok(scene.page(&range, Limits::new(request.limit, byte_limit / INDEX_SHARE))),
        }?;
        let mapper = Mapper::try_from(&request.mapper)?;
        let rows = scene.relative_rows(index.rows);
        let found = rows
            .chunks(PARALLEL_LOOKUPS)
            .scan(0, |consumed, batch| {
                (*consumed < byte_limit).then(|| {
                    batch
                        .iter()
                        .map(|row| {
                            let lookup = look_up(&scene, &mapper, row)?;
                            *consumed += row.weight() + lookup.size;
                            Ok(MappedRow {
                                row: row.clone(),
                                mapped: lookup.mapped,
                            })
                        })
                        .collect::<Vec<_>>()
                })
            })
            .flatten()
            .collect::<Result<Vec<_>, ErrorCode>>()?;
        Ok(GetMappedKeyValuesReply {
            penalty: PENALTY,
            error: None,
            more: match found.len() < rows.len() {
                true => Continuation::More,
                false => index.continuation,
            },
            rows: elide_inner_points(found),
            version: scene.version,
            cached: Flag::Off,
        })
    }

    pub async fn watch(&self, request: WatchValueRequest) -> Result<WatchValueReply, ErrorCode> {
        let moment = self.service.reaching(request.version).await?;
        let watched = Scene::new(moment, &request.tenant)?.vital_keys(&request.key);
        let fired = self.service.watch(watched, |moment| {
            Scene::new(moment.clone(), &request.tenant)
                .map(|scene| {
                    (scene.get(&request.key) != request.value.as_ref()).then_some(moment.version)
                })
                .map_err(|_| ErrorCode::TENANT_REMOVED)
                .transpose()
        });
        let version = timeout(WATCH_TIMEOUT, fired)
            .await
            .map_err(|_| ErrorCode::TIMED_OUT)???;
        Ok(WatchValueReply {
            version,
            cached: Flag::Off,
        })
    }
}

fn look_up(scene: &Scene, mapper: &Mapper, row: &Row) -> Result<Lookup, ErrorCode> {
    match mapper.target(row)? {
        Target::Point(key) => {
            let result = scene.get(&key).cloned();
            Ok(Lookup {
                size: key.len() + result.as_ref().map_or(0, Bytes::len),
                mapped: Mapped::Value(MappedValue { key, result }),
            })
        }
        Target::Range(range) => {
            let limits = Limits::new(LOOKUP_ROWS, LOOKUP_BYTES);
            let Page { rows, continuation } = scene.page(&scene.within(&range), limits);
            Ok(Lookup {
                size: rows.iter().map(Row::weight).sum(),
                mapped: Mapped::Range(MappedRange {
                    begin: KeySelector::first_at_or_after(range.begin().clone()),
                    end: KeySelector::first_at_or_after(range.end().clone()),
                    result: RangeResult {
                        rows: scene.relative_rows(rows),
                        more: continuation,
                        read_through: None,
                        read_to_begin: Flag::Off,
                        read_through_end: Flag::Off,
                    },
                }),
            })
        }
    }
}

fn elide_inner_points(rows: Vec<MappedRow>) -> Vec<MappedRow> {
    let last = rows.len().saturating_sub(1);
    rows.into_iter()
        .enumerate()
        .map(|(index, MappedRow { row, mapped })| MappedRow {
            row: match (&mapped, index) {
                (Mapped::Value(_), 1..) if index < last => Row {
                    key: Bytes::new(),
                    value: Bytes::new(),
                },
                _ => row,
            },
            mapped,
        })
        .collect()
}
