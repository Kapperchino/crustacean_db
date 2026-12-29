use std::rc::Rc;

use bytes::Bytes;
use crustacean_core::{error::ErrorCode, key::KeyRange};
use crustacean_native_client::{
    chart::{Direction, Located},
    splits::{Chunk, joined},
};
use crustacean_runtime::{fault::Fault, host::Host, priority::Priority};
use crustacean_wire::interface::storage::{
    SplitRangeReply, SplitRangeRequest, StorageMetrics, WaitMetricsRequest,
};
use futures::future::try_join_all;

use crate::{
    atlas::{Keepers, channel},
    circle::{Circle, Council, Weighed},
    database::NativeDatabase,
    knobs::RETRY_DELAY,
    locating::{Bearing, keepers_of_range},
    message::LATEST,
    proxies::Generation,
    tenant::Domain,
};

const EVERY_SHARD: i32 = 1_000_000;
const UNMEASURED: i64 = -1;

const NEVER: StorageMetrics = StorageMetrics {
    bytes: UNMEASURED,
    bytes_written_per_ksecond: 0,
    ios_per_ksecond: 0,
    bytes_read_per_ksecond: 0,
    operations_read_per_ksecond: 0,
};

impl Weighed for StorageMetrics {}
impl Weighed for SplitRangeReply {}

struct Part {
    range: KeyRange,
    circle: Rc<Circle>,
}

fn part(range: &KeyRange, located: Located<Keepers>) -> Part {
    let Keepers(circle) = located.place;
    Part {
        range: range.since(&located.begin).until(&located.end),
        circle,
    }
}

async fn surveyed<T>(
    database: &NativeDatabase,
    range: &KeyRange,
    domain: Domain,
    channel: u32,
    ask: impl AsyncFn(Part) -> Result<T, Fault>,
) -> Result<Vec<T>, Fault> {
    let bearing = Bearing {
        channel,
        version: LATEST,
        generation: Generation::Regular,
        domain,
    };
    let (begin, end) = (range.begin(), range.end());
    let mut answers = None;
    while answers.is_none() {
        let direction = Direction::Forward;
        let located = keepers_of_range(database, begin, end, direction, EVERY_SHARD, bearing);
        let parts = located
            .await?
            .into_iter()
            .map(|located| part(range, located));
        answers = match try_join_all(parts.map(|part| ask(part))).await {
            Ok(answers) => Some(answers),
            Err(fault) => match fault.code {
                ErrorCode::WRONG_SHARD_SERVER | ErrorCode::ALL_ALTERNATIVES_FAILED => {
                    let inside = domain.range(range)?;
                    let atlas = database.atlas();
                    atlas.forget_between(inside.begin(), inside.end());
                    let host = database.host();
                    host.pause(RETRY_DELAY, Priority::DEFAULT_ENDPOINT).await?;
                    None
                }
                _ => Err(fault)?,
            },
        };
    }
    answers.ok_or(Fault::INTERNAL)
}

pub async fn estimated_bytes(
    database: NativeDatabase,
    range: KeyRange,
    domain: Domain,
) -> Result<i64, Fault> {
    let measured = surveyed(&database, &range, domain, channel::METRICS, async |part| {
        let range = part.range;
        let request = move |reply| WaitMetricsRequest {
            range: range.clone(),
            minimum: StorageMetrics { bytes: 0, ..NEVER },
            maximum: NEVER,
            reply,
            tenant: domain.info(),
            minimum_version: LATEST,
        };
        let council = Council::new(part.circle, channel::METRICS, request);
        council.balanced(None).await.map(|metrics| metrics.bytes)
    });
    measured.await.map(|measured| measured.into_iter().sum())
}

pub async fn split_points(
    database: NativeDatabase,
    range: KeyRange,
    chunk_size: i64,
    domain: Domain,
) -> Result<Vec<Bytes>, Fault> {
    let chunks = surveyed(
        &database,
        &range,
        domain,
        channel::SPLIT_RANGE,
        async |part| {
            let begin = part.range.begin().clone();
            let range = part.range;
            let request = move |reply| SplitRangeRequest {
                range: range.clone(),
                chunk_size,
                reply,
                tenant: domain.info(),
            };
            let council = Council::new(part.circle, channel::SPLIT_RANGE, request);
            let reply = council.balanced(None).await?;
            Ok(Chunk {
                begin,
                points: reply.split_points.clone(),
            })
        },
    );
    let (begin, end) = (range.begin().clone(), range.end().clone());
    chunks.await.map(|chunks| joined(begin, end, chunks))
}
