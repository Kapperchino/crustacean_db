use bytes::Bytes;
use crustacean_backup::database::Row;
use crustacean_core::{error::ErrorCode, key::KeyRange};
use crustacean_runtime::{
    event::{Event, Reporter, Severity},
    fault::Fault,
    host::Host,
    priority::Priority,
};

use crate::session::Session;

pub const SHARDS: &[u8] = b"\xff\xff/metrics/data_distribution_stats/";
const PATIENCE: f64 = 0.01;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Shard {
    pub begin: Bytes,
    pub bytes: i64,
    pub bytes_per_kilosecond: i64,
}

impl From<Shard> for Row {
    fn from(shard: Shard) -> Self {
        let Shard {
            begin,
            bytes,
            bytes_per_kilosecond,
        } = shard;
        Self {
            key: [SHARDS, &begin].concat().into(),
            value: format!(
                r#"{{"shard_bytes":{bytes},"shard_bytes_per_ksecond":{bytes_per_kilosecond}}}"#
            )
            .into(),
        }
    }
}

fn bare(key: &Bytes) -> Result<Bytes, Fault> {
    key.starts_with(SHARDS)
        .then(|| key.slice(SHARDS.len()..))
        .ok_or_else(|| Fault::violated("a shard's key lies below its prefix"))
}

pub async fn read(session: &impl Session, range: &KeyRange) -> Result<Vec<Row>, Fault> {
    let clerk = session.clerk();
    let range = KeyRange::new(bare(range.begin())?, bare(range.end())?).map_err(Fault::genuine)?;
    let mut shards = None;
    while shards.is_none() {
        shards = match session.shards(&range).await {
            Ok(shards) => Some(shards),
            Err(fault) if fault.code == ErrorCode::DD_NOT_FOUND => {
                clerk.report(
                    Event::new(Severity::Alarm, c"DataDistributorNotPresent")
                        .by(Reporter::Nobody)
                        .detail(c"Operation", "DDMetricsReqestThroughSpecialKeys"),
                );
                clerk.pause_about(PATIENCE, Priority::DEFAULT_DELAY).await?;
                None
            }
            Err(fault) => Err(fault)?,
        };
    }
    Ok(shards.into_iter().flatten().map(Row::from).collect())
}
