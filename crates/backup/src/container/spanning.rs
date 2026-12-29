use std::{ffi::CStr, ops::Range};

use bytes::Bytes;
use crustacean_core::key::KeyRange;
use crustacean_runtime::{
    event::Severity,
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};

use crate::{database::Row, trace::unsigned};

const RETRY_SECONDS: f64 = 0.1;

pub trait RangeSource {
    type Host: Host;
    type File;

    fn host(&self) -> &Self::Host;
    fn open(&self) -> Operation<Self::File>;
    fn rows(
        &self,
        file: &Self::File,
        extent: Range<i64>,
    ) -> impl Future<Output = Result<Vec<Row>, Fault>>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct Blocks {
    pub file_bytes: i64,
    pub block_bytes: i64,
}

impl Blocks {
    fn extents(self) -> impl Iterator<Item = Range<i64>> {
        let starts = (0..self.file_bytes).step_by(self.block_bytes as usize);
        starts.map(move |start| start..(start + self.block_bytes).min(self.file_bytes))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Trouble {
    Damaged,
    Disconnected,
    Unexpected,
}

impl Trouble {
    fn of(fault: Fault) -> Self {
        match fault.code.0 {
            2367..=2369 => Self::Damaged,
            1004 | 1026 | 1041 | 1523 => Self::Disconnected,
            _ => Self::Unexpected,
        }
    }

    fn severity(self) -> Severity {
        match self {
            Self::Damaged | Self::Unexpected => Severity::Error,
            Self::Disconnected => Severity::Alarm,
        }
    }

    fn kind(self) -> &'static CStr {
        match self {
            Self::Damaged => c"BackupContainerGetSnapshotFileKeyRange",
            Self::Disconnected => c"BackupContainerGetSnapshotFileKeyRangeConnectionFailure",
            Self::Unexpected => c"BackupContainerGetSnapshotFileKeyRangeUnexpectedError",
        }
    }
}

async fn attempt<S: RangeSource>(source: &S, blocks: Blocks) -> Result<KeyRange, Fault> {
    let file = source.open().await?;
    let mut span: Option<(Bytes, Bytes)> = None;
    for extent in blocks.extents() {
        let rows = source.rows(&file, extent).await?;
        let first = rows.first().expect("a block with a boundary").key.clone();
        let last = rows.last().expect("a block with a boundary").key.clone();
        span = Some((span.map_or(first, |(begin, _)| begin), last));
    }
    let (begin, end) = span.unwrap_or_default();
    KeyRange::new(begin, end).map_err(Fault::genuine)
}

pub async fn span_of<S: RangeSource>(source: &S, blocks: Blocks) -> Result<KeyRange, Fault> {
    let mut retries = 0_i64;
    let mut outcome = attempt(source, blocks).await;
    while let Err(fault) = outcome {
        let trouble = Trouble::of(fault);
        let event = unsigned(trouble.severity(), trouble.kind()).because(fault);
        outcome = match trouble {
            Trouble::Disconnected => {
                retries += 1;
                source.host().report(event.detail(c"Retries", retries));
                let host = source.host();
                host.pause_about(RETRY_SECONDS, Priority::DEFAULT_DELAY)
                    .await?;
                attempt(source, blocks).await
            }
            Trouble::Damaged | Trouble::Unexpected => {
                source.host().report(event);
                Err(fault)?
            }
        };
    }
    outcome
}
