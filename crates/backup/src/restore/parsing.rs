use std::{cell::RefCell, ffi::CStr, rc::Rc};

use bytes::Bytes;
use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Operation},
    notified::Notified,
    priority::Priority,
};
use futures::future::try_join_all;

use super::{
    asset::Asset,
    block::{self, BAD_PADDING, BAD_READ, Damage, UNSUPPORTED},
    commits::{Commits, Position},
    ranges::RangeVersions,
    role::{Counters, Surroundings},
};
use crate::{
    actor::Actor,
    change::{Change, Decoded, Kind},
    database::Row,
    keys::INVALID,
    messages::Moment,
    trace::{blame, unsigned},
};

const RETRY_SECONDS: f64 = 0.1;
const LAST_SUB: u32 = i32::MAX as u32;
const DAMAGE: [Fault; 3] = [BAD_READ, UNSUPPORTED, BAD_PADDING];
const OUTAGES: [ErrorCode; 4] = [
    ErrorCode(1523),
    ErrorCode(1026),
    ErrorCode(1004),
    ErrorCode(1041),
];

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Chunk<O> {
    pub contents: Bytes,
    pub path: Bytes,
    pub opened: O,
}

pub trait Loading: Surroundings {
    type Opened: 'static;

    fn read(&self, asset: &Asset) -> Operation<Chunk<Self::Opened>>;
    fn read_rows(&self, asset: &Asset) -> Operation<Vec<Row>>;
    fn unseal(&self, change: &Change) -> Operation<Change>;
    fn sampled_bytes(&self, key: &Bytes, bytes: i64) -> Option<i64>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Source {
    PartitionedLog,
    Log,
    Rows { version: Version },
}

impl Source {
    pub fn holds_rows(self) -> bool {
        matches!(self, Self::Rows { .. })
    }

    fn parsed(self) -> &'static CStr {
        match self {
            Self::PartitionedLog => c"FastRestoreDecodePartitionedLogFile",
            Self::Log => c"FastRestoreDecodeLogFile",
            Self::Rows { .. } => c"FastRestoreDecodeRangeFile",
        }
    }

    fn describe(self, event: Event, asset: &Asset, dated: &Dated) -> Event {
        let change = dated.change.to_string();
        match self {
            Self::PartitionedLog => event
                .detail(c"CommitVersion", dated.at.to_string())
                .detail(c"ParsedMutation", change),
            Self::Log => event
                .detail(c"CommitVersion", dated.at.version.0)
                .detail(c"ParsedMutation", change),
            Self::Rows { version } => event
                .detail(c"BatchIndex", i64::from(asset.batch))
                .detail(c"CommitVersion", version.0)
                .detail(c"ParsedMutationKV", change),
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Container {
    pub url: Bytes,
    pub proxy: Bytes,
}

#[derive(Clone, Debug)]
pub struct File {
    pub source: Source,
    pub block_bytes: i64,
    pub container: Container,
    pub asset: Asset,
}

impl File {
    pub fn describe(&self) -> Bytes {
        let version = match self.source {
            Source::Rows { version } => version,
            Source::PartitionedLog | Source::Log => INVALID,
        };
        let opening = format!("isRangeFile:{} url:", i64::from(self.source.holds_rows()));
        let ending = format!(
            " rangeVersion:{} blockSize:{} RestoreAsset:",
            version.0, self.block_bytes
        );
        [
            opening.as_bytes(),
            &self.container.url,
            b" proxy:",
            &self.container.proxy,
            ending.as_bytes(),
            &self.asset.describe(),
        ]
        .concat()
        .into()
    }

    fn blocks(&self) -> impl Iterator<Item = Asset> {
        (self.asset.offset..self.asset.length)
            .step_by(self.block_bytes as usize)
            .map(|offset| Asset {
                offset,
                length: self.block_bytes.min(self.asset.length - offset),
                ..self.asset.clone()
            })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Dated {
    pub at: Moment,
    pub change: Change,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Sample {
    pub key: Bytes,
    pub bytes: i64,
}

#[derive(Default)]
pub struct Parsed {
    pub changes: RefCell<Vec<Dated>>,
    pub samples: RefCell<Vec<Sample>>,
}

#[derive(Clone, Copy)]
struct Extent {
    changes: usize,
    samples: usize,
}

impl Parsed {
    fn extent(&self) -> Extent {
        Extent {
            changes: self.changes.borrow().len(),
            samples: self.samples.borrow().len(),
        }
    }

    fn truncate(&self, extent: Extent) {
        self.changes.borrow_mut().truncate(extent.changes);
        self.samples.borrow_mut().truncate(extent.samples);
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Tally {
    LoadedRangeBytes,
    LoadedLogBytes,
    SentBytes,
    SampledRangeBytes,
    SampledLogBytes,
    OldLogMutations,
}

enum Retry {
    Later,
    Never,
}

#[derive(Clone, Copy)]
struct Complaints {
    damaged: &'static CStr,
    unreachable: &'static CStr,
    unexpected: &'static CStr,
}

const PARTITIONED_LOG: Complaints = Complaints {
    damaged: c"FastRestoreFileRestoreCorruptedPartitionedLogFileBlock",
    unreachable: c"FastRestoreDecodedPartitionedLogFileConnectionFailure",
    unexpected: c"FastRestoreParsePartitionedLogFileOnLoaderUnexpectedError",
};

const LEGACY_LOG: Complaints = Complaints {
    damaged: c"FastRestoreFileRestoreCorruptedLogFileBlock",
    unreachable: c"FastRestoreDecodedLogFileConnectionFailure",
    unexpected: c"FastRestoreParseLogFileToMutationsOnLoaderUnexpectedError",
};

const RANGE_FILE: Complaints = Complaints {
    damaged: c"FastRestoreFileRestoreCorruptedRangeFileBlock",
    unreachable: c"FastRestoreDecodedRangeFileConnectionFailure",
    unexpected: c"FastRestoreParseRangeFileOnLoaderUnexpectedError",
};

impl Complaints {
    fn about(&self, fault: Fault, failures: i64) -> (Event, Retry) {
        let is_damage = DAMAGE.iter().any(|damage| damage.code == fault.code);
        let is_outage = OUTAGES.contains(&fault.code);
        match (is_damage, is_outage) {
            (true, _) => (unsigned(Severity::Error, self.damaged), Retry::Never),
            (_, true) => (
                unsigned(Severity::Alarm, self.unreachable).detail(c"Retries", failures),
                Retry::Later,
            ),
            _ => (unsigned(Severity::Error, self.unexpected), Retry::Never),
        }
    }
}

pub struct Parser<L: Loading> {
    loading: L,
    counters: Rc<L::Counters>,
    versions: Rc<RangeVersions>,
    parsed: Rc<Parsed>,
    processed: Rc<Notified<i64>>,
    commits: Rc<RefCell<Commits>>,
}

impl<L: Loading> Clone for Parser<L> {
    fn clone(&self) -> Self {
        Self {
            loading: self.loading.clone(),
            counters: self.counters.clone(),
            versions: self.versions.clone(),
            parsed: self.parsed.clone(),
            processed: self.processed.clone(),
            commits: self.commits.clone(),
        }
    }
}

impl<L: Loading> Parser<L> {
    pub fn new(
        loading: L,
        counters: Rc<L::Counters>,
        versions: Rc<RangeVersions>,
        parsed: Rc<Parsed>,
    ) -> Self {
        Self {
            loading,
            counters,
            versions,
            parsed,
            processed: Rc::new(Notified::new(0)),
            commits: Rc::default(),
        }
    }

    fn host(&self) -> &L::Host {
        self.loading.host()
    }

    fn count(&self, tally: Tally, amount: i64) {
        self.counters.add(tally as usize, amount);
    }

    pub async fn parse(self, file: File) -> Result<(), Fault> {
        let event = |kind| {
            Event::info(kind)
                .detail(c"BatchIndex", i64::from(file.asset.batch))
                .detail(c"LoadingParam", file.describe())
        };
        self.host()
            .report(event(c"FastRestoreLoaderProcessLoadingParam"));
        assert!(file.block_bytes > 0 && file.asset.offset % file.block_bytes == 0);
        let blocks: Vec<Actor<()>> = file
            .blocks()
            .map(|block| Actor::launch(self.clone().parse_block(file.source, block)))
            .collect();
        try_join_all(blocks).await?;
        if file.source == Source::Log {
            self.parse_commits(&file.asset).await?;
        }
        self.host()
            .report(event(c"FastRestoreLoaderProcessLoadingParamDone"));
        Ok(())
    }

    async fn parse_block(self, source: Source, block: Asset) -> Result<(), Fault> {
        let complaints = match source {
            Source::PartitionedLog => PARTITIONED_LOG,
            Source::Log => LEGACY_LOG,
            Source::Rows { .. } => RANGE_FILE,
        };
        if let Source::Rows { version } = source {
            self.announce_rows(version, &block);
        }
        let mut failures = 0;
        let mut rows = self.attempt(source, &block).await;
        while let Err(fault) = rows {
            failures += 1;
            self.await_retry(complaints, fault, failures).await?;
            rows = self.attempt(source, &block).await;
        }
        if let Source::Rows { version } = source {
            self.keep_rows(version, &block, rows?);
        }
        Ok(())
    }

    fn announce_rows(&self, version: Version, block: &Asset) {
        self.host().mention(
            unsigned(Severity::Verbose, c"FastRestoreDecodedRangeFile"),
            |event| {
                event
                    .detail(c"BatchIndex", i64::from(block.batch))
                    .detail(c"Filename", &block.name)
                    .detail(c"Version", version.0)
                    .detail(c"BeginVersion", block.begin.0)
                    .detail(c"EndVersion", block.end.0)
                    .detail(c"RestoreAsset", block.describe())
            },
        );
    }

    async fn await_retry(
        &self,
        complaints: Complaints,
        fault: Fault,
        failures: i64,
    ) -> Result<(), Fault> {
        let (event, retry) = complaints.about(fault, failures);
        blame(self.host(), event, fault);
        match retry {
            Retry::Never => Err(fault),
            Retry::Later => {
                self.host()
                    .pause_about(RETRY_SECONDS, Priority::DEFAULT_DELAY)
                    .await
            }
        }
    }

    async fn attempt(&self, source: Source, block: &Asset) -> Result<Vec<Row>, Fault> {
        match source {
            Source::PartitionedLog => self.partitioned(block).await.map(|()| Vec::new()),
            Source::Log => self.legacy(block).await.map(|()| Vec::new()),
            Source::Rows { .. } => {
                let rows = self.loading.read_rows(block).await?;
                self.host().report(
                    unsigned(Severity::Info, c"FastRestoreLoaderDecodedRangeFile")
                        .detail(c"BatchIndex", i64::from(block.batch))
                        .detail(c"Filename", &block.name)
                        .detail(c"DataSize", rows.len()),
                );
                Ok(rows)
            }
        }
    }

    async fn partitioned(&self, asset: &Asset) -> Result<(), Fault> {
        self.processed.at_least(asset.offset).await?;
        assert_eq!(self.processed.get(), asset.offset);
        let parsed = self.parsed.extent();
        self.decode(asset)
            .await
            .inspect_err(|_| self.parsed.truncate(parsed))?;
        self.processed.set(asset.offset + asset.length);
        self.host()
            .report(block_event(c"FastRestoreLoaderDecodingLogFileDone", asset));
        Ok(())
    }

    async fn decode(&self, asset: &Asset) -> Result<(), Fault> {
        let Chunk {
            contents,
            path,
            opened,
        } = self.loading.read(asset).await?;
        self.host()
            .report(block_event(c"FastRestoreLoaderDecodingLogFile", asset));
        self.decode_records(asset, contents)
            .await
            .inspect_err(|fault| {
                let event = unsigned(Severity::Warning, c"FileRestoreCorruptLogFileBlock")
                    .detail(c"BatchIndex", i64::from(asset.batch));
                blame(self.host(), locate(event, &path, asset), *fault);
            })?;
        drop(opened);
        Ok(())
    }

    async fn decode_records(&self, asset: &Asset, contents: Bytes) -> Result<(), Fault> {
        for record in block::partitioned(contents).map_err(|damage| damage.fault)? {
            let kept = match asset.covers_version(record.at.version) {
                true => {
                    let decoded = Decoded::try_from(&record.text)?;
                    let change = self.unsealed(decoded.checked(self.host())).await?;
                    self.keep_logged(Source::PartitionedLog, asset, record.at, change)
                }
                false => Kept::No,
            };
            let turn = match kept {
                Kept::Yes => None,
                Kept::No => self.host().give_way(Priority::DEFAULT_YIELD),
            };
            if let Some(turn) = turn {
                turn.await?;
            }
        }
        Ok(())
    }

    async fn unsealed(&self, change: Change) -> Result<Change, Fault> {
        match change.kind {
            Kind::SEALED => self.loading.unseal(&change).await,
            _ => Ok(change),
        }
    }

    fn keep_logged(&self, source: Source, asset: &Asset, at: Moment, change: Change) -> Kept {
        let is_old = self.versions.supersede(&change, at.version);
        let clipped = match is_old {
            true => {
                self.count(Tally::OldLogMutations, 1);
                None
            }
            false => asset.clip(change),
        };
        clipped.map_or(Kept::No, |change| {
            self.keep(source, asset, Dated { at, change });
            Kept::Yes
        })
    }

    fn keep(&self, source: Source, asset: &Asset, dated: Dated) {
        self.host()
            .mention(unsigned(Severity::Verbose, source.parsed()), |event| {
                source.describe(event, asset, &dated)
            });
        let (loaded, sampling) = match source.holds_rows() {
            true => (Tally::LoadedRangeBytes, Tally::SampledRangeBytes),
            false => (Tally::LoadedLogBytes, Tally::SampledLogBytes),
        };
        let change = &dated.change;
        let bytes = change.first.len() + change.second.len();
        self.count(loaded, (bytes + MESSAGE_OVERHEAD) as i64);
        if let Some(sampled) = self.loading.sampled_bytes(&change.first, bytes as i64) {
            self.count(sampling, sampled);
            self.parsed.samples.borrow_mut().push(Sample {
                key: change.first.clone(),
                bytes: sampled,
            });
        }
        self.parsed.changes.borrow_mut().push(dated);
    }

    fn report_damage(&self, path: &Bytes, asset: &Asset, damage: Damage) {
        let event = unsigned(Severity::Error, c"FileRestoreCorruptLogFileBlock");
        blame(
            self.host(),
            locate(event, path, asset)
                .detail(c"ErrorRelativeOffset", damage.offset)
                .detail(
                    c"ErrorAbsoluteOffset",
                    asset.offset.wrapping_add(damage.offset as i64),
                ),
            damage.fault,
        );
    }

    async fn legacy(&self, asset: &Asset) -> Result<(), Fault> {
        let Chunk { contents, path, .. } = self.loading.read(asset).await?;
        let entries = block::legacy(contents)
            .inspect_err(|damage| self.report_damage(&path, asset, *damage))
            .map_err(|damage| damage.fault)?;
        self.host().report(
            unsigned(Severity::Info, c"FastRestoreLoaderDecodeLogFile")
                .detail(c"BatchIndex", i64::from(asset.batch))
                .detail(c"RestoreAsset", asset.describe())
                .detail(c"DataSize", entries.len()),
        );
        self.processed.at_least(asset.offset).await?;
        if self.processed.get() == asset.offset {
            entries.iter().try_for_each(|entry| {
                let position = Position::try_from(entry)?;
                asset
                    .covers_version(position.version)
                    .then(|| self.commits.borrow_mut().append(&position, &entry.value))
                    .and_then(|continuity| continuity.complaint(&entry.key))
                    .into_iter()
                    .for_each(|event| self.host().report(event));
                Ok(())
            })?;
            self.processed.set(asset.offset + asset.length);
        }
        Ok(())
    }

    async fn parse_commits(&self, asset: &Asset) -> Result<(), Fault> {
        self.host().mention(
            unsigned(
                Severity::Verbose,
                c"FastRestoreLoaderParseSerializedLogMutation",
            ),
            |event| {
                event
                    .detail(c"BatchIndex", i64::from(asset.batch))
                    .detail(c"RestoreAsset", asset.describe())
            },
        );
        let commits = self.commits.take();
        for commit in commits.into_changes() {
            let (version, changes) = commit?;
            let mut sub = 0;
            for change in changes {
                let change = self.unsealed(change).await?;
                let at = Moment { version, sub };
                if self.keep_logged(Source::Log, asset, at, change) == Kept::Yes {
                    sub += 1;
                }
            }
        }
        Ok(())
    }

    fn keep_rows(&self, version: Version, asset: &Asset, rows: Vec<Row>) {
        let at = Moment {
            version,
            sub: LAST_SUB,
        };
        let is_wanted = |row: &Row| asset.range.contains(&row.key);
        let last = rows.len().saturating_sub(1);
        let within = &rows[1.min(last)..last];
        let first = within.iter().position(is_wanted).unwrap_or(within.len());
        let end = within
            .iter()
            .rposition(is_wanted)
            .map_or(first, |last| last + 1);
        within[first..end].iter().for_each(|row| {
            let change = Change {
                kind: Kind::SET,
                first: asset.rebasing.rebase(&row.key),
                second: row.value.clone(),
            };
            self.keep(Source::Rows { version }, asset, Dated { at, change });
        });
    }
}

const MESSAGE_OVERHEAD: usize = 14;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kept {
    Yes,
    No,
}

fn block_event(kind: &'static CStr, asset: &Asset) -> Event {
    unsigned(Severity::Info, kind)
        .detail(c"BatchIndex", i64::from(asset.batch))
        .detail(c"Filename", &asset.name)
        .detail(c"Offset", asset.offset)
        .detail(c"Length", asset.length)
}

fn locate(event: Event, path: &Bytes, asset: &Asset) -> Event {
    event
        .detail(c"Filename", path)
        .detail(c"BlockOffset", asset.offset)
        .detail(c"BlockLen", asset.length)
}
