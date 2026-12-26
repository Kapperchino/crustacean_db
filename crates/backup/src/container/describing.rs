use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::Host,
};
use futures::{FutureExt, future::try_join_all};

use crate::{
    container::{
        continuity::{Chain, partitioned_end},
        entry::{LogEntry, Restorability, SnapshotEntry},
        listing::{ALWAYS, Logs, list_snapshots},
        path::LogKind,
        property::Property,
        shelf::{Presence, Shelf, by_versions, sorted},
    },
    file::depot::Depth,
    trace::unsigned,
};

pub const NONE: Version = Version(-1);
pub const INVALID_OPTION: Fault = Fault::genuine(ErrorCode(2006));
const ABSENT: ErrorCode = ErrorCode(2319);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LogRange {
    pub begin: Version,
    pub end: Version,
    pub contiguous_end: Version,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RestorableRange {
    pub least: Version,
    pub most: Version,
}

impl RestorableRange {
    fn widened(range: Option<Self>, other: Self) -> Option<Self> {
        Some(range.map_or(other, |range| Self {
            least: range.least.min(other.least),
            most: range.most.max(other.most),
        }))
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Description {
    pub url: String,
    pub snapshots: Vec<SnapshotEntry>,
    pub snapshot_bytes: i64,
    pub expired_end: Option<Version>,
    pub unreliable_end: Option<Version>,
    pub logs: Option<LogRange>,
    pub restorable: Option<RestorableRange>,
    pub kind: LogKind,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Metadata {
    log_begin: Option<Version>,
    log_end: Option<Version>,
    expired_end: Option<Version>,
    unreliable_end: Option<Version>,
    log_kind: Option<Version>,
}

pub struct Relative {
    pub version: Version,
    pub name: &'static std::ffi::CStr,
}

impl Relative {
    pub fn resolve(self, host: &impl Host, latest: Option<Version>) -> Result<Version, Fault> {
        let Self { version, name } = self;
        let complain = |kind| {
            host.report(unsigned(Severity::Error, kind).detail(name, version.0));
            INVALID_OPTION
        };
        match (version, latest) {
            (NONE, _) => Err(complain(c"BackupExpireInvalidVersion")),
            (Version(0..), _) => Ok(version),
            (_, Some(latest)) => Ok(Version(version.0 + latest.0)),
            (_, None) => Err(complain(c"BackupExpireCannotResolveRelativeVersion")),
        }
    }
}

impl Metadata {
    async fn read<S: Shelf>(shelf: &S, depth: Depth) -> Result<Self, Fault> {
        let depicted: &[Property] = match depth {
            Depth::Deep => &[],
            Depth::Surface => &[Property::LOG_BEGIN, Property::LOG_END],
        };
        let properties = [
            Property::EXPIRED_END,
            Property::UNRELIABLE_END,
            Property::LOG_KIND,
        ];
        let reads = properties.iter().chain(depicted);
        let versions = try_join_all(reads.map(|property| property.read(shelf))).await?;
        let version = |index: usize| versions.get(index).copied().flatten();
        Ok(Self {
            expired_end: version(0),
            unreliable_end: version(1),
            log_kind: version(2),
            log_begin: version(3),
            log_end: version(4),
        })
    }

    fn known_logs(&self) -> Option<(Version, Version)> {
        self.log_begin.zip(self.log_end).filter(|(begin, end)| {
            let least = [self.expired_end, self.unreliable_end];
            end > begin && least.into_iter().flatten().all(|least| *end >= least)
        })
    }

    fn told(&self, event: Event) -> Event {
        let shown = |version: Option<Version>| version.unwrap_or(NONE).0;
        event
            .detail(c"ExpiredEndVersion", shown(self.expired_end))
            .detail(c"UnreliableEndVersion", shown(self.unreliable_end))
            .detail(c"LogBeginVersion", shown(self.log_begin))
            .detail(c"LogEndVersion", shown(self.log_end))
    }
}

pub async fn describe<S: Shelf>(
    shelf: &S,
    depth: Depth,
    logs_from: Version,
) -> Result<Description, Fault> {
    let host = shelf.host();
    host.report(
        unsigned(Severity::Info, c"BackupContainerDescribe1")
            .detail(c"URL", shelf.url())
            .detail(c"LogStartVersionOverride", logs_from.0),
    );
    if shelf.find().await? == Presence::Missing {
        host.report(
            unsigned(Severity::Alarm, c"BackupContainerDoesNotExist").detail(c"URL", shelf.url()),
        );
        Err(Fault::genuine(ABSENT))?;
    }
    let logs_from = match logs_from {
        NONE | Version(0..) => logs_from,
        _ => {
            let surface = describe(shelf, Depth::Surface, NONE).boxed_local().await?;
            let relative = Relative {
                version: logs_from,
                name: c"LogStartVersionOverride",
            };
            relative.resolve(host, surface.logs.map(|logs| logs.end))?
        }
    };
    let mut metadata = Metadata::read(shelf, depth).await?;
    host.report(
        metadata
            .told(
                unsigned(Severity::Info, c"BackupContainerDescribe2")
                    .detail(c"URL", shelf.url())
                    .detail(c"LogStartVersionOverride", logs_from.0),
            )
            .detail(c"LogType", metadata.log_kind.unwrap_or(NONE).0),
    );
    if logs_from != NONE {
        metadata.unreliable_end = metadata.unreliable_end.max(Some(logs_from));
    }
    let known = metadata.known_logs();
    if known.is_none() {
        let event = unsigned(Severity::Alarm, c"BackupContainerMetadataInvalid");
        host.report(metadata.told(event.detail(c"URL", shelf.url())));
        (metadata.log_begin, metadata.log_end) = (None, None);
    }
    let floor = metadata.expired_end.unwrap_or(Version(0));
    if metadata.unreliable_end.is_none_or(|end| end < floor) {
        metadata.unreliable_end = metadata.expired_end;
    }
    let survey = Survey::take(shelf, &metadata, known).await?;
    if logs_from == NONE {
        survey.remember(shelf, &metadata).await?;
    }
    Ok(survey.describe(shelf.url(), &metadata))
}

struct Survey {
    logs: Option<LogRange>,
    snapshots: Vec<SnapshotEntry>,
    kind: LogKind,
}

impl Survey {
    async fn take<S: Shelf>(
        shelf: &S,
        metadata: &Metadata,
        known: Option<(Version, Version)>,
    ) -> Result<Self, Fault> {
        let reliable = metadata.unreliable_end.unwrap_or(Version(0));
        let known = known.map(|(begin, end)| LogRange {
            begin: begin.max(reliable),
            end,
            contiguous_end: end,
        });
        let since = known.map_or(reliable, |logs| logs.contiguous_end);
        let host = shelf.host();
        let listing =
            || unsigned(Severity::Info, c"BackupContainerListFiles").detail(c"URL", shelf.url());
        host.report(listing());
        let (logs, snapshots) = futures::try_join!(
            Logs::list(shelf, since, ALWAYS),
            list_snapshots(shelf, Version(0), ALWAYS),
        )?;
        host.report(
            listing()
                .detail(c"LogFiles", logs.whole.len() as i64)
                .detail(c"PLogsFiles", logs.partitioned.len() as i64)
                .detail(c"Snapshots", snapshots.len() as i64),
        );
        let is_partitioned = metadata.log_kind == Some(Version(LogKind::Partitioned as i64));
        let (kind, logs) = match (logs.partitioned.is_empty(), is_partitioned) {
            (false, _) => (LogKind::Partitioned, logs.partitioned),
            (true, true) => (LogKind::Partitioned, logs.whole),
            (true, false) => (LogKind::Whole, logs.whole),
        };
        let logs = sorted(shelf, logs, |file: &LogEntry| by_versions(file.span()));
        let first_snapshot = snapshots.first().map_or(NONE, |snapshot| snapshot.begin);
        let logs = match (logs.first(), logs.last()) {
            (Some(first), Some(last)) => {
                let range = known.unwrap_or(LogRange {
                    begin: first.begin,
                    end: last.end,
                    contiguous_end: match kind {
                        LogKind::Partitioned => first.begin,
                        LogKind::Whole => first.end,
                    },
                });
                let range = LogRange {
                    end: last.end,
                    ..range
                };
                Some(match kind {
                    LogKind::Whole => LogRange {
                        contiguous_end: Chain::from(&logs, range.contiguous_end, ALWAYS).end,
                        ..range
                    },
                    LogKind::Partitioned => {
                        extend_partitioned(host, &logs, range, since, first_snapshot)
                    }
                })
            }
            _ => known,
        };
        Ok(Self {
            logs,
            snapshots,
            kind,
        })
    }

    async fn remember<S: Shelf>(&self, shelf: &S, metadata: &Metadata) -> Result<(), Fault> {
        let changed = |stored: Option<Version>, version: Option<Version>| {
            version.filter(|version| stored != Some(*version))
        };
        let begin = self.logs.map(|logs| logs.begin);
        let end = self.logs.map(|logs| logs.contiguous_end);
        let kind = Version(self.kind as i64);
        let updates = [
            (Property::LOG_BEGIN, changed(metadata.log_begin, begin)),
            (Property::LOG_END, changed(metadata.log_end, end)),
            (
                Property::LOG_KIND,
                Some(kind).filter(|_| metadata.log_kind.is_none()),
            ),
        ];
        let writes = updates.into_iter().filter_map(|(property, version)| {
            version.map(|version| property.write(shelf, version))
        });
        match try_join_all(writes).await {
            Err(fault) if fault.code != ErrorCode::OPERATION_CANCELLED => {
                shelf.host().report(
                    unsigned(Severity::Warning, c"BackupContainerMetadataUpdateFailure")
                        .because(fault)
                        .detail(c"URL", shelf.url()),
                );
                Ok(())
            }
            written => written.map(|_| ()),
        }
    }

    fn covers(&self, snapshot: &SnapshotEntry) -> bool {
        self.logs
            .is_some_and(|logs| logs.begin <= snapshot.begin && logs.contiguous_end > snapshot.end)
    }

    fn describe(self, url: String, metadata: &Metadata) -> Description {
        let restorable = self.snapshots.iter().fold(None, |range, snapshot| {
            let alone = Some(RestorableRange {
                least: snapshot.end,
                most: snapshot.end,
            });
            let logged = self.logs.map(|logs| RestorableRange {
                least: snapshot.end,
                most: Version(logs.contiguous_end.0 - 1),
            });
            let alone = alone.filter(|_| snapshot.begin == snapshot.end);
            let logged = logged.filter(|_| self.covers(snapshot));
            alone
                .into_iter()
                .chain(logged)
                .fold(range, RestorableRange::widened)
        });
        let judged: Vec<SnapshotEntry> = self
            .snapshots
            .iter()
            .map(|snapshot| SnapshotEntry {
                restorability: match snapshot.begin == snapshot.end || self.covers(snapshot) {
                    true => Restorability::Restorable,
                    false => Restorability::Unrestorable,
                },
                ..snapshot.clone()
            })
            .collect();
        Description {
            url,
            snapshot_bytes: judged.iter().map(|snapshot| snapshot.bytes).sum(),
            snapshots: judged,
            expired_end: metadata.expired_end,
            unreliable_end: metadata.unreliable_end,
            logs: self.logs,
            restorable,
            kind: self.kind,
        }
    }
}

fn extend_partitioned(
    host: &impl Host,
    logs: &[LogEntry],
    range: LogRange,
    since: Version,
    first_snapshot: Version,
) -> LogRange {
    let begin = since.max(range.begin);
    host.report(
        unsigned(Severity::Info, c"ContinuousLogEnd")
            .detail(c"ScanBegin", since.0)
            .detail(c"ScanEnd", ALWAYS.0)
            .detail(c"Begin", begin.0)
            .detail(c"ContiguousLogEnd", range.contiguous_end.0),
    );
    let extended = logs
        .iter()
        .try_fold((range, begin), |(range, begin), file| {
            let (range, begin) = match (file.begin > begin, since > Version(0)) {
                (false, _) => Ok((range, begin)),
                (true, true) => Err(range),
                (true, false) => Ok((
                    LogRange {
                        begin: file.begin,
                        ..range
                    },
                    file.begin,
                )),
            }?;
            let reached = partitioned_end(host, logs, begin);
            match reached >= range.contiguous_end {
                false => Ok((range, begin)),
                true => {
                    let end = Version(reached.0 + 1);
                    host.report(
                        unsigned(Severity::Info, c"UpdateContinuousLogEnd")
                            .detail(c"Version", end.0),
                    );
                    let range = LogRange {
                        contiguous_end: end,
                        ..range
                    };
                    match reached > first_snapshot {
                        true => Err(range),
                        false => Ok((range, begin)),
                    }
                }
            }
        });
    extended.map_or_else(|range| range, |(range, _)| range)
}
