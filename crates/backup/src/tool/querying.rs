use std::collections::BTreeMap;

use crustacean_core::{key::KeyRange, version::Version};
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::Host,
};
use crustacean_status::json::{Array, Object};

use crate::{
    container::{
        describing::{Description, describe},
        entry::{LogEntry, RangeEntry},
        restoring::{RestorableSet, find_restorable},
        shelf::Shelf,
    },
    file::depot::{Consistency, Depth, Wanted},
    tool::console::Console,
    trace::{Bounds, stretches, unsigned},
    uid::Uid,
};

const UNSET: Version = Version(-1);
const EARLIEST: Version = Version(-3);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Detail {
    Totals,
    Files,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Moment {
    Unset,
    Earliest,
    At(Version),
}

impl From<Version> for Moment {
    fn from(version: Version) -> Self {
        match version {
            UNSET => Self::Unset,
            EARLIEST => Self::Earliest,
            version => Self::At(version),
        }
    }
}

pub struct Query<'a, S: Shelf, C: Console> {
    pub shelf: &'a S,
    pub console: &'a C,
    pub operation: Uid,
    pub destination: &'a str,
    pub ranges: &'a [KeyRange],
    pub restore: Moment,
    pub snapshot: Moment,
    pub detail: Detail,
}

enum Obstacle {
    Told(String),
    Fault(Fault),
}

impl From<Fault> for Obstacle {
    fn from(fault: Fault) -> Self {
        Self::Fault(fault)
    }
}

pub struct Refusal<'a, H: Host, C: Console> {
    pub host: &'a H,
    pub console: &'a C,
    pub operation: Uid,
}

impl<H: Host, C: Console> Refusal<'_, H, C> {
    pub fn tell(&self, result: Object, reason: &str) {
        tell(self.console, &result.with("error", reason));
        self.host.report(
            unsigned(Severity::Info, c"BackupQueryFailure")
                .detail(c"OperationId", self.operation)
                .detail(c"Reason", reason.to_string()),
        );
    }
}

fn tell(console: &impl Console, result: &Object) {
    let text = result.to_text();
    console.say(&format!("{}\n", String::from_utf8_lossy(&text)));
}

#[derive(Default)]
struct Files {
    ranges: Array,
    logs: Array,
    range_bytes: i64,
    log_bytes: i64,
}

impl Files {
    fn add(&mut self, set: &RestorableSet) {
        set.ranges
            .iter()
            .for_each(|file| self.add_range(file, &set.key_ranges));
        set.logs.iter().for_each(|file| self.add_log(file));
    }

    fn add_range(&mut self, file: &RangeEntry, spans: &BTreeMap<String, KeyRange>) {
        let span = spans.get(&file.name);
        let span = span.map_or("none".into(), |span| Bounds(span).to_string());
        self.range_bytes += file.bytes;
        self.ranges.push(
            Object::default()
                .with("file_name", &file.name)
                .with("file_size", file.bytes)
                .with("version", file.version.0)
                .with("key_range", span),
        );
    }

    fn add_log(&mut self, file: &LogEntry) {
        self.log_bytes += file.bytes;
        self.logs.push(
            Object::default()
                .with("file_name", &file.name)
                .with("file_size", file.bytes)
                .with("begin_version", file.begin.0)
                .with("end_version", file.end.0),
        );
    }
}

fn restorable_ends(description: &Description, ranges: &[KeyRange]) -> (Version, Version) {
    let logs = description.logs.filter(|_| !ranges.is_empty());
    match (description.restorable, logs) {
        (Some(restorable), _) => (restorable.least, restorable.most),
        (None, Some(logs)) => (logs.begin, logs.contiguous_end),
        (None, None) => (UNSET, UNSET),
    }
}

impl<S: Shelf, C: Console> Query<'_, S, C> {
    pub async fn run(&self, mut result: Object) {
        let mut files = Files::default();
        match self.search(&mut result, &mut files).await {
            Ok(()) => {
                result.put("total_range_files_size", files.range_bytes);
                result.put("total_log_files_size", files.log_bytes);
                if self.detail == Detail::Files {
                    result.put("ranges", files.ranges);
                    result.put("logs", files.logs);
                }
                tell(self.console, &result);
            }
            Err(Obstacle::Told(reason)) => self.refusal().tell(result, &reason),
            Err(Obstacle::Fault(fault)) => self.refusal().tell(result, &self.console.reason(fault)),
        }
    }

    fn refusal(&self) -> Refusal<'_, S::Host, C> {
        Refusal {
            host: self.shelf.host(),
            console: self.console,
            operation: self.operation,
        }
    }

    fn report(&self, event: Event) {
        self.shelf.host().report(event);
    }

    async fn search(&self, result: &mut Object, files: &mut Files) -> Result<(), Obstacle> {
        let description = describe(self.shelf, Depth::Surface, UNSET).await?;
        let (least, most) = restorable_ends(&description, self.ranges);
        let restore = match self.restore {
            Moment::Unset => most,
            Moment::Earliest => least,
            Moment::At(version) => version,
        };
        let snapshot = match self.snapshot {
            Moment::Unset => None,
            Moment::Earliest => Some(least).filter(|least| *least != UNSET),
            Moment::At(version) => Some(version),
        };
        self.report(
            unsigned(Severity::Info, c"BackupQueryResolveRestoreVersion")
                .detail(c"RestoreVersion", restore.0)
                .detail(c"SnapshotVersion", snapshot.unwrap_or(UNSET).0),
        );
        if restore < Version(0) {
            Err(Obstacle::Told(format!(
                "the specified restorable version {} is not valid",
                restore.0
            )))?;
        }
        match snapshot {
            None => {
                let set = self.find(restore, UNSET, Consistency::Complete).await?;
                let set = set.ok_or_else(|| {
                    let reason = "no restorable files set found for specified key ranges";
                    Obstacle::Told(reason.into())
                })?;
                self.accept(result, files, &set);
                Ok(())
            }
            Some(snapshot) => {
                let set = self.find(snapshot, UNSET, Consistency::Complete).await?;
                let set = set.ok_or_else(|| {
                    Obstacle::Told(format!(
                        "no restorable files set found for specified key ranges from \
                         snapshotVersion {}",
                        snapshot.0
                    ))
                })?;
                result.put("snapshot_version", set.target.0);
                files.add(&set);
                self.found(
                    unsigned(
                        Severity::Info,
                        c"BackupQueryReceivedRestorableFilesSetFromSnapshot",
                    )
                    .detail(c"SnapshotVersion", set.target.0),
                    &set,
                    files,
                );
                let logs = self
                    .find(restore, set.target, Consistency::LogsOnly)
                    .await?;
                if let Some(logs) = logs {
                    self.accept(result, files, &logs);
                }
                Ok(())
            }
        }
    }

    async fn find(
        &self,
        version: Version,
        begin: Version,
        consistency: Consistency,
    ) -> Result<Option<RestorableSet>, Fault> {
        let wanted = Wanted {
            version,
            begin,
            ranges: self.ranges,
            consistency,
        };
        find_restorable(self.shelf, &wanted).await
    }

    fn accept(&self, result: &mut Object, files: &mut Files, set: &RestorableSet) {
        result.put("restore_version", set.target.0);
        files.add(set);
        let event = unsigned(Severity::Info, c"BackupQueryReceivedRestorableFilesSet");
        self.found(event, set, files);
    }

    fn found(&self, event: Event, set: &RestorableSet, files: &Files) {
        self.report(
            event
                .detail(c"DestinationContainer", self.destination.to_string())
                .detail(c"KeyRangesFilter", stretches(self.ranges))
                .detail(c"ActualRestoreVersion", set.target.0)
                .detail(c"NumRangeFiles", set.ranges.len())
                .detail(c"NumLogFiles", set.logs.len())
                .detail(c"RangeFilesBytes", files.range_bytes)
                .detail(c"LogFilesBytes", files.log_bytes),
        );
    }
}
