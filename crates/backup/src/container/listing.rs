use crustacean_core::version::Version;
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Odds, Setting, Site},
};

use crate::container::{
    entry::{Listed, LogEntry, Partition, RangeEntry, SnapshotEntry},
    path::{
        Folders, LogKind, log_folder, log_name, old_range_folder, partitioned_log_name, range_name,
        snapshot_folder,
    },
    shelf::{Shelf, by_versions, sorted},
};

pub const ALWAYS: Version = Version(i64::MAX);
const FILES_PER_FOLDER: i32 = 5_000;
const SPREAD: Site = Site {
    component: "BackupContainerFileSystem",
    number: 1,
};

fn parsed<T>(files: &[Listed], parse: impl Fn(&Listed) -> Option<T>) -> impl Iterator<Item = T> {
    files.iter().filter_map(parse)
}

pub async fn list_logs<S: Shelf>(
    shelf: &S,
    kind: LogKind,
    begin: Version,
    target: Version,
) -> Result<Vec<LogEntry>, Fault> {
    let earliest = Version((begin.0 - shelf.knobs().longest_log).max(0));
    let folders = Folders::between(&log_folder(kind, earliest), &log_folder(kind, target));
    let files = shelf.list(kind.folder(), folders).await?;
    Ok(parsed(&files, LogEntry::parse)
        .filter(|file| file.end > begin && file.begin <= target)
        .collect())
}

pub struct Logs {
    pub whole: Vec<LogEntry>,
    pub partitioned: Vec<LogEntry>,
}

impl Logs {
    pub async fn list<S: Shelf>(shelf: &S, begin: Version, target: Version) -> Result<Self, Fault> {
        let (whole, partitioned) = futures::try_join!(
            list_logs(shelf, LogKind::Whole, begin, target),
            list_logs(shelf, LogKind::Partitioned, begin, target),
        )?;
        Ok(Self { whole, partitioned })
    }

    pub fn all(self) -> Vec<LogEntry> {
        self.whole.into_iter().chain(self.partitioned).collect()
    }
}

async fn list_ranges_in<S: Shelf>(
    shelf: &S,
    folder: &str,
    folders: Folders,
    begin: Version,
    end: Version,
) -> Result<Vec<RangeEntry>, Fault> {
    let files = shelf.list(folder, folders).await?;
    Ok(parsed(&files, RangeEntry::parse)
        .filter(|file| (begin..=end).contains(&file.version))
        .collect())
}

pub async fn list_ranges<S: Shelf>(
    shelf: &S,
    begin: Version,
    end: Version,
) -> Result<Vec<RangeEntry>, Fault> {
    let old_folders = Folders::between(&old_range_folder(begin), &old_range_folder(end));
    let (old, new) = futures::try_join!(
        list_ranges_in(shelf, "ranges/", old_folders, begin, end),
        list_ranges_in(shelf, "kvranges/", Folders::SnapshotsUntil(end), begin, end),
    )?;
    Ok(new.into_iter().chain(old).collect())
}

pub async fn list_snapshots<S: Shelf>(
    shelf: &S,
    begin: Version,
    end: Version,
) -> Result<Vec<SnapshotEntry>, Fault> {
    let files = shelf.list("snapshots/", Folders::Every).await?;
    let snapshots = parsed(&files, SnapshotEntry::parse)
        .filter(|file| file.begin < end && file.end >= begin)
        .collect();
    Ok(sorted(shelf, snapshots, |file: &SnapshotEntry| {
        by_versions((file.begin, file.end))
    }))
}

pub struct Inventory {
    pub ranges: Vec<RangeEntry>,
    pub logs: Vec<LogEntry>,
    pub snapshots: Vec<SnapshotEntry>,
}

impl Inventory {
    pub async fn take<S: Shelf>(shelf: &S, begin: Version, end: Version) -> Result<Self, Fault> {
        let (ranges, snapshots, logs) = futures::try_join!(
            list_ranges(shelf, begin, end),
            list_snapshots(shelf, begin, end),
            Logs::list(shelf, begin, end),
        )?;
        Ok(Self {
            ranges,
            logs: logs.all(),
            snapshots,
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NewLog {
    pub begin: Version,
    pub end: Version,
    pub block_bytes: i32,
    pub partition: Option<Partition>,
}

pub fn log_path<S: Shelf>(shelf: &S, log: NewLog) -> String {
    let NewLog {
        begin,
        end,
        block_bytes,
        partition,
    } = log;
    let id = shelf.unique_id();
    let (kind, name) = match partition {
        None => (LogKind::Whole, log_name(begin, end, id, block_bytes)),
        Some(partition) => (
            LogKind::Partitioned,
            partitioned_log_name(begin, end, id, partition, block_bytes),
        ),
    };
    log_folder(kind, begin) + &name
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NewRange {
    pub snapshot_begin: Version,
    pub files: i32,
    pub version: Version,
    pub block_bytes: i32,
}

pub fn range_path<S: Shelf>(shelf: &S, range: NewRange) -> String {
    let name = range_name(range.version, shelf.unique_id(), range.block_bytes);
    let host = shelf.host();
    let folder = match host.setting() == Setting::Simulated && host.uniform() < 0.5 {
        true => old_range_folder(range.version),
        false => {
            let files = match host.misbehaves(SPREAD, Odds::Usual) {
                true => 1,
                false => FILES_PER_FOLDER,
            };
            snapshot_folder(range.snapshot_begin, range.files / files)
        }
    };
    folder + &name
}
