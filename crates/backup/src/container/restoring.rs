use std::collections::BTreeMap;

use crustacean_core::{error::ErrorCode, key::KeyRange, version::Version};
use crustacean_runtime::{event::Severity, fault::Fault, host::Host};

use crate::{
    container::{
        continuity::{Chain, is_continuous, without_duplicates},
        describing::NONE,
        entry::{LogEntry, RangeEntry, SnapshotEntry},
        listing::{ALWAYS, Logs, list_logs, list_snapshots},
        manifest::{self, RangeFiles},
        path::LogKind,
        shelf::{Rank, Shelf, by_versions, sorted},
    },
    file::depot::{Consistency, Wanted},
    trace::{Stretch, stretches, unsigned},
};

const LATEST: Version = Version(-2);
const NOT_OVERLAPPED: Fault = Fault::genuine(ErrorCode(2321));

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RestorableSet {
    pub target: Version,
    pub logs: Vec<LogEntry>,
    pub ranges: Vec<RangeEntry>,
    pub key_ranges: BTreeMap<String, KeyRange>,
    pub continuous: Option<(Version, Version)>,
    pub snapshot: Option<SnapshotEntry>,
}

enum Search {
    Going,
    Settled(Option<RestorableSet>),
}

impl RestorableSet {
    fn with_chain(self, logs: &[LogEntry], first: &LogEntry, target: Version) -> Option<Self> {
        let chain = Chain::from(logs, first.end, target);
        (chain.end >= target).then(|| Self {
            continuous: Some((first.begin, chain.end)),
            logs: chain.logs,
            ..self
        })
    }

    fn with_partitions<S: Shelf>(
        self,
        shelf: &S,
        logs: Vec<LogEntry>,
        begin: Version,
    ) -> Option<Self> {
        let logs = sorted(shelf, logs, |file: &LogEntry| {
            let id = i64::from(file.partition_id());
            Rank([id, file.begin.0, file.end.0])
        });
        let logs = without_duplicates(&logs);
        let logs = sorted(shelf, logs, |file: &LogEntry| by_versions(file.span()));
        is_continuous(shelf.host(), &logs, begin, self.target).then(|| Self {
            continuous: Some((begin, Version(self.target.0 + 1))),
            logs,
            ..self
        })
    }
}

struct Selected {
    files: RangeFiles,
    least: Version,
    most: Version,
}

impl Selected {
    fn of(files: RangeFiles, wanted: &[KeyRange], snapshot: &SnapshotEntry) -> Result<Self, Fault> {
        match wanted.is_empty() || files.key_ranges.is_empty() {
            true => Ok(Self {
                files,
                least: snapshot.begin,
                most: snapshot.end,
            }),
            false => Self::overlapping(files, wanted),
        }
    }

    fn overlapping(files: RangeFiles, wanted: &[KeyRange]) -> Result<Self, Fault> {
        let mut key_ranges = files.key_ranges;
        let overlapping = files.files.into_iter().filter_map(|file| {
            let range = key_ranges.remove(&file.name);
            let range = range.ok_or_else(|| Fault::violated("a manifest names every range"));
            let overlaps = |range: &KeyRange| wanted.iter().any(|wanted| wanted.intersects(range));
            range
                .map(|range| overlaps(&range).then_some((file, range)))
                .transpose()
        });
        let overlapping = overlapping.collect::<Result<Vec<_>, _>>()?;
        let versions = || overlapping.iter().map(|(file, _)| file.version);
        let bounds = versions().min().zip(versions().max());
        let (least, most) = bounds.ok_or(NOT_OVERLAPPED)?;
        let key_ranges = overlapping
            .iter()
            .map(|(file, range)| (file.name.clone(), range.clone()))
            .collect();
        Ok(Self {
            files: RangeFiles {
                files: overlapping.into_iter().map(|(file, _)| file).collect(),
                key_ranges,
            },
            least,
            most,
        })
    }
}

pub async fn find_restorable<S: Shelf>(
    shelf: &S,
    wanted: &Wanted<'_>,
) -> Result<Option<RestorableSet>, Fault> {
    wanted.ranges.iter().for_each(|range| {
        shelf.host().report(
            unsigned(Severity::Info, c"BackupContainerGetRestoreSet")
                .detail(c"RangeFilter", Stretch(range).to_string()),
        );
    });
    let mut search = match wanted.consistency {
        Consistency::Complete => Search::Going,
        Consistency::LogsOnly => find_logs(shelf, wanted).await?,
    };
    if let Search::Going = search {
        let snapshots = list_snapshots(shelf, Version(0), ALWAYS).await?;
        let mut snapshots = snapshots.into_iter().rev();
        while let (Search::Going, Some(snapshot)) = (&search, snapshots.next()) {
            search = match wanted.version >= Version(0) && snapshot.begin > wanted.version {
                true => Search::Going,
                false => try_snapshot(shelf, wanted, snapshot).await?,
            };
        }
    }
    Ok(match search {
        Search::Going => None,
        Search::Settled(set) => set,
    })
}

async fn find_logs<S: Shelf>(shelf: &S, wanted: &Wanted<'_>) -> Result<Search, Fault> {
    let begin = match wanted.begin {
        NONE => Version(0),
        begin => begin,
    };
    let logs = list_logs(shelf, LogKind::Whole, begin, wanted.version).await?;
    let logs = sorted(shelf, logs, |file: &LogEntry| by_versions(file.span()));
    let set = RestorableSet {
        target: wanted.version,
        logs: Vec::new(),
        ranges: Vec::new(),
        key_ranges: BTreeMap::new(),
        continuous: None,
        snapshot: None,
    };
    Ok(logs.first().map_or(Search::Going, |first| {
        Search::Settled(set.with_chain(&logs, first, wanted.version))
    }))
}

async fn try_snapshot<S: Shelf>(
    shelf: &S,
    wanted: &Wanted<'_>,
    snapshot: SnapshotEntry,
) -> Result<Search, Fault> {
    let files = manifest::read(shelf, &snapshot).await?;
    let Selected { files, least, most } = Selected::of(files, wanted.ranges, &snapshot)?;
    let target = match wanted.version {
        LATEST => most,
        version => version,
    };
    let set = RestorableSet {
        target,
        logs: Vec::new(),
        ranges: files.files,
        key_ranges: files.key_ranges,
        continuous: None,
        snapshot: Some(snapshot),
    };
    match (target < most, least == most && most == target) {
        (true, _) => Ok(Search::Going),
        (false, true) => {
            shelf.host().report(
                unsigned(
                    Severity::Info,
                    c"BackupContainerGetRestorableFilesWithoutLogs",
                )
                .detail(c"KeyRangeVersion", target.0)
                .detail(c"NumberOfRangeFiles", set.ranges.len() as i64)
                .detail(c"KeyRangesFilter", stretches(wanted.ranges)),
            );
            Ok(Search::Settled(Some(set)))
        }
        (false, false) => {
            let logs = Logs::list(shelf, least, target).await?;
            Ok(match logs.partitioned.is_empty() {
                false => Search::Settled(set.with_partitions(shelf, logs.partitioned, least)),
                true => {
                    let logs = sorted(shelf, logs.whole, |file: &LogEntry| {
                        by_versions(file.span())
                    });
                    let first = logs.first().filter(|first| first.begin <= least);
                    first.map_or(Search::Going, |first| {
                        Search::Settled(set.with_chain(&logs, first, wanted.version))
                    })
                }
            })
        }
    }
}
