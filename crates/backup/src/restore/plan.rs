use std::{
    cmp::Ordering,
    collections::{BTreeMap, BTreeSet},
    fmt::{Display, Formatter},
};

use crustacean_core::version::Version;
use crustacean_runtime::{
    event::{Event, Severity},
    host::{Host, Setting},
};

use crate::{
    container::entry::{LogEntry, RangeEntry},
    trace::unsigned,
};

const NEGLIGIBLE_BYTES: f64 = 1.0;
const UNPARTITIONED: i32 = -1;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Contents {
    Log,
    Rows,
}

#[derive(Clone, Debug)]
pub struct BackupFile {
    pub contents: Contents,
    pub name: String,
    pub version: Version,
    pub begin: Version,
    pub end: Version,
    pub block_bytes: i64,
    pub bytes: i64,
    pub index: i32,
    pub partition: i32,
}

impl From<RangeEntry> for BackupFile {
    fn from(file: RangeEntry) -> Self {
        Self {
            contents: Contents::Rows,
            name: file.name,
            version: file.version,
            begin: file.version,
            end: file.version,
            block_bytes: i64::from(file.block_bytes),
            bytes: file.bytes,
            index: 0,
            partition: UNPARTITIONED,
        }
    }
}

impl From<LogEntry> for BackupFile {
    fn from(file: LogEntry) -> Self {
        Self {
            contents: Contents::Log,
            partition: file.partition_id(),
            name: file.name,
            version: file.begin,
            begin: file.begin,
            end: file.end,
            block_bytes: i64::from(file.block_bytes),
            bytes: file.bytes,
            index: 0,
        }
    }
}

impl BackupFile {
    pub fn listing(&self) -> String {
        let (version, begin, end) = (self.version.0, self.begin.0, self.end.0);
        let (block, name, bytes) = (self.block_bytes, &self.name, self.bytes);
        let tag = match self.partition {
            0.. => self.partition.to_string(),
            _ => "(None)".to_string(),
        };
        match self.contents {
            Contents::Rows => {
                format!("version:{version} blockSize:{block} fileName:{name} fileSize:{bytes}")
            }
            Contents::Log => format!(
                "beginVersion:{begin} endVersion:{end} blockSize:{block} filename:{name} \
                 fileSize:{bytes} tagId: {tag}"
            ),
        }
    }

    fn overlap(&self, begin: Version, end: Version) -> Option<f64> {
        let shared = self.end.min(end).0 - self.begin.max(begin).0;
        (shared > 0).then(|| shared as f64 / (self.end.0 - self.begin.0) as f64)
    }
}

impl Display for BackupFile {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "version:{} fileName:{} isRange:{} blockSize:{} fileSize:{} endVersion:{} \
             beginVersion:{} cursor:0 fileIndex:{} partitionId:{}",
            self.version.0,
            self.name,
            self.contents as i32,
            self.block_bytes,
            self.bytes,
            self.end.0,
            self.begin.0,
            self.index,
            self.partition,
        )
    }
}

impl Ord for BackupFile {
    fn cmp(&self, other: &Self) -> Ordering {
        self.begin
            .cmp(&other.begin)
            .then_with(|| self.end.cmp(&other.end))
            .then_with(|| self.index.cmp(&other.index))
            .then_with(|| self.name.cmp(&other.name))
    }
}

impl PartialOrd for BackupFile {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for BackupFile {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for BackupFile {}

#[derive(Clone, Debug, PartialEq)]
pub struct VersionBatch {
    pub index: i32,
    pub begin: Version,
    pub end: Version,
    pub bytes: f64,
    pub logs: BTreeSet<BackupFile>,
    pub rows: BTreeSet<BackupFile>,
}

impl VersionBatch {
    fn starting_at(index: i32, begin: Version) -> Self {
        Self {
            index,
            begin,
            end: Version(0),
            bytes: 0.0,
            logs: BTreeSet::new(),
            rows: BTreeSet::new(),
        }
    }

    pub fn files(&self, contents: Contents) -> &BTreeSet<BackupFile> {
        match contents {
            Contents::Log => &self.logs,
            Contents::Rows => &self.rows,
        }
    }

    fn holds_rows_of(&self, file: &BackupFile) -> bool {
        file.begin == file.end && (self.begin..self.end).contains(&file.begin)
    }

    fn holds_logs_of(&self, file: &BackupFile) -> bool {
        file.begin < self.end && file.end > self.begin
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Backup {
    rows: Vec<BackupFile>,
    logs: Vec<BackupFile>,
}

impl Backup {
    pub fn new(mut rows: Vec<BackupFile>, mut logs: Vec<BackupFile>) -> Self {
        rows.sort();
        logs.sort_by(|one, other| one.end.cmp(&other.end).then_with(|| one.cmp(other)));
        Self { rows, logs }
    }
}

struct Slice<'a> {
    bytes: f64,
    rows: &'a [BackupFile],
    logs: Vec<&'a BackupFile>,
}

enum Aim {
    Upcoming(Version),
    Halfway(Version),
    LastLog(Version),
    Nothing,
}

enum Fit {
    Fits,
    Oversized,
    Splits,
    Overflows,
}

struct Planner<'a, H> {
    host: &'a H,
    all_rows: &'a [BackupFile],
    rows: &'a [BackupFile],
    logs: &'a [BackupFile],
    all_logs: &'a [BackupFile],
    target: Version,
    maximum_bytes: f64,
    covered: Version,
    aim: Version,
    open: VersionBatch,
    closed: Vec<VersionBatch>,
}

impl<'a, H: Host> Planner<'a, H> {
    fn new(host: &'a H, backup: &'a Backup, target: Version, maximum_bytes: f64) -> Self {
        Self {
            host,
            all_rows: &backup.rows,
            rows: &backup.rows,
            logs: &backup.logs,
            all_logs: &backup.logs,
            target,
            maximum_bytes,
            covered: Version(0),
            aim: Version(0),
            open: VersionBatch::starting_at(1, Version(0)),
            closed: Vec::new(),
        }
    }

    fn row_index(&self) -> usize {
        self.all_rows.len() - self.rows.len()
    }

    fn log_index(&self) -> usize {
        self.all_logs.len() - self.logs.len()
    }

    fn mention(&self, describe: impl FnOnce(Event) -> Event) {
        let event = unsigned(Severity::Verbose, c"FastRestoreBuildVersionBatch");
        self.host.mention(event, describe);
    }

    fn last_aim(&self) -> Aim {
        self.mention(|event| {
            event
                .detail(c"FinishAllLogFiles", self.log_index())
                .detail(c"CurBatchIndex", i64::from(self.open.index))
                .detail(c"CurBatchSize", self.open.bytes)
        });
        match self.covered < self.aim {
            true => Aim::LastLog(self.aim),
            false => Aim::Nothing,
        }
    }

    fn next_aim(&mut self) -> Aim {
        match (self.rows, self.logs) {
            ([], []) => Aim::Nothing,
            ([row, ..], []) => Aim::Upcoming(Version(row.version.0 + 1)),
            ([row, ..], [_, ..]) => Aim::Upcoming(Version(row.version.0 + 1).max(self.aim)),
            ([], logs) => {
                let passed = logs.iter().take_while(|log| log.end <= self.aim).count();
                self.logs = &logs[passed..];
                match self.logs {
                    [log, ..] => Aim::Upcoming(log.end),
                    [] => self.last_aim(),
                }
            }
        }
    }

    fn mention_size(&self, end: Version, looked_at: &[BackupFile]) {
        let event = || unsigned(Severity::Verbose, c"FastRestoreGetVersionSize");
        self.host.mention(event(), |event| {
            event
                .detail(c"PreviousVersion", self.covered.0)
                .detail(c"NextVersion", end.0)
                .detail(c"RangeFiles", self.all_rows.len())
                .detail(c"RangeIndex", self.row_index())
                .detail(c"LogFiles", self.all_logs.len())
        });
        looked_at.iter().for_each(|file| {
            self.host.mention(event(), |event| {
                event.detail(c"RangeFile", file.to_string())
            });
        });
    }

    fn mention_step(&self, slice: &Slice, aim: &Aim, end: Version) {
        self.mention(|event| {
            event
                .detail(c"BatchIndex", i64::from(self.open.index))
                .detail(c"VersionBatchBeginVersion", self.open.begin.0)
                .detail(c"PreviousEndVersion", self.covered.0)
                .detail(c"NextVersion", end.0)
                .detail(c"TargetVersion", self.target.0)
                .detail(c"RangeIndex", self.row_index())
                .detail(c"RangeFiles", self.all_rows.len())
                .detail(c"LogIndex", self.log_index())
                .detail(c"LogFiles", self.all_logs.len())
                .detail(c"VersionBatchSizeThreshold", self.maximum_bytes)
                .detail(c"CurrentBatchSize", self.open.bytes)
                .detail(c"NextVersionIntervalSize", slice.bytes)
                .detail(c"NextRangeIndex", self.row_index() + slice.rows.len())
                .detail(c"UsedLogFiles", slice.logs.len())
                .detail(c"VersionBatchCurRangeFiles", self.open.rows.len())
                .detail(c"VersionBatchCurLogFiles", self.open.logs.len())
                .detail(c"LastLogFile", i64::from(matches!(aim, Aim::LastLog(_))))
        });
    }

    fn mention_finish(&self) {
        self.mention(|event| {
            event
                .detail(c"FinishBatchIndex", i64::from(self.open.index))
                .detail(c"VersionBatchBeginVersion", self.open.begin.0)
                .detail(c"VersionBatchEndVersion", self.open.end.0)
                .detail(c"VersionBatchLogFiles", self.open.logs.len())
                .detail(c"VersionBatchRangeFiles", self.open.rows.len())
                .detail(c"VersionBatchSize", self.open.bytes)
                .detail(c"RangeIndex", self.row_index())
                .detail(c"LogIndex", self.log_index())
                .detail(c"NewVersionBatchBeginVersion", self.covered.0)
                .detail(c"RewriteNextVersion", 0_i64)
        });
    }

    fn measure(&self, end: Version) -> Slice<'a> {
        let rows = self
            .rows
            .iter()
            .take_while(|file| file.version < end)
            .count();
        self.mention_size(end, &self.rows[..self.rows.len().min(rows + 1)]);
        let rows = &self.rows[..rows];
        assert!(rows.iter().all(|file| file.version >= self.covered));
        let row_bytes = rows
            .iter()
            .fold(0.0, |bytes, file| bytes + file.bytes as f64);
        let begin = self.covered;
        self.all_logs
            .iter()
            .filter_map(|file| file.overlap(begin, end).map(|ratio| (file, ratio)))
            .fold(
                Slice {
                    bytes: row_bytes,
                    rows,
                    logs: Vec::new(),
                },
                |mut slice, (file, ratio)| {
                    slice.logs.push(file);
                    Slice {
                        bytes: (file.bytes as f64).mul_add(ratio, slice.bytes),
                        ..slice
                    }
                },
            )
    }

    fn judge(&self, slice: &Slice, aim: &Aim, end: Version) -> Fit {
        let is_single_version = self.open.bytes < NEGLIGIBLE_BYTES && self.covered.0 + 1 == end.0;
        let is_within = self.open.bytes + slice.bytes <= self.maximum_bytes;
        match aim {
            _ if is_within => Fit::Fits,
            Aim::LastLog(_) => Fit::Oversized,
            _ if is_single_version => Fit::Oversized,
            _ if self.open.bytes < NEGLIGIBLE_BYTES => Fit::Splits,
            _ => Fit::Overflows,
        }
    }

    fn capped(&self, end: Version) -> Version {
        end.min(Version(self.target.0 + 1))
    }

    fn include(&mut self, slice: Slice<'a>, end: Version) {
        assert!(slice.rows.iter().all(|file| file.bytes > 0));
        assert!(slice.logs.iter().all(|file| file.bytes > 0));
        self.open.bytes += slice.bytes;
        self.open.rows.extend(slice.rows.iter().cloned());
        self.open.logs.extend(slice.logs.into_iter().cloned());
        self.open.end = self.capped(end);
        self.covered = self.open.end;
        self.rows = &self.rows[slice.rows.len()..];
    }

    fn close(&mut self) {
        let next = VersionBatch::starting_at(self.open.index + 1, self.covered);
        self.closed.push(std::mem::replace(&mut self.open, next));
    }

    fn report_oversize(&self, bytes: f64) {
        let severity = match self.host.setting() {
            Setting::Simulated => Severity::Alarm,
            _ => Severity::Error,
        };
        self.host.report(
            unsigned(severity, c"FastRestoreBuildVersionBatch")
                .detail(c"NextVersion", self.aim.0)
                .detail(c"PreviousEndVersion", self.covered.0)
                .detail(c"NextVersionIntervalSize", bytes)
                .detail(c"VersionBatchSizeThreshold", self.maximum_bytes)
                .detail(c"SuggestedMinimumVersionBatchSizeThreshold", bytes * 2.0),
        );
    }

    fn advance(&mut self, aim: Aim) -> Aim {
        let end = match aim {
            Aim::Upcoming(end) | Aim::Halfway(end) | Aim::LastLog(end) => end,
            Aim::Nothing => self.aim,
        };
        self.aim = end;
        let slice = self.measure(end);
        self.mention_step(&slice, &aim, end);
        assert!(self.covered < end);
        match self.judge(&slice, &aim, end) {
            Fit::Fits => {
                self.include(slice, end);
                self.next_aim()
            }
            Fit::Oversized => {
                self.report_oversize(slice.bytes);
                self.include(slice, end);
                self.next_aim()
            }
            Fit::Splits => {
                self.mention(|event| event.detail(c"NextVersionIntervalSize", slice.bytes));
                Aim::Halfway(Version((self.covered.0 + end.0) / 2))
            }
            Fit::Overflows => {
                self.mention_finish();
                self.close();
                self.next_aim()
            }
        }
    }

    fn finish(&mut self) {
        if self.open.bytes > 0.0 {
            self.open.end = self.capped(self.aim);
            self.close();
        }
    }

    fn reached(&self) -> Version {
        self.closed
            .iter()
            .map(|batch| batch.end)
            .fold(self.open.end, Version::max)
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Plan(pub BTreeMap<Version, VersionBatch>);

impl Plan {
    pub fn build(host: &impl Host, backup: &Backup, target: Version, maximum_bytes: f64) -> Self {
        let mut planner = Planner::new(host, backup, target, maximum_bytes);
        let mut aim = planner.next_aim();
        while !matches!(aim, Aim::Nothing) {
            aim = planner.advance(aim);
        }
        planner.finish();
        let reached = planner.reached();
        if reached < target {
            host.report(
                unsigned(Severity::Alarm, c"FastRestoreBuildVersionBatch")
                    .detail(c"TargetVersion", target.0)
                    .detail(c"MaxVersionBatchVersion", reached.0),
            );
        }
        Self(
            planner
                .closed
                .into_iter()
                .fold(BTreeMap::new(), |mut plan, batch| {
                    plan.entry(batch.begin).or_insert(batch);
                    plan
                }),
        )
    }

    pub fn describe(&self, host: &impl Host) {
        let total = |files: fn(&VersionBatch) -> &BTreeSet<BackupFile>| {
            self.0
                .values()
                .flat_map(files)
                .fold((0.0, 0.0), |(count, bytes), file| {
                    (count + 1.0, bytes + file.bytes as f64)
                })
        };
        let severity = |is_expected| match is_expected {
            true => Severity::Info,
            false => Severity::Error,
        };
        self.0.values().zip(1_i64..).for_each(|(batch, position)| {
            host.report(
                unsigned(Severity::Info, c"FastRestoreVersionBatches")
                    .detail(c"BatchIndex", i64::from(batch.index))
                    .detail(c"ExpectedBatchIndex", position)
                    .detail(c"BeginVersion", batch.begin.0)
                    .detail(c"EndVersion", batch.end.0)
                    .detail(c"Size", batch.bytes),
            );
            batch.rows.iter().for_each(|file| {
                host.report(
                    unsigned(
                        severity(batch.holds_rows_of(file)),
                        c"FastRestoreVersionBatches",
                    )
                    .detail(c"BatchIndex", position)
                    .detail(c"RangeFile", file.to_string()),
                );
            });
            batch.logs.iter().for_each(|file| {
                host.report(
                    unsigned(
                        severity(batch.holds_logs_of(file)),
                        c"FastRestoreVersionBatches",
                    )
                    .detail(c"BatchIndex", position)
                    .detail(c"LogFile", file.to_string()),
                );
            });
        });
        let ((logs, log_bytes), (rows, row_bytes)) =
            (total(|batch| &batch.logs), total(|batch| &batch.rows));
        host.report(
            unsigned(Severity::Info, c"FastRestoreVersionBatchesSummary")
                .detail(c"VersionBatches", self.0.len())
                .detail(c"LogFiles", logs)
                .detail(c"RangeFiles", rows)
                .detail(c"LogBytes", log_bytes)
                .detail(c"RangeBytes", row_bytes),
        );
    }
}
