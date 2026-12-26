use std::collections::BTreeMap;

use crustacean_core::version::Version;
use crustacean_runtime::{event::Severity, host::Host};

use crate::{container::entry::LogEntry, trace::unsigned};

type Span = (Version, Version);
type Partitions<'a> = BTreeMap<i32, Vec<&'a LogEntry>>;

const NOTHING: Version = Version(0);

fn before(version: Version) -> Version {
    Version(version.0 - 1)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reach {
    Open,
    Covered,
    Broken,
}

#[derive(Clone, Copy, Debug)]
struct Run {
    begin: Version,
    end: Version,
    partitions: i32,
}

#[derive(Debug)]
struct Coverage {
    stretches: BTreeMap<Span, i32>,
    run: Option<Run>,
    reach: Reach,
}

impl Coverage {
    fn of(files: &[&LogEntry], (begin, end): Span) -> Self {
        let mut coverage = Self {
            stretches: BTreeMap::new(),
            run: None,
            reach: Reach::Open,
        };
        let mut files = files.iter().copied().peekable();
        while let Some(file) = files.next_if(|_| coverage.reach == Reach::Open) {
            coverage.add(file, (begin, end));
        }
        if let (Some(run), Reach::Open | Reach::Covered) = (coverage.run, coverage.reach) {
            coverage.close(run, end.min(before(run.end)));
        }
        coverage
    }

    fn close(&mut self, run: Run, end: Version) {
        self.stretches
            .entry((run.begin, end))
            .or_insert(run.partitions);
    }

    fn add(&mut self, file: &LogEntry, (begin, end): Span) {
        match self.run {
            None if file.begin > begin => self.reach = Reach::Broken,
            None if file.end <= begin => {}
            None => {
                let run = Run {
                    begin,
                    end: file.end,
                    partitions: file.partition_count(),
                };
                self.extend(run, file, end);
            }
            Some(run) if run.end < file.begin => {
                self.close(run, before(run.end));
                self.reach = Reach::Broken;
            }
            Some(run) => self.extend(run, file, end),
        }
    }

    fn extend(&mut self, run: Run, file: &LogEntry, end: Version) {
        let begin = match run.partitions == file.partition_count() {
            true => run.begin,
            false => {
                self.close(run, before(file.begin));
                file.begin
            }
        };
        self.run = Some(Run {
            begin,
            end: file.end,
            partitions: file.partition_count(),
        });
        if file.end > end {
            self.reach = Reach::Covered;
        }
    }

    fn last_end(&self) -> Option<Version> {
        self.stretches.last_key_value().map(|((_, end), _)| *end)
    }
}

fn largest_by_partition(logs: &[LogEntry]) -> Partitions<'_> {
    logs.iter().fold(Partitions::new(), |mut partitions, file| {
        let files = partitions.entry(file.partition_id()).or_default();
        match files.last_mut() {
            Some(last) if last.is_within(file) => *last = file,
            Some(last) if file.is_within(last) => {}
            _ => files.push(file),
        }
        partitions
    })
}

fn files_of<'a, 'b>(partitions: &'b Partitions<'a>, id: i32) -> &'b [&'a LogEntry] {
    partitions.get(&id).map_or(&[], Vec::as_slice)
}

pub fn partitioned_end(host: &impl Host, logs: &[LogEntry], begin: Version) -> Version {
    let partitions = largest_by_partition(logs);
    let last = logs.iter().map(|file| before(file.end)).max();
    let end = last.unwrap_or(NOTHING).max(NOTHING);
    host.report(
        unsigned(Severity::Info, c"ContinuousLogEnd")
            .detail(c"Begin", begin.0)
            .detail(c"InitVersion", end.0),
    );
    let first = Coverage::of(files_of(&partitions, 0), (begin, end));
    match first.last_end().filter(|_| end > begin) {
        None => NOTHING,
        Some(covered) => {
            let end = end.min(covered);
            host.report(
                unsigned(Severity::Info, c"ContinuousLogEnd")
                    .detail(c"Partition", 0i64)
                    .detail(c"EndVersion", end.0)
                    .detail(c"Begin", begin.0),
            );
            let reached = first
                .stretches
                .iter()
                .try_fold(begin, |reached, (span, count)| {
                    others_reach(host, &partitions, *span, *count).map_err(|covered| {
                        match (covered, reached == begin) {
                            (Some(covered), _) => covered,
                            (None, true) => NOTHING,
                            (None, false) => reached,
                        }
                    })
                });
            reached.map_or_else(|broken| broken, |_| end)
        }
    }
}

fn others_reach(
    host: &impl Host,
    partitions: &Partitions<'_>,
    span: Span,
    count: i32,
) -> Result<Version, Option<Version>> {
    let (begin, end) = span;
    let covered = (1..count).try_fold(end, |covered, partition| {
        let coverage = Coverage::of(files_of(partitions, partition), span);
        let reached = coverage.last_end().map(|last| last.min(covered));
        host.report(
            unsigned(Severity::Info, c"ContinuousLogEnd")
                .detail(c"Partition", i64::from(partition))
                .detail(c"EndVersion", reached.unwrap_or(NOTHING).0)
                .detail(c"RangeBegin", begin.0)
                .detail(c"RangeEnd", end.0),
        );
        reached.filter(|reached| *reached != NOTHING).ok_or(None)
    })?;
    match covered < end {
        true => Err(Some(covered)),
        false => Ok(end),
    }
}

pub fn is_continuous(host: &impl Host, logs: &[LogEntry], begin: Version, end: Version) -> bool {
    let partitions = logs.iter().fold(Partitions::new(), |mut partitions, file| {
        let files = partitions.entry(file.partition_id()).or_default();
        files.push(file);
        partitions
    });
    let covers = |partition: i32, span: Span, limit: Version| {
        let coverage = Coverage::of(files_of(&partitions, partition), (span.0, limit));
        let is_covered = coverage.reach == Reach::Covered;
        if !is_covered {
            host.report(
                unsigned(Severity::Warning, c"BackupFileNotContinuous")
                    .detail(c"Partition", i64::from(partition))
                    .detail(c"RangeBegin", span.0.0)
                    .detail(c"RangeEnd", span.1.0),
            );
        }
        (coverage.stretches, is_covered)
    };
    let (stretches, is_covered) = covers(0, (begin, end), end);
    is_covered
        && stretches.into_iter().all(|(span, count)| {
            (1..count).all(|partition| covers(partition, span, before(span.1).min(end)).1)
        })
}

pub fn without_duplicates(logs: &[LogEntry]) -> Vec<LogEntry> {
    let (mut kept, last) = logs.iter().fold(
        (Vec::new(), None::<&LogEntry>),
        |(mut kept, last), file| match last {
            Some(last) if file.is_within(last) => (kept, Some(last)),
            Some(last) => {
                if !last.is_within(file) {
                    kept.push(last.clone());
                }
                (kept, Some(file))
            }
            None => (kept, Some(file)),
        },
    );
    kept.extend(last.cloned());
    kept
}

pub struct Chain {
    pub logs: Vec<LogEntry>,
    pub end: Version,
}

impl Chain {
    pub fn from(logs: &[LogEntry], end: Version, target: Version) -> Self {
        let mut chain = Self {
            logs: logs.first().cloned().into_iter().collect(),
            end,
        };
        let mut rest = logs.iter().skip(1).peekable();
        while let Some(file) = rest.next_if(|file| file.begin <= chain.end && file.begin <= target)
        {
            if file.begin == chain.end {
                chain.logs.push(file.clone());
                chain.end = file.end;
            }
        }
        chain
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::container::entry::Partition;

    fn part(begin: i64, end: i64, id: i32, count: i32) -> LogEntry {
        LogEntry {
            begin: Version(begin),
            end: Version(end),
            block_bytes: 1,
            name: format!("{begin}-{end}-{id}"),
            bytes: end - begin,
            partition: Some(Partition { id, count }),
        }
    }

    fn coverage(files: &[LogEntry], begin: i64, end: i64) -> (Vec<(i64, i64, i32)>, Reach) {
        let files: Vec<&LogEntry> = files.iter().collect();
        let coverage = Coverage::of(&files, (Version(begin), Version(end)));
        let stretches = coverage.stretches.iter();
        let stretches = stretches.map(|((begin, end), count)| (begin.0, end.0, *count));
        (stretches.collect(), coverage.reach)
    }

    #[test]
    fn a_change_of_partitions_splits_the_range() {
        let files = [part(0, 100, 0, 2), part(100, 200, 0, 3)];
        let expected = (vec![(50, 99, 2), (100, 150, 3)], Reach::Covered);
        assert_eq!(coverage(&files, 50, 150), expected);
    }

    #[test]
    fn a_gap_ends_the_range() {
        let files = [part(0, 100, 0, 2), part(120, 200, 0, 2)];
        assert_eq!(coverage(&files, 0, 150), (vec![(0, 99, 2)], Reach::Broken));
        assert_eq!(coverage(&files[1..], 0, 150), (vec![], Reach::Broken));
    }

    #[test]
    fn a_file_inside_another_is_dropped() {
        let files = [part(0, 50, 1, 2), part(0, 100, 1, 2), part(100, 200, 1, 2)];
        let kept = without_duplicates(&files);
        assert_eq!(kept, files[1..]);
    }

    #[test]
    fn a_chain_stops_where_no_log_follows() {
        let files = [part(0, 10, 0, 1), part(10, 20, 0, 1), part(25, 30, 0, 1)];
        let chain = Chain::from(&files, Version(10), Version(100));
        assert_eq!((chain.logs.len(), chain.end), (2, Version(20)));
    }
}
