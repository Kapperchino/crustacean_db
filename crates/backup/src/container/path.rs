use std::str::{FromStr, Split};

use crustacean_core::version::Version;

use crate::{container::entry::Partition, uid::Uid};

const SMALLEST_LOG_FOLDER: usize = 11;
const SMALLEST_RANGE_FOLDER: usize = 8;
const VERSION_DIGITS: usize = 19;
const INNER_DIGITS: usize = 4;
const SNAPSHOT_FOLDER: &str = "kvranges/snapshot.";
const SNAPSHOT_DIGITS: usize = 18;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i64)]
pub enum LogKind {
    Whole,
    Partitioned,
}

impl LogKind {
    pub fn folder(self) -> &'static str {
        match self {
            Self::Whole => "logs/",
            Self::Partitioned => "plogs/",
        }
    }
}

pub fn file_name(path: &str) -> &str {
    let slash = path.rfind('/').unwrap_or(0);
    let start = path.as_bytes()[..path.len().min(slash + 1)]
        .iter()
        .rposition(|byte| *byte == b'\\')
        .unwrap_or(slash);
    path.get(start + 1..).unwrap_or_default()
}

pub struct Fields<'a> {
    rest: Split<'a, char>,
    left: usize,
}

impl<'a> Fields<'a> {
    pub fn of(name: &'a str, kind: &str) -> Option<Self> {
        let mut rest = name.split(',');
        let left = rest.clone().count() - 1;
        let first = rest.next();
        first
            .filter(|first| *first == kind)
            .map(|_| Self { rest, left })
    }

    fn next(&mut self) -> Option<&'a str> {
        self.left = self.left.saturating_sub(1);
        self.rest.next().filter(|field| !field.is_empty())
    }

    pub fn count(&self) -> usize {
        self.left
    }

    pub fn skip(&mut self) -> Option<()> {
        self.next().map(|_| ())
    }

    pub fn number<T: FromStr>(&mut self) -> Option<T> {
        self.next()?.parse().ok()
    }

    pub fn version(&mut self) -> Option<Version> {
        self.number().map(Version)
    }

    pub fn partition(&mut self) -> Option<Partition> {
        let (id, count) = self.next()?.split_once("-of-")?;
        let partition = Partition {
            id: id.parse().ok()?,
            count: count.parse().ok()?,
        };
        Some(partition).filter(|partition| partition.id >= 0)
    }

    pub fn finish(self) -> Option<()> {
        (self.left == 0).then_some(())
    }
}

fn version_folder(Version(version): Version, smallest: usize) -> String {
    let mut digits = format!("{version:019}");
    digits.truncate(VERSION_DIGITS - smallest);
    digits.insert(digits.len() - INNER_DIGITS, '/');
    digits
}

pub fn log_folder(kind: LogKind, version: Version) -> String {
    let folder = version_folder(version, SMALLEST_LOG_FOLDER);
    format!("{}{folder}/", kind.folder())
}

pub fn old_range_folder(version: Version) -> String {
    format!("ranges/{}/", version_folder(version, SMALLEST_RANGE_FOLDER))
}

pub fn snapshot_folder(Version(begin): Version, group: i32) -> String {
    format!("{SNAPSHOT_FOLDER}{begin:0SNAPSHOT_DIGITS$}/{group}/")
}

pub fn log_name(begin: Version, end: Version, id: Uid, block_bytes: i32) -> String {
    format!("log,{},{},{id},{block_bytes}", begin.0, end.0)
}

pub fn partitioned_log_name(
    begin: Version,
    end: Version,
    id: Uid,
    partition: Partition,
    block_bytes: i32,
) -> String {
    let Partition { id: tag, count } = partition;
    format!(
        "log,{},{},{id},{tag}-of-{count},{block_bytes}",
        begin.0, end.0
    )
}

pub fn range_name(version: Version, id: Uid, block_bytes: i32) -> String {
    format!("range,{},{id},{block_bytes}", version.0)
}

fn cleaned(folder: &str) -> String {
    folder.replace('/', "")
}

fn snapshot_begin(path: &str) -> Version {
    let rest = path.strip_prefix(SNAPSHOT_FOLDER).unwrap_or_default();
    let digits = rest.bytes().take(SNAPSHOT_DIGITS);
    let length = digits.take_while(u8::is_ascii_digit).count();
    rest[..length].parse().map_or(Version(-1), Version)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Folders {
    Every,
    Between { first: String, last: String },
    SnapshotsUntil(Version),
}

impl Folders {
    pub fn between(first: &str, last: &str) -> Self {
        Self::Between {
            first: cleaned(first),
            last: cleaned(last),
        }
    }

    pub fn admits(&self, path: &str) -> bool {
        match self {
            Self::Every => true,
            Self::Between { first, last } => {
                let folder = cleaned(path);
                first.starts_with(&folder)
                    || last.starts_with(&folder)
                    || (folder > *first && folder < *last)
            }
            Self::SnapshotsUntil(end) => snapshot_begin(path) <= *end,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn folders_follow_the_upstream_layout() {
        let version = Version(123_456_789_012_345);
        assert_eq!(log_folder(LogKind::Whole, version), "logs/0000/1234/");
        assert_eq!(old_range_folder(version), "ranges/0000123/4567/");
        assert_eq!(
            snapshot_folder(Version(42), 3),
            "kvranges/snapshot.000000000000000042/3/"
        );
    }

    #[test]
    fn a_folder_before_the_first_or_after_the_last_is_refused() {
        let folders = Folders::between("logs/0000/1234/", "logs/0000/1300/");
        let admitted = ["logs/", "logs/0000/", "logs/0000/1250/", "logs/0000/1300/"];
        assert!(admitted.iter().all(|path| folders.admits(path)));
        let refused = ["logs/0000/1233/", "logs/0000/1301/"];
        assert!(!refused.iter().any(|path| folders.admits(path)));
    }

    #[test]
    fn snapshots_that_begin_later_are_refused() {
        let folders = Folders::SnapshotsUntil(Version(50));
        assert!(folders.admits("kvranges/snapshot.000000000000000042/"));
        assert!(folders.admits("kvranges/"));
        assert!(!folders.admits("kvranges/snapshot.000000000000000051/0/"));
    }

    #[test]
    fn a_name_without_a_folder_loses_its_first_letter_as_upstream() {
        assert_eq!(file_name("a/b/log,1"), "log,1");
        assert_eq!(file_name("log,1"), "og,1");
    }
}
