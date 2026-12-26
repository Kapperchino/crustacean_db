use std::fmt::{Display, Formatter};

use crustacean_core::version::Version;

use crate::container::path::{Fields, file_name};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Partition {
    pub id: i32,
    pub count: i32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogEntry {
    pub begin: Version,
    pub end: Version,
    pub block_bytes: u32,
    pub name: String,
    pub bytes: i64,
    pub partition: Option<Partition>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RangeEntry {
    pub version: Version,
    pub block_bytes: u32,
    pub name: String,
    pub bytes: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Restorability {
    Unrestorable,
    Restorable,
    Unknown,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SnapshotEntry {
    pub begin: Version,
    pub end: Version,
    pub name: String,
    pub bytes: i64,
    pub restorability: Restorability,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Listed {
    pub path: String,
    pub bytes: i64,
}

impl Display for LogEntry {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        let (Version(begin), Version(end)) = self.span();
        write!(
            formatter,
            "beginVersion:{begin} endVersion:{end} blockSize:{} filename:{} fileSize:{} tagId: ",
            self.block_bytes, self.name, self.bytes
        )?;
        match self.partition_id() {
            id @ 0.. => write!(formatter, "{id}"),
            _ => formatter.write_str("(None)"),
        }
    }
}

impl Display for RangeEntry {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "version:{} blockSize:{} fileName:{} fileSize:{}",
            self.version.0, self.block_bytes, self.name, self.bytes
        )
    }
}

impl LogEntry {
    pub fn parse(listed: &Listed) -> Option<Self> {
        let mut fields = Fields::of(file_name(&listed.path), "log")?;
        let (begin, end) = (fields.version()?, fields.version()?);
        fields.skip()?;
        let (partition, block_bytes) = match fields.count() {
            1 => (None, fields.number()?),
            _ => (Some(fields.partition()?), fields.number()?),
        };
        fields.finish()?;
        Some(Self {
            begin,
            end,
            block_bytes,
            name: listed.path.clone(),
            bytes: listed.bytes,
            partition,
        })
    }

    pub fn span(&self) -> (Version, Version) {
        (self.begin, self.end)
    }

    pub fn partition_id(&self) -> i32 {
        self.partition.map_or(-1, |partition| partition.id)
    }

    pub fn partition_count(&self) -> i32 {
        self.partition.map_or(-1, |partition| partition.count)
    }

    pub fn is_within(&self, other: &Self) -> bool {
        self.begin >= other.begin
            && self.end <= other.end
            && self.partition_id() == other.partition_id()
    }
}

impl RangeEntry {
    pub fn parse(listed: &Listed) -> Option<Self> {
        let mut fields = Fields::of(file_name(&listed.path), "range")?;
        let version = fields.version()?;
        fields.skip()?;
        let block_bytes = fields.number()?;
        fields.finish()?;
        Some(Self {
            version,
            block_bytes,
            name: listed.path.clone(),
            bytes: listed.bytes,
        })
    }
}

impl SnapshotEntry {
    pub fn parse(listed: &Listed) -> Option<Self> {
        let mut fields = Fields::of(file_name(&listed.path), "snapshot")?;
        let (begin, end) = (fields.version()?, fields.version()?);
        let Version(bytes) = fields.version()?;
        fields.finish()?;
        Some(Self {
            begin,
            end,
            name: listed.path.clone(),
            bytes,
            restorability: Restorability::Unknown,
        })
    }

    pub fn expired_percentage(&self, expired_end: Option<Version>) -> f64 {
        let (begin, end) = (self.begin, self.end);
        let expired = match expired_end {
            Some(expired) if expired > begin && begin == end => 1.0,
            Some(expired) if expired > begin => {
                (end.min(expired).0 - begin.0) as f64 / (end.0 - begin.0) as f64
            }
            _ => 0.0,
        };
        expired * 100.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn listed(path: &str) -> Listed {
        Listed {
            path: path.into(),
            bytes: 7,
        }
    }

    #[test]
    fn both_kinds_of_log_names_are_read() {
        let whole = LogEntry::parse(&listed("logs/0000/0001/log,5,9,ab12,1024"));
        let whole = whole.expect("a log name");
        assert_eq!(
            (whole.begin.0, whole.end.0, whole.block_bytes),
            (5, 9, 1024)
        );
        assert_eq!(whole.partition, None);
        let part = LogEntry::parse(&listed("plogs/0000/0001/log,5,9,ab12,2-of-3,1024"));
        let partition = part.expect("a log name").partition;
        assert_eq!(partition, Some(Partition { id: 2, count: 3 }));
    }

    #[test]
    fn other_names_are_not_logs() {
        let names = [
            "logs/log,5,9,ab12",
            "logs/log,5,9,,1024",
            "logs/log,5,9,ab12,1024x",
            "logs/range,5,ab12,1024",
            "logs/log,5,9,ab12,-1-of-3,1024",
        ];
        assert!(
            names
                .iter()
                .all(|name| LogEntry::parse(&listed(name)).is_none())
        );
    }

    #[test]
    fn a_snapshot_expires_by_its_share_of_versions() {
        let snapshot = SnapshotEntry::parse(&listed("snapshots/snapshot,100,200,4096"));
        let snapshot = snapshot.expect("a snapshot name");
        let expired = [None, Some(100), Some(150), Some(900)]
            .map(|end| snapshot.expired_percentage(end.map(Version)));
        assert_eq!(expired, [0.0, 0.0, 50.0, 100.0]);
    }
}
