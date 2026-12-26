use std::{cell::RefCell, collections::BTreeMap};

use crustacean_core::version::Version;
use crustacean_runtime::{fault::Fault, host::Host};
use crustacean_status::json::{Array, Object};
use futures::future::try_join_all;

use crate::{
    container::{
        describing::Description,
        entry::{Restorability, SnapshotEntry},
        path::LogKind,
    },
    database::{Database, transact},
    file::timekeeping::epochs_of,
};

const SECONDS_PER_DAY: i64 = 24 * 60 * 60;

pub type Times = BTreeMap<Version, i64>;

pub trait Calendar {
    fn dated(&self, epochs: i64) -> String;
    fn versions_per_second(&self) -> i64;
}

pub struct Tale<'a, C: Calendar> {
    pub description: &'a Description,
    pub detail: &'a str,
    pub times: &'a Times,
    pub calendar: &'a C,
}

enum Moment {
    Dated(i64),
    Undated,
    BeforeEnd(f64),
    Alone,
}

pub async fn find_times<D: Database>(
    host: &impl Host,
    database: &D,
    description: &Description,
    versions_per_second: i64,
) -> Result<Times, Fault> {
    let versions = description.snapshots.iter();
    let versions = versions.flat_map(|snapshot| [snapshot.begin, snapshot.end]);
    let logs = description.logs.into_iter();
    let logs = logs.flat_map(|logs| [logs.begin, logs.end, logs.contiguous_end]);
    let restorable = description.restorable.into_iter();
    let restorable = restorable.flat_map(|range| [range.least, range.most]);
    let times: Times = versions
        .chain(logs)
        .chain(restorable)
        .map(|version| (version, 0))
        .collect();
    let times = RefCell::new(times);
    transact(database, async |transaction| {
        let versions: Vec<Version> = times.borrow().keys().copied().collect();
        let searches = versions.into_iter().map(async |version| {
            let epochs = epochs_of(host, transaction, version, versions_per_second).await?;
            match epochs {
                Some(epochs) => times.borrow_mut().insert(version, epochs),
                None => times.borrow_mut().remove(&version),
            };
            Ok::<_, Fault>(())
        });
        try_join_all(searches).await.map(|_| ())
    })
    .await?;
    Ok(times.into_inner())
}

fn expired_percentage(snapshot: &SnapshotEntry, expired: Option<Version>) -> f64 {
    let expired = expired.filter(|expired| *expired > snapshot.begin);
    let part = expired.map_or(0.0, |expired| match snapshot.begin == snapshot.end {
        true => 1.0,
        false => {
            let gone = snapshot.end.min(expired).0 - snapshot.begin.0;
            gone as f64 / (snapshot.end.0 - snapshot.begin.0) as f64
        }
    });
    part * 100.0
}

fn is_restorable(snapshot: &SnapshotEntry) -> bool {
    snapshot.restorability == Restorability::Restorable
}

impl<C: Calendar> Tale<'_, C> {
    fn moment(&self, version: Version) -> Moment {
        let found = self.times.get(&version);
        match (self.times.is_empty(), found, self.description.logs) {
            (false, Some(epochs), _) => Moment::Dated(*epochs),
            (false, None, _) => Moment::Undated,
            (true, _, Some(logs)) => {
                let day = self.calendar.versions_per_second() * SECONDS_PER_DAY;
                Moment::BeforeEnd((logs.end.0 - version.0) as f64 / day as f64)
            }
            (true, _, None) => Moment::Alone,
        }
    }

    fn told(&self, version: Version) -> String {
        let Version(number) = version;
        match self.moment(version) {
            Moment::Dated(epochs) => format!("{number} ({})", self.calendar.dated(epochs)),
            Moment::Undated => format!("{number} (unknown)"),
            Moment::BeforeEnd(days) => {
                let sign = match days < 0.0 {
                    true => '+',
                    false => '-',
                };
                format!("{number} (maxLogEnd {sign}{days:.2} days)")
            }
            Moment::Alone => number.to_string(),
        }
    }

    fn documented(&self, version: Version) -> Object {
        let document = Object::default().with("Version", version.0);
        match self.moment(version) {
            Moment::Dated(epochs) => document
                .with("Timestamp", self.calendar.dated(epochs))
                .with("EpochSeconds", epochs),
            Moment::BeforeEnd(days) => document.with("RelativeDays", 0.0 - days),
            Moment::Undated | Moment::Alone => document,
        }
    }

    pub fn text(&self) -> String {
        let described = self.description;
        let (logs, restorable) = (described.logs, described.restorable);
        let snapshots = described.snapshots.iter().map(|snapshot| {
            format!(
                "Snapshot:  startVersion={}  endVersion={}  totalBytes={}  restorable={}  \
                 expiredPct={:.2}\n",
                self.told(snapshot.begin),
                self.told(snapshot.end),
                snapshot.bytes,
                is_restorable(snapshot),
                expired_percentage(snapshot, described.expired_end),
            )
        });
        let versions = [
            ("ExpiredEndVersion:       ", described.expired_end),
            ("UnreliableEndVersion:    ", described.unreliable_end),
            ("MinLogBeginVersion:      ", logs.map(|logs| logs.begin)),
            (
                "ContiguousLogEndVersion: ",
                logs.map(|logs| logs.contiguous_end),
            ),
            ("MaxLogEndVersion:        ", logs.map(|logs| logs.end)),
            (
                "MinRestorableVersion:    ",
                restorable.map(|range| range.least),
            ),
            (
                "MaxRestorableVersion:    ",
                restorable.map(|range| range.most),
            ),
        ];
        let versions = versions.into_iter().filter_map(|(title, version)| {
            version.map(|version| format!("{title}{}\n", self.told(version)))
        });
        let head = format!(
            "URL: {}\nRestorable: {}\nPartitioned logs: {}\n",
            described.url,
            restorable.is_some(),
            described.kind == LogKind::Partitioned,
        );
        let bytes = format!("SnapshotBytes: {}\n", described.snapshot_bytes);
        let detail = match self.detail {
            "" => String::new(),
            detail => format!("ExtendedDetail: {detail}"),
        };
        [head]
            .into_iter()
            .chain(snapshots)
            .chain([bytes])
            .chain(versions)
            .chain([detail])
            .collect()
    }

    pub fn document(&self) -> Object {
        let described = self.description;
        let (logs, restorable) = (described.logs, described.restorable);
        let snapshots = described
            .snapshots
            .iter()
            .fold(Array::default(), |mut told, snapshot| {
                let expired = expired_percentage(snapshot, described.expired_end);
                told.push(
                    Object::default()
                        .with("Start", self.documented(snapshot.begin))
                        .with("End", self.documented(snapshot.end))
                        .with("Restorable", is_restorable(snapshot))
                        .with("TotalBytes", snapshot.bytes)
                        .with("PercentageExpired", expired),
                );
                told
            });
        let document = Object::default()
            .with("SchemaVersion", "1.0.0")
            .with("URL", described.url.as_str())
            .with("Restorable", restorable.is_some())
            .with("Partitioned", described.kind == LogKind::Partitioned)
            .with("Snapshots", snapshots)
            .with("TotalSnapshotBytes", described.snapshot_bytes);
        let detail = Some(self.detail).filter(|detail| !detail.is_empty());
        [
            ("ExpiredEnd", described.expired_end),
            ("UnreliableEnd", described.unreliable_end),
            ("MinLogBegin", logs.map(|logs| logs.begin)),
            ("ContiguousLogEnd", logs.map(|logs| logs.contiguous_end)),
            ("MaxLogEnd", logs.map(|logs| logs.end)),
            ("MinRestorablePoint", restorable.map(|range| range.least)),
            ("MaxRestorablePoint", restorable.map(|range| range.most)),
        ]
        .into_iter()
        .fold(document, |document, (name, version)| {
            document.with_some(name, version.map(|version| self.documented(version)))
        })
        .with_some("ExtendedDetail", detail)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::container::describing::{LogRange, RestorableRange};

    struct Plain;

    impl Calendar for Plain {
        fn dated(&self, epochs: i64) -> String {
            format!("at {epochs}")
        }

        fn versions_per_second(&self) -> i64 {
            1_000_000
        }
    }

    fn description() -> Description {
        Description {
            url: "file://backup".into(),
            snapshots: vec![SnapshotEntry {
                begin: Version(100),
                end: Version(200),
                name: "snapshot".into(),
                bytes: 7,
                restorability: Restorability::Restorable,
            }],
            snapshot_bytes: 7,
            expired_end: Some(Version(125)),
            unreliable_end: None,
            logs: Some(LogRange {
                begin: Version(50),
                end: Version(86_400_000_200),
                contiguous_end: Version(300),
            }),
            restorable: Some(RestorableRange {
                least: Version(200),
                most: Version(299),
            }),
            kind: LogKind::Whole,
        }
    }

    fn told(times: &Times) -> String {
        Tale {
            description: &description(),
            detail: "",
            times,
            calendar: &Plain,
        }
        .text()
    }

    #[test]
    fn unresolved_versions_are_told_relative_to_the_last_log() {
        let text = told(&Times::new());
        assert!(text.contains("endVersion=200 (maxLogEnd -1.00 days)"));
        assert!(text.contains("restorable=true  expiredPct=25.00\n"));
        assert!(
            text.starts_with("URL: file://backup\nRestorable: true\nPartitioned logs: false\n")
        );
        assert!(!text.contains("UnreliableEndVersion"));
    }

    #[test]
    fn resolved_versions_are_dated() {
        let text = told(&Times::from([(Version(100), 9)]));
        assert!(text.contains("startVersion=100 (at 9)  endVersion=200 (unknown)"));
    }
}
