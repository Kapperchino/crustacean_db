use std::{
    ffi::{CStr, CString},
    fmt::{Display, Write},
};

use bytes::Bytes;
use crustacean_core::version::Version;
use crustacean_runtime::{
    event::{Event, Length, Severity},
    fault::Fault,
    host::Host,
};

use crate::{
    container::{
        entry::{LogEntry, RangeEntry},
        listing::{ALWAYS, Inventory, list_snapshots},
        manifest,
        path::LogKind,
        shelf::{Contents, Shelf, by_versions, sorted},
    },
    database::Row,
    file::{chunks::Versions, submission::Place},
    restore::block::{BAD_READ, Damage, legacy, plain_rows},
    tool::{
        choices::Choice,
        console::Console,
        files::{
            inspection::{FileKind, Search},
            request::{FIRST, tell_contents},
        },
        office::Office,
    },
    trace::{Printable, unsigned},
    uid::Uid,
};

const MISSING_DATA: Fault = Fault::genuine(crustacean_core::error::ErrorCode(2363));
const UNKNOWN: Fault = Fault::genuine(crustacean_core::error::ErrorCode(4000));
const LONG_PARAMETERS: i32 = 100_000;
const LONG_ROW: i32 = 1000;

struct Hex<'a>(&'a [u8]);

impl Display for Hex<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut text = String::with_capacity(self.0.len() * 2);
        self.0
            .iter()
            .try_for_each(|byte| write!(text, "{byte:02x}"))?;
        formatter.write_str(&text)
    }
}

struct File<'a> {
    name: &'a str,
    bytes: i64,
    block_bytes: u32,
}

impl<'a> From<&'a LogEntry> for File<'a> {
    fn from(log: &'a LogEntry) -> Self {
        Self {
            name: &log.name,
            bytes: log.bytes,
            block_bytes: log.block_bytes,
        }
    }
}

impl<'a> From<&'a RangeEntry> for File<'a> {
    fn from(range: &'a RangeEntry) -> Self {
        Self {
            name: &range.name,
            bytes: range.bytes,
            block_bytes: range.block_bytes,
        }
    }
}

impl File<'_> {
    fn blocks(&self, contents: &Bytes) -> impl Iterator<Item = (usize, Bytes)> {
        let length = self.block_bytes as usize;
        let starts = (0..contents.len()).step_by(length.max(1));
        let starts = starts.take_while(move |_| length > 0);
        starts.map(move |start| {
            let end = contents.len().min(start + length);
            (start, contents.slice(start..end))
        })
    }

    fn damaged(&self, kind: &'static CStr, fault: Fault, offset: usize) -> Event {
        unsigned(Severity::Warning, kind)
            .because(fault)
            .detail(c"Filename", self.name.to_string())
            .detail(c"BlockOffset", offset)
            .detail(c"BlockLen", i64::from(self.block_bytes))
    }
}

pub struct Inspector<'a, O: Office> {
    office: &'a O,
    search: &'a Search,
    shelf: O::Shelf,
    id: Uid,
    versions_per_hash: i64,
}

impl<'a, O: Office> Inspector<'a, O> {
    pub fn open(office: &'a O, search: &'a Search, versions_per_hash: i64) -> Result<Self, Fault> {
        let shelf = office.open(&Place {
            url: search.inspection.text(Choice::Container).to_string().into(),
            proxy: None,
            key_file: None,
        })?;
        Ok(Self {
            office,
            search,
            shelf,
            id: office.unique_id(),
            versions_per_hash,
        })
    }

    fn say(&self, line: &str) {
        self.office.terminal().say(line);
    }

    fn report(&self, event: Event) {
        self.office.host().report(event);
    }

    fn signed(&self, kind: &'static CStr) -> Event {
        Event::info(kind).about(self.id.0)
    }

    fn is_named(&self, name: &str) -> bool {
        name.contains(self.search.inspection.text(Choice::InputFile))
    }

    fn list<T: Display>(&self, title: &str, files: &[T]) {
        self.say(&format!("{title} {} total\n", files.len()));
        files.iter().for_each(|file| self.say(&format!("{file}\n")));
        self.say("\n");
    }

    pub async fn run(&self) -> Result<(), Fault> {
        let inspection = &self.search.inspection;
        let Inventory { logs, .. } = Inventory::take(&self.shelf, FIRST, ALWAYS).await?;
        let partitioned = LogKind::Partitioned.folder();
        let logs = logs.into_iter();
        let logs = logs.filter(|log| !log.name.starts_with(partitioned));
        let logs = sorted(&self.shelf, logs.collect(), |log: &LogEntry| {
            by_versions(log.span())
        });
        self.report(
            self.signed(c"Container")
                .detail(c"URL", inspection.text(Choice::Container).to_string())
                .detail(c"Logs", logs.len()),
        );
        self.report(
            self.signed(c"DecodeParam")
                .limited_to(Length::DetailsUpTo(LONG_PARAMETERS))
                .detail(c"Value", inspection.to_string()),
        );
        let terminal = self.office.terminal();
        tell_contents(&self.shelf, terminal, &self.office.calendar()).await?;
        let logs = match inspection.kinds.contains(&FileKind::Logs) {
            true => self.relevant_logs(logs),
            false => Vec::new(),
        };
        let ranges = match inspection.kinds.contains(&FileKind::Ranges) {
            true => self.relevant_ranges().await?,
            false => Vec::new(),
        };
        self.report(
            self.signed(c"TotalFiles")
                .detail(c"LogFiles", logs.len())
                .detail(c"RangeFiles", ranges.len()),
        );
        match inspection.settings.has(Choice::ListOnly) {
            true => Ok(()),
            false => self.tell_files(&logs, &ranges).await,
        }
    }

    fn relevant_logs(&self, logs: Vec<LogEntry>) -> Vec<LogEntry> {
        let versions = &self.search.inspection.versions;
        let is_relevant = |log: &LogEntry| {
            let Version(end) = log.end;
            let overlaps = log.begin < versions.end && Version(end + 1) > versions.start;
            overlaps && self.is_named(&log.name)
        };
        let logs: Vec<LogEntry> = logs.into_iter().filter(is_relevant).collect();
        self.list("Relevant log files are: ", &logs);
        logs
    }

    async fn relevant_ranges(&self) -> Result<Vec<RangeEntry>, Fault> {
        let snapshots = list_snapshots(&self.shelf, FIRST, ALWAYS).await?;
        let mut ranges = Vec::new();
        for (index, snapshot) in snapshots.iter().enumerate() {
            let found = manifest::read(&self.shelf, snapshot).await;
            let admitted = found.and_then(|found| self.admitted(found));
            match admitted {
                Ok(admitted) => ranges.extend(admitted),
                Err(fault) => {
                    self.report(
                        unsigned(Severity::Info, c"ReadKeyspaceSnapshotError")
                            .because(fault)
                            .detail(c"I", index),
                    );
                    match fault.code == MISSING_DATA.code {
                        true => {}
                        false => Err(fault)?,
                    }
                }
            }
        }
        let versions = &self.search.inspection.versions;
        ranges.retain(|range: &RangeEntry| {
            versions.contains(&range.version) && self.is_named(&range.name)
        });
        self.list("Releavant range files are: ", &ranges);
        Ok(ranges)
    }

    fn admitted(&self, found: manifest::RangeFiles) -> Result<Vec<RangeEntry>, Fault> {
        let manifest::RangeFiles { files, key_ranges } = found;
        let admitted = files.into_iter().map(|file| {
            let keys = key_ranges.get(&file.name).ok_or(UNKNOWN)?;
            let is_admitted = self.search.sieve.admits_file(keys)?;
            Ok(is_admitted.then_some(file))
        });
        admitted.filter_map(Result::transpose).collect()
    }

    async fn tell_files(&self, logs: &[LogEntry], ranges: &[RangeEntry]) -> Result<(), Fault> {
        let kinds = &self.search.inspection.kinds;
        for (index, log) in logs.iter().enumerate() {
            self.begin_file(&log.name, index);
            self.tell_log(log).await?;
        }
        if kinds.contains(&FileKind::Logs) {
            self.report(self.signed(c"DecodeLogsDone"));
        }
        for (index, range) in ranges.iter().enumerate() {
            self.begin_file(&range.name, index);
            self.tell_range(range).await?;
        }
        if kinds.contains(&FileKind::Ranges) {
            self.report(self.signed(c"DecodeRangeFileDone"));
        }
        Ok(())
    }

    fn begin_file(&self, name: &str, index: usize) {
        self.report(
            unsigned(Severity::Info, c"ProcessFile")
                .detail(c"Name", name.to_string())
                .detail(c"I", index),
        );
    }

    fn skip(&self, name: &str) {
        self.report(
            self.signed(c"SkipEmptyFile")
                .detail(c"Name", name.to_string()),
        );
    }

    async fn read(&self, file: &File<'_>) -> Result<Bytes, Fault> {
        let contents = self.shelf.open(file.name).await?;
        let contents = contents.read(0, file.bytes).await?;
        match contents.len() as i64 == file.bytes {
            true => {
                if self.search.inspection.settings.has(Choice::Save) {
                    self.office.save(file.name, &contents)?;
                }
                Ok(contents)
            }
            false => Err(BAD_READ),
        }
    }

    async fn tell_log(&self, log: &LogEntry) -> Result<(), Fault> {
        match log.bytes {
            0 => self.skip(&log.name),
            _ => {
                let versions = self.versions_in(log).await?;
                self.tell_versions(&versions)?;
                self.report(
                    self.signed(c"ProcessFileDone")
                        .detail(c"File", log.name.clone()),
                );
            }
        }
        Ok(())
    }

    async fn versions_in(&self, log: &LogEntry) -> Result<Versions, Fault> {
        let file = File::from(log);
        let contents = self.read(&file).await?;
        let mut versions = Versions::new(self.versions_per_hash);
        file.blocks(&contents).try_for_each(|(offset, block)| {
            let entries = legacy(block).map_err(|Damage { fault, .. }| fault);
            let added = entries.and_then(|entries| {
                entries.into_iter().try_for_each(|entry| {
                    versions.add(Row {
                        key: entry.key,
                        value: entry.value,
                    })
                })
            });
            added.inspect_err(|fault| {
                self.report(file.damaged(c"CorruptLogFileBlock", *fault, offset));
            })
        })?;
        Ok(versions)
    }

    fn tell_versions(&self, versions: &Versions) -> Result<(), Fault> {
        let mut unfinished = 0usize;
        versions.iter().try_for_each(|(version, chunks)| {
            match chunks.changes()? {
                None => unfinished += 1,
                Some(changes) => {
                    self.report(
                        unsigned(Severity::Info, c"Decode")
                            .detail(c"Version", version.0)
                            .detail(c"N", changes.len()),
                    );
                    match self.search.inspection.versions.contains(&version) {
                        true => self.tell_changes(version, &changes)?,
                        false => self.report(
                            unsigned(Severity::Info, c"SkipVersion").detail(c"Version", version.0),
                        ),
                    }
                }
            }
            Ok(())
        })?;
        if unfinished > 0 {
            self.report(
                unsigned(Severity::Warning, c"UnfishedBlocks")
                    .detail(c"NumberOfVersions", unfinished),
            );
        }
        Ok(())
    }

    fn tell_changes(
        &self,
        Version(version): Version,
        changes: &[crate::change::Change],
    ) -> Result<(), Fault> {
        (1..).zip(changes).try_for_each(|(sub, change)| {
            if self.search.sieve.admits_change(change)? {
                self.report(
                    self.named(format!("Mutation_{version}_{sub}"))
                        .detail(c"Version", version)
                        .detail(c"M", change.to_string()),
                );
                self.say(&format!(
                    "{version}.{sub} {} param1: {} param2: {}\n",
                    change.kind.name(),
                    Hex(&change.first),
                    Hex(&change.second)
                ));
            }
            Ok(())
        })
    }

    fn named(&self, name: String) -> Event {
        let name = CString::new(name).unwrap_or_default();
        self.signed(c"")
            .named(name)
            .limited_to(Length::DetailsUpTo(LONG_ROW))
    }

    async fn tell_range(&self, range: &RangeEntry) -> Result<(), Fault> {
        match range.bytes {
            0 => self.skip(&range.name),
            _ => {
                let rows = self.rows_in(range).await?;
                self.tell_rows(range.version, &rows)?;
                self.report(
                    self.signed(c"ProcessRangeFileDone")
                        .detail(c"File", range.name.clone()),
                );
            }
        }
        Ok(())
    }

    async fn rows_in(&self, range: &RangeEntry) -> Result<Vec<Row>, Fault> {
        self.report(
            unsigned(Severity::Info, c"ReadFile")
                .detail(c"Name", range.name.clone())
                .detail(c"Len", range.bytes),
        );
        let file = File::from(range);
        let contents = self.read(&file).await?;
        let blocks = file.blocks(&contents).map(|(offset, block)| {
            plain_rows(block).map_err(|Damage { fault, .. }| {
                self.report(file.damaged(c"CorruptRangeFileBlock", fault, offset));
                fault
            })
        });
        let blocks = blocks.collect::<Result<Vec<_>, Fault>>()?;
        Ok(blocks.into_iter().flatten().collect())
    }

    fn tell_rows(&self, Version(version): Version, rows: &[Row]) -> Result<(), Fault> {
        rows.iter().try_for_each(|Row { key, value }| {
            if self.search.sieve.admits_key(key)? {
                self.report(
                    self.named(format!("KVPair_{version}"))
                        .detail(c"Version", version)
                        .detail(c"KV", format!("{}:{}", Printable(key), value.len())),
                );
                self.say(&format!(
                    "{version} key: {}  value: {}\n",
                    Hex(key),
                    Hex(value)
                ));
            }
            Ok(())
        })
    }
}
