use std::collections::BTreeMap;

use bytes::Bytes;
use crustacean_core::{error::ErrorCode, key::KeyRange, version::Version};
use crustacean_encryption::json::{Json, Spelling};
use crustacean_runtime::{event::Severity, fault::Fault, host::Host, priority::Priority};

use crate::{
    container::{
        entry::{Listed, RangeEntry, SnapshotEntry},
        listing::list_ranges,
        shelf::{Shelf, read_whole},
    },
    file::depot::KeyMap,
    trace::{Printable, unsigned},
};

const UNKNOWN_FILE: ErrorCode = ErrorCode(2366);
const CORRUPTED: Fault = Fault::genuine(ErrorCode(2362));
const MISSING: ErrorCode = ErrorCode(2363);

pub struct RangeFiles {
    pub files: Vec<RangeEntry>,
    pub key_ranges: BTreeMap<String, KeyRange>,
}

pub struct Contents {
    pub files: Vec<(String, KeyRange)>,
    pub bytes: i64,
    pub key_map: KeyMap,
}

struct Reading<'a, S: Shelf> {
    shelf: &'a S,
    document: Json,
}

fn text(json: &Json) -> Result<String, Fault> {
    let text = json.as_text().ok_or(CORRUPTED)?;
    Ok(String::from_utf8_lossy(text).into_owned())
}

impl<S: Shelf> Reading<'_, S> {
    fn check_version(&self, name: &str, Version(expected): Version) -> Result<(), Fault> {
        let version = self.document.member(name).and_then(Json::as_integer);
        match version == Some(expected) {
            true => Ok(()),
            false => Err(CORRUPTED),
        }
    }

    fn files(&self, stored: Vec<RangeEntry>) -> Result<Vec<RangeEntry>, Fault> {
        let stored: BTreeMap<String, RangeEntry> = stored
            .into_iter()
            .map(|file| (file.name.clone(), file))
            .collect();
        let names = self.document.member("files").and_then(Json::as_array);
        let names = names.ok_or(CORRUPTED)?;
        let mut missing = 0i64;
        let mut files = Vec::new();
        for name in names {
            let name = text(name)?;
            match stored.get(&name) {
                Some(file) => files.push(file.clone()),
                None => {
                    missing += 1;
                    self.shelf.host().report(
                        unsigned(Severity::Error, c"FileRestoreMissingRangeFile")
                            .detail(c"URL", self.shelf.url())
                            .detail(c"File", name),
                    );
                }
            }
        }
        match missing {
            0 => Ok(files),
            missing => {
                self.shelf.host().report(
                    unsigned(Severity::Error, c"FileRestoreMissingRangeFileSummary")
                        .detail(c"URL", self.shelf.url())
                        .detail(c"Count", missing),
                );
                Err(Fault::genuine(MISSING))
            }
        }
    }

    fn key_ranges(&self) -> Result<BTreeMap<String, KeyRange>, Fault> {
        let members = match self.document.member("keyRanges") {
            Some(Json::Object(members)) => members.as_slice(),
            _ => &[],
        };
        let ranges = members.iter().map(|member| {
            let file = String::from_utf8_lossy(&member.name).into_owned();
            (file, &member.value)
        });
        let ranges: BTreeMap<String, &Json> = ranges.collect();
        ranges
            .into_iter()
            .map(|(file, range)| {
                let range = self.key_range(&file, range)?;
                Ok((file, range))
            })
            .collect()
    }

    fn key_range(&self, file: &str, range: &Json) -> Result<KeyRange, Fault> {
        let key = |name| {
            let key = range.member(name).and_then(Json::as_text);
            key.map(Bytes::copy_from_slice)
        };
        match (key("beginKey"), key("endKey")) {
            (Some(begin), Some(end)) => {
                self.shelf.host().report(
                    unsigned(Severity::Info, c"ManifestFields")
                        .detail(c"File", file.to_string())
                        .detail(c"Begin", Printable(&begin).to_string())
                        .detail(c"End", Printable(&end).to_string()),
                );
                KeyRange::new(begin, end).map_err(Fault::genuine)
            }
            _ => {
                self.shelf.host().report(
                    unsigned(Severity::Info, c"MalFormattedManifest")
                        .detail(c"Key", file.to_string()),
                );
                Err(CORRUPTED)
            }
        }
    }
}

pub async fn read<S: Shelf>(shelf: &S, snapshot: &SnapshotEntry) -> Result<RangeFiles, Fault> {
    let stored = list_ranges(shelf, snapshot.begin, snapshot.end).await?;
    let contents = read_whole(shelf, &snapshot.name).await?;
    let document = Json::read(&contents, Spelling::Bytes).map_err(|_| CORRUPTED)?;
    let reading = Reading { shelf, document };
    reading.check_version("beginVersion", snapshot.begin)?;
    reading.check_version("endVersion", snapshot.end)?;
    Ok(RangeFiles {
        files: reading.files(stored)?,
        key_ranges: reading.key_ranges()?,
    })
}

async fn give_way(host: &impl Host) -> Result<(), Fault> {
    match host.give_way(Priority::DEFAULT_YIELD) {
        Some(rest) => rest.await,
        None => Ok(()),
    }
}

fn key_text(key: &Bytes) -> Json {
    Json::Text(key.to_vec())
}

impl Contents {
    fn document(&self, begin: Version, end: Version) -> Json {
        let names = self.files.iter().map(|(name, _)| name);
        let names = names.map(|name| Json::Text(name.clone().into_bytes()));
        let ranges = match self.key_map {
            KeyMap::Omitted => None,
            KeyMap::Included => {
                let ranges: BTreeMap<&str, &KeyRange> = self
                    .files
                    .iter()
                    .map(|(name, range)| (name.as_str(), range))
                    .collect();
                let described =
                    ranges
                        .into_iter()
                        .fold(Json::object([]), |described, (name, range)| {
                            let keys = Json::object([
                                ("beginKey", key_text(range.begin())),
                                ("endKey", key_text(range.end())),
                            ]);
                            described.with(name, Some(keys))
                        });
                Some(described)
            }
        };
        Json::object([
            ("beginVersion", Json::Integer(begin.0.into())),
            ("endVersion", Json::Integer(end.0.into())),
            ("files", Json::Array(names.collect())),
        ])
        .with("keyRanges", ranges)
        .with("totalBytes", Some(Json::Integer(self.bytes.into())))
    }

    pub async fn write<S: Shelf>(&self, shelf: &S) -> Result<(), Fault> {
        let (mut begin, mut end) = (Version(i64::MAX), Version(0));
        for (name, _) in &self.files {
            let listed = Listed {
                path: name.clone(),
                bytes: 0,
            };
            let file = RangeEntry::parse(&listed).ok_or(Fault::genuine(UNKNOWN_FILE))?;
            begin = begin.min(file.version);
            end = end.max(file.version);
            give_way(shelf.host()).await?;
        }
        let document = self.document(begin, end);
        give_way(shelf.host()).await?;
        let contents = document.spelled(Spelling::Bytes).into();
        let path = format!("snapshots/snapshot,{},{},{}", begin.0, end.0, self.bytes);
        shelf.store(&path, contents).await
    }
}
