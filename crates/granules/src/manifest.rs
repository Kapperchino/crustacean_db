use std::{cell::RefCell, ffi::CStr, rc::Rc};

use bytes::Bytes;
use crustacean_backup::{
    database::{
        Attempt, Database, Dialect, Isolation, Privilege, Row as Entry, Selection, Transaction,
        persevere,
    },
    wire::{Reader, Writer},
};
use crustacean_blob::{
    chunker::ChunkBytes,
    container::{Contents, Unwrapping, Wrapping, Zstd},
    lineage::GranuleId,
    manifest::{Catalogue, FileKind, Fill, Place, Restorable, Segments, Stored, Tally},
    snapshot::{self, Arrangement, Row},
};
use crustacean_core::{error::ErrorCode, interval::Interval, key::KeyRange, protocol::Direction};
use crustacean_runtime::{
    event::Event,
    eventual::Eventual,
    fault::Fault,
    host::{Host, Operation},
};

use crate::{
    depot::{Connection, Draft, Opener, Store},
    paging::{PageRows, Pages},
    records::{
        FileKey, Kind, MAPPING, StoredFile, decoded_history, decoded_history_key, every_file,
        every_history, history_of,
    },
    rows::RowPage,
    text::described,
};

const VERSION: &[u8] = b"\xff\x02/blobManifestVersion";
const BLOB_RANGES: &[u8] = b"\xff\x02/blobRange/";
const METADATA_VERSION: &[u8] = b"\xff/metadataVersion";
const FOLDER: &str = "manifest";
const TAILER_PROTOCOL: u64 = 0x0FDB_00B0_7200_0000;
const LAST_KEY: &[u8] = b"\xff\xff";
const MISSING: Fault = Fault::genuine(ErrorCode(2388));
const CORRUPTED: Fault = Fault::genuine(ErrorCode(2387));
const MISSING_DATA: Fault = Fault::genuine(ErrorCode(2363));
const PRIVILEGES: &[Privilege] = &[
    Privilege::SystemKeys,
    Privilege::FirstInLine,
    Privilege::LockAware,
];
const VERSION_READER: &[Privilege] = &[
    Privilege::FirstInLine,
    Privilege::SystemKeys,
    Privilege::LockAware,
];

#[derive(Clone, Debug, PartialEq, Eq)]
struct Listed {
    name: Option<String>,
    place: Place,
}

fn leading_number(text: &str) -> Option<(i64, &str)> {
    let text = text.trim_start();
    let digits = text
        .char_indices()
        .find(|(index, letter)| !(letter.is_ascii_digit() || *index == 0 && *letter == '-'))
        .map_or(text.len(), |(index, _)| index);
    let (number, rest) = text.split_at(digits);
    number.parse().ok().map(|number| (number, rest))
}

impl From<&str> for Listed {
    fn from(path: &str) -> Self {
        let mut rest = Some(path);
        let mut next = |separator: &str| {
            let found = rest
                .take()
                .and_then(|text| text.strip_prefix(separator))
                .and_then(leading_number);
            found.map(|(number, remaining)| {
                rest = Some(remaining);
                number
            })
        };
        let [epoch, seqno, segment] = ["", ".", "."].map(&mut next);
        Self {
            name: segment.map(|_| path.to_owned()),
            place: Place {
                epoch: epoch.unwrap_or(0),
                seqno: seqno.unwrap_or(0),
                segment: segment.unwrap_or(0),
            },
        }
    }
}

pub fn holds_rows(path: &str) -> bool {
    let place = Listed::from(path).place;
    place.epoch > 0 && place.seqno > 0 && place.segment > 0
}

pub trait Shelf: Store {
    fn list(&self) -> Operation<Vec<String>>;
    fn read_whole(&self, name: &str) -> Operation<Bytes>;
}

#[derive(Clone, Debug)]
pub struct Knobs {
    pub page: PageRows,
    pub file_bytes: i64,
    pub chunk_bytes: usize,
    pub kept: usize,
    pub location: Bytes,
}

#[derive(Clone)]
pub struct Archive<H, D, O: Opener> {
    pub host: H,
    pub database: D,
    pub connection: Rc<Connection<O>>,
    pub knobs: Knobs,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Active {
    pub granule: GranuleId,
    pub range: KeyRange,
    pub contents: Restorable,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Issue {
    pub epoch: i64,
    pub seqno: i64,
}

impl Issue {
    fn name(self, segment: i64) -> String {
        let Self { epoch, seqno } = self;
        format!("{epoch}.{seqno}.{segment}.{FOLDER}")
    }
}

struct Splitter<'a, H, D, O: Opener> {
    archive: &'a Archive<H, D, O>,
    issue: Issue,
    rows: RefCell<RowPage>,
    segments: RefCell<Segments>,
    writing: RefCell<Vec<Eventual<()>>>,
}

fn unnamed(kind: &'static CStr) -> Event {
    Event::info(kind).unnamed()
}

fn joined(contents: &Contents) -> Bytes {
    contents.parts().concat().into()
}

async fn write_file<S: Store>(store: S, name: String, contents: Bytes) -> Result<(), Fault> {
    let draft = store.create(&name).await?;
    draft.append(contents).await?;
    draft.finish().await
}

impl<H: Host + Zstd, D: Database, O: Opener> Splitter<'_, H, D, O>
where
    O::Store: Shelf,
{
    fn append(&self, key: &[u8], value: &[u8]) -> Result<(), Fault> {
        self.rows.borrow_mut().add(Row { key, value });
        let bytes = (key.len() + value.len()) as i64;
        let fill = self.segments.borrow_mut().append(bytes);
        match fill {
            Fill::Room => Ok(()),
            Fill::Full => self.flush(),
        }
    }

    fn store(&self) -> O::Store {
        let archive = self.archive;
        archive.connection.place(&archive.host, FOLDER.into()).store
    }

    fn write(&self, segment: i64, contents: Bytes) {
        let name = self.issue.name(segment);
        let writing = Eventual::launch(write_file(self.store(), name, contents));
        self.writing.borrow_mut().push(writing);
    }

    fn flush(&self) -> Result<(), Fault> {
        let rows = self.rows.take();
        let wrapping = Wrapping {
            filter: None,
            zstd: &self.archive.host,
            cipher: None,
        };
        let chunk = ChunkBytes(self.archive.knobs.chunk_bytes);
        let contents = snapshot::write(rows.iter(), Arrangement::Unsorted, chunk, wrapping)
            .map_err(Fault::genuine)?;
        let contents = joined(&contents);
        let bytes = contents.len() as i64;
        let segment = self.segments.borrow().next();
        self.write(segment, contents);
        self.archive.host.report(
            unnamed(c"BlobManifestFile")
                .detail(c"Rows", rows.len())
                .detail(c"SegNo", segment),
        );
        self.segments.borrow_mut().flushed(bytes);
        Ok(())
    }

    async fn settle(&self) -> Result<(), Fault> {
        let writing = self.writing.borrow().clone();
        Eventual::<()>::all(writing).await?;
        self.writing.borrow_mut().clear();
        Ok(())
    }

    async fn close(&self) -> Result<i64, Fault> {
        self.flush()?;
        self.settle().await?;
        let written = self.segments.borrow().written();
        let tailer = [written.rows, written.segments, written.bytes]
            .into_iter()
            .fold(Writer::default().u64(TAILER_PROTOCOL), |writer, count| {
                writer.u64(count as u64)
            });
        self.write(0, tailer.finish());
        self.settle().await?;
        Ok(written.bytes)
    }

    async fn restart(&self) -> Result<(), Fault> {
        let next = self.segments.borrow().next();
        self.archive
            .host
            .report(unnamed(c"ResetBlobManifestFile").detail(c"SegNo", next));
        self.rows.take();
        self.segments.borrow_mut().restart();
        self.settle().await?;
        self.store();
        self.settle().await
    }
}

impl<H: Host + Zstd, D: Database, O: Opener> Archive<H, D, O>
where
    O::Store: Shelf,
{
    async fn listed(store: &O::Store) -> Result<Vec<Listed>, Fault> {
        let paths = store.list().await?;
        Ok(paths.iter().map(|path| Listed::from(&path[..])).collect())
    }

    pub async fn dump(&self, issue: Issue, system: Vec<KeyRange>) -> i64 {
        let dumped = async {
            let bytes = self.write_manifest(issue, system).await?;
            self.discard_surplus().await?;
            Ok::<i64, Fault>(bytes)
        };
        dumped.await.unwrap_or(0)
    }

    async fn write_manifest(&self, issue: Issue, system: Vec<KeyRange>) -> Result<i64, Fault> {
        let splitter = Splitter {
            archive: self,
            issue,
            rows: RefCell::default(),
            segments: RefCell::new(Segments::new(self.knobs.file_bytes)),
            writing: RefCell::default(),
        };
        let sections = [
            KeyRange::starting_with(Bytes::from_static(MAPPING)),
            every_history(),
            every_file(),
            KeyRange::starting_with(Bytes::from_static(BLOB_RANGES)),
        ];
        let last = KeyRange::single(Bytes::from_static(METADATA_VERSION));
        let sections: Vec<KeyRange> = sections.into_iter().chain(system).chain([last]).collect();
        let transaction = self.database.begin(Dialect::Native);
        let mut dumped = None;
        while dumped.is_none() {
            let attempt = async {
                PRIVILEGES
                    .iter()
                    .try_for_each(|privilege| transaction.claim(*privilege))?;
                for section in &sections {
                    let mut pages = Pages::new(&transaction, section, self.knobs.page);
                    while let Some(page) = pages.next().await? {
                        page.iter()
                            .try_for_each(|row| splitter.append(&row.key, &row.value))?;
                    }
                }
                let version = transaction.read_version().await?;
                splitter.append(VERSION, &version.0.to_le_bytes())?;
                let bytes = splitter.close().await?;
                self.host
                    .report(unnamed(c"BlobManfiestDump").detail(c"Size", bytes));
                Ok(bytes)
            };
            dumped = match Attempt::on(&transaction).settle(attempt).await {
                Ok(bytes) => Some(bytes),
                Err(fault) => {
                    self.host
                        .report(unnamed(c"BlobManfiestDumpError").because(fault));
                    transaction.recover(fault).await?;
                    splitter.restart().await?;
                    None
                }
            };
        }
        dumped.ok_or_else(|| Fault::violated("a manifest was dumped"))
    }

    async fn discard_surplus(&self) -> Result<(), Fault> {
        let store = self.connection.place(&self.host, String::new()).store;
        let mut surplus = self.surplus(&store).await?;
        while !surplus.is_empty() {
            let oldest = surplus.last().map(|listed| listed.place);
            for listed in &surplus {
                store
                    .delete(listed.name.as_deref().unwrap_or_default())?
                    .await?;
            }
            if let Some(place) = oldest {
                self.host.report(
                    unnamed(c"BlobManfiestDelete")
                        .detail(c"Epoch", place.epoch)
                        .detail(c"SeqNo", place.seqno),
                );
            }
            surplus = self.surplus(&store).await?;
        }
        Ok(())
    }

    async fn surplus(&self, store: &O::Store) -> Result<Vec<Listed>, Fault> {
        let listed = Self::listed(store).await?;
        self.host
            .report(unnamed(c"BlobManfiestCleanup").detail(c"FileCount", listed.len()));
        let places: Vec<Place> = listed.iter().map(|listed| listed.place).collect();
        let catalogue = Catalogue::new(&places);
        let surplus = catalogue.surplus(self.knobs.kept);
        Ok(surplus.iter().map(|index| listed[*index].clone()).collect())
    }

    pub async fn load(&self) -> Result<(), Fault> {
        let loaded = async {
            self.load_latest().await?;
            self.confirm_version().await?;
            self.active_granules().await.map(drop)
        };
        loaded.await.inspect_err(|fault| {
            self.host
                .report(unnamed(c"BlobManfiestError").because(*fault));
        })
    }

    pub async fn latest_epoch(&self) -> Result<i64, Fault> {
        let store = self.connection.store_of("")?;
        let listed = Self::listed(&store).await?;
        let places: Vec<Place> = listed.iter().map(|listed| listed.place).collect();
        let latest = places.iter().map(|place| place.epoch).max();
        latest.ok_or_else(|| Fault::violated("a manifest was stored"))
    }

    fn latest(&self, listed: &[Listed]) -> Result<Vec<Listed>, Fault> {
        let places: Vec<Place> = listed.iter().map(|listed| listed.place).collect();
        let search = Catalogue::new(&places).latest();
        search.gaps.iter().for_each(|gap| {
            self.host.report(
                unnamed(c"BlobRestoreMissingSegment")
                    .detail(c"Url", &self.knobs.location)
                    .detail(c"Epoch", gap.epoch)
                    .detail(c"SeqNo", gap.seqno)
                    .detail(c"Expected", gap.expected)
                    .detail(c"Current", gap.found),
            );
        });
        search
            .complete
            .map(|complete| {
                complete
                    .iter()
                    .map(|index| listed[*index].clone())
                    .collect()
            })
            .ok_or_else(|| {
                self.host.report(
                    unnamed(c"BlobRestoreMissingManifest").detail(c"Url", &self.knobs.location),
                );
                MISSING
            })
    }

    async fn load_latest(&self) -> Result<(), Fault> {
        let store = self.connection.store_of("")?;
        let listed = Self::listed(&store).await?;
        let manifest = self.latest(&listed)?;
        let (tailer, segments) = manifest
            .split_first()
            .ok_or_else(|| Fault::violated("a manifest has files"))?;
        let expected = self.load_tailer(&store, tailer).await?;
        let mut found = Tally {
            segments: segments.len() as i64,
            ..Tally::default()
        };
        for segment in segments {
            let name = segment.name.as_deref().unwrap_or_default();
            let contents = store.read_whole(name).await?;
            found.bytes += contents.len() as i64;
            found.rows += self.load_rows(&contents).await?;
        }
        match found == expected {
            true => Ok(()),
            false => {
                self.host.report(
                    unnamed(c"BlobRestoreManifestCorruption")
                        .detail(c"ExpectedRows", expected.rows)
                        .detail(c"CurrentRows", found.rows)
                        .detail(c"ExpectedSegments", expected.segments)
                        .detail(c"CurrentSegments", found.segments)
                        .detail(c"ExpectedBytes", expected.bytes)
                        .detail(c"CurrentBytes", found.bytes),
                );
                Err(CORRUPTED)
            }
        }
    }

    async fn load_tailer(&self, store: &O::Store, tailer: &Listed) -> Result<Tally, Fault> {
        match (&tailer.name, tailer.place.segment) {
            (name, 0) => {
                let contents = store
                    .read_whole(name.as_deref().unwrap_or_default())
                    .await?;
                let mut reader = Reader::versioned(&contents)?;
                let mut count = || reader.u64().map(|count| count as i64);
                Ok(Tally {
                    rows: count()?,
                    segments: count()?,
                    bytes: count()?,
                })
            }
            _ => {
                self.host.report(
                    unnamed(c"BlobRestoreMissingTailer").detail(c"Url", &self.knobs.location),
                );
                Err(CORRUPTED)
            }
        }
    }

    async fn load_rows(&self, contents: &[u8]) -> Result<i64, Fault> {
        let everything = Interval::new(b"", LAST_KEY).map_err(Fault::genuine)?;
        let unwrapping = Unwrapping {
            zstd: &self.host,
            cipher: None,
        };
        let rows: RowPage = {
            let chunks = snapshot::open(contents, everything, unwrapping);
            let chunks = chunks.map_err(Fault::genuine)?;
            let rows = snapshot::rows(&chunks, everything).map_err(Fault::genuine)?;
            rows.into_iter().collect()
        };
        let mut start = 0;
        while start < rows.len() {
            let end = rows.len().min(start + self.knobs.page.0 as usize);
            persevere(
                &self.database.begin(Dialect::Native),
                PRIVILEGES,
                async |transaction| {
                    (start..end)
                        .filter_map(|index| rows.get(index))
                        .try_for_each(|row| transaction.set(row.key, row.value))?;
                    transaction.commit().await?;
                    self.host.report(
                        unnamed(c"BlobManifestLoader")
                            .detail(c"RowStart", start)
                            .detail(c"RowEnd", end),
                    );
                    Ok(())
                },
            )
            .await?;
            start = end;
        }
        Ok(rows.len() as i64)
    }

    async fn confirm_version(&self) -> Result<(), Fault> {
        persevere(
            &self.database.begin(Dialect::Native),
            VERSION_READER,
            async |transaction| match transaction.get(VERSION).await? {
                Some(_) => Ok(()),
                None => {
                    self.host.report(unnamed(c"MissingBlobManifestVersion"));
                    Err(CORRUPTED)
                }
            },
        )
        .await
    }

    pub async fn active_granules(&self) -> Result<Vec<Active>, Fault> {
        persevere(
            &self.database.begin(Dialect::Native),
            PRIVILEGES,
            async |transaction| {
                let mapping = KeyRange::starting_with(Bytes::from_static(MAPPING));
                let boundaries = Pages::new(transaction, &mapping, self.knobs.page)
                    .all()
                    .await?;
                let mut granules = Vec::with_capacity(boundaries.len());
                for ends in boundaries.windows(2) {
                    let [begin, end] =
                        [&ends[0], &ends[1]].map(|row| row.key.slice(MAPPING.len()..));
                    let range = KeyRange::new(begin, end).map_err(Fault::genuine)?;
                    let granule = self.granule(transaction, &range).await;
                    granules.push(granule.inspect_err(|fault| self.lament(&range, *fault))?);
                }
                Ok(granules)
            },
        )
        .await
    }

    fn lament(&self, range: &KeyRange, fault: Fault) {
        let event = match fault == MISSING_DATA {
            true => unnamed(c"BlobRestoreMissingData"),
            false => unnamed(c"BlobManifestError").because(fault),
        };
        self.host
            .report(event.detail(c"KeyRange", described(range)));
    }

    async fn granule(
        &self,
        transaction: &D::Transaction,
        range: &KeyRange,
    ) -> Result<Active, Fault> {
        let mut found = None;
        while found.is_none() {
            found = match self.newest(transaction, range).await {
                Ok(granule) => Some(granule),
                Err(fault) => {
                    transaction.recover(fault).await?;
                    None
                }
            };
        }
        found.ok_or(MISSING_DATA)
    }

    async fn newest(
        &self,
        transaction: &D::Transaction,
        range: &KeyRange,
    ) -> Result<Active, Fault> {
        let selection = Selection {
            isolation: Isolation::Snapshot,
            direction: Direction::Reverse,
            ..Selection::from(&history_of(range)?)
        };
        let history = transaction.select(&selection).await?.every();
        let latest: &Entry = history.first().ok_or(MISSING_DATA)?;
        let born = decoded_history_key(&latest.key)?;
        let record = decoded_history(born, &latest.value)?;
        let files = Pages::new(transaction, &FileKey::all_of(record.id), self.knobs.page)
            .all()
            .await?;
        let files = files
            .iter()
            .map(|row| {
                let key = FileKey::decoded(&row.key)?;
                let file = StoredFile::decoded(key.version, &row.value)?;
                Ok(Stored {
                    version: key.version,
                    bytes: file.length,
                    kind: match key.kind {
                        Kind::Snapshot => FileKind::Snapshot,
                        Kind::Delta => FileKind::Delta,
                    },
                })
            })
            .collect::<Result<Vec<_>, Fault>>()?;
        Ok(Active {
            granule: record.id,
            range: record.born.range.clone(),
            contents: Restorable::new(record.born.since, &files),
        })
    }
}
