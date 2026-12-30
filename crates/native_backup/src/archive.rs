use std::{cell::RefCell, rc::Rc};

use bytes::Bytes;
use crustacean_backup::{
    container::{
        describing::{Description, NONE, describe},
        entry::{LogEntry, RangeEntry},
        listing::{NewLog, NewRange, log_path, range_path},
        manifest,
        restoring::{RestorableSet, find_restorable},
        shelf::Shelf,
        telling::{Tale, Times, find_times},
    },
    file::{
        depot::{Account, Archive, Depth, Manifest, RangeFileName, Restorable, Wanted},
        restoring::records::{FileKind, RestoreFile},
        submission::Place,
    },
    packed::{Element, Packed},
};
use crustacean_core::version::Version;
use crustacean_native_database::database::NativeDatabase;
use crustacean_native_network::station::Native;
use crustacean_runtime::{fault::Fault, host::Operation};
use futures::{FutureExt, TryFutureExt};

use crate::{
    shelves::{Book, NativeShelf, Page},
    storeroom::Storeroom,
    terminal::WallCalendar,
};

const UNDATED: Version = Version(-1);

pub struct StoredPlace(pub Place);

impl From<&StoredPlace> for Bytes {
    fn from(StoredPlace(place): &StoredPlace) -> Self {
        let texts = [
            Some(place.url.clone()),
            place.key_file.clone(),
            place.proxy.clone(),
        ];
        let texts = texts.map(|text| Element::Text(text.unwrap_or_default()));
        Self::from(&Packed(texts.into()))
    }
}

impl TryFrom<&Bytes> for StoredPlace {
    type Error = Fault;

    fn try_from(stored: &Bytes) -> Result<Self, Fault> {
        let packed = Packed::try_from(stored)?;
        let further = |index| {
            let text = packed.element(index).and_then(Element::text).ok();
            text.filter(|text| !text.is_empty()).cloned()
        };
        Ok(Self(Place {
            url: packed.element(0)?.text()?.clone(),
            key_file: further(1),
            proxy: further(2),
        }))
    }
}

pub struct NativeAccount {
    host: Native,
    description: Description,
    times: Rc<RefCell<Times>>,
    calendar: WallCalendar,
}

impl Account<NativeDatabase> for NativeAccount {
    fn date(&self, database: &NativeDatabase) -> Operation<()> {
        let (host, database) = (self.host.clone(), database.clone());
        let (description, times) = (self.description.clone(), self.times.clone());
        let speed = self.calendar.versions_per_second;
        async move {
            let found = find_times(&host, &database, &description, speed).await?;
            times.replace(found);
            Ok(())
        }
        .boxed_local()
    }

    fn text(&self) -> String {
        Tale {
            description: &self.description,
            detail: "",
            times: &self.times.borrow(),
            calendar: &self.calendar,
        }
        .text()
    }

    fn last_restorable(&self) -> Option<Version> {
        self.description.restorable.map(|range| range.most)
    }

    fn logs_end(&self) -> Option<Version> {
        self.description.logs.map(|logs| logs.contiguous_end)
    }
}

fn restorable_log(file: LogEntry) -> RestoreFile {
    RestoreFile {
        version: file.begin,
        name: file.name.into(),
        kind: FileKind::Log,
        bytes: file.bytes,
        block_bytes: file.block_bytes.into(),
        end: file.end,
    }
}

fn restorable_range(file: RangeEntry) -> RestoreFile {
    RestoreFile {
        version: file.version,
        name: file.name.into(),
        kind: FileKind::Range,
        bytes: file.bytes,
        block_bytes: file.block_bytes.into(),
        end: UNDATED,
    }
}

fn restorable(set: RestorableSet) -> Restorable {
    Restorable {
        snapshot_begin: set.snapshot.map_or(NONE, |snapshot| snapshot.begin),
        ranges: set.ranges.into_iter().map(restorable_range).collect(),
        logs: set.logs.into_iter().map(restorable_log).collect(),
    }
}

fn readable(name: &Bytes) -> String {
    String::from_utf8_lossy(name).into_owned()
}

#[derive(Clone)]
pub struct NativeArchive {
    shelf: NativeShelf,
    storeroom: Storeroom,
}

impl NativeArchive {
    pub fn open(storeroom: Storeroom, place: Place) -> Result<Self, Fault> {
        Ok(Self {
            shelf: storeroom.shelf(&place)?,
            storeroom,
        })
    }
}

impl Archive for NativeArchive {
    type File = Page;
    type Source = Book;
    type Account = NativeAccount;
    type Database = NativeDatabase;

    fn place(&self) -> Place {
        Place {
            key_file: None,
            ..self.shelf.lease.place.clone()
        }
    }

    fn description(&self) -> Bytes {
        Bytes::from(&StoredPlace(self.shelf.lease.place.clone()))
    }

    fn create(&self) -> Operation<()> {
        self.shelf.settle()
    }

    fn describe(&self, depth: Depth) -> Operation<NativeAccount> {
        let shelf = self.shelf.clone();
        let calendar = self.storeroom.calendar();
        async move {
            Ok(NativeAccount {
                calendar,
                description: describe(&shelf, depth, NONE).await?,
                times: Rc::default(),
                host: shelf.host().clone(),
            })
        }
        .boxed_local()
    }

    fn through_proxy(&self) -> Result<Self, Fault> {
        let place = Place {
            url: self.shelf.lease.place.url.clone(),
            key_file: None,
            proxy: self.storeroom.agent_proxy(),
        };
        Self::open(self.storeroom.clone(), place)
    }

    fn open(&self, name: &Bytes) -> Operation<Book> {
        self.shelf.open(&readable(name))
    }

    fn restorable(&self, wanted: Wanted<'_>) -> Operation<Option<Restorable>> {
        let (shelf, ranges) = (self.shelf.clone(), wanted.ranges.to_vec());
        let (version, begin, consistency) = (wanted.version, wanted.begin, wanted.consistency);
        async move {
            let wanted = Wanted {
                ranges: &ranges,
                version,
                begin,
                consistency,
            };
            let found = find_restorable(&shelf, &wanted).await?;
            Ok(found.map(restorable))
        }
        .boxed_local()
    }

    fn create_log(&self, begin: Version, end: Version, block_bytes: i64) -> Operation<Page> {
        let log = NewLog {
            block_bytes: block_bytes as i32,
            partition: None,
            begin,
            end,
        };
        self.shelf.create(&log_path(&self.shelf, log))
    }

    fn create_range(&self, name: RangeFileName) -> Operation<Page> {
        let range = NewRange {
            snapshot_begin: name.snapshot_begin,
            files: name.files_before as i32,
            version: name.version,
            block_bytes: name.block_bytes as i32,
        };
        self.shelf.create(&range_path(&self.shelf, range))
    }

    fn conclude_snapshot(&self, manifest: &Manifest) -> Operation<()> {
        let names = manifest.files.iter().map(readable);
        let contents = manifest::Contents {
            files: names.zip(manifest.ranges.iter().cloned()).collect(),
            bytes: manifest.bytes,
            key_map: manifest.key_map,
        };
        let shelf = self.shelf.clone();
        async move { contents.write(&shelf).await }
            .map_ok(drop)
            .boxed_local()
    }
}
