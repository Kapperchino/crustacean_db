use std::{ffi::c_void, ops::Range, rc::Rc};

use bytes::Bytes;
use crustacean_backup::{
    container::{
        continuity::{is_continuous, partitioned_end},
        describing::{Description, LogRange, RestorableRange, describe},
        entry::{Listed, LogEntry, Partition, RangeEntry, Restorability, SnapshotEntry},
        expiring::{Expiry, Insistence, Witness},
        key_file::{Safe, read_key},
        listing::{Inventory, NewLog, NewRange, log_path, range_path},
        manifest,
        path::{Folders, LogKind},
        restoring::{RestorableSet, find_restorable},
        shelf::{Knobs, Presence, Rank, Shelf, write_whole},
        spanning::{Blocks, RangeSource, span_of},
        telling::{Calendar, Tale, Times, find_times},
    },
    database::Row,
    file::{
        decoding::read_ranges,
        depot::{Block, Consistency, Depth, KeyMap, Wanted},
        timekeeping::{epochs_of, version_at},
    },
    local_time::LocalTime,
    uid::Uid,
    wire::{Reader, Writer},
};
use crustacean_core::{key::KeyRange, version::Version};
use crustacean_exported::exported;
use crustacean_runtime::{fault::Fault, host::Operation};
use futures::{FutureExt, TryFutureExt};

use crate::{
    backup_worker::FlowLogFile,
    database::{FlowDatabase, FlowTransaction, RawDatabase, RawTransaction},
    file_agency::{owned_database, owned_ranges},
    file_backup::{FlowRegistry, FlowSource, dated, lossy},
    flow::{RawCompletion, RawOperation, fetched, finished, started},
    host::FlowHost,
    memory::{Items, Span},
};

#[repr(C)]
pub struct RawShelf {
    opaque: [u8; 0],
}

#[repr(C)]
pub struct RawProgress {
    opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_unique_id() -> Uid;
    fn crustacean_shelf_retain(shelf: *mut RawShelf);
    fn crustacean_shelf_release(shelf: *mut RawShelf);
    fn crustacean_shelf_knobs() -> Knobs;
    fn crustacean_shelf_url(shelf: *mut RawShelf) -> *mut c_void;
    fn crustacean_shelf_find(shelf: *mut RawShelf) -> *mut RawOperation;
    fn crustacean_shelf_list(
        shelf: *mut RawShelf,
        folder: Items<u8>,
        folders: *mut c_void,
    ) -> *mut RawOperation;
    fn crustacean_shelf_open(shelf: *mut RawShelf, path: Items<u8>) -> *mut RawOperation;
    fn crustacean_shelf_create(shelf: *mut RawShelf, path: Items<u8>) -> *mut RawOperation;
    fn crustacean_shelf_store(
        shelf: *mut RawShelf,
        path: Items<u8>,
        contents: Items<u8>,
    ) -> *mut RawOperation;
    fn crustacean_shelf_delete(shelf: *mut RawShelf, path: Items<u8>) -> *mut RawOperation;
    fn crustacean_shelf_order(ranks: Items<[i64; 3]>, order: *mut usize);
    fn crustacean_key_file_open(path: Items<u8>) -> *mut RawOperation;
    fn crustacean_key_file_bytes() -> usize;
    fn crustacean_key_file_keep(key: Items<u8>);
    fn crustacean_expiry_enter(
        progress: *mut RawProgress,
        step: Items<u8>,
        counted: i32,
        files: i64,
    );
    fn crustacean_expiry_advance(progress: *mut RawProgress);
}

struct Held(*mut RawShelf);

impl Drop for Held {
    fn drop(&mut self) {
        unsafe { crustacean_shelf_release(self.0) };
    }
}

#[derive(Clone)]
pub struct FlowShelf {
    host: FlowHost,
    knobs: Knobs,
    held: Rc<Held>,
}

impl FlowShelf {
    pub unsafe fn received(shelf: *mut RawShelf) -> Self {
        unsafe { crustacean_shelf_retain(shelf) };
        unsafe { Self::adopted(shelf) }
    }

    pub unsafe fn adopted(shelf: *mut RawShelf) -> Self {
        Self {
            host: FlowHost { id: [0; 2] },
            knobs: unsafe { crustacean_shelf_knobs() },
            held: Rc::new(Held(shelf)),
        }
    }

    pub fn raw(&self) -> *mut RawShelf {
        self.held.0
    }
}

pub struct FlowRanges {
    pub shelf: FlowShelf,
    pub database: FlowDatabase,
    pub path: String,
}

impl RangeSource for FlowRanges {
    type Host = FlowHost;
    type File = FlowSource;

    fn host(&self) -> &FlowHost {
        self.shelf.host()
    }

    fn open(&self) -> Operation<FlowSource> {
        self.shelf.open(&self.path)
    }

    async fn rows(&self, file: &FlowSource, extent: Range<i64>) -> Result<Vec<Row>, Fault> {
        let block = Block {
            offset: extent.start,
            bytes: extent.end - extent.start,
        };
        read_ranges(self.host(), &FlowRegistry, &self.database, file, block).await
    }
}

fn listed(files: Vec<u8>) -> Result<Vec<Listed>, Fault> {
    let mut reader = Reader::new(&files);
    let mut listed = Vec::new();
    while !reader.rest().is_empty() {
        listed.push(Listed {
            path: String::from_utf8_lossy(reader.text()?).into_owned(),
            bytes: reader.version()?.0,
        });
    }
    Ok(listed)
}

impl Shelf for FlowShelf {
    type Host = FlowHost;
    type Contents = FlowSource;
    type File = FlowLogFile;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn knobs(&self) -> &Knobs {
        &self.knobs
    }

    fn unique_id(&self) -> Uid {
        unsafe { crustacean_unique_id() }
    }

    fn url(&self) -> String {
        lossy(unsafe { crustacean_shelf_url(self.raw()) })
    }

    fn find(&self) -> Operation<Presence> {
        started(unsafe { crustacean_shelf_find(self.raw()) })
            .map_ok(|found| match found {
                0 => Presence::Missing,
                _ => Presence::Present,
            })
            .boxed_local()
    }

    fn list(&self, folder: &str, folders: Folders) -> Operation<Vec<Listed>> {
        let folders = match folders {
            Folders::Every => std::ptr::null_mut(),
            folders => Box::into_raw(Box::new(folders)).cast(),
        };
        fetched(unsafe { crustacean_shelf_list(self.raw(), folder.as_bytes().into(), folders) })
            .map(|files| files.and_then(listed))
            .boxed_local()
    }

    fn open(&self, path: &str) -> Operation<FlowSource> {
        started(unsafe { crustacean_shelf_open(self.raw(), path.as_bytes().into()) })
            .map_ok(FlowSource::received)
            .boxed_local()
    }

    fn create(&self, path: &str) -> Operation<FlowLogFile> {
        started(unsafe { crustacean_shelf_create(self.raw(), path.as_bytes().into()) })
            .map_ok(FlowLogFile::received)
            .boxed_local()
    }

    fn store(&self, path: &str, contents: Bytes) -> Operation<()> {
        let (path, contents) = (path.as_bytes().into(), contents.as_ref().into());
        finished(unsafe { crustacean_shelf_store(self.raw(), path, contents) })
    }

    fn delete(&self, path: &str) -> Operation<()> {
        finished(unsafe { crustacean_shelf_delete(self.raw(), path.as_bytes().into()) })
    }

    fn order(&self, ranks: &[Rank]) -> Vec<usize> {
        let ranks: Vec<[i64; 3]> = ranks.iter().map(|Rank(rank)| *rank).collect();
        let mut order = vec![0; ranks.len()];
        unsafe { crustacean_shelf_order(ranks.as_slice().into(), order.as_mut_ptr()) };
        order
    }
}

struct FlowWitness(*mut RawProgress);

impl Witness for FlowWitness {
    fn enter(&self, step: &'static str, files: Option<i64>) {
        let step = step.as_bytes().into();
        let (counted, files) = files.map_or((0, 0), |files| (1, files));
        unsafe { crustacean_expiry_enter(self.0, step, counted, files) };
    }

    fn advance(&self) {
        unsafe { crustacean_expiry_advance(self.0) };
    }
}

fn write_each<T>(writer: Writer, items: &[T], write: impl Fn(Writer, &T) -> Writer) -> Writer {
    items.iter().fold(writer.i32(items.len() as i32), write)
}

fn write_version(writer: Writer, version: Option<Version>) -> Writer {
    match version {
        None => writer.i32(0),
        Some(version) => writer.i32(1).version(version),
    }
}

fn write_log(writer: Writer, file: &LogEntry) -> Writer {
    writer
        .version(file.begin)
        .version(file.end)
        .i32(file.block_bytes as i32)
        .text(file.name.as_bytes())
        .version(Version(file.bytes))
        .i32(file.partition_id())
        .i32(file.partition_count())
}

fn write_range(writer: Writer, file: &RangeEntry) -> Writer {
    writer
        .version(file.version)
        .i32(file.block_bytes as i32)
        .text(file.name.as_bytes())
        .version(Version(file.bytes))
}

fn write_snapshot(writer: Writer, file: &SnapshotEntry) -> Writer {
    writer
        .version(file.begin)
        .version(file.end)
        .text(file.name.as_bytes())
        .version(Version(file.bytes))
        .i32(match file.restorability {
            Restorability::Unrestorable => 0,
            Restorability::Restorable => 1,
            Restorability::Unknown => 2,
        })
}

fn encoded_description(description: &Description) -> Bytes {
    let writer = Writer::default().text(description.url.as_bytes());
    let writer = write_each(writer, &description.snapshots, write_snapshot);
    let writer = writer.version(Version(description.snapshot_bytes));
    let (logs, restorable) = (description.logs, description.restorable);
    [
        description.expired_end,
        description.unreliable_end,
        logs.map(|logs| logs.begin),
        logs.map(|logs| logs.end),
        logs.map(|logs| logs.contiguous_end),
        restorable.map(|range| range.most),
        restorable.map(|range| range.least),
    ]
    .into_iter()
    .fold(writer, write_version)
    .i32(description.kind as i32)
    .finish()
}

fn read_version(reader: &mut Reader) -> Result<Option<Version>, Fault> {
    match reader.i32()? {
        0 => Ok(None),
        _ => reader.version().map(Some),
    }
}

fn read_text(reader: &mut Reader) -> Result<String, Fault> {
    reader
        .text()
        .map(|text| String::from_utf8_lossy(text).into_owned())
}

fn read_snapshot(reader: &mut Reader) -> Result<SnapshotEntry, Fault> {
    Ok(SnapshotEntry {
        begin: reader.version()?,
        end: reader.version()?,
        name: read_text(reader)?,
        bytes: reader.version()?.0,
        restorability: match reader.i32()? {
            0 => Restorability::Unrestorable,
            1 => Restorability::Restorable,
            _ => Restorability::Unknown,
        },
    })
}

struct Told {
    description: Description,
    detail: String,
    times: Times,
}

impl Told {
    fn read(contents: &[u8]) -> Result<Self, Fault> {
        let mut reader = Reader::new(contents);
        let reader = &mut reader;
        let url = read_text(reader)?;
        let snapshots = (0..reader.i32()?)
            .map(|_| read_snapshot(reader))
            .collect::<Result<_, _>>()?;
        let snapshot_bytes = reader.version()?.0;
        let expired_end = read_version(reader)?;
        let unreliable_end = read_version(reader)?;
        let (begin, end) = (read_version(reader)?, read_version(reader)?);
        let contiguous_end = read_version(reader)?;
        let (most, least) = (read_version(reader)?, read_version(reader)?);
        let kind = match reader.i32()? {
            0 => LogKind::Whole,
            _ => LogKind::Partitioned,
        };
        let detail = read_text(reader)?;
        let times = (0..reader.i32()?)
            .map(|_| Ok((reader.version()?, reader.version()?.0)))
            .collect::<Result<_, Fault>>()?;
        Ok(Self {
            description: Description {
                url,
                snapshots,
                snapshot_bytes,
                expired_end,
                unreliable_end,
                logs: begin
                    .zip(end)
                    .zip(contiguous_end)
                    .map(|((begin, end), contiguous_end)| LogRange {
                        begin,
                        end,
                        contiguous_end,
                    }),
                restorable: least
                    .zip(most)
                    .map(|(least, most)| RestorableRange { least, most }),
                kind,
            },
            detail,
            times,
        })
    }

    fn tale<'a>(&'a self, calendar: &'a FlowCalendar) -> Tale<'a, FlowCalendar> {
        Tale {
            description: &self.description,
            detail: &self.detail,
            times: &self.times,
            calendar,
        }
    }
}

pub struct FlowCalendar {
    pub versions_per_second: i64,
}

impl Calendar for FlowCalendar {
    fn dated(&self, epochs: i64) -> String {
        dated(epochs)
    }

    fn versions_per_second(&self) -> i64 {
        self.versions_per_second
    }
}

fn encoded_set(set: &RestorableSet) -> Bytes {
    let writer = Writer::default().version(set.target);
    let writer = write_each(writer, &set.logs, write_log);
    let writer = write_each(writer, &set.ranges, write_range);
    let ranges: Vec<(&String, &KeyRange)> = set.key_ranges.iter().collect();
    let writer = write_each(writer, &ranges, |writer, (name, range)| {
        let writer = writer.text(name.as_bytes());
        writer.text(range.begin()).text(range.end())
    });
    let (begin, end) = set.continuous.unwrap_or((Version(-1), Version(-1)));
    let writer = writer.version(begin).version(end);
    write_each(writer, set.snapshot.as_slice(), write_snapshot).finish()
}

fn encoded_inventory(inventory: &Inventory) -> Bytes {
    let writer = write_each(Writer::default(), &inventory.ranges, write_range);
    let writer = write_each(writer, &inventory.logs, write_log);
    write_each(writer, &inventory.snapshots, write_snapshot).finish()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_folders_admit(
    folders: *const c_void,
    path: Items<u8>,
) -> i32 {
    let (folders, path) = unsafe { (&*folders.cast::<Folders>(), path.as_slice()) };
    folders.admits(&String::from_utf8_lossy(path)).into()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_folders_drop(folders: *mut c_void) {
    drop(unsafe { Box::from_raw(folders.cast::<Folders>()) });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_container_store(
    shelf: *mut RawShelf,
    path: Items<u8>,
    contents: Items<u8>,
    completion: RawCompletion,
) -> u64 {
    let shelf = unsafe { FlowShelf::received(shelf) };
    let (path, contents) = unsafe { (path.to_bytes(), contents.to_bytes()) };
    let path = String::from_utf8_lossy(&path).into_owned();
    completion.run(async move { write_whole(&shelf, &path, contents).await })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_container_describe(
    shelf: *mut RawShelf,
    deep: i32,
    logs_from: i64,
    completion: RawCompletion,
) -> u64 {
    let shelf = unsafe { FlowShelf::received(shelf) };
    let depth = match deep {
        0 => Depth::Surface,
        _ => Depth::Deep,
    };
    completion.run(async move {
        let description = describe(&shelf, depth, Version(logs_from)).await;
        description.map(|description| encoded_description(&description))
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_container_expire(
    shelf: *mut RawShelf,
    end: i64,
    restorable_from: i64,
    forced: i32,
    progress: *mut RawProgress,
    completion: RawCompletion,
) -> u64 {
    let shelf = unsafe { FlowShelf::received(shelf) };
    let expiry = Expiry {
        end: Version(end),
        restorable_from: Version(restorable_from),
        insistence: match forced {
            0 => Insistence::Careful,
            _ => Insistence::Forced,
        },
    };
    let witness = (!progress.is_null()).then_some(FlowWitness(progress));
    completion.run(async move { expiry.run(&shelf, witness).await })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_container_find_restorable(
    shelf: *mut RawShelf,
    version: i64,
    ranges: Items<Span>,
    logs_only: i32,
    begin: i64,
    completion: RawCompletion,
) -> u64 {
    let shelf = unsafe { FlowShelf::received(shelf) };
    let ranges = unsafe { owned_ranges(&ranges) };
    let consistency = match logs_only {
        0 => Consistency::Complete,
        _ => Consistency::LogsOnly,
    };
    completion.run(async move {
        let wanted = Wanted {
            version: Version(version),
            begin: Version(begin),
            ranges: &ranges,
            consistency,
        };
        let set = find_restorable(&shelf, &wanted).await?;
        Ok(set.as_ref().map_or(Bytes::new(), encoded_set))
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_container_take_inventory(
    shelf: *mut RawShelf,
    begin: i64,
    end: i64,
    completion: RawCompletion,
) -> u64 {
    let shelf = unsafe { FlowShelf::received(shelf) };
    completion.run(async move {
        let inventory = Inventory::take(&shelf, Version(begin), Version(end)).await;
        inventory.map(|inventory| encoded_inventory(&inventory))
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_container_conclude(
    shelf: *mut RawShelf,
    names: Items<Items<u8>>,
    ranges: Items<Span>,
    bytes: i64,
    includes_key_map: i32,
    completion: RawCompletion,
) -> u64 {
    let shelf = unsafe { FlowShelf::received(shelf) };
    let (names, ranges) = unsafe { (names.to_keys(), owned_ranges(&ranges)) };
    let names = names
        .iter()
        .map(|name| String::from_utf8_lossy(name).into_owned());
    let contents = manifest::Contents {
        files: names.zip(ranges).collect(),
        bytes,
        key_map: match includes_key_map {
            0 => KeyMap::Omitted,
            _ => KeyMap::Included,
        },
    };
    completion.run(async move { contents.write(&shelf).await })
}

#[repr(C)]
pub struct Receiver {
    text: *mut c_void,
    receive: extern "C-unwind" fn(*mut c_void, Items<u8>),
}

impl Receiver {
    fn receive(&self, text: &[u8]) {
        (self.receive)(self.text, text.into());
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_container_log_path(
    shelf: *mut RawShelf,
    begin: i64,
    end: i64,
    block_bytes: i32,
    partition: i32,
    partitions: i32,
    receiver: Receiver,
) {
    let shelf = unsafe { FlowShelf::received(shelf) };
    let partition = Partition {
        id: partition,
        count: partitions,
    };
    let log = NewLog {
        begin: Version(begin),
        end: Version(end),
        block_bytes,
        partition: Some(partition).filter(|partition| partition.id >= 0),
    };
    receiver.receive(log_path(&shelf, log).as_bytes());
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_container_range_path(
    shelf: *mut RawShelf,
    snapshot_begin: i64,
    files: i32,
    version: i64,
    block_bytes: i32,
    receiver: Receiver,
) {
    let shelf = unsafe { FlowShelf::received(shelf) };
    let range = NewRange {
        snapshot_begin: Version(snapshot_begin),
        files,
        version: Version(version),
        block_bytes,
    };
    receiver.receive(range_path(&shelf, range).as_bytes());
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_description_text(
    description: Items<u8>,
    versions_per_second: i64,
    receiver: Receiver,
) {
    let told = Told::read(unsafe { description.as_slice() }).expect("a whole description");
    let calendar = FlowCalendar {
        versions_per_second,
    };
    receiver.receive(told.tale(&calendar).text().as_bytes());
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_description_document(
    description: Items<u8>,
    versions_per_second: i64,
    receiver: Receiver,
) {
    let told = Told::read(unsafe { description.as_slice() }).expect("a whole description");
    let calendar = FlowCalendar {
        versions_per_second,
    };
    receiver.receive(&told.tale(&calendar).document().to_text());
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_description_find_times(
    description: Items<u8>,
    database: *mut RawDatabase,
    versions_per_second: i64,
    completion: RawCompletion,
) -> u64 {
    let told = Told::read(unsafe { description.as_slice() });
    let database = unsafe { owned_database(database) };
    completion.run(async move {
        let description = told?.description;
        let host = FlowHost { id: [0; 2] };
        let times = find_times(&host, &database, &description, versions_per_second).await?;
        let times: Vec<(Version, i64)> = times.into_iter().collect();
        let written = write_each(Writer::default(), &times, |writer, (version, epochs)| {
            writer.version(*version).version(Version(*epochs))
        });
        Ok(written.finish())
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_container_span(
    shelf: *mut RawShelf,
    path: Items<u8>,
    blocks: Blocks,
    database: *mut RawDatabase,
    completion: RawCompletion,
) -> u64 {
    let ranges = FlowRanges {
        shelf: unsafe { FlowShelf::received(shelf) },
        database: unsafe { owned_database(database) },
        path: String::from_utf8_lossy(unsafe { path.as_slice() }).into_owned(),
    };
    completion.run(async move {
        let span = span_of(&ranges, blocks).await?;
        Ok(Writer::default().range(&span).finish())
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_moment_version(
    epochs: i64,
    database: *mut RawDatabase,
    versions_per_second: i64,
    completion: RawCompletion,
) -> u64 {
    let database = unsafe { owned_database(database) };
    completion.run(async move {
        let version = version_at(&database, epochs, versions_per_second).await?;
        Ok(Writer::default().version(version).finish())
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_moment_epochs(
    version: i64,
    transaction: *mut RawTransaction,
    versions_per_second: i64,
    completion: RawCompletion,
) -> u64 {
    let transaction = FlowTransaction::received(transaction);
    completion.run(async move {
        let host = FlowHost { id: [0; 2] };
        let epochs = epochs_of(&host, &transaction, Version(version), versions_per_second).await?;
        let writer = epochs
            .into_iter()
            .fold(Writer::default(), |writer, epochs| {
                writer.version(Version(epochs))
            });
        Ok(writer.finish())
    })
}

struct FlowSafe(FlowHost);

impl Safe for FlowSafe {
    type Host = FlowHost;
    type File = FlowSource;

    fn host(&self) -> &FlowHost {
        &self.0
    }

    fn open(&self, path: &str) -> Operation<FlowSource> {
        started(unsafe { crustacean_key_file_open(path.as_bytes().into()) })
            .map_ok(FlowSource::received)
            .boxed_local()
    }

    fn key_bytes(&self) -> usize {
        unsafe { crustacean_key_file_bytes() }
    }

    fn keep(&self, key: &[u8]) {
        unsafe { crustacean_key_file_keep(key.into()) };
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_container_read_key(
    path: Items<u8>,
    completion: RawCompletion,
) -> u64 {
    let path = String::from_utf8_lossy(&unsafe { path.to_bytes() }).into_owned();
    completion.run(read_key(FlowSafe(FlowHost { id: [0; 2] }), path))
}

#[derive(Clone, Copy)]
#[repr(C)]
pub struct RawLogSpan {
    begin: i64,
    end: i64,
    partition: i32,
    partitions: i32,
}

impl From<RawLogSpan> for LogEntry {
    fn from(span: RawLogSpan) -> Self {
        Self {
            begin: Version(span.begin),
            end: Version(span.end),
            block_bytes: 0,
            name: String::new(),
            bytes: 0,
            partition: Some(Partition {
                id: span.partition,
                count: span.partitions,
            }),
        }
    }
}

unsafe fn log_entries(spans: Items<RawLogSpan>) -> Vec<LogEntry> {
    let spans = unsafe { spans.as_slice() };
    spans.iter().copied().map(LogEntry::from).collect()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_logs_reach(
    spans: Items<RawLogSpan>,
    begin: i64,
    end: i64,
) -> i32 {
    let logs = unsafe { log_entries(spans) };
    let host = FlowHost { id: [0; 2] };
    i32::from(is_continuous(&host, &logs, Version(begin), Version(end)))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_logs_end(spans: Items<RawLogSpan>, begin: i64) -> i64 {
    let logs = unsafe { log_entries(spans) };
    partitioned_end(&FlowHost { id: [0; 2] }, &logs, Version(begin)).0
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_time_text(epochs: i64, receiver: Receiver) {
    receiver.receive(LocalTime(epochs).to_string().as_bytes());
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_time_parse(text: Items<u8>) -> i64 {
    let text = String::from_utf8_lossy(unsafe { text.as_slice() });
    LocalTime::parse(&text).map_or(-1, |time| time.0)
}
