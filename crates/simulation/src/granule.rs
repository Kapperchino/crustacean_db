use crustacean_exported::exported;
use std::ffi::c_void;

use crustacean_blob::{
    boundary::{Change, Mutation, Window},
    chunker::ChunkBytes,
    container::{Cipher, Contents, Filter, Sealed, Unwrapping, Wrapping, Zstd},
    deltas,
    materialize::{File, Granule, Materialized},
    selection::{Placed, Purpose, Selection, Shelf, Start},
    snapshot::{self, Arrangement, Row},
};
use crustacean_core::{error::ErrorCode, version::Version};

use crate::{
    flow::Text,
    memory::{Items, Span, settled},
};

unsafe extern "C-unwind" {
    fn crustacean_granule_compress(plain: Items<u8>, packed: *mut *mut c_void) -> i32;
    fn crustacean_granule_expand(packed: Items<u8>, plain: *mut *mut c_void) -> i32;
    fn crustacean_granule_seal(
        cipher: *const c_void,
        plain: Items<u8>,
        header: *mut *mut c_void,
        contents: *mut *mut c_void,
    ) -> i32;
    fn crustacean_granule_open(
        cipher: *const c_void,
        header: Items<u8>,
        contents: Items<u8>,
        plain: *mut *mut c_void,
    ) -> i32;
}

fn received(text: *mut c_void) -> Vec<u8> {
    Text::received(text).to_vec()
}

struct FlowZstd;

impl Zstd for FlowZstd {
    fn compress(&self, plain: &[u8]) -> Result<Vec<u8>, ErrorCode> {
        let mut packed = std::ptr::null_mut();
        settled(unsafe { crustacean_granule_compress(Items::from(plain), &mut packed) })
            .map(|()| received(packed))
    }

    fn expand(&self, packed: &[u8]) -> Result<Vec<u8>, ErrorCode> {
        let mut plain = std::ptr::null_mut();
        settled(unsafe { crustacean_granule_expand(Items::from(packed), &mut plain) })
            .map(|()| received(plain))
    }
}

#[derive(Clone, Copy)]
#[repr(transparent)]
pub struct FlowCipher(*const c_void);

impl FlowCipher {
    fn present(&self) -> Option<&dyn Cipher> {
        (!self.0.is_null()).then_some(self as &dyn Cipher)
    }
}

impl Cipher for FlowCipher {
    fn seal(&self, plain: &[u8]) -> Result<Sealed, ErrorCode> {
        let mut header = std::ptr::null_mut();
        let mut contents = std::ptr::null_mut();
        settled(unsafe {
            crustacean_granule_seal(self.0, Items::from(plain), &mut header, &mut contents)
        })
        .map(|()| Sealed {
            header: received(header),
            contents: received(contents),
        })
    }

    fn open(&self, header: &[u8], contents: &[u8]) -> Result<Vec<u8>, ErrorCode> {
        let mut plain = std::ptr::null_mut();
        settled(unsafe {
            crustacean_granule_open(
                self.0,
                Items::from(header),
                Items::from(contents),
                &mut plain,
            )
        })
        .map(|()| received(plain))
    }
}

#[repr(C)]
pub struct RawWrapping {
    cipher: FlowCipher,
    chunk_bytes: i64,
    filter: i32,
}

impl RawWrapping {
    fn target(&self) -> ChunkBytes {
        ChunkBytes(self.chunk_bytes as usize)
    }

    fn wrapping(&self) -> Result<Wrapping<'_>, ErrorCode> {
        let filter = (self.filter >= 0)
            .then(|| Filter::from_tag(self.filter))
            .transpose()?;
        Ok(Wrapping {
            filter,
            zstd: &FlowZstd,
            cipher: self.cipher.present(),
        })
    }
}

#[derive(Clone, Copy)]
#[repr(C, packed(4))]
pub struct RawText {
    first: *const u8,
    length: i32,
}

impl RawText {
    unsafe fn as_slice<'a>(self) -> &'a [u8] {
        match self.length {
            0 => &[],
            length => unsafe { std::slice::from_raw_parts(self.first, length as usize) },
        }
    }
}

impl From<&[u8]> for RawText {
    fn from(text: &[u8]) -> Self {
        Self {
            first: text.as_ptr(),
            length: text.len() as i32,
        }
    }
}

#[derive(Clone, Copy)]
#[repr(C, packed(4))]
pub struct RawRow {
    key: RawText,
    value: RawText,
}

impl RawRow {
    unsafe fn as_row<'a>(self) -> Row<'a> {
        Row {
            key: unsafe { self.key.as_slice() },
            value: unsafe { self.value.as_slice() },
        }
    }
}

#[derive(Clone, Copy)]
#[repr(u32)]
#[allow(dead_code)]
pub enum RawChange {
    Set,
    ClearRange,
    ClearKey,
}

#[repr(C)]
pub struct RawMutation {
    version: i64,
    change: RawChange,
    first: RawText,
    second: RawText,
}

impl RawMutation {
    unsafe fn as_mutation(&self) -> Result<Mutation<'_>, ErrorCode> {
        let (first, second) = unsafe { (self.first.as_slice(), self.second.as_slice()) };
        let change = match self.change {
            RawChange::Set => Change::Set {
                key: first,
                value: second,
            },
            RawChange::ClearRange => {
                Change::clear(crustacean_core::interval::Interval::new(first, second)?)
            }
            RawChange::ClearKey => Change::ClearKey(first),
        };
        Ok(Mutation {
            version: Version(self.version),
            change,
        })
    }
}

impl From<&Mutation<'_>> for RawMutation {
    fn from(mutation: &Mutation) -> Self {
        let (change, first, second) = match mutation.change {
            Change::Set { key, value } => (RawChange::Set, key, value),
            Change::ClearRange(range) => (RawChange::ClearRange, range.begin(), range.end()),
            Change::ClearKey(key) => (RawChange::ClearKey, key, [].as_slice()),
        };
        Self {
            version: mutation.version.0,
            change,
            first: first.into(),
            second: second.into(),
        }
    }
}

impl Items<RawMutation> {
    unsafe fn to_mutations(&self) -> Result<Vec<Mutation<'_>>, ErrorCode> {
        unsafe { self.as_slice() }
            .iter()
            .map(|mutation| unsafe { mutation.as_mutation() })
            .collect()
    }
}

#[repr(C)]
pub struct Sink<T> {
    context: *mut c_void,
    accept: extern "C-unwind" fn(*mut c_void, Items<T>),
}

impl<T> Sink<T> {
    pub fn give(&self, items: &[T]) {
        (self.accept)(self.context, Items::from(items));
    }
}

pub fn answer<T>(result: Result<T, ErrorCode>, accept: impl FnOnce(T)) -> i32 {
    match result.map(accept) {
        Ok(()) => ErrorCode::SUCCESS.0,
        Err(ErrorCode(code)) => code,
    }
}

fn give_file(sink: &Sink<Items<u8>>) -> impl FnOnce(Contents) + '_ {
    |contents| sink.give(&contents.parts().map(Items::from))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_granule_write_snapshot(
    rows: Items<RawRow>,
    unsorted: i32,
    raw: &RawWrapping,
    sink: Sink<Items<u8>>,
) -> i32 {
    let arrangement = match unsorted {
        0 => Arrangement::Sorted,
        _ => Arrangement::Unsorted,
    };
    let rows = unsafe { rows.unaligned() }.map(|row| unsafe { row.as_row() });
    let written = raw
        .wrapping()
        .and_then(|wrapping| snapshot::write(rows, arrangement, raw.target(), wrapping));
    answer(written, give_file(&sink))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_granule_write_deltas(
    mutations: Items<RawMutation>,
    versions: usize,
    range: Span,
    raw: &RawWrapping,
    sink: Sink<Items<u8>>,
) -> i32 {
    let written = raw.wrapping().and_then(|wrapping| match versions {
        0 => deltas::write_empty(wrapping),
        _ => deltas::write(
            &unsafe { mutations.to_mutations() }?,
            unsafe { range.as_interval() },
            raw.target(),
            wrapping,
        ),
    });
    answer(written, give_file(&sink))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_granule_read_snapshot(
    file: Items<u8>,
    cipher: FlowCipher,
    range: Span,
    sink: Sink<RawRow>,
) -> i32 {
    let (file, range) = unsafe { (file.as_slice(), range.as_interval()) };
    let unwrapping = Unwrapping {
        zstd: &FlowZstd,
        cipher: cipher.present(),
    };
    let read = snapshot::open(file, range, unwrapping)
        .and_then(|chunks| snapshot::rows(&chunks, range).map(|rows| give_rows(&sink, &rows)));
    answer(read, |()| ())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_granule_read_history(
    file: Items<u8>,
    cipher: FlowCipher,
    sink: Sink<RawMutation>,
) -> i32 {
    let unwrapping = Unwrapping {
        zstd: &FlowZstd,
        cipher: cipher.present(),
    };
    let read = deltas::open_whole(unsafe { file.as_slice() }, unwrapping).and_then(|chunks| {
        let mutations: Vec<RawMutation> = deltas::history(&chunks)?
            .iter()
            .map(RawMutation::from)
            .collect();
        sink.give(&mutations);
        Ok(())
    });
    answer(read, |()| ())
}

fn give_rows(sink: &Sink<RawRow>, rows: &[Row]) {
    let rows: Vec<RawRow> = rows
        .iter()
        .map(|row| RawRow {
            key: row.key.into(),
            value: row.value.into(),
        })
        .collect();
    sink.give(&rows);
}

#[repr(C)]
pub struct RawFile {
    contents: Items<u8>,
    version: i64,
    cipher: FlowCipher,
}

impl RawFile {
    unsafe fn as_file(&self) -> File<'_> {
        File {
            bytes: unsafe { self.contents.as_slice() },
            version: Version(self.version),
            cipher: self.cipher.present(),
        }
    }
}

#[repr(C)]
pub struct RawGranule {
    since: i64,
    until: i64,
    range: Span,
    snapshot: *const RawFile,
    deltas: Items<RawFile>,
    recent: Items<RawMutation>,
}

impl RawGranule {
    unsafe fn to_granule(&self) -> Result<Granule<'_>, ErrorCode> {
        let window = Window {
            since: Version(self.since),
            until: Version(self.until),
        };
        let snapshot = unsafe { self.snapshot.as_ref() };
        Granule::new(
            window,
            snapshot.map(|file| unsafe { file.as_file() }),
            unsafe { self.deltas.as_slice() }
                .iter()
                .map(|file| unsafe { file.as_file() })
                .collect(),
            unsafe { self.recent.to_mutations() }?,
        )
    }
}

#[derive(Default)]
#[repr(C)]
pub struct RawTally {
    snapshot_rows: i32,
    cleared: i32,
    inserted: i32,
    updated: i32,
}

impl From<&Materialized<'_>> for RawTally {
    fn from(materialized: &Materialized) -> Self {
        let tally = materialized.merged.tally;
        Self {
            snapshot_rows: materialized.snapshot_rows as i32,
            cleared: tally.cleared as i32,
            inserted: tally.inserted as i32,
            updated: tally.updated as i32,
        }
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_granule_materialize(
    raw: &RawGranule,
    tally: &mut RawTally,
    sink: Sink<RawRow>,
) -> i32 {
    let materialized = unsafe { raw.to_granule() }.and_then(|granule| {
        let layers = granule.open(unsafe { raw.range.as_interval() }, &FlowZstd)?;
        let materialized = layers.materialize()?;
        *tally = RawTally::from(&materialized);
        give_rows(&sink, &materialized.merged.rows);
        Ok(())
    });
    answer(materialized, |()| ())
}

#[derive(Clone, Copy)]
#[repr(u32)]
#[allow(dead_code)]
pub enum RawStart {
    Snapshot,
    Changes,
    Cheapest,
}

#[derive(Clone, Copy)]
#[repr(u32)]
#[allow(dead_code)]
pub enum RawPurpose {
    Read,
    Summary,
}

#[repr(C)]
pub struct RawQuery {
    snapshots: Items<Placed>,
    deltas: Items<Placed>,
    since: Version,
    until: Version,
    start: RawStart,
    purpose: RawPurpose,
}

impl RawQuery {
    unsafe fn select(&self) -> Result<Selection, ErrorCode> {
        let start = match self.start {
            RawStart::Snapshot => Start::Snapshot,
            RawStart::Changes => Start::Changes(self.since),
            RawStart::Cheapest => Start::Cheapest(self.since),
        };
        let purpose = match self.purpose {
            RawPurpose::Read => Purpose::Read,
            RawPurpose::Summary => Purpose::Summary,
        };
        let (snapshots, deltas) = unsafe { (self.snapshots.as_slice(), self.deltas.as_slice()) };
        Shelf::new(snapshots, deltas).select(start, self.until, purpose)
    }
}

#[repr(C)]
pub struct RawSelection {
    snapshot: i64,
    first_delta: i64,
    end_delta: i64,
    included: i64,
    delta_bytes: i64,
}

impl From<Selection> for RawSelection {
    fn from(selection: Selection) -> Self {
        Self {
            snapshot: selection.snapshot.map_or(-1, |index| index as i64),
            first_delta: selection.deltas.start as i64,
            end_delta: selection.deltas.end as i64,
            included: selection.included.map_or(-1, |version| version.0),
            delta_bytes: selection.delta_bytes,
        }
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_granule_select(
    query: &RawQuery,
    selected: &mut RawSelection,
) -> i32 {
    answer(unsafe { query.select() }, |selection| {
        *selected = selection.into()
    })
}
