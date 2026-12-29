use std::{
    ffi::{CStr, c_char, c_void},
    ops::Deref,
    ptr::NonNull,
};

use bytes::Bytes;
use crustacean_core::{
    key::KeyRange,
    selector::{Anchor, KeySelector},
    version::Version,
};
use crustacean_exported::exported;
use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_storage::table::{Extent, Order};
use crustacean_storage_server::{
    clock::{Clock, Pace, Place, Wanted, admit, admit_any_age, admit_at_least},
    gather::{Limits, Section, gather},
    locate::Search,
    scan::{Allowance, Gap, Run, Stored},
    serve::{Selected, serve_key, serve_range, serve_stream, serve_value},
    visit::{
        Bill, Epoch, Found, KeyRequest, RangeRequest, Reached, Request, Rows, Sampling,
        StreamRequest, Subject, Tray, Tuning, ValueRequest, Visit,
    },
    window::Window,
};
use futures::{FutureExt, TryFutureExt};

use crate::{
    flow::{Outcome, RawCompletion, RawOperation, Text, finished, started},
    host::FlowHost,
    memory::{Items, Span},
};

#[derive(Clone, Copy)]
#[repr(C, packed(1))]
struct RawText {
    first: *const u8,
    length: i32,
}

#[repr(C)]
pub struct RawRow {
    key: RawText,
    value: RawText,
}

const _: () = assert!(size_of::<RawRow>() == 24 && align_of::<RawRow>() == 1);

impl RawText {
    fn as_slice(&self) -> &[u8] {
        match self.length {
            0 => &[],
            length => unsafe { std::slice::from_raw_parts(self.first, length as usize) },
        }
    }
}

impl Stored for RawRow {
    fn key(&self) -> &[u8] {
        self.key.as_slice()
    }

    fn value(&self) -> &[u8] {
        self.value.as_slice()
    }
}

#[repr(C)]
pub struct RawSelector {
    key: Items<u8>,
    offset: i32,
    after_key: u32,
}

impl RawSelector {
    pub(crate) unsafe fn to_selector(&self) -> KeySelector {
        KeySelector {
            key: unsafe { self.key.to_bytes() },
            anchor: match self.after_key {
                0 => Anchor::BeforeKey,
                _ => Anchor::AfterKey,
            },
            offset: self.offset,
        }
    }

    fn new(key: &Bytes, anchor: Anchor, offset: i32) -> Self {
        Self {
            key: Items::from(key.as_ref()),
            offset,
            after_key: match anchor {
                Anchor::BeforeKey => 0,
                Anchor::AfterKey => 1,
            },
        }
    }
}

#[repr(C)]
pub struct RawLimits {
    rows: i32,
    bytes: i32,
}

impl From<RawLimits> for Limits {
    fn from(RawLimits { rows, bytes }: RawLimits) -> Self {
        Self { rows, bytes }
    }
}

impl From<Limits> for RawLimits {
    fn from(Limits { rows, bytes }: Limits) -> Self {
        Self { rows, bytes }
    }
}

#[repr(C)]
struct RawClock {
    server: [u64; 2],
    newest: i64,
    oldest: i64,
    patience: f64,
    behind: u32,
}

#[repr(C)]
struct RawTuning {
    empty_read_bytes: i64,
    samples_reads: u32,
    search_bytes: i32,
    least_search_bytes: i32,
    page_bytes: i32,
}

#[repr(C)]
struct RawWanted {
    committed: i64,
    read: i64,
}

impl From<RawWanted> for Wanted {
    fn from(RawWanted { committed, read }: RawWanted) -> Self {
        Self {
            committed: Some(Version(committed)).filter(|version| *version != Version::NONE),
            read: Version(read),
        }
    }
}

#[repr(C)]
struct RawStored {
    rows: Items<RawRow>,
    logical_bytes: i64,
    more: u32,
}

pub(crate) type RawVisit = c_void;
type RawSpan = c_void;
type RawPermit = c_void;
pub(crate) type RawRows = c_void;
pub(crate) type RawTray = c_void;

unsafe extern "C-unwind" {
    fn crustacean_storage_visit_drop(visit: *mut RawVisit);
    fn crustacean_storage_visit_clock(visit: *mut RawVisit) -> RawClock;
    fn crustacean_storage_visit_reaching(visit: *mut RawVisit, version: i64) -> *mut RawOperation;
    fn crustacean_storage_visit_span(
        visit: *mut RawVisit,
        place: Place,
        parent: *mut RawSpan,
    ) -> *mut RawSpan;
    fn crustacean_storage_span_drop(span: *mut RawSpan);
    fn crustacean_storage_visit_tuning(visit: *mut RawVisit) -> RawTuning;
    fn crustacean_storage_visit_window(visit: *mut RawVisit) -> *const c_void;
    fn crustacean_storage_visit_may_shrink_search(visit: *mut RawVisit) -> u32;
    fn crustacean_storage_visit_stored_value(
        visit: *mut RawVisit,
        key: Items<u8>,
    ) -> *mut RawOperation;
    fn crustacean_storage_visit_loaded(visit: *mut RawVisit, bytes: i64);
    fn crustacean_storage_visit_stored_rows(
        visit: *mut RawVisit,
        begin: Items<u8>,
        end: Items<u8>,
        limit: i32,
        bytes: i32,
    ) -> *mut RawOperation;
    fn crustacean_storage_visit_scanned(visit: *mut RawVisit, logical_bytes: i64, limit_bytes: i64);
    fn crustacean_storage_visit_gathered(
        visit: *mut RawVisit,
        range: Span,
        volume: i64,
        rows: usize,
    );
    fn crustacean_storage_visit_tray(
        visit: *mut RawVisit,
        range: Span,
        hidden: usize,
    ) -> *mut RawTray;
    fn crustacean_storage_visit_sample_read(visit: *mut RawVisit, key: Items<u8>, bytes: i64);
    fn crustacean_storage_visit_take_rows(
        visit: *mut RawVisit,
        tray: *mut RawTray,
        bytes_left: i64,
    );
    fn crustacean_storage_visit_take_key(visit: *mut RawVisit, key: Items<u8>, offset: i32);

    fn crustacean_storage_stored_view(stored: *mut RawRows) -> RawStored;
    fn crustacean_storage_stored_drop(stored: *mut RawRows);

    fn crustacean_storage_tray_rows(tray: *mut RawTray) -> Items<RawRow>;
    fn crustacean_storage_tray_keep(tray: *mut RawTray, stored: *mut RawRows);
    fn crustacean_storage_tray_append(
        tray: *mut RawTray,
        stored: *mut RawRows,
        first: usize,
        count: usize,
    );
    fn crustacean_storage_tray_add(tray: *mut RawTray, key: Items<u8>, value: Items<u8>);
    fn crustacean_storage_tray_close(tray: *mut RawTray, version: i64, more: u32);
    fn crustacean_storage_tray_drop(tray: *mut RawTray);

    fn crustacean_storage_request_wanted(visit: *mut RawVisit) -> RawWanted;
    fn crustacean_storage_request_tenant(visit: *mut RawVisit) -> Items<u8>;
    fn crustacean_storage_request_enter(visit: *mut RawVisit, subject: Subject);
    fn crustacean_storage_request_turn(visit: *mut RawVisit) -> *mut RawOperation;
    fn crustacean_storage_request_permit(visit: *mut RawVisit) -> *mut RawOperation;
    fn crustacean_storage_permit_drop(permit: *mut RawPermit);
    fn crustacean_storage_request_mark(visit: *mut RawVisit, stage: *const c_char);
    fn crustacean_storage_request_left_queue(visit: *mut RawVisit);
    fn crustacean_storage_request_got_version(visit: *mut RawVisit);
    fn crustacean_storage_request_admit_tenant(visit: *mut RawVisit, version: i64) -> Outcome;
    fn crustacean_storage_request_admit_ends(
        visit: *mut RawVisit,
        begin: Items<u8>,
        end: Items<u8>,
    ) -> Outcome;
    fn crustacean_storage_request_epoch(visit: *mut RawVisit) -> u64;
    fn crustacean_storage_request_serves(visit: *mut RawVisit, key: Items<u8>) -> u32;
    fn crustacean_storage_request_served_around(
        visit: *mut RawVisit,
        selector: RawSelector,
        served: &mut Span,
    ) -> Outcome;
    fn crustacean_storage_request_key_stayed(
        visit: *mut RawVisit,
        since: u64,
        key: Items<u8>,
    ) -> Outcome;
    fn crustacean_storage_request_range_stayed(
        visit: *mut RawVisit,
        since: u64,
        range: Span,
    ) -> Outcome;
    fn crustacean_storage_request_refuse(visit: *mut RawVisit, refusal: Outcome) -> Outcome;
    fn crustacean_storage_request_tally(visit: *mut RawVisit, rows: usize, bytes: i64);
    fn crustacean_storage_request_charge(visit: *mut RawVisit, bytes: i64);
    fn crustacean_storage_request_leave(visit: *mut RawVisit, bytes: i64, farthest_offset: u32);

    fn crustacean_storage_value_answer(visit: *mut RawVisit, key: Items<u8>);
    fn crustacean_storage_value_answer_recent(
        visit: *mut RawVisit,
        key: Items<u8>,
        value: Items<u8>,
    );
    fn crustacean_storage_value_answer_stored(
        visit: *mut RawVisit,
        key: Items<u8>,
        value: *mut c_void,
    );
    fn crustacean_storage_key_answer(visit: *mut RawVisit, found: Items<u8>, reached: RawSelector);
    fn crustacean_storage_range_started_reading(visit: *mut RawVisit);
    fn crustacean_storage_range_finished_reading(visit: *mut RawVisit);
    fn crustacean_storage_range_answer(visit: *mut RawVisit, tray: *mut RawTray);
    fn crustacean_storage_range_answer_empty(visit: *mut RawVisit, version: i64);
    fn crustacean_storage_stream_ready(visit: *mut RawVisit) -> *mut RawOperation;
    fn crustacean_storage_stream_may_shrink_page(visit: *mut RawVisit) -> u32;
    fn crustacean_storage_stream_report_page(visit: *mut RawVisit, limits: RawLimits, range: Span);
    fn crustacean_storage_stream_answer(visit: *mut RawVisit, tray: *mut RawTray) -> Outcome;
    fn crustacean_storage_stream_answer_empty(visit: *mut RawVisit, version: i64) -> Outcome;
    fn crustacean_storage_stream_end(visit: *mut RawVisit) -> Outcome;
}

pub struct FlowSpan(NonNull<RawSpan>);

impl Drop for FlowSpan {
    fn drop(&mut self) {
        unsafe { crustacean_storage_span_drop(self.0.as_ptr()) };
    }
}

pub struct FlowPermit(*mut RawPermit);

impl Drop for FlowPermit {
    fn drop(&mut self) {
        unsafe { crustacean_storage_permit_drop(self.0) };
    }
}

pub struct FlowValue {
    text: Text,
    view: Items<u8>,
}

impl From<Text> for FlowValue {
    fn from(text: Text) -> Self {
        Self {
            view: text.view(),
            text,
        }
    }
}

impl AsRef<[u8]> for FlowValue {
    fn as_ref(&self) -> &[u8] {
        unsafe { self.view.as_slice() }
    }
}

pub struct FlowRows {
    stored: *mut RawRows,
    view: RawStored,
}

impl FlowRows {
    pub(crate) fn raw(&self) -> *const RawRows {
        self.stored
    }

    pub(crate) fn received(stored: *mut RawRows) -> Self {
        Self {
            stored,
            view: unsafe { crustacean_storage_stored_view(stored) },
        }
    }
}

impl Drop for FlowRows {
    fn drop(&mut self) {
        unsafe { crustacean_storage_stored_drop(self.stored) };
    }
}

impl Rows for FlowRows {
    type Row = RawRow;

    fn rows(&self) -> &[RawRow] {
        unsafe { self.view.rows.as_slice() }
    }

    fn extent(&self) -> Extent {
        match self.view.more {
            0 => Extent::Exhausted,
            _ => Extent::Limited,
        }
    }
}

pub struct FlowTray {
    tray: *mut RawTray,
    view: Items<RawRow>,
}

impl FlowTray {
    pub(crate) fn raw(&self) -> *mut RawTray {
        self.tray
    }
}

impl Drop for FlowTray {
    fn drop(&mut self) {
        unsafe { crustacean_storage_tray_drop(self.tray) };
    }
}

impl Tray for FlowTray {
    type Row = RawRow;
    type Rows = FlowRows;

    fn rows(&self) -> &[RawRow] {
        unsafe { self.view.as_slice() }
    }

    fn keep(&mut self, stored: &FlowRows) {
        unsafe { crustacean_storage_tray_keep(self.tray, stored.stored) };
    }

    fn receive(&mut self, stored: &FlowRows, run: Run) {
        match run {
            Run::Stored(rows) => unsafe {
                crustacean_storage_tray_append(self.tray, stored.stored, rows.start, rows.len());
            },
            Run::Recent(row) => unsafe {
                crustacean_storage_tray_add(
                    self.tray,
                    Items::from(row.key.as_ref()),
                    Items::from(row.value.as_ref()),
                );
            },
        }
        self.view = unsafe { crustacean_storage_tray_rows(self.tray) };
    }

    fn close(&mut self, version: Version, extent: Extent) {
        let more = u32::from(extent == Extent::Limited);
        unsafe { crustacean_storage_tray_close(self.tray, version.0, more) };
    }
}

pub struct FlowVisit {
    visit: NonNull<RawVisit>,
    host: FlowHost,
}

impl FlowVisit {
    pub(crate) unsafe fn new(visit: NonNull<RawVisit>) -> Self {
        let clock = unsafe { crustacean_storage_visit_clock(visit.as_ptr()) };
        Self {
            visit,
            host: FlowHost { id: clock.server },
        }
    }

    pub(crate) fn raw(&self) -> *mut RawVisit {
        self.visit.as_ptr()
    }

    fn clock(&self) -> RawClock {
        unsafe { crustacean_storage_visit_clock(self.raw()) }
    }
}

impl Drop for FlowVisit {
    fn drop(&mut self) {
        unsafe { crustacean_storage_visit_drop(self.raw()) };
    }
}

impl Clock for FlowVisit {
    type Host = FlowHost;
    type Span = FlowSpan;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn server(&self) -> [u64; 2] {
        self.host.id
    }

    fn newest(&self) -> Version {
        Version(self.clock().newest)
    }

    fn oldest(&self) -> Version {
        Version(self.clock().oldest)
    }

    fn pace(&self) -> Pace {
        match self.clock().behind {
            0 => Pace::Current,
            _ => Pace::Behind,
        }
    }

    fn patience(&self) -> f64 {
        self.clock().patience
    }

    fn reaching(&self, version: Version) -> Operation<()> {
        finished(unsafe { crustacean_storage_visit_reaching(self.raw(), version.0) })
    }

    fn span(&self, place: Place, parent: Option<&FlowSpan>) -> FlowSpan {
        let parent = parent.map_or(std::ptr::null_mut(), |span| span.0.as_ptr());
        let span = unsafe { crustacean_storage_visit_span(self.raw(), place, parent) };
        FlowSpan(NonNull::new(span).expect("a span is allocated"))
    }
}

impl Visit for FlowVisit {
    type Permit = FlowPermit;
    type Value = FlowValue;
    type Tray = FlowTray;

    fn tuning(&self) -> Tuning {
        let raw = unsafe { crustacean_storage_visit_tuning(self.raw()) };
        Tuning {
            sampling: match raw.samples_reads {
                0 => Sampling::Off,
                _ => Sampling::AtLeast(raw.empty_read_bytes),
            },
            search_bytes: raw.search_bytes,
            least_search_bytes: raw.least_search_bytes,
            page_bytes: raw.page_bytes,
        }
    }

    fn window(&self) -> impl Deref<Target = Window> {
        unsafe { &*crustacean_storage_visit_window(self.raw()).cast::<Window>() }
    }

    fn may_shrink_search(&self) -> bool {
        unsafe { crustacean_storage_visit_may_shrink_search(self.raw()) != 0 }
    }

    fn stored_value(&self, key: &Bytes) -> Operation<Option<FlowValue>> {
        started(unsafe {
            crustacean_storage_visit_stored_value(self.raw(), Items::from(key.as_ref()))
        })
        .map_ok(|text| (text != 0).then(|| FlowValue::from(Text::received(text as *mut c_void))))
        .boxed_local()
    }

    fn loaded(&self, bytes: i64) {
        unsafe { crustacean_storage_visit_loaded(self.raw(), bytes) };
    }

    fn stored_rows(&self, gap: &Gap, order: Order, allowance: Allowance) -> Operation<FlowRows> {
        let rows = allowance.rows as i64;
        let limit = match order {
            Order::Ascending => rows,
            Order::Descending => -rows,
        };
        let operation = unsafe {
            crustacean_storage_visit_stored_rows(
                self.raw(),
                Items::from(gap.begin.as_ref()),
                Items::from(gap.end.as_ref()),
                limit as i32,
                allowance.bytes as i32,
            )
        };
        started(operation)
            .map_ok(|rows| FlowRows::received(rows as *mut RawRows))
            .boxed_local()
    }

    fn scanned(&self, stored: &FlowRows, allowance: Allowance) -> i64 {
        let bytes = stored.view.logical_bytes;
        unsafe { crustacean_storage_visit_scanned(self.raw(), bytes, allowance.bytes) };
        bytes
    }

    fn gathered(&self, range: &KeyRange, volume: i64, rows: usize) {
        unsafe { crustacean_storage_visit_gathered(self.raw(), Span::from(range), volume, rows) };
    }

    fn tray(&self, range: &KeyRange, hidden_prefix: usize) -> FlowTray {
        let tray =
            unsafe { crustacean_storage_visit_tray(self.raw(), Span::from(range), hidden_prefix) };
        FlowTray {
            tray,
            view: Items::NONE,
        }
    }

    fn sample_read(&self, key: &Bytes, bytes: i64) {
        unsafe {
            crustacean_storage_visit_sample_read(self.raw(), Items::from(key.as_ref()), bytes)
        };
    }
}

impl Request for FlowVisit {
    fn wanted(&self) -> Wanted {
        unsafe { crustacean_storage_request_wanted(self.raw()) }.into()
    }

    fn tenant(&self) -> Option<Bytes> {
        let prefix = unsafe { crustacean_storage_request_tenant(self.raw()) };
        unsafe { prefix.as_label() }.map(Bytes::copy_from_slice)
    }

    fn enter(&self, subject: Subject) {
        unsafe { crustacean_storage_request_enter(self.raw(), subject) };
    }

    fn turn(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_request_turn(self.raw()) })
    }

    fn permit(&self) -> Operation<FlowPermit> {
        started(unsafe { crustacean_storage_request_permit(self.raw()) })
            .map_ok(|permit| FlowPermit(permit as *mut RawPermit))
            .boxed_local()
    }

    fn mark(&self, stage: &'static CStr) {
        unsafe { crustacean_storage_request_mark(self.raw(), stage.as_ptr()) };
    }

    fn left_queue(&self) {
        unsafe { crustacean_storage_request_left_queue(self.raw()) };
    }

    fn got_version(&self) {
        unsafe { crustacean_storage_request_got_version(self.raw()) };
    }

    fn admit_tenant(&self, version: Version) -> Result<(), Fault> {
        unsafe { crustacean_storage_request_admit_tenant(self.raw(), version.0) }.finished()
    }

    fn admit_ends(&self, ends: [&Bytes; 2]) -> Result<(), Fault> {
        let [begin, end] = ends.map(|key| Items::from(key.as_ref()));
        unsafe { crustacean_storage_request_admit_ends(self.raw(), begin, end) }.finished()
    }

    fn epoch(&self) -> Epoch {
        Epoch(unsafe { crustacean_storage_request_epoch(self.raw()) })
    }

    fn serves(&self, key: &Bytes) -> bool {
        unsafe { crustacean_storage_request_serves(self.raw(), Items::from(key.as_ref())) != 0 }
    }

    fn served_around(&self, selector: &KeySelector) -> Result<KeyRange, Fault> {
        let KeySelector {
            key,
            anchor,
            offset,
        } = selector;
        let selector = RawSelector::new(key, *anchor, *offset);
        let mut served = Span {
            begin: Items::NONE,
            end: Items::NONE,
        };
        unsafe { crustacean_storage_request_served_around(self.raw(), selector, &mut served) }
            .finished()?;
        Ok(unsafe { served.to_range() })
    }

    fn key_stayed(&self, Epoch(since): Epoch, key: &Bytes) -> Result<(), Fault> {
        unsafe {
            crustacean_storage_request_key_stayed(self.raw(), since, Items::from(key.as_ref()))
        }
        .finished()
    }

    fn range_stayed(&self, Epoch(since): Epoch, range: &KeyRange) -> Result<(), Fault> {
        unsafe { crustacean_storage_request_range_stayed(self.raw(), since, Span::from(range)) }
            .finished()
    }

    fn refuse(&self, fault: Fault) -> Result<(), Fault> {
        unsafe { crustacean_storage_request_refuse(self.raw(), Outcome::from(fault)) }.finished()
    }

    fn tally(&self, rows: usize, bytes: i64) {
        unsafe { crustacean_storage_request_tally(self.raw(), rows, bytes) };
    }

    fn charge(&self, bytes: i64) {
        unsafe { crustacean_storage_request_charge(self.raw(), bytes) };
    }

    fn leave(&self, bill: Bill) {
        unsafe { crustacean_storage_request_leave(self.raw(), bill.bytes, bill.farthest_offset) };
    }
}

impl ValueRequest for FlowVisit {
    fn answer(&self, key: &Bytes, found: Found<FlowValue>) {
        let key = Items::from(key.as_ref());
        match found {
            Found::Nothing => unsafe { crustacean_storage_value_answer(self.raw(), key) },
            Found::Recent(value) => unsafe {
                crustacean_storage_value_answer_recent(
                    self.raw(),
                    key,
                    Items::from(value.as_ref()),
                );
            },
            Found::Stored(value) => unsafe {
                crustacean_storage_value_answer_stored(self.raw(), key, value.text.as_raw());
            },
        }
    }
}

impl KeyRequest for FlowVisit {
    fn answer(&self, found: &Bytes, reached: Reached) {
        let Reached {
            key,
            anchor,
            offset,
        } = reached;
        unsafe {
            crustacean_storage_key_answer(
                self.raw(),
                Items::from(found.as_ref()),
                RawSelector::new(&key, anchor, offset),
            );
        }
    }
}

impl RangeRequest for FlowVisit {
    fn started_reading(&self) {
        unsafe { crustacean_storage_range_started_reading(self.raw()) };
    }

    fn finished_reading(&self) {
        unsafe { crustacean_storage_range_finished_reading(self.raw()) };
    }

    fn answer(&self, tray: FlowTray) {
        unsafe { crustacean_storage_range_answer(self.raw(), tray.tray) };
    }

    fn answer_empty(&self, version: Version) {
        unsafe { crustacean_storage_range_answer_empty(self.raw(), version.0) };
    }
}

impl StreamRequest for FlowVisit {
    fn ready(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_stream_ready(self.raw()) })
    }

    fn may_shrink_page(&self) -> bool {
        unsafe { crustacean_storage_stream_may_shrink_page(self.raw()) != 0 }
    }

    fn report_page(&self, limits: Limits, range: &KeyRange) {
        unsafe {
            crustacean_storage_stream_report_page(
                self.raw(),
                RawLimits::from(limits),
                Span::from(range),
            );
        }
    }

    fn answer(&self, tray: FlowTray) -> Result<(), Fault> {
        unsafe { crustacean_storage_stream_answer(self.raw(), tray.tray) }.finished()
    }

    fn answer_empty(&self, version: Version) -> Result<(), Fault> {
        unsafe { crustacean_storage_stream_answer_empty(self.raw(), version.0) }.finished()
    }

    fn end(&self) -> Result<(), Fault> {
        unsafe { crustacean_storage_stream_end(self.raw()) }.finished()
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_storage_reads_admit(
    visit: NonNull<RawVisit>,
    committed: i64,
    read: i64,
    completion: RawCompletion,
) -> u64 {
    let visit = unsafe { FlowVisit::new(visit) };
    let wanted = Wanted::from(RawWanted { committed, read });
    completion.run(async move { admit(&visit, wanted, None).await })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_storage_reads_admit_any_age(
    visit: NonNull<RawVisit>,
    version: i64,
    completion: RawCompletion,
) -> u64 {
    let visit = unsafe { FlowVisit::new(visit) };
    completion.run(async move { admit_any_age(&visit, Version(version)).await })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_storage_reads_admit_at_least(
    visit: NonNull<RawVisit>,
    version: i64,
    completion: RawCompletion,
) -> u64 {
    let visit = unsafe { FlowVisit::new(visit) };
    completion.run(async move { admit_at_least(&visit, Version(version)).await })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_storage_reads_value(
    visit: NonNull<RawVisit>,
    key: Items<u8>,
    completion: RawCompletion,
) -> u64 {
    let (visit, key) = unsafe { (FlowVisit::new(visit), key.to_bytes()) };
    completion.run(serve_value(visit, key))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_storage_reads_key(
    visit: NonNull<RawVisit>,
    selector: RawSelector,
    completion: RawCompletion,
) -> u64 {
    let (visit, selector) = unsafe { (FlowVisit::new(visit), selector.to_selector()) };
    completion.run(serve_key(visit, selector))
}

#[repr(C)]
pub struct RawSelected {
    begin: RawSelector,
    end: RawSelector,
    limits: RawLimits,
}

impl RawSelected {
    pub(crate) unsafe fn to_selected(&self) -> Selected {
        Selected {
            begin: unsafe { self.begin.to_selector() },
            end: unsafe { self.end.to_selector() },
            limits: Limits {
                rows: self.limits.rows,
                bytes: self.limits.bytes,
            },
        }
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_storage_reads_range(
    visit: NonNull<RawVisit>,
    selected: RawSelected,
    completion: RawCompletion,
) -> u64 {
    let (visit, selected) = unsafe { (FlowVisit::new(visit), selected.to_selected()) };
    completion.run(serve_range(visit, selected))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_storage_reads_stream(
    visit: NonNull<RawVisit>,
    selected: RawSelected,
    completion: RawCompletion,
) -> u64 {
    let (visit, selected) = unsafe { (FlowVisit::new(visit), selected.to_selected()) };
    completion.run(serve_stream(visit, selected))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_storage_reads_gather(
    visit: NonNull<RawVisit>,
    version: i64,
    range: Span,
    limits: RawLimits,
    hidden_prefix: usize,
    completion: RawCompletion,
) -> u64 {
    let visit = unsafe { FlowVisit::new(visit) };
    let section = Section {
        version: Version(version),
        range: unsafe { range.to_range() },
        limits: limits.into(),
        hidden_prefix,
    };
    completion.run(async move {
        let gathered = gather(&visit, &section, None).await?;
        let left = gathered.left.bytes;
        unsafe { crustacean_storage_visit_take_rows(visit.raw(), gathered.tray.tray, left) };
        Ok(())
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_storage_reads_locate(
    visit: NonNull<RawVisit>,
    selector: RawSelector,
    version: i64,
    within: Span,
    completion: RawCompletion,
) -> u64 {
    let (visit, selector) = unsafe { (FlowVisit::new(visit), selector.to_selector()) };
    let within = unsafe { within.to_range() };
    completion.run(async move {
        let search = Search {
            visit: &visit,
            version: Version(version),
            within,
            parent: None,
        };
        let located = search.locate(&selector).await?;
        let key = Items::from(located.key.as_ref());
        unsafe { crustacean_storage_visit_take_key(visit.raw(), key, located.offset) };
        Ok(())
    })
}
