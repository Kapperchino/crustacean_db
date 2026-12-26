use std::{ffi::c_void, rc::Rc};

use bytes::Bytes;
use crustacean_core::{
    atomic::AtomicOp,
    error::ErrorCode,
    key::KeyRange,
    protocol::{Direction, Row},
    selector::{Anchor, KeySelector},
};
use crustacean_exported::exported;
use crustacean_native_client::{
    entrance::{self, Bound, Extent, Scan},
    race::unless_interrupted,
};
use crustacean_read_your_writes::{
    change::{Change, Changes},
    conflicts::{Bounds, Stretch, Tolerance},
    ledger::{Isolation, Ledger, Outlook, Reading, Step},
    page::{Limits, Page, Query, Rest},
    scan::Source,
    selector::{Extremes, KeyLimits},
    view::{Kind, Sight},
    written::{Access, Claim, Segment, Written},
};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
};
use futures::{FutureExt, TryFutureExt};

use crate::{
    flow::{Outcome, RawCompletion, RawOperation, finished, sought, started},
    foresight::operation,
    host::FlowHost,
    memory::{Collector, Items, Span, flagged},
};

type RawTransaction = c_void;
type RawPage = c_void;

const UNLIMITED: i32 = -1;
const SET_VALUE: u8 = 0;
const STAMPED_KEY: u8 = 14;
const STAMPED_VALUE: u8 = 15;

#[repr(C)]
pub struct RawSelector {
    key: Items<u8>,
    after: i32,
    offset: i32,
}

impl From<&KeySelector> for RawSelector {
    fn from(selector: &KeySelector) -> Self {
        Self {
            key: Items::from(selector.key.as_ref()),
            after: match selector.anchor {
                Anchor::BeforeKey => 0,
                Anchor::AfterKey => 1,
            },
            offset: selector.offset,
        }
    }
}

impl RawSelector {
    unsafe fn as_bound(&self) -> Bound<'_> {
        Bound {
            key: unsafe { self.key.as_slice() },
            anchor: flagged(
                self.after,
                entrance::Anchor::After,
                entrance::Anchor::Before,
            ),
            offset: self.offset,
        }
    }

    unsafe fn to_selector(&self) -> KeySelector {
        KeySelector {
            key: unsafe { self.key.to_bytes() },
            anchor: flagged(self.after, Anchor::AfterKey, Anchor::BeforeKey),
            offset: self.offset,
        }
    }
}

#[repr(C)]
pub struct RawQuery {
    begin: RawSelector,
    end: RawSelector,
    rows: i32,
    least_rows: i32,
    bytes: i32,
    reverse: i32,
}

fn limit(limit: i32) -> Option<i32> {
    (limit != UNLIMITED).then_some(limit)
}

impl RawQuery {
    fn new(query: &Query, direction: Direction) -> Self {
        Self {
            begin: RawSelector::from(&query.begin),
            end: RawSelector::from(&query.end),
            rows: query.limits.rows.unwrap_or(UNLIMITED),
            least_rows: query.limits.least_rows,
            bytes: query.limits.bytes.unwrap_or(UNLIMITED),
            reverse: match direction {
                Direction::Forward => 0,
                Direction::Reverse => 1,
            },
        }
    }

    pub unsafe fn as_scan(&self) -> Scan<'_> {
        Scan {
            begin: unsafe { self.begin.as_bound() },
            end: unsafe { self.end.as_bound() },
            extent: Extent {
                rows: self.rows,
                least_rows: self.least_rows,
                bytes: self.bytes,
            },
        }
    }

    unsafe fn to_query(&self) -> Query {
        Query {
            begin: unsafe { self.begin.to_selector() },
            end: unsafe { self.end.to_selector() },
            limits: Limits {
                rows: limit(self.rows),
                least_rows: self.least_rows,
                bytes: limit(self.bytes),
            },
        }
    }

    fn direction(&self) -> Direction {
        flagged(self.reverse, Direction::Reverse, Direction::Forward)
    }
}

#[repr(C)]
pub struct RawRow {
    key: Items<u8>,
    value: Items<u8>,
}

impl From<&Row> for RawRow {
    fn from(row: &Row) -> Self {
        Self {
            key: Items::from(row.key.as_ref()),
            value: Items::from(row.value.as_ref()),
        }
    }
}

impl From<&Stretch> for RawRow {
    fn from(stretch: &Stretch) -> Self {
        let label: &[u8] = match stretch.claim {
            Claim::Conflicting => b"1",
            Claim::Free => b"0",
        };
        Self {
            key: Items::from(stretch.begin.as_ref()),
            value: Items::from(label),
        }
    }
}

impl RawRow {
    unsafe fn to_row(&self) -> Row {
        unsafe {
            Row {
                key: self.key.to_bytes(),
                value: self.value.to_bytes(),
            }
        }
    }
}

#[repr(C)]
pub struct RawResult {
    rows: Items<RawRow>,
    through: Items<u8>,
    goes_through: i32,
    more: i32,
    to_begin: i32,
    to_end: i32,
}

impl RawResult {
    unsafe fn to_page(&self) -> Page {
        let rows: Vec<Row> = unsafe { self.rows.as_slice() }
            .iter()
            .map(|row| unsafe { row.to_row() })
            .collect();
        Page {
            rows: rows.into(),
            rest: flagged(self.more, Rest::More, Rest::Nothing),
            extremes: Extremes {
                begin: self.to_begin != 0,
                end: self.to_end != 0,
            },
            through: (self.goes_through != 0).then(|| unsafe { self.through.to_bytes() }),
        }
    }
}

struct Answer {
    raw: RawResult,
    _rows: Vec<RawRow>,
    _page: Page,
}

impl From<Page> for Box<Answer> {
    fn from(page: Page) -> Self {
        let rows: Vec<RawRow> = page.rows.iter().map(RawRow::from).collect();
        Box::new(Answer {
            raw: RawResult {
                rows: Items::from(rows.as_slice()),
                through: Items::from(None),
                goes_through: 0,
                more: i32::from(page.rest == Rest::More),
                to_begin: i32::from(page.extremes.begin),
                to_end: i32::from(page.extremes.end),
            },
            _rows: rows,
            _page: page,
        })
    }
}

struct FoundValue {
    raw: Items<u8>,
    _value: Bytes,
}

#[repr(C)]
pub struct RawStep {
    operation: u32,
    clears: i32,
    claims: i32,
    first: Items<u8>,
    second: Items<u8>,
}

fn code(op: AtomicOp) -> u8 {
    match op {
        AtomicOp::Add => 2,
        AtomicOp::LegacyAnd => 6,
        AtomicOp::Or => 7,
        AtomicOp::Xor => 8,
        AtomicOp::AppendIfFits => 9,
        AtomicOp::Max => 12,
        AtomicOp::LegacyMin => 13,
        AtomicOp::ByteMin => 16,
        AtomicOp::ByteMax => 17,
        AtomicOp::Min => 18,
        AtomicOp::And => 19,
        AtomicOp::CompareAndClear => 20,
    }
}

fn to_change(kind: u8, operand: Bytes) -> Result<Change, Fault> {
    match kind {
        SET_VALUE => Ok(Change::Set(Some(operand))),
        STAMPED_KEY => Ok(Change::StampedKey(operand)),
        STAMPED_VALUE => Ok(Change::StampedValue(operand)),
        _ => operation(kind)
            .map(|op| Change::Atomic { op, operand })
            .ok_or(Fault::genuine(ErrorCode::CLIENT_INVALID_OPERATION)),
    }
}

fn parts(change: &Change) -> (u8, Option<&[u8]>) {
    match change {
        Change::Set(value) => (SET_VALUE, value.as_deref()),
        Change::Atomic { op, operand } => (code(*op), Some(operand.as_ref())),
        Change::StampedKey(value) => (STAMPED_KEY, Some(value.as_ref())),
        Change::StampedValue(value) => (STAMPED_VALUE, Some(value.as_ref())),
    }
}

#[repr(C)]
pub struct RawChange {
    operation: i32,
    absent: i32,
    operand: Items<u8>,
}

impl From<&Change> for RawChange {
    fn from(change: &Change) -> Self {
        let (operation, operand) = parts(change);
        Self {
            operation: operation.into(),
            absent: i32::from(operand.is_none()),
            operand: Items::from(operand),
        }
    }
}

#[repr(C)]
pub struct RawSegment {
    begin: Items<u8>,
    end: Items<u8>,
    kind: i32,
    settled: i32,
    conflicting: i32,
    unreadable: i32,
    changes: Items<RawChange>,
}

#[repr(C)]
pub struct RawLook {
    unreadable: i32,
    kind: i32,
    value: Items<u8>,
}

impl From<&Step> for RawStep {
    fn from(step: &Step) -> Self {
        let ranged = |clears, range: &KeyRange| Self {
            operation: 0,
            clears,
            claims: 1 - clears,
            first: Items::from(range.begin().as_ref()),
            second: Items::from(range.end().as_ref()),
        };
        match step {
            Step::Clear(range) => ranged(1, range),
            Step::Claim(range) => ranged(0, range),
            Step::Apply { key, change } => {
                let (operation, operand) = parts(change);
                Self {
                    operation: operation.into(),
                    clears: i32::from(operand.is_none()),
                    claims: 0,
                    first: Items::from(key.as_ref()),
                    second: Items::from(operand),
                }
            }
        }
    }
}

unsafe extern "C-unwind" {
    fn crustacean_own_writes_get(
        transaction: *mut RawTransaction,
        key: Items<u8>,
    ) -> *mut RawOperation;
    fn crustacean_own_writes_scan(
        transaction: *mut RawTransaction,
        query: *const RawQuery,
    ) -> *mut RawOperation;
    fn crustacean_own_writes_page(page: *const RawPage, visit: *mut c_void, take: Take);
    fn crustacean_own_writes_page_drop(page: *mut RawPage);
    fn crustacean_own_writes_apply(
        transaction: *mut RawTransaction,
        step: *const RawStep,
    ) -> Outcome;
}

type Take = extern "C-unwind" fn(*mut c_void, *const RawResult);

struct Fetched(*mut RawPage);

extern "C-unwind" fn take_page(visit: *mut c_void, result: *const RawResult) {
    let page = visit.cast::<Page>();
    unsafe { *page = (*result).to_page() };
}

impl From<Fetched> for Page {
    fn from(fetched: Fetched) -> Self {
        let mut page = Self::default();
        unsafe { crustacean_own_writes_page(fetched.0, (&raw mut page).cast(), take_page) };
        page
    }
}

impl Drop for Fetched {
    fn drop(&mut self) {
        unsafe { crustacean_own_writes_page_drop(self.0) };
    }
}

struct FlowSource(*mut RawTransaction);

impl FlowSource {
    fn scan(&self, query: &Query, direction: Direction) -> Operation<Page> {
        let query = RawQuery::new(query, direction);
        started(unsafe { crustacean_own_writes_scan(self.0, &query) })
            .map_ok(|page| Page::from(Fetched(page as *mut RawPage)))
            .boxed_local()
    }
}

impl Source for FlowSource {
    fn value(&self, key: &Bytes) -> Operation<Option<Bytes>> {
        let key = Items::from(key.as_ref());
        sought(unsafe { crustacean_own_writes_get(self.0, key) })
            .map_ok(|value| value.map(Bytes::from))
            .boxed_local()
    }

    fn forward(&self, query: &Query) -> Operation<Page> {
        self.scan(query, Direction::Forward)
    }

    fn backward(&self, query: &Query) -> Operation<Page> {
        self.scan(query, Direction::Reverse)
    }
}

#[repr(C)]
pub struct RawReading {
    ledger: *const Ledger,
    transaction: *mut RawTransaction,
    last: Items<u8>,
    ordinary_key: usize,
    system_key: usize,
    most_bytes: i32,
    merges: i32,
    serializable: i32,
    unguarded: i32,
    interruption: *mut RawOperation,
    size: *mut i64,
}

impl RawReading {
    fn held<T>(
        &self,
        ledger: Rc<Ledger>,
        work: Operation<T>,
    ) -> impl Future<Output = Result<T, Fault>> + use<T> {
        let size = self.size;
        let interruption = finished(self.interruption);
        async move {
            let found = unless_interrupted(work, interruption).await?;
            unsafe { *size += ledger.take_read_size() as i64 };
            Ok(found)
        }
    }

    unsafe fn to_reading(&self) -> Reading<FlowSource, FlowHost> {
        let ledger = unsafe {
            Rc::increment_strong_count(self.ledger);
            Rc::from_raw(self.ledger)
        };
        Reading {
            ledger,
            source: FlowSource(self.transaction),
            host: FlowHost { id: [0, 0] },
            limits: KeyLimits {
                ordinary: self.ordinary_key,
                system: self.system_key,
                last: unsafe { self.last.to_bytes() },
            },
            most_bytes: self.most_bytes,
            outlook: flagged(
                self.merges,
                Outlook::Merged {
                    sight: flagged(self.unguarded, Sight::Unguarded, Sight::Guarded),
                    isolation: flagged(
                        self.serializable,
                        Isolation::Serializable,
                        Isolation::Snapshot,
                    ),
                },
                Outlook::Database,
            ),
        }
    }
}

fn draw(nodes: usize) {
    let host = FlowHost { id: [0, 0] };
    (0..nodes).for_each(|_| {
        host.uniform();
    });
}

fn drawn(nodes: Result<usize, Fault>) -> Outcome {
    nodes.map(draw).into()
}

fn to_claim(conflicting: i32) -> Claim {
    flagged(conflicting, Claim::Conflicting, Claim::Free)
}

#[exported]
pub extern "C-unwind" fn crustacean_own_ledger_open() -> *const Ledger {
    draw(Written::FIRST_NODES);
    Rc::into_raw(Rc::default())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_own_ledger_close(ledger: *const Ledger) {
    drop(unsafe { Rc::from_raw(ledger) });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_own_ledger_unused(ledger: *const Ledger) -> i32 {
    i32::from(unsafe { &*ledger }.is_unused())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_own_ledger_take_read_size(
    ledger: *const Ledger,
) -> usize {
    unsafe { &*ledger }.take_read_size()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_own_ledger_mutate(
    ledger: *const Ledger,
    kind: u8,
    row: RawRow,
    conflicting: i32,
) -> Outcome {
    let (ledger, Row { key, value }) = unsafe { (&*ledger, row.to_row()) };
    drawn(
        to_change(kind, value).and_then(|change| ledger.mutate(key, change, to_claim(conflicting))),
    )
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_own_ledger_clear(
    ledger: *const Ledger,
    span: Span,
    conflicting: i32,
) -> Outcome {
    let (ledger, range) = unsafe { (&*ledger, span.to_range()) };
    drawn(ledger.clear(&range, to_claim(conflicting)))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_own_ledger_obscure(
    ledger: *const Ledger,
    span: Span,
) -> Outcome {
    let (ledger, range) = unsafe { (&*ledger, span.to_range()) };
    drawn(ledger.obscure(&range))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_own_ledger_claim(
    ledger: *const Ledger,
    span: Span,
) -> Outcome {
    let (ledger, range) = unsafe { (&*ledger, span.to_range()) };
    drawn(ledger.claim(&range))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_own_ledger_segments(
    ledger: *const Ledger,
    begin: Items<u8>,
    receiver: Collector<RawSegment>,
) -> Outcome {
    let (ledger, begin) = unsafe { (&*ledger, begin.to_bytes()) };
    ledger
        .segments(&begin)
        .map(|segments| {
            for segment in segments {
                let (begin, end) = (segment.begin().key(), segment.end().key());
                let changes = segment.changes().map(Changes::iter);
                let changes: Vec<_> = changes.into_iter().flatten().map(RawChange::from).collect();
                receiver.extend([RawSegment {
                    begin: Items::from(begin.as_ref()),
                    end: Items::from(end.as_ref()),
                    kind: match segment.segment() {
                        Segment::Untouched => 0,
                        Segment::Cleared => 1,
                        Segment::Independent | Segment::Dependent => 2,
                    },
                    settled: i32::from(segment.is_settled()),
                    conflicting: i32::from(segment.claim() == Claim::Conflicting),
                    unreadable: i32::from(segment.access() == Access::Unreadable),
                    changes: Items::from(changes.as_slice()),
                }]);
            }
        })
        .into()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_own_ledger_look(
    ledger: *const Ledger,
    key: Items<u8>,
    receiver: Collector<RawLook>,
) -> Outcome {
    let (ledger, key) = unsafe { (&*ledger, key.to_bytes()) };
    let looked = ledger.look(&key, Sight::Unguarded).and_then(|view| {
        let (kind, value) = (view.kind()?, view.value()?);
        receiver.extend([RawLook {
            unreadable: i32::from(view.is_unreadable()),
            kind: match kind {
                Kind::Unknown => 0,
                Kind::Empty => 1,
                Kind::Value => 2,
            },
            value: Items::from(value.as_deref()),
        }]);
        Ok(())
    });
    looked.into()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_own_ledger_note_read(
    ledger: *const Ledger,
    span: Span,
) -> Outcome {
    let (ledger, range) = unsafe { (&*ledger, span.to_range()) };
    ledger.read(&range, Tolerance::AnyWrites).into()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_own_ledger_note_mapped_key(
    ledger: *const Ledger,
    key: Items<u8>,
) -> Outcome {
    let (ledger, key) = unsafe { (&*ledger, key.to_bytes()) };
    ledger.read_key(&key, Tolerance::NoWrites).into()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_own_ledger_note_mapped_range(
    ledger: *const Ledger,
    query: &RawQuery,
    result: &RawResult,
    last: Items<u8>,
) -> Outcome {
    let (ledger, last) = unsafe { (&*ledger, last.to_bytes()) };
    let (asked, page) = unsafe { (query.to_query(), result.to_page()) };
    let bounds = Bounds {
        begin: &asked.begin,
        end: &asked.end,
        last: &last,
    };
    bounds
        .read(&page, query.direction())
        .and_then(|range| ledger.read(&range, Tolerance::NoWrites))
        .into()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_own_ledger_read_ranges(
    ledger: *const Ledger,
    collector: Collector<Span>,
) {
    let ranges = unsafe { &*ledger }.read_ranges();
    collector.extend(ranges.iter().map(Span::from));
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_own_ledger_read_stretches(
    ledger: *const Ledger,
    span: Span,
    collector: Collector<RawRow>,
) {
    let stretches = unsafe { (*ledger).read_stretches(&span.to_range()) };
    collector.extend(stretches.iter().map(RawRow::from));
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_own_ledger_claimed(
    ledger: *const Ledger,
    span: Span,
    collector: Collector<Span>,
) -> Outcome {
    let claimed = unsafe { (*ledger).claimed(&span.to_range()) };
    claimed
        .map(|ranges| collector.extend(ranges.iter().map(Span::from)))
        .into()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_own_ledger_claims(
    ledger: *const Ledger,
    span: Span,
    collector: Collector<Span>,
) -> Outcome {
    let steps = unsafe { (*ledger).replay(&span.to_range()) };
    steps
        .map(|steps| {
            collector.extend(steps.iter().filter_map(|step| match step {
                Step::Claim(range) => Some(Span::from(range)),
                Step::Clear(_) | Step::Apply { .. } => None,
            }));
        })
        .into()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_own_ledger_replay(
    ledger: *const Ledger,
    span: Span,
    transaction: *mut RawTransaction,
) -> Outcome {
    let steps = unsafe { (*ledger).replay(&span.to_range()) };
    let apply = |step: &Step| {
        let step = RawStep::from(step);
        unsafe { crustacean_own_writes_apply(transaction, &step) }.finished()
    };
    steps
        .and_then(|steps| steps.iter().try_for_each(apply))
        .into()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_own_ledger_get(
    reading: &RawReading,
    key: Items<u8>,
    completion: RawCompletion,
) -> u64 {
    let key = unsafe { key.to_bytes() };
    let own = unsafe { reading.to_reading() };
    let read = reading.held(own.ledger.clone(), own.value(key).boxed_local());
    completion.run_holding(read.map_ok(|value| {
        let found = value.map(|value| {
            Box::new(FoundValue {
                raw: Items::from(value.as_ref()),
                _value: value,
            })
        });
        let address = found
            .as_ref()
            .map_or(0, |found| (&raw const found.raw) as u64);
        (address, found)
    }))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_own_ledger_find(
    reading: &RawReading,
    selector: &RawSelector,
    completion: RawCompletion,
) -> u64 {
    let selector = unsafe { selector.to_selector() };
    let own = unsafe { reading.to_reading() };
    completion.run(reading.held(own.ledger.clone(), own.key(selector).boxed_local()))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_own_ledger_scan(
    reading: &RawReading,
    query: &RawQuery,
    completion: RawCompletion,
) -> u64 {
    let direction = query.direction();
    let query = unsafe { query.to_query() };
    let own = unsafe { reading.to_reading() };
    let read = reading.held(
        own.ledger.clone(),
        own.range(query, direction).boxed_local(),
    );
    completion.run_holding(read.map_ok(|page| {
        let answer = Box::<Answer>::from(page);
        ((&raw const answer.raw) as u64, answer)
    }))
}
