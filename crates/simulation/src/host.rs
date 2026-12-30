use std::{
    any::Any,
    cell::{Cell, UnsafeCell},
    ffi::{CStr, c_char, c_void},
    ops::Range,
    ptr::NonNull,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_log_cursor::network::{Identity, LogNetwork};
use crustacean_runtime::{
    event::{Detail, Event, Length, Repetition, Reporter, Severity, Value},
    fault::Fault,
    host::{Host, Odds, Operation, Setting, Site},
    priority::Priority,
    tasks::{TaskId, is_doomed},
};
use crustacean_storage::{
    host::{File, Opening, PageRun, Removal, Volume},
    page::{PAGE_SIZE, Page},
};
use crustacean_worker::cabinet::Paper;
use futures::{
    FutureExt, TryFutureExt,
    future::{LocalBoxFuture, pending},
};

use crate::{
    cursor::{FlowLog, FlowPage},
    flow::{Loan, Outcome, RawOperation, fetched, finished, started},
    memory::Items,
};

#[repr(i32)]
enum RawKind {
    Number,
    Real,
    Text,
}

#[repr(C)]
struct RawDetail {
    name: *const c_char,
    kind: RawKind,
    text: *const u8,
    length: usize,
    number: i64,
    real: f64,
}

impl From<&Detail> for RawDetail {
    fn from(detail: &Detail) -> Self {
        let empty = Self {
            name: detail.name.as_ptr(),
            kind: RawKind::Number,
            text: std::ptr::null(),
            length: 0,
            number: 0,
            real: 0.0,
        };
        match &detail.value {
            Value::Number(number) => Self {
                number: *number,
                ..empty
            },
            Value::Real(real) => Self {
                kind: RawKind::Real,
                real: *real,
                ..empty
            },
            Value::Text(text) => Self {
                kind: RawKind::Text,
                text: text.as_ptr(),
                length: text.len(),
                ..empty
            },
        }
    }
}

pub fn level(severity: Severity) -> i32 {
    match severity {
        Severity::Verbose => 0,
        Severity::Sample => 1,
        Severity::Debug => 5,
        Severity::Info => 10,
        Severity::Warning => 20,
        Severity::Alarm => 30,
        Severity::Error => 40,
    }
}

const UNLIMITED: i32 = -1;

#[repr(C)]
pub struct RawEvent {
    kind: *const c_char,
    id: [u64; 2],
    severity: i32,
    quiet_seconds: f64,
    fault: Outcome,
    preceding: usize,
    details: *const RawDetail,
    count: usize,
    longest: i32,
    longest_detail: i32,
    topic: Items<u8>,
}

pub type RawFile = c_void;

unsafe extern "C-unwind" {
    fn crustacean_random_identity(identity: &mut [u64; 2]);
    fn crustacean_partitions_end() -> f64;
    fn crustacean_priority() -> i32;
    fn crustacean_set_priority(priority: i32);
    fn crustacean_pause(seconds: f64, priority: i32) -> *mut RawOperation;
    fn crustacean_pause_about(seconds: f64, priority: i32) -> *mut RawOperation;
    fn crustacean_hand_over(priority: i32) -> *mut RawOperation;
    fn crustacean_give_way(priority: i32) -> *mut RawOperation;
    fn crustacean_breathe() -> *mut RawOperation;
    fn crustacean_pressed(priority: i32) -> i32;
    fn crustacean_now() -> f64;
    fn crustacean_timer() -> f64;
    fn crustacean_file_open(path: Items<u8>, atomic: i32) -> *mut RawOperation;
    fn crustacean_file_remove(path: Items<u8>, durable: i32) -> *mut RawOperation;
    fn crustacean_file_retain(file: *mut RawFile);
    fn crustacean_file_release(file: *mut RawFile);
    fn crustacean_file_size(file: *mut RawFile) -> *mut RawOperation;
    fn crustacean_file_read_while_wanted(
        file: *mut RawFile,
        data: *mut u8,
        length: i32,
        offset: i64,
        lender: *mut c_void,
    ) -> *mut RawOperation;
    fn crustacean_file_read(
        file: *mut RawFile,
        data: *mut Page,
        length: i32,
        offset: i64,
        lender: *mut c_void,
    ) -> *mut RawOperation;
    fn crustacean_file_write(
        file: *mut RawFile,
        data: *const Page,
        length: i32,
        offset: i64,
        lender: *mut c_void,
    ) -> *mut RawOperation;
    fn crustacean_file_zero(file: *mut RawFile, offset: i64, length: i64) -> *mut RawOperation;
    fn crustacean_file_truncate(file: *mut RawFile, size: i64) -> *mut RawOperation;
    fn crustacean_file_sync(file: *mut RawFile) -> *mut RawOperation;
    fn crustacean_worker_file_read(file: *mut RawFile, length: i64) -> *mut RawOperation;
    fn crustacean_worker_file_write(file: *mut RawFile, contents: Items<u8>) -> *mut RawOperation;
    fn crustacean_misbehaves(component: Items<u8>, number: u32, probability: f64) -> i32;
    fn crustacean_uniform() -> f64;
    fn crustacean_between(first: i64, end: i64) -> i64;
    fn crustacean_skewed(first: i64, end: i64) -> i64;
    fn crustacean_simulated() -> i32;
    fn crustacean_scrutinizes() -> i32;
    fn crustacean_report(event: *const RawEvent) -> i32;
    fn crustacean_notices(severity: i32) -> i32;
    fn crustacean_note_open(
        kind: *const c_char,
        first: u64,
        second: u64,
        quiet: f64,
    ) -> *mut RawNote;
    fn crustacean_note_add(note: *mut RawNote, detail: *const RawDetail);
    fn crustacean_note_close(note: *mut RawNote);
}

#[repr(C)]
pub struct RawNote {
    opaque: [u8; 0],
}

pub struct FlowNote(*mut RawNote);

impl From<*mut RawNote> for FlowNote {
    fn from(note: *mut RawNote) -> Self {
        Self(note)
    }
}

impl FlowNote {
    pub fn begun(note: *mut RawNote) -> Self {
        Self(note)
    }

    pub fn raw(&self) -> *mut RawNote {
        self.0
    }

    pub fn write(&mut self, detail: Detail) {
        unsafe { crustacean_note_add(self.0, &RawDetail::from(&detail)) };
    }
}

impl Drop for FlowNote {
    fn drop(&mut self) {
        unsafe { crustacean_note_close(self.0) };
    }
}

pub struct FlowFile(NonNull<RawFile>);

impl Clone for FlowFile {
    fn clone(&self) -> Self {
        unsafe { crustacean_file_retain(self.0.as_ptr()) };
        Self(self.0)
    }
}

impl Paper for FlowFile {
    fn size(&self) -> Operation<i64> {
        File::size(self)
    }

    fn read(&self, length: i64) -> Operation<Bytes> {
        fetched(unsafe { crustacean_worker_file_read(self.0.as_ptr(), length) })
            .map_ok(Bytes::from)
            .boxed_local()
    }

    fn write(&self, contents: Vec<u8>) -> Operation<()> {
        let contents = Items::from(contents.as_slice());
        finished(unsafe { crustacean_worker_file_write(self.0.as_ptr(), contents) })
    }

    fn sync(&self) -> Operation<()> {
        File::sync(self)
    }
}

impl Drop for FlowFile {
    fn drop(&mut self) {
        unsafe { crustacean_file_release(self.0.as_ptr()) };
    }
}

impl FlowFile {
    pub fn received(file: u64) -> Result<Self, Fault> {
        NonNull::new(file as *mut RawFile)
            .map(Self)
            .ok_or_else(|| Fault::violated("an opened file exists"))
    }

    pub fn as_ptr(&self) -> *mut RawFile {
        self.0.as_ptr()
    }

    pub unsafe fn read_into(
        &self,
        landing: *mut u8,
        length: usize,
        offset: i64,
        lender: impl Any,
    ) -> Operation<()> {
        finished(unsafe {
            crustacean_file_read(
                self.0.as_ptr(),
                landing.cast(),
                length as i32,
                offset,
                Loan::lend(lender),
            )
        })
    }

    pub async fn read_up_to(&self, length: usize, offset: i64) -> Result<Bytes, Fault> {
        let landing = Rc::new(UnsafeCell::new(vec![0_u8; length]));
        let read = started(unsafe {
            crustacean_file_read_while_wanted(
                self.0.as_ptr(),
                (*landing.get()).as_mut_ptr().cast(),
                length as i32,
                offset,
                Loan::lend(landing.clone()),
            )
        })
        .await? as usize;
        let mut contents = std::mem::take(unsafe { &mut *landing.get() });
        contents.truncate(read);
        Ok(contents.into())
    }

    pub unsafe fn write_from(
        &self,
        source: *const u8,
        length: usize,
        offset: i64,
        lender: impl Any,
    ) -> Operation<()> {
        finished(unsafe {
            crustacean_file_write(
                self.0.as_ptr(),
                source.cast(),
                length as i32,
                offset,
                Loan::lend(lender),
            )
        })
    }
}

struct Landing(UnsafeCell<Vec<Page>>);

impl Landing {
    fn with_room_for(pages: usize) -> Rc<Self> {
        Rc::new(Self(UnsafeCell::new(Vec::with_capacity(pages))))
    }

    fn start(&self) -> *mut Page {
        unsafe { &mut *self.0.get() }.as_mut_ptr()
    }

    unsafe fn take(&self, bytes: u64) -> Vec<Page> {
        let mut pages = std::mem::take(unsafe { &mut *self.0.get() });
        unsafe { pages.set_len(bytes as usize / PAGE_SIZE) };
        pages
    }
}

impl File for FlowFile {
    fn size(&self) -> Operation<i64> {
        started(unsafe { crustacean_file_size(self.0.as_ptr()) })
            .map_ok(|size| size as i64)
            .boxed_local()
    }

    fn read(&self, offset: i64, pages: usize) -> Operation<Vec<Page>> {
        let landing = Landing::with_room_for(pages);
        let operation = unsafe {
            crustacean_file_read(
                self.0.as_ptr(),
                landing.start(),
                (pages * PAGE_SIZE) as i32,
                offset,
                Loan::lend(landing.clone()),
            )
        };
        started(operation)
            .map_ok(move |bytes| unsafe { landing.take(bytes) })
            .boxed_local()
    }

    fn write(&self, offset: i64, pages: PageRun) -> Operation<()> {
        let slice = pages.as_slice();
        let (data, length) = (slice.as_ptr(), size_of_val(slice) as i32);
        finished(unsafe {
            crustacean_file_write(self.0.as_ptr(), data, length, offset, Loan::lend(pages))
        })
    }

    fn zero(&self, offset: i64, length: i64) -> Operation<()> {
        finished(unsafe { crustacean_file_zero(self.0.as_ptr(), offset, length) })
    }

    fn truncate(&self, size: i64) -> Operation<()> {
        finished(unsafe { crustacean_file_truncate(self.0.as_ptr(), size) })
    }

    fn sync(&self) -> Operation<()> {
        finished(unsafe { crustacean_file_sync(self.0.as_ptr()) })
    }
}

#[derive(Clone)]
pub struct FlowHost {
    pub id: [u64; 2],
}

impl FlowHost {
    pub fn note(&self, kind: &'static CStr, quiet: f64) -> FlowNote {
        let [first, second] = self.id;
        FlowNote(unsafe { crustacean_note_open(kind.as_ptr(), first, second, quiet) })
    }
}

fn paused(operation: *mut RawOperation) -> Option<Operation<()>> {
    match (operation.is_null(), is_doomed()) {
        (false, _) => Some(finished(operation)),
        (true, true) => Some(pending().boxed_local()),
        (true, false) => None,
    }
}

impl FlowHost {
    pub fn send(&self, event: Event, send: impl FnOnce(&RawEvent)) {
        let (longest, longest_detail) = match event.length {
            Length::Usual => (0, 0),
            Length::UpTo(length) => (length, 0),
            Length::DetailsUpTo(length) => (0, length),
            Length::AnyWithDetailsUpTo(length) => (UNLIMITED, length),
            Length::LongDetails => (0, UNLIMITED),
            Length::Unlimited => (UNLIMITED, UNLIMITED),
        };
        let details: Vec<RawDetail> = event.details.iter().map(RawDetail::from).collect();
        let raw = RawEvent {
            kind: event.name.as_deref().unwrap_or(event.kind).as_ptr(),
            id: match event.reporter {
                Reporter::Host => self.id,
                Reporter::Nobody => [0; 2],
                Reporter::Entity(id) => id,
            },
            severity: level(event.severity),
            quiet_seconds: match event.repetition {
                Repetition::Every => 0.0,
                Repetition::TwicePerSecond => 0.5,
                Repetition::OncePerSecond => 1.0,
                Repetition::OncePerTwoSeconds => 2.0,
                Repetition::OncePerFiveSeconds => 5.0,
                Repetition::OncePerTenSeconds => 10.0,
                Repetition::OncePerThirtySeconds => 30.0,
                Repetition::OncePerMinute => 60.0,
                Repetition::OncePer(duration) => duration.as_secs_f64(),
            },
            fault: event.fault.map_or(Outcome::NONE, Outcome::from),
            preceding: event.preceding,
            details: details.as_ptr(),
            count: details.len(),
            longest,
            longest_detail,
            topic: Items::from(event.topic.as_deref().unwrap_or_default().as_bytes()),
        };
        send(&raw);
    }
}

impl Host for FlowHost {
    fn setting(&self) -> Setting {
        match unsafe { crustacean_simulated() } {
            0 => Setting::Real,
            _ => Setting::Simulated,
        }
    }

    fn spawn(&self, task: LocalBoxFuture<'static, ()>) {
        TaskId::spawn(task.map(Ok), |_| ());
    }

    fn priority(&self) -> Priority {
        Priority(unsafe { crustacean_priority() })
    }

    fn set_priority(&self, priority: Priority) {
        unsafe { crustacean_set_priority(priority.0) };
    }

    fn pause(&self, seconds: f64, priority: Priority) -> Operation<()> {
        finished(unsafe { crustacean_pause(seconds, priority.0) })
    }

    fn pause_about(&self, seconds: f64, priority: Priority) -> Operation<()> {
        finished(unsafe { crustacean_pause_about(seconds, priority.0) })
    }

    fn hand_over(&self, priority: Priority) -> Operation<()> {
        finished(unsafe { crustacean_hand_over(priority.0) })
    }

    fn give_way(&self, priority: Priority) -> Option<Operation<()>> {
        paused(unsafe { crustacean_give_way(priority.0) })
    }

    fn breathe(&self) -> Option<Operation<()>> {
        paused(unsafe { crustacean_breathe() })
    }

    fn is_pressed(&self, priority: Priority) -> bool {
        unsafe { crustacean_pressed(priority.0) != 0 }
    }

    fn now(&self) -> f64 {
        unsafe { crustacean_now() }
    }

    fn timer(&self) -> f64 {
        unsafe { crustacean_timer() }
    }

    fn misbehaves(&self, site: Site, odds: Odds) -> bool {
        let probability = match odds {
            Odds::Usual => 0.0,
            Odds::Chance(probability) => probability,
        };
        let component = Items::from(site.component.as_bytes());
        let misbehaved = unsafe { crustacean_misbehaves(component, site.number, probability) };
        misbehaved != 0
    }

    fn scrutinizes(&self) -> bool {
        unsafe { crustacean_scrutinizes() != 0 }
    }

    fn uniform(&self) -> f64 {
        unsafe { crustacean_uniform() }
    }

    fn between(&self, range: Range<i64>) -> i64 {
        unsafe { crustacean_between(range.start, range.end) }
    }

    fn skewed(&self, range: Range<i64>) -> i64 {
        unsafe { crustacean_skewed(range.start, range.end) }
    }

    fn report(&self, event: Event) {
        self.report_with(event, Vec::new);
    }

    fn report_with(&self, event: Event, further: impl FnOnce() -> Vec<Event>) {
        let is_written = Cell::new(0);
        self.send(event, |event| {
            is_written.set(unsafe { crustacean_report(event) });
        });
        if is_written.get() != 0 {
            further().into_iter().for_each(|event| self.report(event));
        }
    }

    fn notices(&self, severity: Severity) -> bool {
        unsafe { crustacean_notices(level(severity)) != 0 }
    }
}

impl Volume for FlowHost {
    type File = FlowFile;

    fn open(&self, path: &str, opening: Opening) -> Operation<FlowFile> {
        let atomic = match opening {
            Opening::Existing => 0,
            Opening::Creating | Opening::Replacing => 1,
        };
        started(unsafe { crustacean_file_open(Items::from(path.as_bytes()), atomic) })
            .map(|opened| opened.and_then(FlowFile::received))
            .boxed_local()
    }

    fn remove(&self, path: &str, removal: Removal) -> Operation<()> {
        let durable = match removal {
            Removal::Eventual => 0,
            Removal::Durable => 1,
        };
        finished(unsafe { crustacean_file_remove(Items::from(path.as_bytes()), durable) })
    }
}

impl LogNetwork for FlowHost {
    type Page = FlowPage;
    type Server = FlowLog;

    fn random_identity(&self) -> Identity {
        let mut identity = Identity::default();
        unsafe { crustacean_random_identity(&mut identity.0) };
        identity
    }

    fn partitions_end(&self) -> f64 {
        unsafe { crustacean_partitions_end() }
    }
}
