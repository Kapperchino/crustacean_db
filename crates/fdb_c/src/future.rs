use std::{
    cell::RefCell,
    collections::HashMap,
    ffi::{CString, c_char, c_int, c_void},
    ptr,
    sync::{Arc, Condvar, Mutex, PoisonError},
};

use bytes::Bytes;
use crustacean_core::{
    error::ErrorCode,
    protocol::{Continuation, Row},
    selector::{Anchor, KeySelector},
};
use crustacean_native_database::harvest::MappedPage;
use crustacean_read_your_writes::page::{Page, Rest};
use crustacean_runtime::{host::Operation, tasks::TaskId};
use crustacean_wire::interface::storage::{Mapped, MappedRow as Harvested, MappedValue};

use crate::{
    admin::CommonState,
    cluster::FdbCluster,
    convert::lock,
    database::FdbDatabase,
    errors::{BLOCKED_FROM_NETWORK_THREAD, FUTURE_NOT_SET},
    granules::{
        FdbFileDescription, FdbGranuleSummary, FdbKeyRange, GranuleArray, RangeArray, SummaryArray,
    },
    network::{self, ThreadRole, post},
    seats::{Remote, issue},
    versions::hub::Hub,
};

thread_local! {
    static TASKS: RefCell<HashMap<u64, TaskId>> = RefCell::default();
}

pub type Notify = unsafe extern "C" fn(*mut FdbFuture, *mut c_void);

#[repr(C, packed(4))]
#[derive(Clone, Copy)]
pub struct FdbKey {
    key: *const u8,
    key_length: c_int,
}

impl FdbKey {
    pub unsafe fn bytes(self) -> Bytes {
        unsafe { crate::convert::bytes(self.key, self.key_length) }
    }
}

impl From<&Bytes> for FdbKey {
    fn from(key: &Bytes) -> Self {
        Self {
            key: key.as_ptr(),
            key_length: key.len() as c_int,
        }
    }
}

#[repr(C, packed(4))]
#[derive(Clone, Copy)]
pub struct FdbKeyValue {
    key: *const u8,
    key_length: c_int,
    value: *const u8,
    value_length: c_int,
}

impl From<&Row> for FdbKeyValue {
    fn from(row: &Row) -> Self {
        Self {
            key: row.key.as_ptr(),
            key_length: row.key.len() as c_int,
            value: row.value.as_ptr(),
            value_length: row.value.len() as c_int,
        }
    }
}

#[repr(C, packed(4))]
#[derive(Clone, Copy)]
struct FdbKeySelector {
    key: FdbKey,
    or_equal: c_int,
    offset: c_int,
}

impl From<&KeySelector> for FdbKeySelector {
    fn from(selector: &KeySelector) -> Self {
        Self {
            key: (&selector.key).into(),
            or_equal: c_int::from(selector.anchor == Anchor::AfterKey),
            offset: selector.offset,
        }
    }
}

#[repr(C, packed(4))]
#[derive(Clone, Copy)]
pub struct FdbMappedKeyValue {
    key: FdbKey,
    value: FdbKey,
    begin: FdbKeySelector,
    end: FdbKeySelector,
    found: *const FdbKeyValue,
    found_count: c_int,
    found_capacity: c_int,
    reserved: [u8; 32],
}

impl FdbMappedKeyValue {
    fn new(mapped: &MappedRow, found: &[FdbKeyValue]) -> Self {
        Self {
            key: (&mapped.row.key).into(),
            value: (&mapped.row.value).into(),
            begin: (&mapped.begin).into(),
            end: (&mapped.end).into(),
            found: found.as_ptr(),
            found_count: found.len() as c_int,
            found_capacity: found.len() as c_int,
            reserved: [0; 32],
        }
    }
}

struct MappedRow {
    row: Row,
    begin: KeySelector,
    end: KeySelector,
    found: Vec<Row>,
}

impl From<Harvested> for MappedRow {
    fn from(harvested: Harvested) -> Self {
        let row = harvested.row;
        match harvested.mapped {
            Mapped::Range(range) => Self {
                row,
                begin: range.begin,
                end: range.end,
                found: range.result.rows,
            },
            Mapped::Value(MappedValue { key, result }) => Self {
                row,
                begin: KeySelector::first_at_or_after(key.clone()),
                end: KeySelector::first_after(key.clone()),
                found: result
                    .into_iter()
                    .map(|value| Row {
                        key: key.clone(),
                        value,
                    })
                    .collect(),
            },
        }
    }
}

pub struct MappedArray {
    _rows: Vec<MappedRow>,
    _found: Vec<Vec<FdbKeyValue>>,
    entries: Vec<FdbMappedKeyValue>,
    continuation: Continuation,
}

pub struct RowArray {
    _rows: Vec<Row>,
    entries: Vec<FdbKeyValue>,
    continuation: Continuation,
}

pub struct KeyArray {
    _keys: Vec<Bytes>,
    entries: Vec<FdbKey>,
}

pub struct StringArray {
    _strings: Vec<CString>,
    entries: Vec<*const c_char>,
}

impl RowArray {
    pub fn complete(rows: Vec<Row>) -> Self {
        Self {
            entries: rows.iter().map(FdbKeyValue::from).collect(),
            _rows: rows,
            continuation: Continuation::Exhausted,
        }
    }

    pub fn entries(&self) -> &[FdbKeyValue] {
        &self.entries
    }
}

pub enum Value {
    Nothing,
    Boolean(bool),
    Int64(i64),
    Uint64(u64),
    Double(f64),
    Key(Bytes),
    Optional(Option<Bytes>),
    Rows(RowArray),
    Mapped(MappedArray),
    Cluster(FdbCluster),
    Database(FdbDatabase),
    Hub(Arc<Hub>),
    State(&'static CommonState),
    Keys(KeyArray),
    Strings(StringArray),
    Ranges(RangeArray),
    Summaries(SummaryArray),
    Granules(GranuleArray),
}

unsafe impl Send for Value {}

fn continuation(rest: Rest) -> Continuation {
    match rest {
        Rest::More => Continuation::More,
        Rest::Nothing => Continuation::Exhausted,
    }
}

impl From<Page> for Value {
    fn from(page: Page) -> Self {
        let rows = page.rows.to_vec();
        Self::Rows(RowArray {
            entries: rows.iter().map(FdbKeyValue::from).collect(),
            _rows: rows,
            continuation: continuation(page.rest),
        })
    }
}

impl From<MappedPage> for Value {
    fn from(page: MappedPage) -> Self {
        let rows: Vec<MappedRow> = page.sheaves.into_iter().map(MappedRow::from).collect();
        let found: Vec<Vec<FdbKeyValue>> = rows
            .iter()
            .map(|mapped| mapped.found.iter().map(FdbKeyValue::from).collect())
            .collect();
        Self::Mapped(MappedArray {
            entries: rows
                .iter()
                .zip(&found)
                .map(|(mapped, found)| FdbMappedKeyValue::new(mapped, found))
                .collect(),
            _rows: rows,
            _found: found,
            continuation: continuation(page.rest),
        })
    }
}

impl From<Vec<Bytes>> for Value {
    fn from(keys: Vec<Bytes>) -> Self {
        Self::Keys(KeyArray {
            entries: keys.iter().map(FdbKey::from).collect(),
            _keys: keys,
        })
    }
}

impl From<Vec<CString>> for Value {
    fn from(strings: Vec<CString>) -> Self {
        Self::Strings(StringArray {
            entries: strings.iter().map(|text| text.as_ptr()).collect(),
            _strings: strings,
        })
    }
}

#[derive(Clone, Copy)]
struct Callback {
    notify: Notify,
    parameter: *mut c_void,
}

unsafe impl Send for Callback {}

impl Callback {
    fn invoke(self, future: &FdbFuture) {
        let future = ptr::from_ref(future).cast_mut();
        unsafe { (self.notify)(future, self.parameter) }
    }
}

enum Status {
    Pending(Option<Callback>),
    Failed(ErrorCode),
    Holding { value: Value, borrows: usize },
}

impl From<Result<Value, ErrorCode>> for Status {
    fn from(outcome: Result<Value, ErrorCode>) -> Self {
        match outcome {
            Ok(value) => Self::Holding { value, borrows: 0 },
            Err(error) => Self::Failed(error),
        }
    }
}

pub struct FdbFuture {
    status: Mutex<Status>,
    settled: Condvar,
    task: Option<u64>,
}

struct Completer(Arc<FdbFuture>);

impl Drop for Completer {
    fn drop(&mut self) {
        self.0.settle(Err(ErrorCode::OPERATION_CANCELLED));
    }
}

pub unsafe fn owned(future: *mut FdbFuture) -> Arc<FdbFuture> {
    unsafe { Arc::from_raw(future) }
}

unsafe fn held(future: *mut FdbFuture) -> Arc<FdbFuture> {
    unsafe { Arc::increment_strong_count(future) };
    unsafe { owned(future) }
}

impl FdbFuture {
    fn new(status: Status, task: Option<u64>) -> Arc<Self> {
        Arc::new(Self {
            status: Mutex::new(status),
            settled: Condvar::new(),
            task,
        })
    }

    fn settle(&self, outcome: Result<Value, ErrorCode>) {
        let callback = {
            let mut status = lock(&self.status);
            match &mut *status {
                Status::Pending(callback) => {
                    let callback = callback.take();
                    *status = outcome.into();
                    self.settled.notify_all();
                    callback
                }
                Status::Holding { .. } | Status::Failed(_) => None,
            }
        };
        callback
            .into_iter()
            .for_each(|callback| callback.invoke(self));
    }

    fn cancel(&self) {
        self.settle(Err(ErrorCode::OPERATION_CANCELLED));
        if let Some(task) = self.task {
            post(move || {
                let task = TASKS.with_borrow_mut(|tasks| tasks.remove(&task));
                task.into_iter().for_each(TaskId::cancel);
            });
        }
    }

    fn is_ready(&self) -> bool {
        !matches!(*lock(&self.status), Status::Pending(_))
    }

    fn block(&self) -> Result<(), ErrorCode> {
        match (self.is_ready(), network::thread_role()) {
            (true, _) => Ok(()),
            (false, ThreadRole::Network) => Err(BLOCKED_FROM_NETWORK_THREAD),
            (false, ThreadRole::Application) => {
                let status = lock(&self.status);
                drop(
                    self.settled
                        .wait_while(status, |status| matches!(status, Status::Pending(_)))
                        .unwrap_or_else(PoisonError::into_inner),
                );
                Ok(())
            }
        }
    }

    fn error(&self) -> c_int {
        match &*lock(&self.status) {
            Status::Pending(_) => FUTURE_NOT_SET.0,
            Status::Failed(error) => error.0,
            Status::Holding { .. } => 0,
        }
    }

    pub fn inspect(&self, extract: impl FnOnce(&Value) -> Option<()>) -> c_int {
        match &mut *lock(&self.status) {
            Status::Pending(_) => FUTURE_NOT_SET.0,
            Status::Failed(error) => error.0,
            Status::Holding { value, borrows } => {
                *borrows += 1;
                extract(value).map_or(ErrorCode::CLIENT_INVALID_OPERATION.0, |_| 0)
            }
        }
    }

    pub fn outcome(&self) -> Result<(), ErrorCode> {
        self.block()?;
        match self.error() {
            0 => Ok(()),
            error => Err(ErrorCode(error)),
        }
    }

    fn release(&self) {
        let mut status = lock(&self.status);
        match &mut *status {
            Status::Holding { borrows: 1, .. } => {
                *status = Status::Failed(ErrorCode::FUTURE_RELEASED);
            }
            Status::Holding { borrows, .. } => *borrows = borrows.saturating_sub(1),
            Status::Pending(_) | Status::Failed(_) => (),
        }
    }

    fn subscribe(&self, callback: Callback) -> Result<(), ErrorCode> {
        let immediate = {
            let mut status = lock(&self.status);
            match &mut *status {
                Status::Pending(Some(_)) => Err(ErrorCode::CLIENT_INVALID_OPERATION),
                Status::Pending(slot) => {
                    *slot = Some(callback);
                    Ok(None)
                }
                Status::Holding { .. } | Status::Failed(_) => Ok(Some(callback)),
            }
        }?;
        immediate
            .into_iter()
            .for_each(|callback: Callback| callback.invoke(self));
        Ok(())
    }
}

fn follow(task: u64, operation: Operation<Value>, completer: Completer) {
    let future = completer.0.clone();
    let running = TaskId::spawn(operation, move |outcome| {
        TASKS.with_borrow_mut(|tasks| tasks.remove(&task));
        completer.0.settle(outcome.map_err(|fault| fault.code));
    });
    if !future.is_ready() {
        TASKS.with_borrow_mut(|tasks| tasks.insert(task, running));
    }
}

pub fn launch<T: 'static>(
    seat: &Remote<T>,
    operation: impl FnOnce(&T) -> Operation<Value> + Send + 'static,
) -> *mut FdbFuture {
    let task = issue();
    let future = FdbFuture::new(Status::Pending(None), Some(task));
    let completer = Completer(future.clone());
    seat.visit(move |seat| {
        if !completer.0.is_ready() {
            follow(task, operation(seat), completer);
        }
    });
    Arc::into_raw(future).cast_mut()
}

pub fn ready(outcome: Result<Value, ErrorCode>) -> *mut FdbFuture {
    Arc::into_raw(FdbFuture::new(outcome.into(), None)).cast_mut()
}

pub unsafe extern "C" fn fdb_future_cancel(future: *mut FdbFuture) {
    unsafe { held(future) }.cancel();
}

pub unsafe extern "C" fn fdb_future_release_memory(future: *mut FdbFuture) {
    unsafe { &*future }.release();
}

pub unsafe extern "C" fn fdb_future_destroy(future: *mut FdbFuture) {
    if !future.is_null() {
        unsafe { owned(future) }.cancel();
    }
}

pub unsafe extern "C" fn fdb_future_block_until_ready(future: *mut FdbFuture) -> c_int {
    crate::convert::status(unsafe { &*future }.block())
}

pub unsafe extern "C" fn fdb_future_is_ready(future: *mut FdbFuture) -> c_int {
    c_int::from(unsafe { &*future }.is_ready())
}

pub unsafe extern "C" fn fdb_future_set_callback(
    future: *mut FdbFuture,
    notify: Notify,
    parameter: *mut c_void,
) -> c_int {
    crate::convert::status(unsafe { held(future) }.subscribe(Callback { notify, parameter }))
}

pub unsafe extern "C" fn fdb_future_get_error(future: *mut FdbFuture) -> c_int {
    unsafe { &*future }.error()
}

pub unsafe extern "C" fn fdb_future_get_int64(future: *mut FdbFuture, out: *mut i64) -> c_int {
    unsafe { &*future }.inspect(|value| match value {
        Value::Int64(number) => {
            unsafe { *out = *number };
            Some(())
        }
        _ => None,
    })
}

pub unsafe extern "C" fn fdb_future_get_bool(future: *mut FdbFuture, out: *mut c_int) -> c_int {
    unsafe { &*future }.inspect(|value| match value {
        Value::Boolean(truth) => {
            unsafe { *out = c_int::from(*truth) };
            Some(())
        }
        _ => None,
    })
}

pub unsafe extern "C" fn fdb_future_get_keyrange_array(
    future: *mut FdbFuture,
    out_entries: *mut *const FdbKeyRange,
    out_count: *mut c_int,
) -> c_int {
    unsafe { &*future }.inspect(|value| match value {
        Value::Ranges(found) => {
            unsafe {
                *out_entries = found.entries.as_ptr();
                *out_count = found.entries.len() as c_int;
            }
            Some(())
        }
        _ => None,
    })
}

pub unsafe extern "C" fn fdb_future_get_granule_summary_array(
    future: *mut FdbFuture,
    out_entries: *mut *const FdbGranuleSummary,
    out_count: *mut c_int,
) -> c_int {
    unsafe { &*future }.inspect(|value| match value {
        Value::Summaries(found) => {
            unsafe {
                *out_entries = found.entries.as_ptr();
                *out_count = found.entries.len() as c_int;
            }
            Some(())
        }
        _ => None,
    })
}

pub unsafe extern "C" fn fdb_future_readbg_get_descriptions(
    future: *mut FdbFuture,
    out_entries: *mut *const FdbFileDescription,
    out_count: *mut c_int,
) -> c_int {
    unsafe { &*future }.inspect(|value| match value {
        Value::Granules(found) => {
            unsafe {
                *out_entries = found.entries.as_ptr();
                *out_count = found.entries.len() as c_int;
            }
            Some(())
        }
        _ => None,
    })
}

pub unsafe extern "C" fn fdb_future_get_shared_state(
    future: *mut FdbFuture,
    out: *mut *mut c_void,
) -> c_int {
    unsafe { &*future }.inspect(|value| match value {
        Value::State(state) => {
            unsafe { *out = ptr::from_ref(*state).cast_mut().cast() };
            Some(())
        }
        _ => None,
    })
}

pub unsafe extern "C" fn fdb_future_get_mappedkeyvalue_array(
    future: *mut FdbFuture,
    out_entries: *mut *const FdbMappedKeyValue,
    out_count: *mut c_int,
    out_more: *mut c_int,
) -> c_int {
    unsafe { &*future }.inspect(|value| match value {
        Value::Mapped(mapped) => {
            unsafe {
                *out_entries = mapped.entries.as_ptr();
                *out_count = mapped.entries.len() as c_int;
                *out_more = c_int::from(mapped.continuation == Continuation::More);
            }
            Some(())
        }
        _ => None,
    })
}

pub unsafe extern "C" fn fdb_future_get_uint64(future: *mut FdbFuture, out: *mut u64) -> c_int {
    unsafe { &*future }.inspect(|value| match value {
        Value::Uint64(number) => {
            unsafe { *out = *number };
            Some(())
        }
        _ => None,
    })
}

pub unsafe extern "C" fn fdb_future_get_double(future: *mut FdbFuture, out: *mut f64) -> c_int {
    unsafe { &*future }.inspect(|value| match value {
        Value::Double(number) => {
            unsafe { *out = *number };
            Some(())
        }
        _ => None,
    })
}

pub unsafe extern "C" fn fdb_future_get_key(
    future: *mut FdbFuture,
    out_key: *mut *const u8,
    out_length: *mut c_int,
) -> c_int {
    unsafe { &*future }.inspect(|value| match value {
        Value::Key(key) => {
            unsafe {
                *out_key = key.as_ptr();
                *out_length = key.len() as c_int;
            }
            Some(())
        }
        _ => None,
    })
}

pub unsafe extern "C" fn fdb_future_get_value(
    future: *mut FdbFuture,
    out_present: *mut c_int,
    out_value: *mut *const u8,
    out_length: *mut c_int,
) -> c_int {
    unsafe { &*future }.inspect(|value| {
        let found = match value {
            Value::Optional(found) => Some(found.as_ref()),
            Value::Key(key) => Some(Some(key)),
            _ => None,
        }?;
        unsafe {
            *out_present = c_int::from(found.is_some());
            *out_value = found.map_or(ptr::null(), |value| value.as_ptr());
            *out_length = found.map_or(0, |value| value.len() as c_int);
        }
        Some(())
    })
}

pub unsafe extern "C" fn fdb_future_get_keyvalue_array(
    future: *mut FdbFuture,
    out_entries: *mut *const FdbKeyValue,
    out_count: *mut c_int,
    out_more: *mut c_int,
) -> c_int {
    unsafe { &*future }.inspect(|value| match value {
        Value::Rows(rows) => {
            unsafe {
                *out_entries = rows.entries.as_ptr();
                *out_count = rows.entries.len() as c_int;
                *out_more = c_int::from(rows.continuation == Continuation::More);
            }
            Some(())
        }
        _ => None,
    })
}

pub unsafe extern "C" fn fdb_future_get_key_array(
    future: *mut FdbFuture,
    out_entries: *mut *const FdbKey,
    out_count: *mut c_int,
) -> c_int {
    unsafe { &*future }.inspect(|value| match value {
        Value::Keys(keys) => {
            unsafe {
                *out_entries = keys.entries.as_ptr();
                *out_count = keys.entries.len() as c_int;
            }
            Some(())
        }
        _ => None,
    })
}

pub unsafe extern "C" fn fdb_future_get_string_array(
    future: *mut FdbFuture,
    out_entries: *mut *const *const c_char,
    out_count: *mut c_int,
) -> c_int {
    unsafe { &*future }.inspect(|value| match value {
        Value::Strings(strings) => {
            unsafe {
                *out_entries = strings.entries.as_ptr();
                *out_count = strings.entries.len() as c_int;
            }
            Some(())
        }
        _ => None,
    })
}

#[cfg(test)]
mod tests {
    use std::{
        sync::mpsc::{Receiver, Sender, channel},
        thread,
    };

    use super::*;

    struct Meeting {
        destroyed: Receiver<()>,
        seen: Sender<c_int>,
    }

    unsafe extern "C" fn look_late(future: *mut FdbFuture, parameter: *mut c_void) {
        let meeting = unsafe { Box::from_raw(parameter.cast::<Meeting>()) };
        meeting.destroyed.recv().unwrap();
        let seen = unsafe { fdb_future_get_error(future) };
        meeting.seen.send(seen).unwrap();
    }

    #[test]
    fn a_callback_may_use_its_future_after_the_application_destroyed_it() {
        let (destroy, destroyed) = channel();
        let (seen, sight) = channel();
        let pending = FdbFuture::new(Status::Pending(None), None);
        let completer = Completer(pending.clone());
        let handle = Arc::into_raw(pending).cast_mut();
        let meeting = Box::into_raw(Box::new(Meeting { destroyed, seen }));
        let listening = unsafe { fdb_future_set_callback(handle, look_late, meeting.cast()) };
        assert_eq!(listening, 0);
        let failure = ErrorCode::NOT_COMMITTED;
        let settling = thread::spawn(move || completer.0.settle(Err(failure)));
        assert_eq!(unsafe { fdb_future_block_until_ready(handle) }, 0);
        unsafe { fdb_future_destroy(handle) };
        destroy.send(()).unwrap();
        assert_eq!(sight.recv(), Ok(failure.0));
        settling.join().unwrap();
    }
}
