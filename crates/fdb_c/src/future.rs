use std::{
    ffi::{CString, c_char, c_int, c_void},
    future::Future,
    ptr,
    sync::{Arc, Condvar, Mutex, PoisonError},
};

use bytes::Bytes;
use crustacean_client::{
    database::{Database, lock},
    mapped::{MappedPage, MappedRow},
    scan::Page,
};
use crustacean_core::{
    error::ErrorCode,
    protocol::{Continuation, Row},
};
use tokio::task::AbortHandle;

use crate::{
    cluster::FdbCluster,
    errors::{BLOCKED_FROM_NETWORK_THREAD, FUTURE_NOT_SET},
    network::{self, ThreadRole},
};

pub type Notify = unsafe extern "C" fn(*mut FdbFuture, *mut c_void);

#[repr(C, packed(4))]
#[derive(Clone, Copy)]
pub struct FdbKey {
    key: *const u8,
    key_length: c_int,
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

impl From<&Bytes> for FdbKeySelector {
    fn from(key: &Bytes) -> Self {
        Self {
            key: key.into(),
            or_equal: 0,
            offset: 1,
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

pub enum Value {
    Nothing,
    Int64(i64),
    Uint64(u64),
    Double(f64),
    Key(Bytes),
    Optional(Option<Bytes>),
    Rows(RowArray),
    Mapped(MappedArray),
    Cluster(FdbCluster),
    Database(Database),
    Keys(KeyArray),
    Strings(StringArray),
}

unsafe impl Send for Value {}

impl From<Page> for Value {
    fn from(page: Page) -> Self {
        Self::Rows(RowArray {
            entries: page.rows.iter().map(FdbKeyValue::from).collect(),
            _rows: page.rows,
            continuation: page.continuation,
        })
    }
}

impl From<MappedPage> for Value {
    fn from(page: MappedPage) -> Self {
        let found: Vec<Vec<FdbKeyValue>> = page
            .rows
            .iter()
            .map(|mapped| mapped.found.iter().map(FdbKeyValue::from).collect())
            .collect();
        Self::Mapped(MappedArray {
            entries: page
                .rows
                .iter()
                .zip(&found)
                .map(|(mapped, found)| FdbMappedKeyValue::new(mapped, found))
                .collect(),
            _rows: page.rows,
            _found: found,
            continuation: page.continuation,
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
    future: *mut FdbFuture,
    parameter: *mut c_void,
}

unsafe impl Send for Callback {}

impl Callback {
    fn invoke(self) {
        unsafe { (self.notify)(self.future, self.parameter) }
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

struct Shared {
    status: Mutex<Status>,
    settled: Condvar,
}

impl Shared {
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
        let _ = callback.map(Callback::invoke);
    }
}

struct Completer(Arc<Shared>);

impl Drop for Completer {
    fn drop(&mut self) {
        self.0.settle(Err(ErrorCode::OPERATION_CANCELLED));
    }
}

pub struct FdbFuture {
    shared: Arc<Shared>,
    task: Option<AbortHandle>,
}

impl FdbFuture {
    fn cancel(&self) {
        self.shared.settle(Err(ErrorCode::OPERATION_CANCELLED));
        let _ = self.task.as_ref().map(AbortHandle::abort);
    }

    fn is_ready(&self) -> bool {
        !matches!(*lock(&self.shared.status), Status::Pending(_))
    }

    fn block(&self) -> Result<(), ErrorCode> {
        match (self.is_ready(), network::thread_role()) {
            (true, _) => Ok(()),
            (false, ThreadRole::Network) => Err(BLOCKED_FROM_NETWORK_THREAD),
            (false, ThreadRole::Application) => {
                let status = lock(&self.shared.status);
                drop(
                    self.shared
                        .settled
                        .wait_while(status, |status| matches!(status, Status::Pending(_)))
                        .unwrap_or_else(PoisonError::into_inner),
                );
                Ok(())
            }
        }
    }

    fn error(&self) -> c_int {
        match &*lock(&self.shared.status) {
            Status::Pending(_) => FUTURE_NOT_SET.0,
            Status::Failed(error) => error.0,
            Status::Holding { .. } => 0,
        }
    }

    pub fn inspect(&self, extract: impl FnOnce(&Value) -> Option<()>) -> c_int {
        match &mut *lock(&self.shared.status) {
            Status::Pending(_) => FUTURE_NOT_SET.0,
            Status::Failed(error) => error.0,
            Status::Holding { value, borrows } => {
                *borrows += 1;
                extract(value).map_or(ErrorCode::CLIENT_INVALID_OPERATION.0, |_| 0)
            }
        }
    }

    fn release(&self) {
        let mut status = lock(&self.shared.status);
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
            let mut status = lock(&self.shared.status);
            match &mut *status {
                Status::Pending(Some(_)) => Err(ErrorCode::CLIENT_INVALID_OPERATION),
                Status::Pending(slot) => {
                    *slot = Some(callback);
                    Ok(None)
                }
                Status::Holding { .. } | Status::Failed(_) => Ok(Some(callback)),
            }
        }?;
        let _ = immediate.map(Callback::invoke);
        Ok(())
    }
}

pub fn launch(
    operation: impl Future<Output = Result<Value, ErrorCode>> + Send + 'static,
) -> *mut FdbFuture {
    let shared = Arc::new(Shared {
        status: Mutex::new(Status::Pending(None)),
        settled: Condvar::new(),
    });
    let completer = Completer(shared.clone());
    let task = network::handle()
        .map(|handle| {
            handle
                .spawn(async move { completer.0.settle(operation.await) })
                .abort_handle()
        })
        .ok();
    Box::into_raw(Box::new(FdbFuture { shared, task }))
}

pub fn ready(outcome: Result<Value, ErrorCode>) -> *mut FdbFuture {
    Box::into_raw(Box::new(FdbFuture {
        shared: Arc::new(Shared {
            status: Mutex::new(outcome.into()),
            settled: Condvar::new(),
        }),
        task: None,
    }))
}

pub unsafe extern "C" fn fdb_future_cancel(future: *mut FdbFuture) {
    unsafe { &*future }.cancel();
}

pub unsafe extern "C" fn fdb_future_release_memory(future: *mut FdbFuture) {
    unsafe { &*future }.release();
}

pub unsafe extern "C" fn fdb_future_destroy(future: *mut FdbFuture) {
    match future.is_null() {
        true => (),
        false => {
            let future = unsafe { Box::from_raw(future) };
            future.cancel();
        }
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
    crate::convert::status(unsafe { &*future }.subscribe(Callback {
        notify,
        future,
        parameter,
    }))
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

pub unsafe extern "C" fn fdb_future_get_version(future: *mut FdbFuture, out: *mut i64) -> c_int {
    unsafe { fdb_future_get_int64(future, out) }
}

pub unsafe extern "C" fn fdb_future_get_bool(future: *mut FdbFuture, _: *mut c_int) -> c_int {
    unsafe { &*future }.inspect(|_| None)
}

pub unsafe extern "C" fn fdb_future_get_keyrange_array(
    future: *mut FdbFuture,
    _: *mut *const c_void,
    _: *mut c_int,
) -> c_int {
    unsafe { &*future }.inspect(|_| None)
}

pub unsafe extern "C" fn fdb_future_get_granule_summary_array(
    future: *mut FdbFuture,
    _: *mut *const c_void,
    _: *mut c_int,
) -> c_int {
    unsafe { &*future }.inspect(|_| None)
}

pub unsafe extern "C" fn fdb_future_readbg_get_descriptions(
    future: *mut FdbFuture,
    _: *mut *mut c_void,
    _: *mut c_int,
) -> c_int {
    unsafe { &*future }.inspect(|_| None)
}

pub unsafe extern "C" fn fdb_future_get_shared_state(
    future: *mut FdbFuture,
    _: *mut *mut c_void,
) -> c_int {
    unsafe { &*future }.inspect(|_| None)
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
