use std::{
    ffi::{CStr, c_char, c_void},
    ptr::NonNull,
};

use bytes::Bytes;
use crustacean_core::{key::KeyRange, selector::KeySelector, version::Version};
use crustacean_exported::exported;
use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_storage::table::Extent;
use crustacean_storage_server::{
    cache::queries::{
        Allowance, KeyQuery, Page, Query, RangeQuery, SearchBytes, Searching, Selection, Tenure,
        ValueQuery, serve_key, serve_range, serve_value,
    },
    clock::{Clock, Pace, Place},
    window::Window,
};

use crate::{
    flow::{Outcome, RawCompletion, RawOperation, finished},
    host::FlowHost,
    memory::{Items, Span},
    storage_feeds::failed,
    storage_reads::RawSelector,
};

#[repr(C)]
pub struct RawQuery {
    _opaque: [u8; 0],
}

#[repr(C)]
struct RawCacheClock {
    newest: i64,
    oldest: i64,
    patience: f64,
    behind: u32,
}

#[repr(C)]
struct RawSearchBytes {
    usual: i32,
    least: i32,
}

#[repr(C)]
struct RawPair {
    key: Items<u8>,
    value: Items<u8>,
}

unsafe extern "C-unwind" {
    fn crustacean_cache_query_drop(query: *mut RawQuery);
    fn crustacean_cache_query_clock(query: *mut RawQuery) -> RawCacheClock;
    fn crustacean_cache_query_reaching(query: *mut RawQuery, version: i64) -> *mut RawOperation;
    fn crustacean_cache_query_window(query: *mut RawQuery) -> *const c_void;
    fn crustacean_cache_query_read_version(query: *mut RawQuery) -> i64;
    fn crustacean_cache_query_open(query: *mut RawQuery);
    fn crustacean_cache_query_turn(query: *mut RawQuery) -> *mut RawOperation;
    fn crustacean_cache_query_mark(query: *mut RawQuery, stage: *const c_char);
    fn crustacean_cache_query_tally(query: *mut RawQuery, rows: usize, bytes: i64);
    fn crustacean_cache_query_refuse(query: *mut RawQuery, fault: Outcome) -> Outcome;
    fn crustacean_cache_query_close(query: *mut RawQuery);
    fn crustacean_cache_query_tenure(query: *mut RawQuery) -> u32;
    fn crustacean_cache_query_answer_value(query: *mut RawQuery, value: *const Items<u8>);
    fn crustacean_cache_query_search_bytes(query: *mut RawQuery) -> RawSearchBytes;
    fn crustacean_cache_query_cached_around(query: *mut RawQuery, range: *mut Span) -> Outcome;
    fn crustacean_cache_query_answer_key(query: *mut RawQuery, key: Items<u8>, offset: i32);
    fn crustacean_cache_query_report_failure(query: *mut RawQuery, fault: Outcome);
    fn crustacean_cache_query_answer_page(
        query: *mut RawQuery,
        rows: Items<RawPair>,
        more: u32,
        version: i64,
    );
}

struct FlowQuery {
    query: NonNull<RawQuery>,
    host: FlowHost,
}

impl FlowQuery {
    unsafe fn new(query: NonNull<RawQuery>, server: *const [u64; 2]) -> Self {
        Self {
            query,
            host: FlowHost {
                id: unsafe { *server },
            },
        }
    }

    fn raw(&self) -> *mut RawQuery {
        self.query.as_ptr()
    }

    fn clock(&self) -> RawCacheClock {
        unsafe { crustacean_cache_query_clock(self.raw()) }
    }
}

impl Drop for FlowQuery {
    fn drop(&mut self) {
        unsafe { crustacean_cache_query_drop(self.raw()) };
    }
}

impl Clock for FlowQuery {
    type Host = FlowHost;
    type Span = ();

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
        finished(unsafe { crustacean_cache_query_reaching(self.raw(), version.0) })
    }

    fn span(&self, _: Place, _: Option<&()>) {}

    fn lateness(&self) -> &'static CStr {
        c"CacheServerFutureVersion1000x"
    }
}

impl Query for FlowQuery {
    fn window(&self) -> &Window {
        unsafe { &*crustacean_cache_query_window(self.raw()).cast() }
    }

    fn read_version(&self) -> Version {
        Version(unsafe { crustacean_cache_query_read_version(self.raw()) })
    }

    fn open(&self) {
        unsafe { crustacean_cache_query_open(self.raw()) };
    }

    fn turn(&self) -> Operation<()> {
        finished(unsafe { crustacean_cache_query_turn(self.raw()) })
    }

    fn mark(&self, stage: &'static CStr) {
        unsafe { crustacean_cache_query_mark(self.raw(), stage.as_ptr()) };
    }

    fn tally(&self, rows: usize, bytes: i64) {
        unsafe { crustacean_cache_query_tally(self.raw(), rows, bytes) };
    }

    fn refuse(&self, fault: Fault) -> Result<(), Fault> {
        unsafe { crustacean_cache_query_refuse(self.raw(), failed(&fault)) }.finished()
    }

    fn close(&self) {
        unsafe { crustacean_cache_query_close(self.raw()) };
    }
}

impl ValueQuery for FlowQuery {
    fn tenure(&self, _: &Bytes) -> Tenure {
        match unsafe { crustacean_cache_query_tenure(self.raw()) } {
            0 => Tenure::Unassigned,
            1 => Tenure::Arriving,
            _ => Tenure::Readable,
        }
    }

    fn answer(&self, value: Option<&Bytes>) {
        let value = value.map(|value| Items::from(value.as_ref()));
        let value = value.as_ref().map_or(std::ptr::null(), std::ptr::from_ref);
        unsafe { crustacean_cache_query_answer_value(self.raw(), value) };
    }
}

impl Searching for FlowQuery {
    fn search_bytes(&self) -> SearchBytes {
        let RawSearchBytes { usual, least } =
            unsafe { crustacean_cache_query_search_bytes(self.raw()) };
        SearchBytes { usual, least }
    }

    fn cached_around(&self, _: &KeySelector) -> Result<KeyRange, Fault> {
        let mut span = Span::from(&KeyRange::everything());
        unsafe { crustacean_cache_query_cached_around(self.raw(), &mut span) }.finished()?;
        let (begin, end) = unsafe { span.as_slices() };
        let [begin, end] = [begin, end].map(Bytes::copy_from_slice);
        KeyRange::new(begin, end).map_err(Fault::genuine)
    }
}

impl KeyQuery for FlowQuery {
    fn answer(&self, key: &Bytes, offset: i32) {
        unsafe { crustacean_cache_query_answer_key(self.raw(), Items::from(key.as_ref()), offset) };
    }
}

impl RangeQuery for FlowQuery {
    fn report_failure(&self, fault: &Fault) {
        unsafe { crustacean_cache_query_report_failure(self.raw(), failed(fault)) };
    }

    fn answer(&self, page: &Page, version: Version) {
        let rows: Vec<RawPair> = page
            .rows
            .iter()
            .map(|row| RawPair {
                key: Items::from(row.key.as_ref()),
                value: Items::from(row.value.as_ref()),
            })
            .collect();
        let more = u32::from(page.extent == Extent::Limited);
        unsafe {
            crustacean_cache_query_answer_page(
                self.raw(),
                Items::from(rows.as_slice()),
                more,
                version.0,
            )
        };
    }

    fn answer_empty(&self, version: Version) {
        unsafe {
            crustacean_cache_query_answer_page(self.raw(), Items::from(&[][..]), 2, version.0)
        };
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_cache_query_run_value(
    query: NonNull<RawQuery>,
    server: *const [u64; 2],
    key: Items<u8>,
    completion: RawCompletion,
) -> u64 {
    let query = unsafe { FlowQuery::new(query, server) };
    completion.run::<()>(serve_value(query, unsafe { key.to_bytes() }))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_cache_query_run_key(
    query: NonNull<RawQuery>,
    server: *const [u64; 2],
    selector: RawSelector,
    completion: RawCompletion,
) -> u64 {
    let query = unsafe { FlowQuery::new(query, server) };
    completion.run::<()>(serve_key(query, unsafe { selector.to_selector() }))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_cache_query_run_range(
    query: NonNull<RawQuery>,
    server: *const [u64; 2],
    begin: RawSelector,
    end: RawSelector,
    rows: i32,
    bytes: i32,
    completion: RawCompletion,
) -> u64 {
    let query = unsafe { FlowQuery::new(query, server) };
    let [begin, end] = [begin, end].map(|selector| unsafe { selector.to_selector() });
    completion.run::<()>(serve_range(
        query,
        Selection {
            begin,
            end,
            allowance: Allowance { rows, bytes },
        },
    ))
}
