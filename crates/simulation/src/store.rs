use std::{ffi::c_void, rc::Rc};

use crustacean_exported::exported;
use crustacean_runtime::{host::Operation, promise::Promised};
use crustacean_storage::{
    batch::Journaling,
    journal::Journal,
    location::Location,
    log::Log,
    memory::{LogEnding, MemoryStore, Settings},
    snapshot::{Compression, Replacement},
    table::{Change, Extent, Limits, Order},
    vault::{Envelope, Vault},
};

use crate::{
    flow::{RawCompletion, RawOperation, Text, fetched, finished},
    host::FlowHost,
    memory::{Items, Span},
    priorities,
    queue::{Queue, shared},
};

pub type Store = MemoryStore<FlowHost>;

unsafe extern "C-unwind" {
    fn crustacean_log_read_next(log: *mut c_void, bytes: i32) -> *mut RawOperation;
    fn crustacean_log_next_read(log: *mut c_void) -> i64;
    fn crustacean_log_push(log: *mut c_void, contents: Items<u8>) -> i64;
    fn crustacean_log_pop(log: *mut c_void, to: i64);
    fn crustacean_log_commit(log: *mut c_void) -> *mut RawOperation;
    fn crustacean_log_commit_overhead(log: *mut c_void) -> i32;
    fn crustacean_vault_refresh(vault: *mut c_void) -> *mut RawOperation;
    fn crustacean_vault_seal(
        vault: *mut c_void,
        plain: Items<u8>,
        header_bytes: *mut usize,
    ) -> *mut c_void;
    fn crustacean_vault_open(
        vault: *mut c_void,
        header: Items<u8>,
        contents: Items<u8>,
    ) -> *mut RawOperation;
}

struct FlowLog {
    log: *mut c_void,
    host: FlowHost,
}

impl Log for FlowLog {
    fn read_next(self: Rc<Self>, bytes: usize) -> Operation<Vec<u8>> {
        fetched(unsafe { crustacean_log_read_next(self.log, bytes as i32) })
    }

    fn next_read(&self) -> Location {
        Location(unsafe { crustacean_log_next_read(self.log) })
    }

    fn push(&self, contents: &[u8]) -> Location {
        Location(unsafe { crustacean_log_push(self.log, Items::from(contents)) })
    }

    fn pop(&self, to: Location) {
        unsafe { crustacean_log_pop(self.log, to.0) };
    }

    fn commit(self: Rc<Self>) -> Promised<()> {
        Promised::launch(
            &self.host,
            finished(unsafe { crustacean_log_commit(self.log) }),
        )
    }

    fn commit_overhead(&self) -> usize {
        unsafe { crustacean_log_commit_overhead(self.log) as usize }
    }
}

struct FlowVault(*mut c_void);

impl Vault for FlowVault {
    fn refresh(&self) -> Operation<()> {
        finished(unsafe { crustacean_vault_refresh(self.0) })
    }

    fn seal(&self, plain: &[u8]) -> Envelope {
        let mut header_bytes = 0;
        let sealed = Text::received(unsafe {
            crustacean_vault_seal(self.0, Items::from(plain), &mut header_bytes)
        });
        let mut header = sealed.to_vec();
        let contents = header.split_off(header_bytes);
        Envelope { header, contents }
    }

    fn open(&self, header: &[u8], contents: &[u8]) -> Operation<Vec<u8>> {
        fetched(unsafe {
            crustacean_vault_open(self.0, Items::from(header), Items::from(contents))
        })
    }
}

#[repr(C)]
pub struct Options {
    id: [u64; 2],
    memory_limit: i64,
    replacement_bytes: i64,
    refresh_interval: f64,
    log: *mut c_void,
    queue: *const Queue,
    vault: *mut c_void,
    disable_snapshot: i32,
    replace_content: i32,
    exact_recovery: i32,
    compress_keys: i32,
}

impl Options {
    fn settings(&self) -> Settings {
        Settings {
            memory_limit: self.memory_limit,
            replacement_bytes: self.replacement_bytes,
            refresh_interval: self.refresh_interval,
            journaling: match self.disable_snapshot {
                0 => Journaling::On,
                _ => Journaling::Off,
            },
            replacement: match self.replace_content {
                0 => Replacement::Settled,
                _ => Replacement::Underway,
            },
            ending: match self.exact_recovery {
                0 => LogEnding::Ragged,
                _ => LogEnding::Exact,
            },
            compression: match self.compress_keys {
                0 => Compression::WholeKeys,
                _ => Compression::Deltas,
            },
        }
    }

    unsafe fn journal(&self, host: &FlowHost) -> Journal {
        let log: Rc<dyn Log> = match self.queue.is_null() {
            false => unsafe { shared::<Queue>(self.queue) },
            true => Rc::new(FlowLog {
                log: self.log,
                host: host.clone(),
            }),
        };
        let vault =
            (!self.vault.is_null()).then(|| -> Rc<dyn Vault> { Rc::new(FlowVault(self.vault)) });
        Journal::new(log, vault)
    }
}

#[repr(C)]
pub struct Visitor {
    context: *mut c_void,
    visit: extern "C-unwind" fn(*mut c_void, Items<u8>, Items<u8>),
}

#[repr(C)]
pub struct RawUsage {
    available: i64,
    uncommitted: i64,
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_store_open(options: Options) -> *const Store {
    priorities::settle();
    let host = FlowHost { id: options.id };
    let journal = unsafe { options.journal(&host) };
    Rc::into_raw(MemoryStore::open(host, journal, options.settings()))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_store_close(store: *const Store) {
    unsafe { Rc::from_raw(store) }.close();
}

#[exported]
pub extern "C-unwind" fn crustacean_store_ready(store: &Store) -> i32 {
    let recovered = matches!(store.recovered().outcome(), Some(Ok(())));
    i32::from(recovered)
}

#[exported]
pub extern "C-unwind" fn crustacean_store_recovered(
    store: &Store,
    completion: RawCompletion,
) -> u64 {
    completion.run(store.recovered())
}

#[exported]
pub extern "C-unwind" fn crustacean_store_usage(store: &Store) -> RawUsage {
    let usage = store.usage();
    RawUsage {
        available: usage.available,
        uncommitted: usage.uncommitted,
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_store_set(
    store: &Store,
    key: Items<u8>,
    value: Items<u8>,
) {
    let (key, value) = unsafe { (key.to_bytes(), value.to_bytes()) };
    store.change(Change::Set { key, value });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_store_clear(store: &Store, span: Span) {
    store.change(Change::Clear(unsafe { span.to_range() }));
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_store_commit(
    store: *const Store,
    completion: RawCompletion,
) -> u64 {
    completion.run(unsafe { shared(store) }.commit())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_store_get(
    store: &Store,
    key: Items<u8>,
    visitor: Visitor,
) {
    if let Some(value) = store.get(unsafe { key.as_slice() }) {
        (visitor.visit)(visitor.context, key, Items::from(value.as_ref()));
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_store_scan(
    store: &Store,
    span: Span,
    rows: i32,
    bytes: i32,
    visitor: Visitor,
) -> i32 {
    let order = match rows < 0 {
        true => Order::Descending,
        false => Order::Ascending,
    };
    let limits = Limits {
        rows: rows.unsigned_abs() as usize,
        bytes: i64::from(bytes),
    };
    let scan = store.scan(&unsafe { span.to_range() }, limits, order);
    scan.rows.iter().for_each(|row| {
        (visitor.visit)(
            visitor.context,
            Items::from(row.key.as_ref()),
            Items::from(row.value.as_ref()),
        );
    });
    match scan.extent {
        Extent::Exhausted => 0,
        Extent::Limited => 1,
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_store_resync(store: &Store) {
    store.resync();
}

#[exported]
pub extern "C-unwind" fn crustacean_store_enable_snapshot(store: &Store) {
    store.start_journaling();
}
