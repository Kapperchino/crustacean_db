use std::{cell::RefCell, ffi::c_void, ops::Range, ptr::NonNull, rc::Rc};

use crustacean_core::{key::KeyRange, version::Version};
use crustacean_exported::exported;
use crustacean_runtime::{event::Severity, host::Operation};
use crustacean_storage_server::moving_updates::{
    Batch, Horizon, Keeping, Loaded, Page, UpdateStore, Updates, deliver, load, spill_over,
    start_loading,
};
use futures::FutureExt;

use crate::{
    flow::{Outcome, RawCompletion, RawOperation, finished},
    host::FlowHost,
    memory::{Collector, Span, collected},
};

#[repr(C)]
pub struct RawMoving {
    _opaque: [u8; 0],
}

#[repr(C)]
pub struct RawUpdate {
    _opaque: [u8; 0],
}

#[repr(C)]
struct RawPage {
    version: i64,
    payload: usize,
    mutations: usize,
    contents: NonNull<RawUpdate>,
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct RawHorizon {
    latest: i64,
    durable: i64,
}

unsafe extern "C-unwind" {
    fn crustacean_moving_update_open(version: i64) -> NonNull<RawUpdate>;
    fn crustacean_moving_update_close(update: *mut RawUpdate);
    fn crustacean_moving_updates_severity() -> i32;
    fn crustacean_moving_updates_keys(store: *mut RawMoving, begin: i64, end: i64) -> Span;
    fn crustacean_moving_updates_read(store: *mut RawMoving, keys: Span) -> *mut RawOperation;
    fn crustacean_moving_updates_loaded(
        store: *mut RawMoving,
        pages: Collector<RawPage>,
    ) -> Outcome;
    fn crustacean_moving_updates_run(
        store: *mut RawMoving,
        updates: *const c_void,
        begin: i64,
        end: i64,
    );
}

pub struct OwnedUpdate(NonNull<RawUpdate>);

impl Drop for OwnedUpdate {
    fn drop(&mut self) {
        unsafe { crustacean_moving_update_close(self.0.as_ptr()) };
    }
}

type SharedUpdate = Rc<OwnedUpdate>;

impl From<RawPage> for Page<SharedUpdate> {
    fn from(raw: RawPage) -> Self {
        Self {
            version: Version(raw.version),
            payload: raw.payload,
            mutations: raw.mutations,
            contents: Rc::new(OwnedUpdate(raw.contents)),
        }
    }
}

pub struct MovingUpdates {
    store: NonNull<RawMoving>,
    host: FlowHost,
    updates: RefCell<Updates<SharedUpdate>>,
}

impl UpdateStore for MovingUpdates {
    type Host = FlowHost;
    type Contents = SharedUpdate;

    fn host(&self) -> &FlowHost {
        &self.host
    }
    fn updates(&self) -> &RefCell<Updates<SharedUpdate>> {
        &self.updates
    }
    fn severity(&self) -> Severity {
        Severity::from(unsafe { crustacean_moving_updates_severity() })
    }
    fn keys(&self, versions: &Range<Version>) -> KeyRange {
        let Range { start, end } = versions;
        let keys = unsafe { crustacean_moving_updates_keys(self.store.as_ptr(), start.0, end.0) };
        unsafe { keys.to_range() }
    }
    fn read(&self, keys: &KeyRange) -> Operation<Loaded<SharedUpdate>> {
        let store = self.store.as_ptr();
        let found = finished(unsafe { crustacean_moving_updates_read(store, Span::from(keys)) });
        async move {
            found.await?;
            let mut outcome = Outcome::NONE;
            let pages = collected(|pages| {
                outcome = unsafe { crustacean_moving_updates_loaded(store, pages) };
            });
            outcome.result().map(|is_last| Loaded {
                pages,
                batch: match is_last {
                    0 => Batch::Partial,
                    _ => Batch::Last,
                },
            })
        }
        .boxed_local()
    }
    fn start(&self, versions: Range<Version>) {
        let Range { start, end } = versions;
        let store = self.store.as_ptr();
        unsafe { crustacean_moving_updates_run(store, (&raw const *self).cast(), start.0, end.0) };
    }
}

fn shown(contents: &SharedUpdate) -> *const RawUpdate {
    contents.0.as_ptr()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_moving_updates_create(
    store: NonNull<RawMoving>,
    shard: *const [u64; 2],
    delivered: i64,
    spilled: u32,
) -> *mut MovingUpdates {
    let keeping = match spilled {
        0 => Keeping::InMemory,
        _ => Keeping::Spilled,
    };
    Box::into_raw(Box::new(MovingUpdates {
        store,
        host: FlowHost {
            id: unsafe { *shard },
        },
        updates: RefCell::new(Updates::since(Version(delivered), keeping)),
    }))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_moving_updates_destroy(moving: *mut MovingUpdates) {
    drop(unsafe { Box::from_raw(moving) });
}

#[exported]
pub extern "C-unwind" fn crustacean_moving_updates_abandon(moving: &MovingUpdates) {
    moving.updates.borrow_mut().abandon();
}

#[exported]
pub extern "C-unwind" fn crustacean_moving_updates_has_next(moving: &MovingUpdates) -> u32 {
    u32::from(moving.updates.borrow().has_next())
}

#[exported]
pub extern "C-unwind" fn crustacean_moving_updates_recent(
    moving: &MovingUpdates,
    found: Collector<*const RawUpdate>,
) {
    found.extend(moving.updates.borrow().recent().map(shown));
}

#[exported]
pub extern "C-unwind" fn crustacean_moving_updates_admit(
    moving: &MovingUpdates,
    version: i64,
) -> *const RawUpdate {
    let open = || {
        Rc::new(OwnedUpdate(unsafe {
            crustacean_moving_update_open(version)
        }))
    };
    let mut updates = moving.updates.borrow_mut();
    updates
        .admit(Version(version), open)
        .map_or(std::ptr::null(), shown)
}

#[exported]
pub extern "C-unwind" fn crustacean_moving_updates_grow(moving: &MovingUpdates, payload: usize) {
    moving.updates.borrow_mut().grow(payload);
}

#[exported]
pub extern "C-unwind" fn crustacean_moving_updates_spill(
    moving: &MovingUpdates,
    limit: usize,
    durable: i64,
) {
    spill_over(moving, limit, Version(durable));
}

#[exported]
pub extern "C-unwind" fn crustacean_moving_updates_next(
    moving: &MovingUpdates,
    limit: usize,
    horizon: RawHorizon,
    found: Collector<*const RawUpdate>,
) -> Outcome {
    let horizon = Horizon {
        latest: Version(horizon.latest),
        durable: Version(horizon.durable),
    };
    Outcome::from(
        deliver(moving, limit, horizon).map(|contents| found.extend(contents.iter().map(shown))),
    )
}

#[exported]
pub extern "C-unwind" fn crustacean_moving_updates_start(
    moving: &MovingUpdates,
    begin: i64,
    end: i64,
) {
    start_loading(moving, Version(begin)..Version(end));
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_moving_updates_load(
    moving: *const MovingUpdates,
    begin: i64,
    end: i64,
    completion: RawCompletion,
) -> u64 {
    let moving = unsafe { &*moving };
    completion.run::<()>(load(moving, Version(begin)..Version(end)))
}
