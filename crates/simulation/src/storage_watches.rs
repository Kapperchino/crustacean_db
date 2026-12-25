use std::{
    ffi::{CStr, c_char},
    ptr::{NonNull, null_mut},
};

use bytes::Bytes;
use crustacean_core::version::Version;
use crustacean_exported::exported;
use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_storage_server::watches::{
    Arrival, Claim, Desk, Gate, Registry, Signal, Subject, Traffic, Waiter, Watcher, arrive, guard,
    serve, wait, watch,
};
use futures::{FutureExt, TryFutureExt};

use crate::{
    flow::{Outcome, RawCompletion, RawOperation, finished, started},
    host::FlowHost,
    memory::Items,
};

#[repr(C)]
struct RawClaim {
    tenant: i64,
    key: Items<u8>,
    value: RawFound,
    version: i64,
}

#[repr(C)]
struct RawFound {
    value: Items<u8>,
    has_value: u32,
}

impl RawFound {
    unsafe fn to_value(&self) -> Option<Bytes> {
        (self.has_value != 0).then(|| unsafe { self.value.to_bytes() })
    }
}

unsafe fn subject(tenant: i64, key: &Items<u8>) -> Subject {
    Subject {
        tenant,
        key: unsafe { key.to_bytes() },
    }
}

#[repr(C)]
struct RawSignal {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_storage_watch_signal_is_settled(signal: *mut RawSignal) -> u32;
    fn crustacean_storage_watch_signal_fire(signal: *mut RawSignal, version: i64);
    fn crustacean_storage_watch_signal_cancel(signal: *mut RawSignal);
    fn crustacean_storage_watch_signal_drop(signal: *mut RawSignal);
}

pub struct FlowSignal(NonNull<RawSignal>);

impl Drop for FlowSignal {
    fn drop(&mut self) {
        unsafe { crustacean_storage_watch_signal_drop(self.0.as_ptr()) };
    }
}

impl Signal for FlowSignal {
    fn is_settled(&self) -> bool {
        unsafe { crustacean_storage_watch_signal_is_settled(self.0.as_ptr()) != 0 }
    }

    fn fire(&self, version: Version) {
        unsafe { crustacean_storage_watch_signal_fire(self.0.as_ptr(), version.0) };
    }

    fn cancel(&self) {
        unsafe { crustacean_storage_watch_signal_cancel(self.0.as_ptr()) };
    }
}

pub type WatchBook = Registry<FlowSignal>;

#[exported]
pub extern "C-unwind" fn crustacean_storage_watch_book_open() -> *mut WatchBook {
    Box::into_raw(Box::default())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_storage_watch_book_close(book: *mut WatchBook) {
    drop(unsafe { Box::from_raw(book) });
}

#[repr(C)]
pub struct RawWatcher {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_storage_watcher_drop(source: *mut RawWatcher);
    fn crustacean_storage_watcher_mark(source: *mut RawWatcher, stage: *const c_char);
    fn crustacean_storage_watcher_admitted(
        source: *mut RawWatcher,
        version: i64,
    ) -> *mut RawOperation;
    fn crustacean_storage_watcher_written(source: *mut RawWatcher) -> i64;
    fn crustacean_storage_watcher_listen(source: *mut RawWatcher);
    fn crustacean_storage_watcher_check_tenant(source: *mut RawWatcher) -> Outcome;
    fn crustacean_storage_watcher_latest(source: *mut RawWatcher) -> i64;
    fn crustacean_storage_watcher_look(source: *mut RawWatcher, latest: i64) -> *mut RawOperation;
    fn crustacean_storage_watcher_examine(source: *mut RawWatcher) -> Outcome;
    fn crustacean_storage_watcher_report(source: *mut RawWatcher, latest: i64);
    fn crustacean_storage_watcher_found(source: *mut RawWatcher) -> RawFound;
    fn crustacean_storage_watcher_has_room(source: *mut RawWatcher) -> u32;
    fn crustacean_storage_watcher_occupy(source: *mut RawWatcher, bytes: i64);
    fn crustacean_storage_watcher_listen_for_version(source: *mut RawWatcher, version: i64);
    fn crustacean_storage_watcher_listen_briefly(source: *mut RawWatcher);
    fn crustacean_storage_watcher_changed(source: *mut RawWatcher) -> *mut RawOperation;
    fn crustacean_storage_watcher_reaching(
        source: *mut RawWatcher,
        version: i64,
    ) -> *mut RawOperation;
}

struct FlowWatcher {
    source: NonNull<RawWatcher>,
    host: FlowHost,
    book: NonNull<WatchBook>,
    subject: Subject,
}

impl FlowWatcher {
    fn raw(&self) -> *mut RawWatcher {
        self.source.as_ptr()
    }
}

impl Drop for FlowWatcher {
    fn drop(&mut self) {
        unsafe { crustacean_storage_watcher_drop(self.raw()) };
    }
}

impl Watcher for FlowWatcher {
    type Host = FlowHost;
    type Signal = FlowSignal;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn registry(&self) -> &WatchBook {
        unsafe { self.book.as_ref() }
    }

    fn subject(&self) -> &Subject {
        &self.subject
    }

    fn mark(&self, stage: &'static CStr) {
        unsafe { crustacean_storage_watcher_mark(self.raw(), stage.as_ptr()) };
    }

    fn admitted(&self, version: Version) -> Operation<()> {
        finished(unsafe { crustacean_storage_watcher_admitted(self.raw(), version.0) })
    }

    fn written(&self) -> Version {
        Version(unsafe { crustacean_storage_watcher_written(self.raw()) })
    }

    fn listen(&self) {
        unsafe { crustacean_storage_watcher_listen(self.raw()) };
    }

    fn check_tenant(&self) -> Result<(), Fault> {
        unsafe { crustacean_storage_watcher_check_tenant(self.raw()) }.finished()
    }

    fn latest(&self) -> Version {
        Version(unsafe { crustacean_storage_watcher_latest(self.raw()) })
    }

    fn look(&self, latest: Version) -> Operation<()> {
        finished(unsafe { crustacean_storage_watcher_look(self.raw(), latest.0) })
    }

    fn examine(&self) -> Result<(), Fault> {
        unsafe { crustacean_storage_watcher_examine(self.raw()) }.finished()
    }

    fn report(&self, latest: Version) {
        unsafe { crustacean_storage_watcher_report(self.raw(), latest.0) };
    }

    fn found(&self) -> Option<Bytes> {
        let found = unsafe { crustacean_storage_watcher_found(self.raw()) };
        unsafe { found.to_value() }
    }

    fn has_room(&self) -> bool {
        let raw = unsafe { crustacean_storage_watcher_has_room(self.raw()) };
        raw != 0
    }

    fn occupy(&self, bytes: i64) {
        unsafe { crustacean_storage_watcher_occupy(self.raw(), bytes) };
    }

    fn listen_for_version(&self, version: Version) {
        unsafe { crustacean_storage_watcher_listen_for_version(self.raw(), version.0) };
    }

    fn listen_briefly(&self) {
        unsafe { crustacean_storage_watcher_listen_briefly(self.raw()) };
    }

    fn changed(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_watcher_changed(self.raw()) })
    }

    fn reaching(&self, version: Version) -> Operation<()> {
        finished(unsafe { crustacean_storage_watcher_reaching(self.raw(), version.0) })
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_storage_watcher_run(
    source: NonNull<RawWatcher>,
    server: *const [u64; 2],
    book: NonNull<WatchBook>,
    tenant: i64,
    key: Items<u8>,
    completion: RawCompletion,
) -> u64 {
    let source = FlowWatcher {
        source,
        host: FlowHost {
            id: unsafe { *server },
        },
        book,
        subject: unsafe { subject(tenant, &key) },
    };
    completion.run(watch(source))
}

#[repr(C)]
pub struct RawWaiter {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_storage_watch_waiter_drop(source: *mut RawWaiter);
    fn crustacean_storage_watch_waiter_count(source: *mut RawWaiter);
    fn crustacean_storage_watch_waiter_occupy(source: *mut RawWaiter, bytes: i64);
    fn crustacean_storage_watch_waiter_leave(source: *mut RawWaiter);
    fn crustacean_storage_watch_waiter_is_settled(source: *mut RawWaiter) -> u32;
    fn crustacean_storage_watch_waiter_fired(source: *mut RawWaiter) -> *mut RawOperation;
    fn crustacean_storage_watch_waiter_traffic(source: *mut RawWaiter) -> u32;
    fn crustacean_storage_watch_waiter_patience(source: *mut RawWaiter, traffic: u32) -> f64;
    fn crustacean_storage_watch_waiter_traffic_changed(source: *mut RawWaiter)
    -> *mut RawOperation;
    fn crustacean_storage_watch_waiter_answer(source: *mut RawWaiter, version: i64);
    fn crustacean_storage_watch_waiter_expire(source: *mut RawWaiter);
    fn crustacean_storage_watch_waiter_refuse(source: *mut RawWaiter, fault: Outcome) -> Outcome;
}

struct FlowWaiter {
    source: NonNull<RawWaiter>,
    host: FlowHost,
    book: NonNull<WatchBook>,
    subject: Subject,
}

impl FlowWaiter {
    fn raw(&self) -> *mut RawWaiter {
        self.source.as_ptr()
    }
}

impl Drop for FlowWaiter {
    fn drop(&mut self) {
        unsafe { crustacean_storage_watch_waiter_drop(self.raw()) };
    }
}

impl Waiter for FlowWaiter {
    type Host = FlowHost;
    type Signal = FlowSignal;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn registry(&self) -> &WatchBook {
        unsafe { self.book.as_ref() }
    }

    fn subject(&self) -> &Subject {
        &self.subject
    }

    fn count(&self) {
        unsafe { crustacean_storage_watch_waiter_count(self.raw()) };
    }

    fn occupy(&self, bytes: i64) {
        unsafe { crustacean_storage_watch_waiter_occupy(self.raw(), bytes) };
    }

    fn leave(&self) {
        unsafe { crustacean_storage_watch_waiter_leave(self.raw()) };
    }

    fn is_settled(&self) -> bool {
        let raw = unsafe { crustacean_storage_watch_waiter_is_settled(self.raw()) };
        raw != 0
    }

    fn fired(&self) -> Operation<Version> {
        started(unsafe { crustacean_storage_watch_waiter_fired(self.raw()) })
            .map_ok(|version| Version(version as i64))
            .boxed_local()
    }

    fn traffic(&self) -> Traffic {
        match unsafe { crustacean_storage_watch_waiter_traffic(self.raw()) } {
            0 => Traffic::Recent,
            _ => Traffic::Quiet,
        }
    }

    fn patience(&self, traffic: Traffic) -> f64 {
        unsafe {
            crustacean_storage_watch_waiter_patience(
                self.raw(),
                u32::from(traffic == Traffic::Quiet),
            )
        }
    }

    fn traffic_changed(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_watch_waiter_traffic_changed(self.raw()) })
    }

    fn answer(&self, version: Version) {
        unsafe { crustacean_storage_watch_waiter_answer(self.raw(), version.0) };
    }

    fn expire(&self) {
        unsafe { crustacean_storage_watch_waiter_expire(self.raw()) };
    }

    fn refuse(&self, fault: Fault) -> Result<(), Fault> {
        unsafe { crustacean_storage_watch_waiter_refuse(self.raw(), fault.into()) }.finished()
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_storage_watch_waiter_run(
    source: NonNull<RawWaiter>,
    server: *const [u64; 2],
    book: NonNull<WatchBook>,
    tenant: i64,
    key: Items<u8>,
    completion: RawCompletion,
) -> u64 {
    let source = FlowWaiter {
        source,
        host: FlowHost {
            id: unsafe { *server },
        },
        book,
        subject: unsafe { subject(tenant, &key) },
    };
    completion.run::<()>(wait(source))
}

#[repr(C)]
pub struct RawDesk {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_storage_watch_desk_drop(source: *mut RawDesk);
    fn crustacean_storage_watch_desk_asked(source: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_storage_watch_desk_claim(source: *mut RawDesk) -> RawClaim;
    fn crustacean_storage_watch_desk_enter(source: *mut RawDesk);
    fn crustacean_storage_watch_desk_signal(source: *mut RawDesk) -> *mut RawSignal;
    fn crustacean_storage_watch_desk_relabel(source: *mut RawDesk, signal: *mut RawSignal);
    fn crustacean_storage_watch_desk_watch(source: *mut RawDesk, signal: *mut RawSignal);
    fn crustacean_storage_watch_desk_wait(source: *mut RawDesk, signal: *mut RawSignal);
    fn crustacean_storage_watch_desk_answer(source: *mut RawDesk, version: i64);
    fn crustacean_storage_watch_desk_latest(source: *mut RawDesk) -> i64;
    fn crustacean_storage_watch_desk_look(
        source: *mut RawDesk,
        signal: *mut RawSignal,
        latest: i64,
    ) -> *mut RawOperation;
    fn crustacean_storage_watch_desk_found(source: *mut RawDesk) -> RawFound;
    fn crustacean_storage_watch_desk_refuse(source: *mut RawDesk, fault: Outcome) -> Outcome;
}

struct FlowDesk {
    source: NonNull<RawDesk>,
    book: NonNull<WatchBook>,
}

impl FlowDesk {
    fn raw(&self) -> *mut RawDesk {
        self.source.as_ptr()
    }
}

impl Drop for FlowDesk {
    fn drop(&mut self) {
        unsafe { crustacean_storage_watch_desk_drop(self.raw()) };
    }
}

impl Desk for FlowDesk {
    type Signal = FlowSignal;

    fn registry(&self) -> &WatchBook {
        unsafe { self.book.as_ref() }
    }

    fn asked(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_watch_desk_asked(self.raw()) })
    }

    fn claim(&self) -> Claim {
        let raw = unsafe { crustacean_storage_watch_desk_claim(self.raw()) };
        Claim {
            subject: unsafe { subject(raw.tenant, &raw.key) },
            value: unsafe { raw.value.to_value() },
            version: Version(raw.version),
        }
    }

    fn enter(&self) {
        unsafe { crustacean_storage_watch_desk_enter(self.raw()) };
    }

    fn signal(&self) -> FlowSignal {
        FlowSignal(
            NonNull::new(unsafe { crustacean_storage_watch_desk_signal(self.raw()) })
                .expect("a signal is allocated"),
        )
    }

    fn relabel(&self, signal: &FlowSignal) {
        unsafe { crustacean_storage_watch_desk_relabel(self.raw(), signal.0.as_ptr()) };
    }

    fn watch(&self, signal: &FlowSignal) {
        unsafe { crustacean_storage_watch_desk_watch(self.raw(), signal.0.as_ptr()) };
    }

    fn wait(&self, signal: &FlowSignal) {
        unsafe { crustacean_storage_watch_desk_wait(self.raw(), signal.0.as_ptr()) };
    }

    fn answer(&self, version: Version) {
        unsafe { crustacean_storage_watch_desk_answer(self.raw(), version.0) };
    }

    fn latest(&self) -> Version {
        Version(unsafe { crustacean_storage_watch_desk_latest(self.raw()) })
    }

    fn look(&self, signal: Option<&FlowSignal>, latest: Version) -> Operation<()> {
        finished(unsafe {
            crustacean_storage_watch_desk_look(
                self.raw(),
                signal.map_or(null_mut(), |signal| signal.0.as_ptr()),
                latest.0,
            )
        })
    }

    fn found(&self) -> Option<Bytes> {
        let found = unsafe { crustacean_storage_watch_desk_found(self.raw()) };
        unsafe { found.to_value() }
    }

    fn refuse(&self, fault: Fault) -> Result<(), Fault> {
        unsafe { crustacean_storage_watch_desk_refuse(self.raw(), fault.into()) }.finished()
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_storage_watch_desk_run(
    source: NonNull<RawDesk>,
    book: NonNull<WatchBook>,
    completion: RawCompletion,
) -> u64 {
    let source = FlowDesk { source, book };
    completion.run::<()>(serve(source).map_ok(|never| match never {}))
}

#[repr(C)]
pub struct RawArrival {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_storage_watch_arrival_drop(source: *mut RawArrival);
    fn crustacean_storage_watch_arrival_admitted(source: *mut RawArrival) -> *mut RawOperation;
    fn crustacean_storage_watch_arrival_enter_tenant(source: *mut RawArrival) -> Outcome;
    fn crustacean_storage_watch_arrival_hand_over(source: *mut RawArrival);
    fn crustacean_storage_watch_arrival_refuse(source: *mut RawArrival, fault: Outcome) -> Outcome;
}

struct FlowArrival {
    source: NonNull<RawArrival>,
}

impl FlowArrival {
    fn raw(&self) -> *mut RawArrival {
        self.source.as_ptr()
    }
}

impl Drop for FlowArrival {
    fn drop(&mut self) {
        unsafe { crustacean_storage_watch_arrival_drop(self.raw()) };
    }
}

impl Arrival for FlowArrival {
    fn admitted(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_watch_arrival_admitted(self.raw()) })
    }

    fn enter_tenant(&self) -> Result<(), Fault> {
        unsafe { crustacean_storage_watch_arrival_enter_tenant(self.raw()) }.finished()
    }

    fn hand_over(&self) {
        unsafe { crustacean_storage_watch_arrival_hand_over(self.raw()) };
    }

    fn refuse(&self, fault: Fault) -> Result<(), Fault> {
        unsafe { crustacean_storage_watch_arrival_refuse(self.raw(), fault.into()) }.finished()
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_storage_watch_arrival_run(
    source: NonNull<RawArrival>,
    completion: RawCompletion,
) -> u64 {
    let source = FlowArrival { source };
    completion.run::<()>(arrive(source))
}

#[repr(C)]
pub struct RawGate {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_storage_watch_gate_drop(source: *mut RawGate);
    fn crustacean_storage_watch_gate_open(source: *mut RawGate);
    fn crustacean_storage_watch_gate_asked(source: *mut RawGate) -> *mut RawOperation;
    fn crustacean_storage_watch_gate_admit(source: *mut RawGate);
}

struct FlowGate {
    source: NonNull<RawGate>,
}

impl FlowGate {
    fn raw(&self) -> *mut RawGate {
        self.source.as_ptr()
    }
}

impl Drop for FlowGate {
    fn drop(&mut self) {
        unsafe { crustacean_storage_watch_gate_drop(self.raw()) };
    }
}

impl Gate for FlowGate {
    fn open(&self) {
        unsafe { crustacean_storage_watch_gate_open(self.raw()) };
    }

    fn asked(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_watch_gate_asked(self.raw()) })
    }

    fn admit(&self) {
        unsafe { crustacean_storage_watch_gate_admit(self.raw()) };
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_storage_watch_gate_run(
    source: NonNull<RawGate>,
    completion: RawCompletion,
) -> u64 {
    let source = FlowGate { source };
    completion.run::<()>(guard(source).map_ok(|never| match never {}))
}
