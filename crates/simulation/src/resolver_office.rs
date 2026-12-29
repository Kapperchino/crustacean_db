use std::{ffi::c_void, ptr::NonNull};

use bytes::Bytes;
use crustacean_commit_proxy::{assembly::Place, restoration::StatePart, world::Row};
use crustacean_core::key::KeyRange;
use crustacean_exported::exported;
use crustacean_resolver::office::{Call, Readiness, ResolverOffice, Standing, hold_office};
use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_storage::table::Limits;

use crate::{
    flow::{Outcome, RawCompletion, RawOperation, finished},
    front::{STATE_END, unless_null},
    host::FlowHost,
    memory::flagged,
    metadata::{RawPlacement, restore_on_resolver},
    store::Store,
    world::FlowWorld,
};

#[repr(C)]
pub struct RawOffice {
    _opaque: [u8; 0],
}

#[repr(C)]
pub struct RawPart {
    _opaque: [u8; 0],
}

#[repr(C)]
struct RawPage {
    rows: usize,
    bytes: i64,
}

unsafe extern "C-unwind" {
    fn crustacean_resolver_office_drop(office: *mut RawOffice);
    fn crustacean_resolver_office_enter(office: *mut RawOffice);
    fn crustacean_resolver_office_leave(office: *mut RawOffice);
    fn crustacean_resolver_office_is_ready(office: *mut RawOffice) -> i32;
    fn crustacean_resolver_office_news(office: *mut RawOffice) -> *mut RawOperation;
    fn crustacean_resolver_office_open(office: *mut RawOffice) -> Outcome;
    fn crustacean_resolver_office_chain_logs(office: *mut RawOffice);
    fn crustacean_resolver_office_resolve(office: *mut RawOffice);
    fn crustacean_resolver_office_listen(office: *mut RawOffice, call: Call) -> *mut RawOperation;
    fn crustacean_resolver_office_part(office: *mut RawOffice) -> Outcome;
    fn crustacean_resolver_office_employ(office: *mut RawOffice, work: *mut c_void);
    fn crustacean_resolver_office_is_removed(office: *mut RawOffice) -> i32;
    fn crustacean_resolver_office_report_end(office: *mut RawOffice, fault: Outcome);
    fn crustacean_resolver_part_drop(part: *mut RawPart);
    fn crustacean_resolver_part_sequence(part: *const RawPart) -> i64;
    fn crustacean_resolver_part_is_last(part: *const RawPart) -> i32;
    fn crustacean_resolver_office_keep(office: *mut RawOffice, part: *mut RawPart);
    fn crustacean_resolver_office_ciphers(office: *mut RawOffice) -> *mut RawOperation;
    fn crustacean_resolver_office_store(office: *mut RawOffice) -> *const c_void;
    fn crustacean_resolver_office_placement(office: *mut RawOffice) -> *mut RawPlacement;
    fn crustacean_resolver_office_page() -> RawPage;
    fn crustacean_resolver_office_finish_restoring(office: *mut RawOffice);
    fn crustacean_resolver_office_pass_on(office: *mut RawOffice, part: *mut RawPart);
}

pub struct FlowPart(*mut RawPart);

impl Drop for FlowPart {
    fn drop(&mut self) {
        unsafe { crustacean_resolver_part_drop(self.0) };
    }
}

impl StatePart for FlowPart {
    fn sequence(&self) -> i64 {
        unsafe { crustacean_resolver_part_sequence(self.0) }
    }

    fn place(&self) -> Place {
        let is_last = unsafe { crustacean_resolver_part_is_last(self.0) };
        flagged(is_last, Place::Last, Place::Within)
    }
}

struct FlowOffice {
    office: NonNull<RawOffice>,
    host: FlowHost,
}

impl FlowOffice {
    fn raw(&self) -> *mut RawOffice {
        self.office.as_ptr()
    }

    fn world(&self) -> FlowWorld {
        let store = unsafe { crustacean_resolver_office_store(self.raw()) };
        unsafe { FlowWorld::new(store.cast::<Store>(), self.host.id) }
    }
}

impl Drop for FlowOffice {
    fn drop(&mut self) {
        unsafe { crustacean_resolver_office_drop(self.raw()) };
    }
}

impl ResolverOffice for FlowOffice {
    type Host = FlowHost;
    type Part = FlowPart;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn enter(&self) {
        unsafe { crustacean_resolver_office_enter(self.raw()) };
    }

    fn leave(&self) {
        unsafe { crustacean_resolver_office_leave(self.raw()) };
    }

    fn readiness(&self) -> Readiness {
        let is_ready = unsafe { crustacean_resolver_office_is_ready(self.raw()) };
        flagged(is_ready, Readiness::Ready, Readiness::Waiting)
    }

    fn news(&self) -> Operation<()> {
        finished(unsafe { crustacean_resolver_office_news(self.raw()) })
    }

    fn open(&self) -> Result<Option<Operation<()>>, Fault> {
        let recovered = unsafe { crustacean_resolver_office_open(self.raw()) }.result()?;
        Ok(unless_null(recovered as *mut RawOperation).map(finished))
    }

    fn chain_logs(&self) {
        unsafe { crustacean_resolver_office_chain_logs(self.raw()) };
    }

    fn resolve(&self) {
        unsafe { crustacean_resolver_office_resolve(self.raw()) };
    }

    fn listen(&self, call: Call) -> Operation<()> {
        finished(unsafe { crustacean_resolver_office_listen(self.raw(), call) })
    }

    fn part(&self) -> Result<FlowPart, Fault> {
        let part = unsafe { crustacean_resolver_office_part(self.raw()) }.result()?;
        Ok(FlowPart(part as *mut RawPart))
    }

    fn employ(&self, work: Operation<()>) {
        let work = Box::into_raw(Box::new(work)).cast();
        unsafe { crustacean_resolver_office_employ(self.raw(), work) };
    }

    fn standing(&self) -> Standing {
        let is_removed = unsafe { crustacean_resolver_office_is_removed(self.raw()) };
        flagged(is_removed, Standing::Removed, Standing::Serving)
    }

    fn report_end(&self, fault: &Fault) {
        unsafe { crustacean_resolver_office_report_end(self.raw(), Outcome::from(*fault)) };
    }

    fn keep(&self, part: &FlowPart) {
        unsafe { crustacean_resolver_office_keep(self.raw(), part.0) };
    }

    fn system_ciphers(&self) -> Option<Operation<()>> {
        unless_null(unsafe { crustacean_resolver_office_ciphers(self.raw()) }).map(finished)
    }

    fn rows_from(&self, begin: &[u8]) -> Vec<Row> {
        let RawPage { rows, bytes } = unsafe { crustacean_resolver_office_page() };
        let keys = KeyRange::new(Bytes::copy_from_slice(begin), STATE_END)
            .expect("the state ends after its last key");
        self.world().scan_some(&keys, Limits { rows, bytes })
    }

    fn restore(&self, rows: &[Row]) -> Result<(), Fault> {
        let placement = unsafe { crustacean_resolver_office_placement(self.raw()) };
        let store = unsafe { crustacean_resolver_office_store(self.raw()) }.cast::<Store>();
        unsafe { restore_on_resolver(store, self.host.id, placement, rows) }
    }

    fn finish_restoring(&self) {
        unsafe { crustacean_resolver_office_finish_restoring(self.raw()) };
    }

    fn pass_on(&self, part: FlowPart) {
        unsafe { crustacean_resolver_office_pass_on(self.raw(), part.0) };
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_resolver_office_hold(
    office: NonNull<RawOffice>,
    resolver: *const [u64; 2],
    completion: RawCompletion,
) -> u64 {
    let host = FlowHost {
        id: unsafe { *resolver },
    };
    completion.run::<()>(hold_office(FlowOffice { office, host }))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_resolver_office_work(
    work: *mut c_void,
    completion: RawCompletion,
) -> u64 {
    completion.run::<()>(*unsafe { Box::from_raw(work.cast::<Operation<()>>()) })
}
