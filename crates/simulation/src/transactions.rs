use crustacean_exported::exported;
use std::{ffi::c_void, rc::Rc};

use crustacean_core::{tag::Locality, version::Version};
use crustacean_log_cursor::{
    buffered::PoppedData,
    cursor::Shared,
    transactions::{Locale, LogSystem, Patience, TransactionLog, View},
};
use crustacean_runtime::fault::Fault;

use crate::{
    cursor::{FlowPage, FlowSignal, Handle},
    flow::{Outcome, RawCompletion},
    host::FlowHost,
    memory::Items,
};

type RawLogSystem = c_void;
type Log = TransactionLog<FlowHost, FlowLogSystem>;

const HOST: FlowHost = FlowHost { id: [0; 2] };

#[derive(Default)]
#[repr(C)]
struct RawLocale {
    known_committed: i64,
    primary: i32,
    secondary: i32,
}

unsafe extern "C-unwind" {
    fn crustacean_log_system_end(system: *mut RawLogSystem, end: &mut i64) -> Outcome;
    fn crustacean_log_system_peek(
        system: *mut RawLogSystem,
        begin: i64,
        local_end: i64,
        locality: i32,
        discard_popped: i32,
    ) -> Outcome;
    fn crustacean_log_system_locale(system: *mut RawLogSystem, locale: &mut RawLocale) -> i32;
    fn crustacean_log_system_change(system: *mut RawLogSystem) -> *mut c_void;
    fn crustacean_log_system_drop(system: *mut RawLogSystem);
}

pub struct FlowLogSystem(*mut RawLogSystem);

impl LogSystem for FlowLogSystem {
    type Page = FlowPage;
    type Signal = FlowSignal;

    fn end(&self) -> Result<Version, Fault> {
        let mut end = 0;
        unsafe { crustacean_log_system_end(self.0, &mut end) }.finished()?;
        Ok(Version(end))
    }

    fn peek(&self, view: View) -> Result<Shared<FlowPage>, Fault> {
        let discard_popped = match view.popped_data {
            PoppedData::Kept => 0,
            PoppedData::Discarded => 1,
        };
        let peeked = unsafe {
            crustacean_log_system_peek(
                self.0,
                view.begin.0,
                view.local_end.0,
                i32::from(view.locality.0),
                discard_popped,
            )
        };
        Ok(*unsafe { Box::from_raw(peeked.result()? as *mut Handle) })
    }

    fn locale(&self) -> Option<Locale> {
        let mut locale = RawLocale::default();
        let present = unsafe { crustacean_log_system_locale(self.0, &mut locale) };
        (present != 0).then_some(Locale {
            primary: Locality(locale.primary as i8),
            secondary: Locality(locale.secondary as i8),
            known_committed: Version(locale.known_committed),
        })
    }

    fn next_locale_change(&self) -> Option<FlowSignal> {
        let signal = unsafe { crustacean_log_system_change(self.0) };
        (!signal.is_null()).then(|| FlowSignal::on(signal))
    }
}

impl Drop for FlowLogSystem {
    fn drop(&mut self) {
        unsafe { crustacean_log_system_drop(self.0) };
    }
}

#[repr(C)]
pub struct RawTransactionOptions {
    system: *mut RawLogSystem,
    start: i64,
    first_patience: f64,
    later_patience: f64,
    block_bytes: i32,
}

#[repr(C)]
pub struct BlockVisitor {
    context: *mut c_void,
    visit: extern "C-unwind" fn(*mut c_void, Items<u8>),
}

#[exported]
pub extern "C-unwind" fn crustacean_transactions_open(
    options: RawTransactionOptions,
    opened: &mut *const Log,
) -> Outcome {
    let start = Version(options.start);
    let patience = Patience {
        first: options.first_patience,
        later: options.later_patience,
    };
    let block_bytes = options.block_bytes as usize;
    let log = match options.system.is_null() {
        true => Ok(Log::fresh(HOST, start, patience, block_bytes)),
        false => {
            let system = FlowLogSystem(options.system);
            Log::recovering(HOST, system, start, patience, block_bytes)
        }
    };
    Outcome::from(log.map(|log| *opened = Rc::into_raw(log)))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_transactions_close(log: *const Log) {
    drop(unsafe { Rc::from_raw(log) });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_transactions_read_next(
    log: *const Log,
    bytes: i32,
    completion: RawCompletion,
) -> u64 {
    let log = unsafe { crate::queue::shared(log) };
    completion.run(log.read_next(bytes as usize))
}

#[exported]
pub extern "C-unwind" fn crustacean_transactions_next_read(log: &Log) -> i64 {
    log.next_read().0
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_transactions_push(log: &Log, contents: Items<u8>) {
    log.push(unsafe { contents.as_slice() });
}

#[exported]
pub extern "C-unwind" fn crustacean_transactions_pop(log: &Log, to: i64) {
    log.pop(Version(to));
}

#[exported]
pub extern "C-unwind" fn crustacean_transactions_dispatch(log: &Log, visitor: BlockVisitor) -> i64 {
    let parcel = log.dispatch();
    parcel
        .blocks
        .iter()
        .for_each(|block| (visitor.visit)(visitor.context, Items::from(block.as_slice())));
    parcel.popped.0
}
