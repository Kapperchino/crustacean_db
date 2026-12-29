use bytes::Bytes;
use crustacean_exported::exported;
use crustacean_native_client::{
    watch::Watched,
    watch_book::{Place, Request, WatchBook, Watcher},
};
use crustacean_runtime::host::Operation;
use futures::{FutureExt, TryFutureExt};

use crate::{
    database::{FlowTransaction, RawTransaction},
    desk::{RawDesk, Seat},
    flow::{RawCompletion, RawOperation, started},
    memory::Items,
};

unsafe extern "C-unwind" {
    fn crustacean_client_watch_ticket_drop(ticket: *mut RawDesk);
    fn crustacean_client_watch_ticket_listen(ticket: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_client_watch_ticket_compare(ticket: *mut RawDesk) -> *mut RawTransaction;
    fn crustacean_client_watch_ticket_tenant(ticket: *mut RawDesk) -> i64;
}

#[derive(Clone)]
pub struct FlowWatcher(Seat);

impl Watcher for FlowWatcher {
    type Transaction = FlowTransaction;

    fn listen(&self) -> Operation<i64> {
        started(unsafe { crustacean_client_watch_ticket_listen(self.0.raw()) })
            .map_ok(|version| version as i64)
            .boxed_local()
    }

    fn compare(&self) -> FlowTransaction {
        FlowTransaction::received(unsafe { crustacean_client_watch_ticket_compare(self.0.raw()) })
    }

    fn tenant_of(&self, _transaction: &FlowTransaction) -> i64 {
        unsafe { crustacean_client_watch_ticket_tenant(self.0.raw()) }
    }
}

type Book = WatchBook<FlowWatcher>;

#[repr(C)]
pub struct RawWatch {
    tenant: i64,
    key: Items<u8>,
    value: *const Items<u8>,
    version: i64,
}

impl RawWatch {
    unsafe fn watched(&self) -> Watched {
        let value: Option<Bytes> = unsafe { self.value.as_ref().map(|value| value.to_bytes()) };
        Watched {
            value,
            version: self.version,
        }
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_client_watches_new() -> *mut Book {
    Box::into_raw(Box::default())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_client_watches_drop(book: *mut Book) {
    drop(unsafe { Box::from_raw(book) });
}

#[exported]
pub extern "C-unwind" fn crustacean_client_watches_size(book: &Book) -> usize {
    book.len()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_client_watches_forget(
    book: &Book,
    tenant: i64,
    key: Items<u8>,
) {
    book.forget(&Place {
        tenant,
        key: unsafe { key.to_bytes() },
    });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_client_watches_watch(
    book: &Book,
    ticket: *mut RawDesk,
    watch: RawWatch,
    completion: RawCompletion,
) -> u64 {
    let request = Request {
        place: Place {
            tenant: watch.tenant,
            key: unsafe { watch.key.to_bytes() },
        },
        watched: unsafe { watch.watched() },
        watcher: FlowWatcher(Seat::taken(ticket, crustacean_client_watch_ticket_drop)),
    };
    completion.run(book.clone().watch(request))
}
