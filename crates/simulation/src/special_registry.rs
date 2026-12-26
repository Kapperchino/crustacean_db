use crustacean_exported::exported;
use crustacean_special_keys::registry::{Access, Book, Shelf, registrations};

use crate::memory::{Collector, Items};

#[repr(C)]
pub struct RawRegistration {
    book: Book,
    shelf: Shelf,
    access: Access,
    begin: Items<u8>,
    end: Items<u8>,
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_special_registry(
    api_version: i32,
    collect: Collector<RawRegistration>,
) {
    registrations(api_version).for_each(|entry| {
        collect.extend([RawRegistration {
            book: entry.book,
            shelf: entry.shelf,
            access: entry.access,
            begin: entry.keys.begin()[..].into(),
            end: entry.keys.end()[..].into(),
        }]);
    });
}
