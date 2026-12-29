use crustacean_blob::{
    manager::Manager,
    territory::{Listing, Standing},
};
use crustacean_core::key::KeyRange;
use crustacean_exported::exported;

use crate::{
    granule::Sink,
    memory::{Items, Span, flagged},
};

#[repr(C)]
pub struct RawListing {
    begin: Items<u8>,
    blobbed: i32,
}

impl RawListing {
    unsafe fn to_listing(&self) -> Listing {
        Listing {
            begin: unsafe { self.begin.to_bytes() },
            standing: flagged(self.blobbed, Standing::Blobbed, Standing::Outside),
        }
    }
}

impl From<&Listing> for RawListing {
    fn from(listing: &Listing) -> Self {
        Self {
            begin: Items::from(listing.begin.as_ref()),
            blobbed: i32::from(listing.standing == Standing::Blobbed),
        }
    }
}

fn give_ranges(sink: &Sink<Span>, ranges: &[KeyRange]) {
    let spans: Vec<Span> = ranges.iter().map(Span::from).collect();
    sink.give(&spans);
}

#[exported]
pub extern "C-unwind" fn crustacean_manager_new() -> *mut Manager {
    Box::into_raw(Box::default())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_manager_drop(manager: *mut Manager) {
    drop(unsafe { Box::from_raw(manager) });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_manager_list(
    manager: &mut Manager,
    listings: Items<RawListing>,
    added: Sink<Span>,
    removed: Sink<Span>,
) {
    let listings: Vec<Listing> = unsafe { listings.as_slice() }
        .iter()
        .map(|listing| unsafe { listing.to_listing() })
        .collect();
    let change = manager.list(&listings);
    give_ranges(&added, &change.added);
    give_ranges(&removed, &change.removed);
}

#[exported]
pub extern "C-unwind" fn crustacean_manager_listings(
    manager: &Manager,
    listings: Sink<RawListing>,
) {
    let segments = manager.territory.segments();
    let raw: Vec<RawListing> = segments.iter().map(RawListing::from).collect();
    listings.give(&raw);
}
