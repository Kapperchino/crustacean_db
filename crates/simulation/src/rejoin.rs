use std::ffi::c_void;

use crustacean_commit_proxy::{
    rejoin::{Rejoin, Residence},
    uid::Uid,
};
use crustacean_core::tag::Tag;
use crustacean_exported::exported;

use crate::{memory::Items, metadata::EncodedTag, store::Store, world::FlowWorld};

const UNKNOWN: i32 = 0;
const SETTLED: i32 = 1;
const UPGRADED: i32 = 2;
const FOUNDING: i32 = 3;
const MOVED: i32 = 4;
const UNLISTED: i32 = 5;

#[repr(C)]
pub struct RawRejoin {
    residence: i32,
    tag: EncodedTag,
    offered: EncodedTag,
}

impl RawRejoin {
    fn new(residence: i32, tag: Tag, offered: Tag) -> Self {
        Self {
            residence,
            tag: tag.encoded(),
            offered: offered.encoded(),
        }
    }
}

impl From<&Rejoin> for RawRejoin {
    fn from(rejoin: &Rejoin) -> Self {
        let (residence, offered) = match rejoin.residence {
            Residence::Settled => (SETTLED, Tag::INVALID),
            Residence::Upgraded(tag) => (UPGRADED, tag),
            Residence::Founding(tag) => (FOUNDING, tag),
            Residence::Moved(locality) => (MOVED, Tag { locality, id: 0 }),
            Residence::Unlisted => (UNLISTED, Tag::INVALID),
        };
        Self::new(residence, rejoin.tag, offered)
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_rejoin(
    store: *const Store,
    server: Uid,
    datacenter: Items<u8>,
    context: *mut c_void,
    former: extern "C-unwind" fn(*mut c_void, i64, &EncodedTag),
) -> RawRejoin {
    let world = unsafe { FlowWorld::new(store, server.into()) };
    match Rejoin::of(&world, server, unsafe { datacenter.as_slice() }) {
        None => RawRejoin::new(UNKNOWN, Tag::INVALID, Tag::INVALID),
        Some(rejoin) => {
            let history = rejoin.history.iter();
            history.for_each(|past| former(context, past.until.0, &past.tag.encoded()));
            RawRejoin::from(&rejoin)
        }
    }
}
