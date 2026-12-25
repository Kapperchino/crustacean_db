use std::ffi::c_void;

use crustacean_core::tag::{Locality, Tag};
use crustacean_exported::exported;
use crustacean_log_system::inheritance::{Heir, Layout, StateTags, Succession};

use crate::{
    log_system::placement::{Located, RawTag, draw},
    memory::Items,
};

#[repr(C)]
pub struct RawSuccession {
    tags: Items<RawTag>,
    old_router_tags: i32,
    router_tags: i32,
    inherits_state: i32,
    inherits_single_state: i32,
    inherited_state_tags: i32,
    single_state: i32,
    state_tags: i32,
    region: i8,
}

impl RawSuccession {
    unsafe fn view(&self) -> Succession {
        let tags = unsafe { self.tags.as_slice() }.iter().copied();
        let single = (self.inherits_single_state != 0).then_some(Layout::Single);
        let split = Layout::Split(self.inherited_state_tags as usize);
        let state = StateTags {
            inherited: single.into_iter().chain([split]).collect(),
            current: match self.single_state {
                0 => Layout::Split(self.state_tags as usize),
                _ => Layout::Single,
            },
        };
        Succession {
            region: Locality(self.region),
            tags: tags.map(Tag::from).collect(),
            old_router_tags: self.old_router_tags as usize,
            router_tags: self.router_tags as usize,
            state: (self.inherits_state != 0).then_some(state),
        }
    }
}

#[derive(Clone, Copy)]
#[repr(i32)]
#[allow(dead_code)]
pub enum RawHeir {
    Primary,
    Satellite,
    Remote,
}

impl From<RawHeir> for Heir {
    fn from(heir: RawHeir) -> Self {
        match heir {
            RawHeir::Primary => Self::Primary,
            RawHeir::Satellite => Self::Satellite,
            RawHeir::Remote => Self::Remote,
        }
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_succession_stored(
    succession: &RawSuccession,
    heir: RawHeir,
    context: *mut c_void,
    store: extern "C-unwind" fn(*mut c_void, RawTag),
) {
    let stored = unsafe { succession.view() }.stored(heir.into());
    stored
        .into_iter()
        .for_each(|tag| store(context, tag.into()));
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_succession_recovered(
    succession: &RawSuccession,
    heir: RawHeir,
    located: &mut Located,
    servers: usize,
    context: *mut c_void,
    recover: extern "C-unwind" fn(*mut c_void, usize, RawTag),
) {
    let succession = unsafe { succession.view() };
    let placement = &mut located.placement;
    succession
        .recovered(heir.into(), servers, placement, &mut draw)
        .into_iter()
        .enumerate()
        .for_each(|(server, tags)| {
            tags.into_iter()
                .for_each(|tag| recover(context, server, tag.into()));
        });
}
