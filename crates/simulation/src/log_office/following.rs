use std::ptr::NonNull;

use crustacean_exported::exported;
use crustacean_log::following::{
    Commits, Follower, Lineage, Recruitment, Sighting, View, follow_log_system,
};
use crustacean_runtime::host::Operation;
use futures::TryFutureExt;

use crate::{
    flow::{RawCompletion, RawOperation, finished},
    memory::flagged,
};

#[repr(C)]
pub struct RawOffice {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_log_follower_drop(office: *mut RawOffice);
    fn crustacean_log_follower_adopt(office: *mut RawOffice, view: View);
    fn crustacean_log_follower_news(office: *mut RawOffice) -> *mut RawOperation;
    fn crustacean_log_follower_sighting(office: *mut RawOffice) -> RawSighting;
}

#[repr(C)]
struct RawSighting {
    is_ours: i32,
    is_next: i32,
    is_same: i32,
    accepts_commits: i32,
}

impl From<RawSighting> for Sighting {
    fn from(raw: RawSighting) -> Self {
        Self {
            recruitment: flagged(raw.is_ours, Recruitment::Ours, Recruitment::Another),
            lineage: match (raw.is_next, raw.is_same) {
                (0, 0) => Lineage::Distant,
                (0, _) => Lineage::Same,
                (_, _) => Lineage::Next,
            },
            commits: flagged(raw.accepts_commits, Commits::Accepted, Commits::Awaited),
        }
    }
}

struct FlowOffice {
    office: NonNull<RawOffice>,
}

impl FlowOffice {
    fn raw(&self) -> *mut RawOffice {
        self.office.as_ptr()
    }
}

impl Drop for FlowOffice {
    fn drop(&mut self) {
        unsafe { crustacean_log_follower_drop(self.raw()) };
    }
}

impl Follower for FlowOffice {
    fn adopt(&self, view: View) {
        unsafe { crustacean_log_follower_adopt(self.raw(), view) };
    }

    fn news(&self) -> Operation<()> {
        finished(unsafe { crustacean_log_follower_news(self.raw()) })
    }

    fn sighting(&self) -> Sighting {
        unsafe { crustacean_log_follower_sighting(self.raw()) }.into()
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_log_follower_hold(
    office: NonNull<RawOffice>,
    completion: RawCompletion,
) -> u64 {
    completion.run::<()>(follow_log_system(FlowOffice { office }).map_ok(|never| match never {}))
}
