use std::ffi::c_void;

use crustacean_exported::exported;
use crustacean_storage_server::shard_merging::{Plot, Tenure, estates};

#[repr(C)]
pub struct RawPlot {
    tenure: u32,
    shard: u64,
    desired: u64,
}

impl From<&RawPlot> for Plot {
    fn from(raw: &RawPlot) -> Self {
        Self {
            tenure: match raw.tenure {
                0 => Tenure::Unassigned,
                1 => Tenure::Readable,
                _ => Tenure::Unsettled,
            },
            shard: raw.shard,
            desired: raw.desired,
        }
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_storage_estates(
    plots: *const RawPlot,
    count: usize,
    context: *mut c_void,
    receive: unsafe extern "C-unwind" fn(*mut c_void, usize, usize),
) {
    let plots: Vec<Plot> = unsafe { std::slice::from_raw_parts(plots, count) }
        .iter()
        .map(Plot::from)
        .collect();
    estates(&plots).for_each(|estate| unsafe { receive(context, estate.start, estate.end) });
}
