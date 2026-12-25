use crustacean_core::treap;
use crustacean_runtime::host::{Host, Setting};

use crate::host::FlowHost;

pub fn settle() {
    match (FlowHost { id: [0, 0] }).setting() {
        Setting::Simulated => treap::make_shapes_reproducible(),
        Setting::Real => {}
    }
}
