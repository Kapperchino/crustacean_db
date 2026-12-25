use crustacean_runtime::host::Host;

use crate::host::FlowHost;

pub fn now() -> f64 {
    FlowHost { id: [0, 0] }.now()
}
