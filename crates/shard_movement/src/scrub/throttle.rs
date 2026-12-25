use std::cell::Cell;

use crustacean_runtime::{
    host::{Host, Operation},
    priority::Priority,
};

const WINDOW: f64 = 1.0;

pub struct Throttle<H: Host> {
    host: H,
    most: i32,
    updated: Cell<f64>,
    left: Cell<i64>,
}

impl<H: Host> Throttle<H> {
    pub fn new(host: H, most: i32) -> Self {
        let updated = Cell::new(host.now());
        Self {
            host,
            most,
            updated,
            left: Cell::new(0),
        }
    }

    pub fn spend(&self, units: i64) -> Option<Operation<()>> {
        let (now, most) = (self.host.now(), i64::from(self.most));
        let earned = f64::from(self.most) * (now - self.updated.replace(now)) / WINDOW;
        let filled = match earned >= f64::from(i32::MAX) {
            true => most,
            false => most.min(self.left.get() + earned as i64),
        };
        let left = filled - i64::from(units as u32);
        self.left.set(left);
        (left < 0).then(|| {
            let wait = WINDOW * -left as f64 / f64::from(self.most);
            self.host.pause(wait, Priority::DEFAULT_DELAY)
        })
    }
}
