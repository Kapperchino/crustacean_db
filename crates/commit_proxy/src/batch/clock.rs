use std::cell::Cell;

use crustacean_runtime::{fault::Fault, host::Host, priority::Priority};

pub struct Clock<'a, H> {
    host: &'a H,
    started: Cell<f64>,
    spent: Cell<f64>,
}

impl<'a, H: Host> Clock<'a, H> {
    pub fn start(host: &'a H) -> Self {
        Self {
            host,
            started: Cell::new(host.timer()),
            spent: Cell::new(0.0),
        }
    }

    pub fn stop(&self) -> f64 {
        let spent = self.spent.get() + (self.host.timer() - self.started.get());
        self.spent.set(spent);
        spent
    }

    pub fn resume(&self) {
        self.started.set(self.host.timer());
    }
}

pub struct Breath {
    most: i64,
    taken: i64,
}

impl Breath {
    pub fn new(most: i64) -> Self {
        Self { most, taken: 0 }
    }

    pub fn take(&mut self, bytes: i64) {
        self.taken += bytes;
    }

    pub async fn draw(&mut self, clock: &Clock<'_, impl Host>) -> Result<(), Fault> {
        match self.taken > self.most {
            false => Ok(()),
            true => {
                self.taken = 0;
                give_way(clock).await
            }
        }
    }
}

async fn give_way(clock: &Clock<'_, impl Host>) -> Result<(), Fault> {
    match clock.host.is_pressed(Priority::PROXY_COMMIT_YIELD1) {
        false => Ok(()),
        true => {
            clock.stop();
            clock.host.pause(0.0, Priority::PROXY_COMMIT_YIELD1).await?;
            clock.resume();
            Ok(())
        }
    }
}
