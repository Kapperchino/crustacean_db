use std::future::Future;

use crustacean_runtime::{fault::Fault, promise::Promised};

use crate::jobs::Job;

pub struct Reading<T>(Option<Job<T>>);

impl<T> Default for Reading<T> {
    fn default() -> Self {
        Self(None)
    }
}

impl<T: Clone + 'static> Reading<T> {
    pub fn renew(&mut self, read: impl Future<Output = Result<T, Fault>> + 'static) -> Promised<T> {
        self.0.insert(Job::start(read)).outcome()
    }

    pub fn forget(&mut self) {
        self.0 = None;
    }
}
