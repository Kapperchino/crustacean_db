use std::sync::atomic::{AtomicU64, Ordering};

use crustacean_core::mutation::{Mutation, Operation};

const PAGE: usize = 4_096;
const WRITE_WEIGHT: usize = 4;

#[derive(Default)]
pub struct Meter(AtomicU64);

impl Meter {
    pub fn total(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }

    pub fn read(&self, bytes: usize) {
        self.charge(pages(bytes));
    }

    pub fn write(&self, operation: &Operation) {
        self.charge(match operation {
            Operation::Plain(Mutation::Set { key, value }) => {
                WRITE_WEIGHT * pages(key.len() + value.len())
            }
            Operation::Plain(Mutation::ClearRange(_)) => PAGE,
            Operation::Plain(Mutation::Atomic { key, .. })
            | Operation::StampedValue { key, .. } => WRITE_WEIGHT * pages(key.len()),
            Operation::StampedKey { key, .. } => WRITE_WEIGHT * pages(key.encoded().len()),
        });
    }

    fn charge(&self, bytes: usize) {
        self.0.fetch_add(bytes as u64, Ordering::Relaxed);
    }
}

fn pages(bytes: usize) -> usize {
    bytes.div_ceil(PAGE).max(1) * PAGE
}
