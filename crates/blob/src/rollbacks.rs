use std::collections::VecDeque;

use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_runtime::fault::Fault;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Rollback {
    pub to: Version,
    pub from: Version,
}

impl Rollback {
    fn discards(&self, version: Version) -> bool {
        self.to < version && version < self.from
    }
}

#[derive(Debug, Default)]
pub struct Rollbacks {
    expected: VecDeque<Rollback>,
    passed: VecDeque<Rollback>,
}

impl Rollbacks {
    pub fn meet(&mut self, rollback: Rollback) -> Result<Meeting, ErrorCode> {
        match self.expected.front().copied() {
            None => Ok(Meeting::New),
            Some(expected) if expected == rollback => {
                self.expected.pop_front();
                self.passed.push_back(rollback);
                Ok(Meeting::Repeated)
            }
            Some(_) => Err(Fault::violated("rollbacks repeat in their first order").code),
        }
    }

    pub fn pass(&mut self, rollback: Rollback) {
        self.passed.push_back(rollback);
    }

    pub fn expect_again(&mut self, rollback: Rollback, reread_after: Version) {
        self.expected.push_back(rollback);
        let kept = self
            .passed
            .iter()
            .rposition(|passed| passed.to < reread_after)
            .map_or(0, |last| last + 1);
        self.passed
            .drain(kept..)
            .rev()
            .for_each(|passed| self.expected.push_front(passed));
    }

    pub fn discards(&self, version: Version) -> bool {
        self.expected
            .front()
            .is_some_and(|expected| expected.discards(version))
    }

    pub fn settle(&mut self, durable: Version) {
        let settled = self
            .passed
            .iter()
            .take_while(|passed| passed.from <= durable)
            .count();
        self.passed.drain(..settled);
    }

    pub fn clear_of(&self, version: Version) -> Version {
        self.passed
            .iter()
            .chain(&self.expected)
            .fold(version, |version, rollback| {
                match rollback.discards(version) {
                    true => rollback.from,
                    false => version,
                }
            })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Meeting {
    New,
    Repeated,
}
