use crate::{journal::RECORD_OVERHEAD, location::Location, table::Change};
use crustacean_runtime::event::{Event, Severity};

const ALARMING_COUNT: i64 = 1_000_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Journaling {
    Off,
    On,
}

#[derive(Clone, Copy, Debug)]
pub struct Batch {
    pub bytes: i64,
    pub count: i64,
    pub journaling: Journaling,
    pub logged_to: Location,
}

impl Batch {
    pub fn starting(journaling: Journaling) -> Self {
        Self {
            bytes: 0,
            count: 0,
            journaling,
            logged_to: Location::START,
        }
    }

    pub fn with(self, change: &Change, logged_to: Location) -> Self {
        Self {
            bytes: self.bytes + RECORD_OVERHEAD + change.payload(),
            count: self.count + 1,
            logged_to,
            ..self
        }
    }

    pub fn alarm(&self) -> Option<Event> {
        (self.count >= ALARMING_COUNT).then(|| {
            Event::new(Severity::Alarm, c"KVSMemCommitQueue")
                .detail(c"Bytes", self.bytes)
                .detail(c"Log", i64::from(self.journaling == Journaling::On))
                .detail(c"Ops", self.count)
                .detail(c"LastLoggedLocation", self.logged_to.in_epoch_zero())
                .detail(c"Details", self.count)
        })
    }
}
