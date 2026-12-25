use bytes::Bytes;
use crustacean_core::{key::successor, treap::Entry};

use crate::{
    journal::{Journal, RECORD_OVERHEAD},
    location::Location,
    record::Kind,
    table::Table,
};
use crustacean_runtime::event::{Event, Severity};

const ALARMING_GAP: i64 = 50_000_000;
const LONGEST_DELTA: usize = u8::MAX as usize;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Compression {
    WholeKeys,
    Deltas,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Replacement {
    Underway,
    Settled,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Pace {
    AwaitingRecovery,
    Following,
}

#[derive(Clone, Copy, Debug)]
pub struct Ends {
    pub previous: Location,
    pub current: Location,
}

impl Ends {
    pub fn both(location: Location) -> Self {
        Self {
            previous: location,
            current: location,
        }
    }

    pub fn followed_by(self, end: Location) -> Self {
        Self {
            previous: self.current,
            current: end,
        }
    }
}

pub struct Snapshot {
    pub ends: Ends,
    pub resume: Bytes,
    pub replacement: Replacement,
    pub pace: Pace,
    compression: Compression,
    written: i64,
    rounds: u32,
    gap: i64,
}

impl Snapshot {
    pub fn new(replacement: Replacement, compression: Compression) -> Self {
        Self {
            ends: Ends::both(Location::UNKNOWN),
            resume: Bytes::new(),
            replacement,
            pace: Pace::AwaitingRecovery,
            compression,
            written: 0,
            rounds: 0,
            gap: 0,
        }
    }

    pub fn restart(&mut self) {
        self.resume = Bytes::new();
    }

    pub fn follow(&mut self, table: &Table, allowance: i64, journal: &Journal) -> Option<Event> {
        match (self.pace, allowance > self.written) {
            (Pace::Following, true) => {
                let alarm = self.measure_gap(allowance);
                self.write_until(table, allowance, journal);
                alarm
            }
            (Pace::Following, false) | (Pace::AwaitingRecovery, _) => None,
        }
    }

    pub fn write_whole(&mut self, table: &Table, journal: &Journal) -> Event {
        let previous = journal.mark(Kind::SnapshotAbort);
        journal.write(Kind::ClearToEnd, &[], &[]);
        let sizes = table.starting_at(&[]).map(|entry| {
            journal.write(Kind::SnapshotItem, entry.key, entry.value);
            RECORD_OVERHEAD + (entry.key.len() + entry.value.len()) as i64
        });
        let (count, bytes) =
            sizes.fold((0_i64, 0), |(count, bytes), size| (count + 1, bytes + size));
        self.ends = Ends {
            previous,
            current: journal.mark(Kind::SnapshotEnd),
        };
        self.replacement = Replacement::Settled;
        self.restart();
        Event::info(c"FullSnapshotEnd")
            .detail(c"PreviousSnapshotEndLoc", previous.in_epoch_zero())
            .detail(c"SnapshotSize", bytes)
            .detail(c"SnapshotElements", count)
    }

    fn measure_gap(&mut self, allowance: i64) -> Option<Event> {
        let gap = allowance - self.written;
        let previous = std::mem::replace(&mut self.gap, gap);
        (gap > previous.max(ALARMING_GAP)).then(|| {
            Event::new(Severity::Alarm, c"ManyWritesAtOnce")
                .detail(c"CommittedWrites", allowance)
                .detail(c"SnapshotWrites", self.written)
                .detail(c"Diff", gap)
                .detail(
                    c"LastOperationWasASnapshot",
                    i64::from(self.resume.is_empty()),
                )
        })
    }

    fn write_until(&mut self, table: &Table, allowance: i64, journal: &Journal) {
        let mut entries = table.starting_at(&self.resume);
        let mut previous = None;
        while self.written < allowance {
            previous = match entries.next() {
                Some(Entry { key, value }) => {
                    self.write_item(Entry { key, value }, previous, journal);
                    Some(key)
                }
                None => {
                    self.finish_round(journal);
                    entries = table.starting_at(&[]);
                    None
                }
            };
        }
        self.resume = previous.map_or_else(Bytes::new, |key| successor(key));
    }

    fn write_item(&mut self, entry: Entry<'_, Bytes>, previous: Option<&Bytes>, journal: &Journal) {
        let shared = match (self.compression, previous) {
            (Compression::Deltas, Some(previous)) => shared_prefix(previous, entry.key),
            (Compression::WholeKeys, _) | (_, None) => 0,
        };
        let key_bytes = match shared {
            0 | 1 => {
                journal.write(Kind::SnapshotItem, entry.key, entry.value);
                entry.key.len()
            }
            borrowed => {
                let suffix = &entry.key[borrowed..];
                let delta = [&[borrowed as u8], suffix].concat();
                journal.write(Kind::SnapshotItemDelta, &delta, entry.value);
                delta.len()
            }
        };
        self.written += RECORD_OVERHEAD + (key_bytes + entry.value.len()) as i64;
    }

    fn finish_round(&mut self, journal: &Journal) {
        let end = journal.mark(Kind::SnapshotEnd);
        assert!(end >= self.ends.current, "snapshots end in order");
        self.ends = self.ends.followed_by(end);
        self.written += RECORD_OVERHEAD;
        self.rounds += 1;
        if self.rounds == 2 {
            self.replacement = Replacement::Settled;
        }
    }
}

fn shared_prefix(first: &[u8], second: &[u8]) -> usize {
    first
        .iter()
        .zip(second)
        .take(LONGEST_DELTA)
        .take_while(|(left, right)| left == right)
        .count()
}
