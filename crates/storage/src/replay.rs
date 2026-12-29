use bytes::Bytes;
use crustacean_core::key::{KeyRange, successor};

use crate::{
    batch::{Batch, Journaling},
    location::Location,
    record::{Kind, Record},
    snapshot::Ends,
    table::{Change, Table},
};
use crustacean_runtime::{event::Event, fault::Fault};

#[derive(Clone)]
pub struct Marks {
    pub resume: Bytes,
    pub ends: Ends,
}

#[derive(Clone, Copy, Default)]
struct Tally {
    items: i64,
    snapshots: i64,
    mutations: i64,
    commits: i64,
}

pub struct Replay {
    committed: Marks,
    current: Marks,
    changes: Vec<Change>,
    last_item: Bytes,
    tally: Tally,
}

impl Replay {
    pub fn starting_at(location: Location, resume: Bytes) -> Self {
        let marks = Marks {
            resume,
            ends: Ends::both(location),
        };
        Self {
            committed: marks.clone(),
            current: marks,
            changes: Vec::new(),
            last_item: Bytes::new(),
            tally: Tally::default(),
        }
    }

    pub fn committed(&self) -> &Marks {
        &self.committed
    }

    pub fn snapshot_end(&self) -> Location {
        self.current.ends.current
    }

    pub fn tallied(&self, event: Event) -> Event {
        event
            .detail(c"SnapshotItems", self.tally.items)
            .detail(c"SnapshotEnd", self.tally.snapshots)
            .detail(c"Mutations", self.tally.mutations)
            .detail(c"Commits", self.tally.commits)
    }

    pub fn accept(
        &mut self,
        record: Record,
        end: Location,
        table: &mut Table,
    ) -> Result<Option<Event>, Fault> {
        let Record {
            kind,
            first,
            second,
        } = record;
        match kind {
            Kind::Set => {
                self.tally.mutations += 1;
                self.changes.push(Change::Set {
                    key: first,
                    value: second,
                });
                Ok(None)
            }
            Kind::Clear => {
                self.tally.mutations += 1;
                self.clear(first, second).map(|()| None)
            }
            Kind::ClearToEnd => {
                self.changes.push(Change::ClearToEnd { from: first });
                Ok(None)
            }
            Kind::SnapshotItem => self.place(first, second).map(|()| None),
            Kind::SnapshotItemDelta => {
                let key = self.expand(&first)?;
                self.place(key, second).map(|()| None)
            }
            Kind::SnapshotEnd => {
                self.current.ends = self.current.ends.followed_by(end);
                self.changes.push(Change::ClearToEnd {
                    from: self.current.resume.clone(),
                });
                Ok(Some(self.leave_snapshot(kind, end)))
            }
            Kind::SnapshotAbort => Ok(Some(self.leave_snapshot(kind, end))),
            Kind::Commit => {
                self.tally.commits += 1;
                let batch = self.changes.drain(..).fold(
                    Batch::starting(Journaling::Off),
                    |batch, change| {
                        table.apply(&change);
                        batch.with(&change, batch.logged_to)
                    },
                );
                self.committed = self.current.clone();
                Ok(batch.alarm())
            }
            Kind::Rollback => {
                self.changes.clear();
                let abandoned = std::mem::replace(&mut self.current, self.committed.clone());
                Ok(Some(
                    Event::info(c"KVSMemRecSnapshotRollback").detail(c"NextKey", &abandoned.resume),
                ))
            }
        }
    }

    fn expand(&self, delta: &[u8]) -> Result<Bytes, Fault> {
        let (borrowed, suffix) = delta
            .split_first()
            .ok_or_else(|| Fault::violated("a snapshot key says what it borrows"))?;
        self.last_item
            .get(..usize::from(*borrowed))
            .map(|prefix| [prefix, suffix].concat().into())
            .ok_or_else(|| Fault::violated("a snapshot key borrows from the key before"))
    }

    fn place(&mut self, key: Bytes, value: Bytes) -> Result<(), Fault> {
        let next = std::mem::replace(&mut self.current.resume, successor(&key));
        self.tally.items += 1;
        self.last_item = key.clone();
        if key >= next {
            self.clear(next, key.clone())?;
        }
        self.changes.push(Change::Set { key, value });
        Ok(())
    }

    fn clear(&mut self, begin: Bytes, end: Bytes) -> Result<(), Fault> {
        KeyRange::new(begin, end)
            .map(|range| self.changes.push(Change::Clear(range)))
            .map_err(Fault::genuine)
    }

    fn leave_snapshot(&mut self, kind: Kind, end: Location) -> Event {
        self.tally.snapshots += 1;
        self.last_item = Bytes::new();
        let resume = std::mem::take(&mut self.current.resume);
        Event::info(c"RecSnapshotEnd")
            .detail(c"NextKey", &resume)
            .detail(c"Nextlocation", end.in_epoch_zero())
            .detail(c"IsSnapshotEnd", i64::from(kind == Kind::SnapshotEnd))
    }
}
