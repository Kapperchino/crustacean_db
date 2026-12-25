use std::rc::Rc;

use bytes::Bytes;
use crustacean_core::version::Version;
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Setting},
    priority::Priority,
};
use crustacean_storage::location::Location;

use crate::{
    edition::{DeadlineUse, Retention},
    generation::{Generation, SpillType},
    keys::{Field, Method, RECOVERY_LOCATION},
    spilled::{Batch, Spilled},
    station::Milestone,
    table::Cursor,
    tag_log::{Group, Persistence, TagLog},
};

const PRIORITY: Priority = Priority::UPDATE_STORAGE;

pub struct Spill<H: Host> {
    pub generation: Rc<Generation<H>>,
    pub until: Version,
}

impl<H: Host> Spill<H> {
    pub async fn run(self) -> Result<(), Fault> {
        let marks = &self.generation.marks;
        assert!(self.until <= self.generation.version.get());
        assert!(self.until <= self.generation.queue_committed.get());
        assert!(self.until > marks.spilled.get());
        assert_eq!(marks.spilled.get(), marks.durably_spilled.get());
        self.copy_messages().await?;
        self.write_marks();
        self.generation.reach(Milestone::Spilled, self.until);
        self.generation
            .shared
            .commit(DeadlineUse::WhenSpilling, self.longest_commit())
            .await?;
        self.generation.host.pause(0.0, PRIORITY).await?;
        self.generation.reach(Milestone::DurablySpilled, self.until);
        self.erase_messages().await?;
        self.release_blocks().await?;
        self.check_balances();
        match self.retention() {
            Retention::Referenced => self.forget_entries(),
            Retention::Spilled => self.pop_queue(),
        }
        Ok(())
    }

    async fn copy_messages(&self) -> Result<(), Fault> {
        let generation = &self.generation;
        let mut cursor = Cursor::default();
        while let Some(log) = generation.messages.next_tag(&mut cursor) {
            if self.retention() == Retention::Referenced {
                generation
                    .erase_before(&log, log.popped.get(), PRIORITY)
                    .await?;
            }
            generation.persist_pop(&log);
            match generation.method(log.tag) {
                Method::ByValue => self.copy_values(&log).await?,
                Method::ByReference => self.copy_references(&log).await?,
            }
            generation.shared.step_aside(PRIORITY).await?;
        }
        Ok(())
    }

    fn next_group(&self, log: &TagLog, copied: Version) -> Option<Group> {
        log.group_after(copied)
            .filter(|group| group.version <= self.until)
            .inspect(|_| log.persistence.set(Persistence::Possible))
    }

    fn retention(&self) -> Retention {
        self.generation.shared.edition.records.retention()
    }

    async fn copy_values(&self, log: &TagLog) -> Result<(), Fault> {
        let mut copied = Version::NONE;
        while let Some(group) = self.next_group(log, copied) {
            copied = group.version;
            let frames = self.generation.messages.frames(log, &group);
            self.write(log, Method::ByValue, copied, &frames.concat());
            if self.retention() == Retention::Spilled {
                self.generation.shared.step_aside(PRIORITY).await?;
            }
        }
        Ok(())
    }

    async fn copy_references(&self, log: &TagLog) -> Result<(), Fault> {
        let generation = &self.generation;
        let limit = generation.shared.tuning.reference_batch_bytes;
        let mut batch = Batch::default();
        let mut first_location = Location(i64::MAX);
        let mut copied = Version::NONE;
        while let Some(group) = self.next_group(log, copied) {
            copied = group.version;
            let spilled = self.reference(&group);
            first_location = first_location.min(spilled.start);
            batch.push(&spilled);
            if batch.size_after_next() as i64 > limit {
                self.write_batch(log, copied, first_location, batch.take());
            }
            generation.shared.step_aside(PRIORITY).await?;
        }
        self.write_batch(log, copied, first_location, batch.take());
        Ok(())
    }

    fn reference(&self, group: &Group) -> Spilled {
        let place = self
            .generation
            .entry(group.version)
            .expect("messages in memory have a place in the queue");
        let length = u32::try_from(place.end.0 - place.start.0).expect("queue entries are short");
        assert!(length > 0);
        Spilled {
            version: group.version,
            start: place.start,
            length,
            message_bytes: group.payload_bytes as u32,
        }
    }

    fn write_batch(&self, log: &TagLog, last: Version, first: Location, batch: Option<Bytes>) {
        if let Some(batch) = batch {
            self.write(log, Method::ByReference, last, &batch);
            log.location.set(log.location.get().min(first));
        }
    }

    fn write(&self, log: &TagLog, method: Method, version: Version, value: &[u8]) {
        let key = self.generation.keys().spilled(method, log.tag, version);
        self.generation.shared.storage.set(&key, value);
    }

    fn write_marks(&self) {
        let generation = &self.generation;
        let storage = &generation.shared.storage;
        let place = generation
            .entry_since(self.until)
            .filter(|_| self.retention() == Retention::Referenced);
        if let Some((_, place)) = place {
            let location = [0, place.start.0].map(i64::to_le_bytes).concat();
            storage.set(RECOVERY_LOCATION, &location);
        }
        let known_committed = generation.marks.known_committed.get();
        [
            (Field::Version, self.until),
            (Field::KnownCommitted, known_committed),
        ]
        .into_iter()
        .for_each(|(field, version)| {
            storage.set(&generation.keys().field(field), &version.0.to_le_bytes());
        });
    }

    fn longest_commit(&self) -> f64 {
        let allowed = self.generation.shared.tuning.longest_creation;
        match (
            self.generation.host.setting(),
            self.generation.settings.spill_type,
        ) {
            (Setting::Simulated, SpillType::Value) => allowed * 2.0,
            _ => allowed,
        }
    }

    async fn erase_messages(&self) -> Result<(), Fault> {
        let generation = &self.generation;
        let mut cursor = Cursor::default();
        while let Some(log) = generation.messages.next_tag(&mut cursor) {
            generation
                .erase_before(&log, self.until.next(), PRIORITY)
                .await?;
            generation.shared.step_aside(PRIORITY).await?;
        }
        generation
            .messages
            .forget_sizes_before(generation.marks.durably_spilled.get());
        generation.shared.step_aside(PRIORITY).await
    }

    async fn release_blocks(&self) -> Result<(), Fault> {
        while let Some(bytes) = self.generation.messages.let_go(self.until) {
            self.generation.settle(bytes);
            self.generation.shared.step_aside(PRIORITY).await?;
        }
        Ok(())
    }

    fn check_balances(&self) {
        let (local, shared) = (&self.generation.bytes, &self.generation.shared.bytes);
        if local.is_overdrawn() || shared.is_overdrawn() {
            self.generation.host.report(
                Event::error(c"BytesDurableTooLarge")
                    .detail(c"SharedBytesInput", shared.input.get())
                    .detail(c"SharedBytesDurable", shared.durable.get())
                    .detail(c"LocalBytesInput", local.input.get())
                    .detail(c"LocalBytesDurable", local.durable.get()),
            );
        }
        assert!(!local.is_overdrawn() && !shared.is_overdrawn());
    }

    fn pop_queue(&self) {
        let generation = &self.generation;
        if generation.shared.commits.get() > Version(0)
            && let Some(last) = generation.last_entry_before(self.until.next())
        {
            generation.shared.queue.pop(last.end);
            generation.forget_entries_before(self.until.next());
        }
    }

    fn forget_entries(&self) {
        let generation = &self.generation;
        if generation.shared.commits.get() > Version(0) && !generation.messages.tags().is_empty() {
            generation.forget_entries_before(self.until);
        }
    }
}
