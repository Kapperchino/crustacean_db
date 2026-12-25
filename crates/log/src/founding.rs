use std::rc::Rc;

use crustacean_core::tag::Locality;
use crustacean_runtime::{event::Event, fault::Fault, host::Host, priority::Priority};
use crustacean_storage::table::Row;

use crate::{
    edition::{DeadlineUse, Records},
    generation::Generation,
    keys::{FORMAT, Field},
    shared::Shared,
};

pub struct Notes<H: Host>(pub Rc<Shared<H>>);

impl<H: Host> Notes<H> {
    pub async fn found(self) -> Result<(), Fault> {
        let shared = self.0.clone();
        shared
            .host
            .report(Event::info(c"TLogInitPersistentStorageStart"));
        self.write(Row {
            key: FORMAT.into(),
            value: shared.edition.records.format().into(),
        })
        .await?;
        shared
            .host
            .report(Event::info(c"TLogInitPersistentStorageDone"));
        Ok(())
    }

    pub async fn write(self, row: Row) -> Result<(), Fault> {
        let lock = self.0.storage_lock.clone();
        let _permit = lock.take(1, Priority::DEFAULT_YIELD).await?;
        self.0.storage.set(&row.key, &row.value);
        self.0.storage.commit().await
    }
}

pub struct Founding<H: Host>(pub Rc<Generation<H>>);

impl<H: Host> Founding<H> {
    pub async fn run(self) -> Result<(), Fault> {
        let generation = self.0;
        let shared = &generation.shared;
        let lock = shared.storage_lock.clone();
        let _permit = lock.take(1, Priority::DEFAULT_YIELD).await?;
        let records = shared.edition.records;
        if let Records::Assumed(_) = records {
            shared.storage.set(FORMAT, records.format());
        }
        Self::describe(&generation)
            .into_iter()
            .filter(|(field, _)| records.include(*field))
            .for_each(|(field, value)| {
                shared.storage.set(&generation.keys().field(field), &value);
            });
        generation.start_tags();
        generation.host.report(Event::info(c"TLogInitCommit"));
        shared
            .commit(DeadlineUse::WhenFounding, shared.tuning.longest_creation)
            .await
    }

    fn describe(generation: &Generation<H>) -> [(Field, Vec<u8>); 8] {
        let (marks, settings) = (&generation.marks, &generation.settings);
        let Locality(locality) = marks.locality.get();
        let version = generation.version.get().0;
        let known_committed = marks.known_committed.get().0;
        let recovery_count = marks.recovery_count.get();
        let spill_type = settings.spill_type as u32;
        [
            (Field::Version, version.to_le_bytes().into()),
            (Field::KnownCommitted, known_committed.to_le_bytes().into()),
            (Field::Locality, locality.to_le_bytes().into()),
            (Field::RouterTags, settings.router_tags.to_le_bytes().into()),
            (Field::StateTags, settings.state_tags.to_le_bytes().into()),
            (Field::RecoveryCount, recovery_count.to_le_bytes().into()),
            (Field::Protocol, settings.protocol.to_le_bytes().into()),
            (Field::SpillType, spill_type.to_le_bytes().into()),
        ]
    }
}
