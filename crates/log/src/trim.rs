use std::rc::Rc;

use crustacean_core::version::Version;
use crustacean_runtime::{fault::Fault, host::Host};
use crustacean_storage::{location::Location, table::Limits};
use futures::future::try_join_all;

use crate::{
    child::Child,
    generation::{Generation, Readiness},
    keys::Method,
    spilled::Spilled,
    tag_log::{Persistence, TagLog},
};

const FIRST_ROW: Limits = Limits {
    rows: 1,
    bytes: 1 << 30,
};

pub struct Trim<H: Host>(pub Rc<Generation<H>>);

impl<H: Host> Trim<H> {
    pub async fn run(self) -> Result<(), Fault> {
        match self.0.marks.readiness.get() {
            Readiness::Initializing => Ok(()),
            Readiness::Initialized => self.trim().await,
        }
    }

    async fn trim(&self) -> Result<(), Fault> {
        let searches: Vec<Child<()>> = self
            .0
            .messages
            .tags()
            .into_iter()
            .map(|log| Search {
                generation: self.0.clone(),
                log,
            })
            .filter(Search::is_needed)
            .map(|search| Child::spawn(search.run()))
            .collect();
        try_join_all(searches).await?;
        self.pop_queue();
        Ok(())
    }

    fn pop_queue(&self) {
        let generation = &self.0;
        let marks = &generation.marks;
        let referring: Vec<Rc<TagLog>> = generation
            .messages
            .tags()
            .into_iter()
            .filter(|log| generation.method(log.tag) == Method::ByReference)
            .collect();
        self.find_least_popped(&referring);
        let in_memory = generation
            .entry_since(marks.spilled.get())
            .map(|(version, place)| (version, place.start))
            .unwrap_or((Version(0), Location::START));
        let (version, location) = referring
            .iter()
            .filter(|log| log.persistence.get() == Persistence::Possible)
            .fold(in_memory, |(version, location), log| {
                (
                    version.min(log.popped.get()),
                    location.min(log.location.get()),
                )
            });
        if generation.shared.commits.get() > Version(0) {
            let committed = generation
                .entry_since(generation.queue_committed.get())
                .map_or(location, |(_, place)| place.start);
            generation.shared.queue.pop(location.min(committed));
            marks
                .queue_popped
                .set(marks.queue_popped.get().max(version));
        }
    }

    fn find_least_popped(&self, logs: &[Rc<TagLog>]) {
        let marks = &self.0.marks;
        marks.least_popped.set(Version::LAST);
        logs.iter()
            .filter(|log| log.persistence.get() == Persistence::Possible || !log.is_empty())
            .for_each(|log| {
                if log.popped.get() < marks.least_popped.get() {
                    marks.least_popped.set(log.popped.get());
                    self.0.least_popped_tag.set(log.tag);
                }
            });
    }
}

struct Search<H: Host> {
    generation: Rc<Generation<H>>,
    log: Rc<TagLog>,
}

impl<H: Host> Search<H> {
    fn is_needed(&self) -> bool {
        self.generation.method(self.log.tag) == Method::ByReference
            && self.log.located_for.get() < self.log.recorded_pop.get()
    }

    async fn run(self) -> Result<(), Fault> {
        let (log, marks) = (&self.log, &self.generation.marks);
        log.located_for.set(log.recorded_pop.get());
        if log.recorded_pop.get() <= marks.spilled.get() {
            self.search_storage().await?;
        }
        let in_memory = log.recorded_pop.get() >= marks.spilled.get()
            || log.persistence.get() == Persistence::Nothing;
        if in_memory {
            self.search_memory();
        }
        Ok(())
    }

    async fn search_storage(&self) -> Result<(), Fault> {
        let (log, generation) = (&self.log, &self.generation);
        let popped = log.recorded_pop.get();
        let range = generation
            .keys()
            .spilled_between(
                Method::ByReference,
                log.tag,
                popped,
                generation.marks.spilled.get().next(),
            )
            .map_err(Fault::genuine)?;
        let rows = generation.shared.storage.scan(&range, FIRST_ROW).await?;
        match rows.first() {
            None => log.persistence.set(Persistence::Nothing),
            Some(row) => Spilled::list(&row.value)?
                .into_iter()
                .find(|spilled| spilled.version >= log.recorded_pop.get())
                .into_iter()
                .for_each(|spilled| log.locate(spilled.version, spilled.start)),
        }
        Ok(())
    }

    fn search_memory(&self) {
        if let Some((version, place)) = self.generation.entry_since(self.log.recorded_pop.get()) {
            self.log.locate(version, place.start);
        }
    }
}
