use std::rc::Rc;

use crustacean_runtime::{
    event::{Event, Reporter},
    fault::Fault,
    host::Host,
    permits::{Permit, Permits},
    priority::Priority,
};

use crate::{
    archive::{Archive, Place},
    generation::Generation,
    mutation::{Change, Changes, Mutation, Versioned},
    span::Moment,
    station::{Station, Tally},
};

pub struct Recorder<T: Station> {
    station: Rc<T>,
    archive: Archive<T>,
    turns: Rc<Permits<T::Host>>,
}

impl<T: Station> Recorder<T> {
    pub fn new(station: Rc<T>) -> Rc<Self> {
        Rc::new(Self {
            archive: Archive::new(station.clone()),
            turns: Permits::new(station.host().clone(), 1),
            station,
        })
    }

    pub async fn turn(&self) -> Result<Permit<T::Host>, Fault> {
        self.turns.clone().take(1, Priority::DEFAULT_YIELD).await
    }

    pub async fn record(&self, changes: &Changes, generation: Generation) -> Result<(), Fault> {
        let _turn = self.turn().await?;
        changes
            .mutations
            .iter()
            .filter(|mutation| mutation.version <= generation.committed)
            .try_fold(None, |last, mutation| {
                let place = Place::after(last, Moment::new(mutation.version)?)?;
                self.note(mutation);
                self.archive
                    .keep_mutation(place, &mutation.content)
                    .map(|()| Some(place))
            })?;
        changes
            .annotations
            .iter()
            .try_for_each(|annotation| self.archive.keep_annotation(annotation))?;
        self.archive.keep_generation(generation)?;
        self.archive.commit().await?;
        self.station.count(Tally::SuccessfulCommits);
        Ok(())
    }

    fn note(&self, mutation: &Versioned<Mutation>) {
        let Versioned { version, content } = mutation;
        match &content.change {
            Change::Set(knob) => {
                self.station.host().report(
                    Event::info(c"ConfigNodeSetting")
                        .by(Reporter::Nobody)
                        .detail(c"ConfigClass", content.key.class_label())
                        .detail(c"KnobName", &content.key.knob)
                        .detail(c"Value", &knob.text)
                        .detail(c"Version", version.0),
                );
                self.station.count(Tally::SetMutations);
            }
            Change::Clear => self.station.count(Tally::ClearMutations),
        }
    }
}
