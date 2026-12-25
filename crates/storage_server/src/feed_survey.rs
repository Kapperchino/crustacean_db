use crustacean_core::version::Version;
use crustacean_runtime::{fault::Fault, host::Operation};

use crate::feed_copy::Custody;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Listed {
    pub emptied: Version,
    pub stopped: Version,
    pub described: Version,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Existence {
    Alive,
    Destroyed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Known {
    pub emptied: Version,
    pub stopped: Version,
    pub custody: Custody,
    pub existence: Existence,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Sighting {
    Expected,
    Unexpected,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Description {
    Current,
    Changed,
}

impl Description {
    fn or(self, other: Self) -> Self {
        match (self, other) {
            (Self::Current, Self::Current) => Self::Current,
            _ => Self::Changed,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Missing {
    pub left_at: Version,
    pub surveyed_at: Version,
}

pub trait Survey: 'static {
    fn version(&self) -> Version;
    fn reached(&self, version: Version) -> Operation<()>;
    fn announce(&self, version: Version);
    fn request(&self, version: Version) -> Operation<()>;
    fn collect_leaving(&self);
    fn drop_destroyed(&self) -> Result<(), Fault>;
    fn listed(&self, index: usize) -> Option<Listed>;
    fn report(&self, index: usize, version: Version);
    fn known(&self, index: usize) -> Option<Known>;
    fn create(&self, index: usize);
    fn sight(&self, index: usize) -> Sighting;
    fn revive(&self, index: usize, version: Version);
    fn stop(&self, index: usize, version: Version);
    fn empty(&self, index: usize, version: Version);
    fn select(&self, index: usize);
    fn describe(&self, index: usize, version: Version) -> Description;
    fn record(&self, index: usize);
    fn missing(&self, index: usize) -> Option<Missing>;
    fn destroy(&self, index: usize);
}

pub async fn survey_feeds(feeds: impl Survey) -> Result<(), Fault> {
    feeds.reached(feeds.version().next()).await?;
    let version = feeds.version();
    feeds.announce(version);
    feeds.request(version).await?;
    feeds.collect_leaving();
    feeds.drop_destroyed()?;
    (0..)
        .map_while(|index| Some((index, feeds.listed(index)?)))
        .try_for_each(|(index, listed)| adopt(&feeds, index, listed, version))?;
    (0..)
        .map_while(|index| Some((index, feeds.missing(index)?)))
        .filter(|(_, missing)| missing.left_at < missing.surveyed_at)
        .for_each(|(index, _)| feeds.destroy(index));
    Ok(())
}

fn adopt(feeds: &impl Survey, index: usize, listed: Listed, version: Version) -> Result<(), Fault> {
    feeds.report(index, version);
    let changed = match feeds.known(index) {
        None => {
            feeds.create(index);
            Some(Description::Changed)
        }
        Some(known) => reconcile(feeds, index, listed, known, version)?,
    };
    if let Some(changed) = changed {
        feeds.select(index);
        if let Description::Changed = changed.or(feeds.describe(index, listed.described)) {
            feeds.record(index);
        }
    }
    Ok(())
}

fn reconcile(
    feeds: &impl Survey,
    index: usize,
    listed: Listed,
    known: Known,
    version: Version,
) -> Result<Option<Description>, Fault> {
    match (feeds.sight(index), known.existence, known.custody) {
        (Sighting::Expected, Existence::Destroyed, _) => {
            Err(Fault::violated("a feed that was leaving is not destroyed"))
        }
        (Sighting::Unexpected, Existence::Destroyed, _) => Ok(None),
        (Sighting::Unexpected, Existence::Alive, Custody::Leaving) => {
            Err(Fault::violated("a feed that is leaving was collected"))
        }
        (Sighting::Expected, Existence::Alive, Custody::Leaving) => {
            feeds.revive(index, version);
            let updated = update(feeds, index, listed, known);
            Ok(Some(updated.or(Description::Changed)))
        }
        (_, Existence::Alive, Custody::Kept) => Ok(Some(update(feeds, index, listed, known))),
    }
}

fn update(feeds: &impl Survey, index: usize, listed: Listed, known: Known) -> Description {
    let stopped = match listed.stopped < known.stopped {
        true => {
            feeds.stop(index, listed.stopped);
            Description::Changed
        }
        false => Description::Current,
    };
    let emptied = match known.emptied < listed.emptied && listed.emptied < feeds.version() {
        true => {
            feeds.empty(index, listed.emptied);
            Description::Changed
        }
        false => Description::Current,
    };
    stopped.or(emptied)
}
