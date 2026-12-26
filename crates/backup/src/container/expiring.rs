use std::collections::VecDeque;

use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_runtime::{
    event::Severity,
    fault::Fault,
    host::{Host, Operation},
};

use crate::{
    container::{
        describing::{Description, NONE, Relative, describe},
        entry::{LogEntry, Restorability},
        listing::{Logs, list_ranges},
        property::Property,
        shelf::Shelf,
    },
    file::depot::Depth,
    trace::unsigned,
};

pub const REFUSED: Fault = Fault::genuine(ErrorCode(2316));

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Insistence {
    Careful,
    Forced,
}

pub trait Witness {
    fn enter(&self, step: &'static str, files: Option<i64>);
    fn advance(&self);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Expiry {
    pub end: Version,
    pub restorable_from: Version,
    pub insistence: Insistence,
}

struct Kept {
    end: Version,
    log: Option<usize>,
}

impl Kept {
    fn of(logs: &[LogEntry], end: Version) -> Self {
        let last =
            logs.iter()
                .enumerate()
                .reduce(|last, file| match file.1.span() > last.1.span() {
                    true => file,
                    false => last,
                });
        match last.filter(|(_, last)| last.end > end) {
            None => Self { end, log: None },
            Some((index, last)) => Self {
                end: last.begin,
                log: Some(index),
            },
        }
    }
}

fn first_part(description: &Description) -> Version {
    description.expired_end.unwrap_or(Version(0))
}

impl Expiry {
    fn is_safe(&self, description: &Description) -> bool {
        description.snapshots.iter().any(|snapshot| {
            snapshot.restorability == Restorability::Restorable
                && snapshot.begin >= self.end
                && snapshot.end <= self.restorable_from
        })
    }

    pub async fn run<S: Shelf>(
        self,
        shelf: &S,
        witness: Option<impl Witness>,
    ) -> Result<(), Fault> {
        let enter = |step, files| {
            let witness = witness.as_ref();
            witness
                .into_iter()
                .for_each(|witness| witness.enter(step, files));
        };
        enter("Describing backup", Some(0));
        shelf.host().report(
            unsigned(Severity::Info, c"BackupContainerFileSystemExpire1")
                .detail(c"URL", shelf.url())
                .detail(c"ExpireEndVersion", self.end.0)
                .detail(c"RestorableBeginVersion", self.restorable_from.0),
        );
        let description = describe(shelf, Depth::Surface, self.end).await?;
        let latest = description.logs.map(|logs| logs.end);
        let resolved = |version, name| Relative { version, name }.resolve(shelf.host(), latest);
        let expiry = Self {
            end: resolved(self.end, c"ExpireEndVersion")?,
            restorable_from: resolved(self.restorable_from, c"RestorableBeginVersion")?,
            ..self
        };
        let is_new = expiry.end > description.expired_end.unwrap_or(NONE);
        let is_allowed = expiry.insistence == Insistence::Forced || expiry.is_safe(&description);
        match (expiry.restorable_from < expiry.end, is_new, is_allowed) {
            (true, _, _) | (false, true, false) => Err(REFUSED),
            (false, false, _) => Ok(()),
            (false, true, true) => expiry.expire(shelf, description, &witness, enter).await,
        }
    }

    async fn expire<S: Shelf>(
        self,
        shelf: &S,
        description: Description,
        witness: &Option<impl Witness>,
        enter: impl Fn(&'static str, Option<i64>),
    ) -> Result<(), Fault> {
        let since = first_part(&description);
        shelf.host().report(
            unsigned(Severity::Info, c"BackupContainerFileSystemExpire2")
                .detail(c"URL", shelf.url())
                .detail(c"ExpireEndVersion", self.end.0)
                .detail(c"RestorableBeginVersion", self.restorable_from.0)
                .detail(c"ScanBeginVersion", since.0),
        );
        enter("Listing files", None);
        let through = Version(self.end.0 - 1);
        let (logs, ranges) = futures::try_join!(
            Logs::list(shelf, since, through),
            list_ranges(shelf, since, through),
        )?;
        let logs = logs.all();
        let Kept { end, log: kept } = Kept::of(&logs, self.end);
        let logs = logs.into_iter().enumerate();
        let logs = logs.filter(|(index, _)| Some(*index) != kept);
        let ranges = ranges.into_iter().filter(|file| file.version < end);
        let snapshots = description.snapshots.into_iter();
        let snapshots = snapshots.filter(|file| file.end < end);
        let doomed: Vec<String> = logs
            .map(|(_, file)| file.name)
            .chain(ranges.map(|file| file.name))
            .chain(snapshots.map(|file| file.name))
            .collect();
        enter("Initial metadata update", None);
        raise(shelf, Property::UNRELIABLE_END, end).await?;
        enter("Deleting files", Some(doomed.len() as i64));
        delete(shelf, doomed, witness).await?;
        enter("Final metadata update", Some(0));
        raise(shelf, Property::EXPIRED_END, end).await
    }
}

async fn raise<S: Shelf>(shelf: &S, property: Property, end: Version) -> Result<(), Fault> {
    let stored = property.read(shelf).await?;
    match stored.unwrap_or(Version(0)) < end {
        true => property.write(shelf, end).await,
        false => Ok(()),
    }
}

async fn delete<S: Shelf>(
    shelf: &S,
    mut doomed: Vec<String>,
    witness: &Option<impl Witness>,
) -> Result<(), Fault> {
    let limit = shelf.knobs().concurrent_deletions as usize;
    let mut running: VecDeque<Operation<()>> = VecDeque::new();
    while !doomed.is_empty() || !running.is_empty() {
        let started = limit.saturating_sub(running.len()).min(doomed.len());
        let started = doomed.split_off(doomed.len() - started);
        running.extend(started.iter().rev().map(|path| shelf.delete(path)));
        let target = match doomed.is_empty() {
            true => 0,
            false => limit - 1,
        };
        let finished = running.len().saturating_sub(target);
        for deletion in running.drain(..finished) {
            deletion.await?;
            witness.as_ref().into_iter().for_each(Witness::advance);
        }
    }
    Ok(())
}
