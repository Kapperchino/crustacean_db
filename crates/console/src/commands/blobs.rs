use std::pin::pin;

use bytes::Bytes;
use crustacean_backup::database::{Privilege, Selection, Transaction};
use crustacean_core::{
    key::{KeyRange, successor},
    protocol::Direction,
    version::Version,
};
use crustacean_runtime::{fault::Fault, host::Host, priority::Priority};
use futures::future::{Either, select};

use crate::{
    commands::attempts::attempt,
    desk::{Desk, Granule, Verdict},
    number,
    text::printable,
};

const SYSTEM: &[u8] = b"\xff";
const LATEST: Version = Version(i64::MAX);
const FEW_GRANULES: i32 = 2;
const PATIENCE: f64 = 5.0;
const PATIENCE_MESSAGE: &str = "Waiting for purge to complete. (interrupting this wait with CTRL+C will not cancel the purge)\n";
const READER: &[Privilege] = &[Privilege::ReadSystemKeys];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Deed {
    Start,
    Stop,
    Flush,
    Compact,
    Restore,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Force {
    Careful,
    Forced,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Task {
    Switch(Deed),
    Purge(Force),
    Check,
    Rewrite(Deed),
}

struct Subject<'a> {
    asked: [&'a Bytes; 2],
    range: KeyRange,
}

impl Task {
    fn named(word: &[u8]) -> Option<Self> {
        match word {
            b"start" => Some(Self::Switch(Deed::Start)),
            b"stop" => Some(Self::Switch(Deed::Stop)),
            b"purge" => Some(Self::Purge(Force::Careful)),
            b"forcepurge" => Some(Self::Purge(Force::Forced)),
            b"check" => Some(Self::Check),
            b"flush" => Some(Self::Rewrite(Deed::Flush)),
            b"compact" => Some(Self::Rewrite(Deed::Compact)),
            _ => None,
        }
    }

    fn announcement(self) -> (&'static str, &'static str) {
        match self {
            Self::Purge(Force::Careful) => ("Purging", ""),
            Self::Purge(Force::Forced) => ("Purging", " (force)"),
            _ => ("Checking", ""),
        }
    }
}

fn shown([begin, end]: [&Bytes; 2]) -> String {
    format!("[{} - {})", printable(begin), printable(end))
}

fn bounds(range: &KeyRange) -> String {
    shown([range.begin(), range.end()])
}

fn placed(prefix: Option<&Bytes>, key: &Bytes) -> Bytes {
    let prefix = prefix.map_or(&b""[..], |prefix| prefix);
    [prefix, key].concat().into()
}

fn at(version: Option<Version>) -> String {
    version.map_or_else(String::new, |version| format!(" @ {}", version.0))
}

fn version(words: &[Bytes]) -> Option<Option<Version>> {
    match words {
        [] => Some(None),
        [word, ..] => number::whole(word).map(|number| Some(Version(number))),
    }
}

async fn switch(desk: &impl Desk, deed: Deed, subject: &Subject<'_>) -> Result<Verdict, Fault> {
    let name = match deed {
        Deed::Start => "Starting",
        _ => "Stopping",
    };
    let asked = shown(subject.asked);
    desk.tell(&format!("{name} blobbify range for {asked}\n"));
    let verdict = desk.order_blobs(deed, &subject.range, None).await?;
    desk.tell(&match verdict {
        Verdict::Done => format!("{name} updated blob range {asked} succeeded\n"),
        _ => format!("{name} blobbify range for {asked} failed\n"),
    });
    Ok(verdict)
}

async fn latest(desk: &impl Desk) -> Result<Version, Fault> {
    let version = attempt(desk, &[], async |transaction| {
        transaction.read_version().await
    });
    let version = version.await?;
    desk.tell(&format!("Resolved latest read version as {}\n", version.0));
    Ok(version)
}

async fn purge(
    desk: &impl Desk,
    range: &KeyRange,
    version: Option<Version>,
    force: Force,
) -> Result<(), Fault> {
    let version = match version {
        Some(version) => version,
        None => latest(desk).await?,
    };
    let key = desk.purge(range, version, force).await?;
    let purged = format!("for {} @ {}\n", bounds(range), version.0);
    desk.tell(&format!("Blob purge registered {purged}"));
    let impatient = desk.host().pause(PATIENCE, Priority::DEFAULT_DELAY);
    match select(pin!(desk.purged(&key)), pin!(impatient)).await {
        Either::Left((done, _)) => done,
        Either::Right((rested, done)) => {
            rested?;
            desk.tell(PATIENCE_MESSAGE);
            done.await
        }
    }?;
    desk.tell(&format!("Blob purge complete {purged}"));
    Ok(())
}

async fn verify(desk: &impl Desk, range: &KeyRange, version: Option<Version>) -> Result<(), Fault> {
    let start = desk.host().timer();
    let version = desk.verify_blobs(range, version).await?;
    let elapsed = desk.host().timer() - start;
    desk.tell(&format!(
        "Blob check complete for {} @ {} in {elapsed:.6} seconds\n",
        bounds(range),
        version.0
    ));
    Ok(())
}

async fn rewrite(
    desk: &impl Desk,
    range: &KeyRange,
    version: Option<Version>,
    deed: Deed,
) -> Result<(), Fault> {
    let start = desk.host().timer();
    let ending = match desk.order_blobs(deed, range, version).await? {
        Verdict::Done => "succeeded",
        _ => "failed",
    };
    let elapsed = desk.host().timer() - start;
    desk.tell(&format!(
        "Blob Flush {} {ending} in {elapsed:.6} seconds\n",
        bounds(range)
    ));
    Ok(())
}

async fn perform(
    desk: &impl Desk,
    task: Task,
    subject: &Subject<'_>,
    rest: &[Bytes],
) -> Result<Verdict, Fault> {
    match (task, version(rest)) {
        (Task::Switch(deed), _) if rest.is_empty() => switch(desk, deed, subject).await,
        (Task::Switch(_), _) | (_, None) => Ok(Verdict::Misused),
        (task, Some(version)) => {
            let (name, force) = task.announcement();
            let (asked, at) = (shown(subject.asked), at(version));
            desk.tell(&format!("{name} blob range {asked}{force}{at}\n"));
            match task {
                Task::Purge(force) => purge(desk, &subject.range, version, force).await?,
                Task::Rewrite(deed) => rewrite(desk, &subject.range, version, deed).await?,
                _ => verify(desk, &subject.range, version).await?,
            }
            Ok(Verdict::Done)
        }
    }
}

pub async fn manage(desk: &impl Desk, words: &[Bytes]) -> Result<Verdict, Fault> {
    match &words[1..] {
        [name, begin, end, rest @ ..] if rest.len() < 2 => {
            let prefix = desk.tenant_prefix()?;
            let last = placed(prefix.as_ref(), end);
            match (&last[..] > SYSTEM, begin >= end, Task::named(name)) {
                (true, _, _) => {
                    let end = printable(end);
                    desk.tell(&format!(
                        "Cannot blobbify system keyspace! Problematic End Key: {end}\n"
                    ));
                    Ok(Verdict::Failed)
                }
                (_, true, _) => {
                    desk.tell(&format!("Invalid blob range {}\n", shown([begin, end])));
                    Ok(Verdict::Done)
                }
                (_, _, None) => Ok(Verdict::Misused),
                (_, _, Some(task)) => {
                    let first = placed(prefix.as_ref(), begin);
                    let subject = Subject {
                        asked: [begin, end],
                        range: KeyRange::new(first, last).map_err(Fault::genuine)?,
                    };
                    perform(desk, task, &subject, rest).await
                }
            }
        }
        _ => Ok(Verdict::Misused),
    }
}

pub async fn restore(desk: &impl Desk, words: &[Bytes]) -> Result<Verdict, Fault> {
    let version = match &words[1..] {
        [] => Some(None),
        [word] => number::leading(word).map(|number| Some(Version(number))),
        _ => None,
    };
    match version {
        None => Ok(Verdict::Misused),
        Some(version) => {
            let everything = KeyRange::until_key(Bytes::from_static(SYSTEM));
            let verdict = desk
                .order_blobs(Deed::Restore, &everything, version)
                .await?;
            desk.tell(match verdict {
                Verdict::Done => "Started blob restore for the full cluster. Please use 'status details' command to check progress.\n",
                _ => "Fail to start a new blob restore while there is a pending one.\n",
            });
            Ok(verdict)
        }
    }
}

impl Granule {
    fn origin(&self) -> &'static str {
        match self.parents.len() {
            0 => "root",
            1 => "split",
            _ => "merge",
        }
    }

    fn is_settled(&self, version: Option<Version>) -> bool {
        self.parents.is_empty() || version.is_some_and(|version| self.version <= version)
    }

    fn parent(&self, key: &Bytes) -> Option<(KeyRange, Version)> {
        let place = self.boundaries.iter().position(|begin| begin <= key)?;
        let [begin, end] = [place, place + 1].map(|place| self.boundaries.get(place).cloned());
        let range = KeyRange::new(begin?, end?).ok()?;
        Some((range, *self.parents.get(place)?))
    }

    fn description(&self) -> String {
        format!(
            "{}) {}\n\t{}\n\t{}\n({})\n\n",
            self.version.0,
            self.id,
            printable(self.range.begin()),
            printable(self.range.end()),
            self.origin()
        )
    }
}

async fn newest(desk: &impl Desk, active: &KeyRange) -> Result<Option<Granule>, Fault> {
    let [begin, end] = [Version(0), LATEST].map(|version| desk.granule_key(active, version));
    let range = KeyRange::new(begin?, end?).map_err(Fault::genuine)?;
    let selection = Selection {
        rows: Some(1),
        direction: Direction::Reverse,
        ..Selection::from(&range)
    };
    let rows = attempt(desk, READER, async |transaction| {
        transaction.select(&selection).await
    });
    let row = rows.await?.every().into_iter().next();
    row.map(|row| desk.granule(&row.key, &row.value))
        .transpose()
}

async fn predecessor(
    desk: &impl Desk,
    granule: &Granule,
    key: &Bytes,
) -> Result<Option<Granule>, Fault> {
    let (range, version) = granule
        .parent(key)
        .ok_or_else(|| Fault::violated("a parent granule holds the key"))?;
    let place = desk.granule_key(&range, version)?;
    let stored = attempt(desk, READER, async |transaction| {
        transaction.get(&place).await
    });
    let stored = stored.await?;
    stored
        .map(|stored| desk.granule(&place, &stored))
        .transpose()
}

async fn show_history(
    desk: &impl Desk,
    key: &Bytes,
    version: Option<Version>,
) -> Result<Verdict, Fault> {
    let name = printable(key);
    desk.tell(&format!(
        "Printing blob history for {name}{}\n",
        at(version)
    ));
    let place = KeyRange::new(key.clone(), successor(key)).map_err(Fault::genuine)?;
    let active = attempt(desk, &[], async |transaction| {
        desk.granules(transaction, &place, FEW_GRANULES).await
    });
    match &active.await?[..] {
        [] => {
            desk.tell(&format!("No active granule for {name}\n"));
            Ok(Verdict::Failed)
        }
        [active] => {
            desk.tell(&format!("Active granule: {}\n", bounds(active)));
            let mut next = newest(desk, active).await?;
            desk.tell(match next {
                None => "No history entry found\n",
                Some(_) => "History:\n\n",
            });
            let ending = next.as_ref().map(|_| "Done\n");
            while let Some(granule) = next {
                desk.tell(&granule.description());
                next = match granule.is_settled(version) {
                    true => None,
                    false => predecessor(desk, &granule, key).await?,
                };
            }
            ending.into_iter().for_each(|ending| desk.tell(ending));
            Ok(Verdict::Done)
        }
        _ => Err(Fault::violated("a key lies in one granule")),
    }
}

pub async fn trace(desk: &impl Desk, words: &[Bytes]) -> Result<Verdict, Fault> {
    match &words[1..] {
        [subject, key, rest @ ..] if rest.len() < 2 => {
            (subject == "history")
                .then_some(())
                .ok_or_else(|| Fault::violated("tokens[1] == \"history\"_sr"))?;
            let key = placed(desk.tenant_prefix()?.as_ref(), key);
            match (version(rest), &key[..] >= SYSTEM) {
                (None, _) => Ok(Verdict::Misused),
                (_, true) => {
                    desk.tell("No blob history for system keyspace\n");
                    Ok(Verdict::Failed)
                }
                (Some(version), false) => show_history(desk, &key, version).await,
            }
        }
        _ => Ok(Verdict::Misused),
    }
}

#[cfg(test)]
mod tests {
    use crustacean_backup::uid::Uid;

    use super::*;

    fn granule(parents: &[i64], boundaries: &[&'static str]) -> Granule {
        Granule {
            id: Uid([1, 2]),
            range: KeyRange::new("a".into(), "z".into()).expect("an ordered range"),
            version: Version(9),
            parents: parents.iter().map(|version| Version(*version)).collect(),
            boundaries: boundaries.iter().map(|key| Bytes::from(*key)).collect(),
        }
    }

    #[test]
    fn a_granule_names_its_origin_and_parent() {
        let split = granule(&[4], &["a", "m"]);
        let parent = KeyRange::new("a".into(), "m".into()).expect("an ordered range");
        assert_eq!(split.origin(), "split");
        assert_eq!(split.parent(&"c".into()), Some((parent, Version(4))));
        assert_eq!(granule(&[], &[]).origin(), "root");
        assert_eq!(granule(&[4, 5], &["a", "m", "z"]).origin(), "merge");
        assert_eq!(split.parent(&"A".into()), None);
    }

    #[test]
    fn a_history_ends_at_the_wanted_version_or_the_root() {
        let split = granule(&[4], &["a", "m"]);
        assert!(!split.is_settled(None));
        assert!(!split.is_settled(Some(Version(8))));
        assert!(split.is_settled(Some(Version(9))));
        assert!(granule(&[], &[]).is_settled(None));
    }

    #[test]
    fn a_version_is_a_whole_number() {
        assert_eq!(version(&[]), Some(None));
        assert_eq!(version(&["12".into()]), Some(Some(Version(12))));
        assert_eq!(version(&["12x".into()]), None);
    }
}
