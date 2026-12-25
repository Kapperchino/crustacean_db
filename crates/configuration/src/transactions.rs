use std::{collections::BTreeSet, rc::Rc};

use bytes::Bytes;
use crustacean_coordination::{ask::Ask, codec::Coded};
use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_runtime::fault::Fault;

use crate::{
    archive::Archive,
    generation::Generation,
    key::ConfigKey,
    mutation::{Annotation, Change, Changes, Knob, Mutation, Versioned},
    recorder::Recorder,
    setback::{Setback, deliver},
    span::Span,
    station::{Station, Tally},
};

const MOVED: Setback = Setback::refused(ErrorCode::COORDINATORS_CHANGED);
const OUTDATED: Setback = Setback::refused(ErrorCode::TRANSACTION_TOO_OLD);
const UNCERTAIN: Setback = Setback::refused(ErrorCode::COMMIT_UNKNOWN_RESULT);
const CONFLICTED: Setback = Setback::refused(ErrorCode::NOT_COMMITTED);

pub struct Opening {
    pub coordinators: u64,
    pub seen: Option<Version>,
}

impl Coded for Opening {
    fn write(&self, output: &mut Vec<u8>) {
        self.coordinators.write(output);
        self.seen.map(|seen| seen.0).write(output);
    }

    fn read(input: &mut Bytes) -> Result<Self, Fault> {
        Ok(Self {
            coordinators: u64::read(input)?,
            seen: Option::read(input)?.map(Version),
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Session {
    pub coordinators: u64,
    pub generation: Generation,
}

impl Coded for Session {
    fn write(&self, output: &mut Vec<u8>) {
        self.coordinators.write(output);
        self.generation.write(output);
    }

    fn read(input: &mut Bytes) -> Result<Self, Fault> {
        Ok(Self {
            coordinators: u64::read(input)?,
            generation: Generation::read(input)?,
        })
    }
}

pub struct Lookup {
    pub session: Session,
    pub key: ConfigKey,
}

impl Coded for Lookup {
    fn write(&self, output: &mut Vec<u8>) {
        self.session.write(output);
        self.key.write(output);
    }

    fn read(input: &mut Bytes) -> Result<Self, Fault> {
        Ok(Self {
            session: Session::read(input)?,
            key: ConfigKey::read(input)?,
        })
    }
}

pub struct Commit {
    pub session: Session,
    pub mutations: Vec<Mutation>,
    pub annotation: Annotation,
}

impl Commit {
    fn changes(self) -> Changes {
        let version = self.session.generation.live;
        Changes {
            mutations: self
                .mutations
                .into_iter()
                .map(|content| Versioned { version, content })
                .collect(),
            annotations: vec![Versioned {
                version,
                content: self.annotation,
            }],
        }
    }
}

impl Coded for Commit {
    fn write(&self, output: &mut Vec<u8>) {
        self.session.write(output);
        self.mutations.write(output);
        self.annotation.write(output);
    }

    fn read(input: &mut Bytes) -> Result<Self, Fault> {
        Ok(Self {
            session: Session::read(input)?,
            mutations: Vec::read(input)?,
            annotation: Annotation::read(input)?,
        })
    }
}

pub struct ClassListing {
    pub session: Session,
    pub class: Option<Bytes>,
}

impl Coded for ClassListing {
    fn write(&self, output: &mut Vec<u8>) {
        self.session.write(output);
        self.class.write(output);
    }

    fn read(input: &mut Bytes) -> Result<Self, Fault> {
        Ok(Self {
            session: Session::read(input)?,
            class: Option::read(input)?,
        })
    }
}

pub enum TransactionRequest {
    Open(Ask<Opening, Generation>),
    Get(Ask<Lookup, Option<Knob>>),
    Commit(Ask<Commit, ()>),
    Classes(Ask<Session, Vec<Bytes>>),
    Knobs(Ask<ClassListing, Vec<Bytes>>),
}

pub struct Transactions<T: Station> {
    station: Rc<T>,
    archive: Archive<T>,
    recorder: Rc<Recorder<T>>,
}

impl<T: Station> Transactions<T> {
    pub fn new(station: Rc<T>, recorder: Rc<Recorder<T>>) -> Self {
        Self {
            archive: Archive::new(station.clone()),
            station,
            recorder,
        }
    }

    pub async fn handle(&self, request: TransactionRequest) -> Result<(), Fault> {
        match request {
            TransactionRequest::Open(ask) => {
                self.station.count(Tally::GetGenerationRequests);
                deliver(ask.reply, self.open(ask.question).await)
            }
            TransactionRequest::Get(ask) => {
                self.station.count(Tally::GetValueRequests);
                deliver(ask.reply, self.get(ask.question).await)
            }
            TransactionRequest::Commit(ask) => deliver(ask.reply, self.commit(ask.question).await),
            TransactionRequest::Classes(ask) => {
                deliver(ask.reply, self.classes(ask.question).await)
            }
            TransactionRequest::Knobs(ask) => deliver(ask.reply, self.knobs(ask.question).await),
        }
    }

    async fn open(&self, opening: Opening) -> Result<Generation, Setback> {
        self.recognise(opening.coordinators).await?;
        let generation = self.archive.generation().await?.successor(opening.seen)?;
        self.archive.keep_generation(generation)?;
        self.archive.commit().await?;
        Ok(generation)
    }

    async fn get(&self, lookup: Lookup) -> Result<Option<Knob>, Setback> {
        self.admit(lookup.session).await?;
        let stored = self.archive.knob(&lookup.key).await?;
        let span = Span::through(lookup.session.generation.committed, self.station.host())?;
        let latest = self
            .archive
            .mutations(span)
            .await?
            .into_iter()
            .map(|mutation| mutation.content)
            .rfind(|mutation| mutation.key == lookup.key);
        Ok(match latest.map(|mutation| mutation.change) {
            None => stored,
            Some(Change::Set(knob)) => Some(knob),
            Some(Change::Clear) => None,
        })
    }

    async fn classes(&self, session: Session) -> Result<Vec<Bytes>, Setback> {
        self.admit(session).await?;
        let stored = self.archive.knobs().await?;
        let recent = self.uncompacted(session).await?;
        let classes: BTreeSet<Bytes> = stored
            .into_keys()
            .chain(recent.into_iter().map(|mutation| mutation.content.key))
            .filter_map(|key| key.class)
            .collect();
        Ok(classes.into_iter().collect())
    }

    async fn knobs(&self, listing: ClassListing) -> Result<Vec<Bytes>, Setback> {
        self.admit(listing.session).await?;
        let stored = self.archive.knobs().await?;
        let recent = self.uncompacted(listing.session).await?;
        let known: BTreeSet<Bytes> = stored
            .into_keys()
            .filter(|key| key.class == listing.class)
            .map(|key| key.knob)
            .collect();
        let knobs = recent
            .into_iter()
            .map(|mutation| mutation.content)
            .filter(|mutation| mutation.key.class == listing.class)
            .fold(known, |mut known, mutation| {
                match mutation.change {
                    Change::Set(_) => known.insert(mutation.key.knob),
                    Change::Clear => known.remove(&mutation.key.knob),
                };
                known
            });
        Ok(knobs.into_iter().collect())
    }

    async fn commit(&self, commit: Commit) -> Result<(), Setback> {
        let Session {
            coordinators,
            generation,
        } = commit.session;
        self.unlocked().await?;
        self.recognise(coordinators).await?;
        let current = self.archive.generation().await?;
        (generation.committed == current.committed)
            .then_some(())
            .ok_or(UNCERTAIN)
            .and(
                (generation.live == current.live)
                    .then_some(())
                    .ok_or(CONFLICTED),
            )
            .inspect_err(|_| self.station.count(Tally::FailedCommits))?;
        self.recorder
            .record(&commit.changes(), Generation::at(generation.live))
            .await?;
        Ok(())
    }

    async fn uncompacted(&self, session: Session) -> Result<Vec<Versioned<Mutation>>, Setback> {
        let compacted = self.archive.compacted().await?;
        let span = Span::new(compacted, session.generation.committed, self.station.host())?;
        Ok(self.archive.mutations(span).await?)
    }

    async fn admit(&self, session: Session) -> Result<(), Setback> {
        self.unlocked().await?;
        self.recognise(session.coordinators).await?;
        (self.archive.generation().await? == session.generation)
            .then_some(())
            .ok_or(OUTDATED)
    }

    async fn unlocked(&self) -> Result<(), Setback> {
        self.archive.lock().await?.map_or(Ok(()), |_| Err(MOVED))
    }

    async fn recognise(&self, coordinators: u64) -> Result<(), Setback> {
        (self.archive.coordinators().await? == coordinators)
            .then_some(())
            .ok_or(MOVED)
    }
}
