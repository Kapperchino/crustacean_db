use std::{cmp::Ordering, collections::BTreeMap, ops::Range, rc::Rc};

use bytes::{Buf, Bytes};
use crustacean_coordination::{
    codec::{Coded, Document, ProtocolVersion},
    store::{Row, Store},
};
use crustacean_core::version::Version;
use crustacean_runtime::{fault::Fault, host::Host};

use crate::{
    dialect::Dialect,
    generation::Generation,
    key::ConfigKey,
    mutation::{Annotation, Change, Changes, Knob, Mutation, Versioned},
    span::{Moment, Span},
    station::Station,
};

const COORDINATORS: Bytes = Bytes::from_static(b"id");
const COMPACTED: Bytes = Bytes::from_static(b"lastCompactedVersion");
const GENERATION: Bytes = Bytes::from_static(b"currentGeneration");
const REGISTERED: Bytes = Bytes::from_static(b"registered");
const LOCKED: Bytes = Bytes::from_static(b"locked");

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Enrolment {
    Unregistered,
    Registered,
}

impl Coded for Enrolment {
    fn write(&self, output: &mut Vec<u8>) {
        (*self == Self::Registered).write(output);
    }

    fn read(input: &mut Bytes) -> Result<Self, Fault> {
        bool::read(input).map(|registered| match registered {
            true => Self::Registered,
            false => Self::Unregistered,
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Place {
    pub moment: Moment,
    pub index: u32,
}

impl Place {
    pub fn first(moment: Moment) -> Self {
        Self { moment, index: 0 }
    }

    pub fn after(last: Option<Self>, moment: Moment) -> Result<Self, Fault> {
        match last.map(|last| (moment.cmp(&last.moment), last.index)) {
            Some((Ordering::Less, _)) => Err(Fault::violated("mutations ascend by version")),
            Some((Ordering::Equal, index)) => Ok(Self {
                moment,
                index: index + 1,
            }),
            Some((Ordering::Greater, _)) | None => Ok(Self::first(moment)),
        }
    }

    pub fn key(self) -> Bytes {
        let index = self.index.to_be_bytes();
        Section::MUTATIONS.versioned(self.moment, &index)
    }
}

pub struct Section {
    first: &'static [u8],
    end: &'static [u8],
}

impl Section {
    pub const KNOBS: Self = Self {
        first: b"kv/",
        end: b"kv0",
    };
    pub const MUTATIONS: Self = Self {
        first: b"mutation/",
        end: b"mutation0",
    };
    pub const ANNOTATIONS: Self = Self {
        first: b"annotation/",
        end: b"annotation0",
    };
    pub const OVERRIDES: Self = Self {
        first: b"knobOverride/",
        end: b"knobOverride0",
    };

    pub fn everything(&self) -> Range<Bytes> {
        Bytes::from_static(self.first)..Bytes::from_static(self.end)
    }

    pub fn knob(&self, key: &ConfigKey) -> Bytes {
        let document = Document::containing(ProtocolVersion::CURRENT, key);
        [self.first, &document].concat().into()
    }

    pub fn versioned(&self, moment: Moment, suffix: &[u8]) -> Bytes {
        let format = ProtocolVersion::CURRENT.encoded();
        [
            self.first,
            &format,
            &moment.version().0.to_be_bytes(),
            suffix,
        ]
        .concat()
        .into()
    }

    pub fn body(&self, key: &Bytes, host: &impl Host) -> Result<Bytes, Fault> {
        let document = key
            .starts_with(self.first)
            .then(|| key.slice(self.first.len()..))
            .ok_or_else(|| Fault::violated("the key belongs to its section"))?;
        Document::open(document, host).map(|document| document.body)
    }

    pub fn version_of(&self, key: &Bytes, host: &impl Host) -> Result<Version, Fault> {
        let mut body = self.body(key, host)?;
        body.try_get_i64()
            .map(Version)
            .map_err(|_| Fault::violated("the key holds a version"))
    }
}

pub struct Archive<T>(Rc<T>);

impl<T> Clone for Archive<T> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<T: Station> Archive<T> {
    pub fn new(station: Rc<T>) -> Self {
        Self(station)
    }

    pub async fn coordinators(&self) -> Result<u64, Fault> {
        self.recorded(&COORDINATORS, 0).await
    }

    pub async fn generation(&self) -> Result<Generation, Fault> {
        self.recorded(&GENERATION, Generation::default()).await
    }

    pub async fn compacted(&self) -> Result<Version, Fault> {
        self.recorded(&COMPACTED, 0).await.map(Version)
    }

    pub async fn lock(&self) -> Result<Option<u64>, Fault> {
        let stored = self.0.store().read(&LOCKED).await?;
        stored.map_or(Ok(None), |stored| decoded(stored, self.0.host()))
    }

    pub async fn enrolment(&self) -> Result<Enrolment, Fault> {
        let stored = self.0.store().read(&REGISTERED).await?;
        Ok(stored.map_or(Enrolment::Unregistered, |_| Enrolment::Registered))
    }

    pub async fn knob(&self, key: &ConfigKey) -> Result<Option<Knob>, Fault> {
        let stored = self.0.store().read(&Section::KNOBS.knob(key)).await?;
        stored.map(|document| self.0.knob(document)).transpose()
    }

    pub async fn knobs(&self) -> Result<BTreeMap<ConfigKey, Knob>, Fault> {
        let rows = self.0.store().scan(Section::KNOBS.everything()).await?;
        read_knobs(&*self.0, &Section::KNOBS, rows, self.0.host())
    }

    pub async fn changes(&self, span: Span) -> Result<Changes, Fault> {
        Ok(Changes {
            mutations: self.mutations(span).await?,
            annotations: self.annotations(span).await?,
        })
    }

    pub async fn mutations(&self, span: Span) -> Result<Vec<Versioned<Mutation>>, Fault> {
        let rows = self.0.store().scan(mutation_keys(span)).await?;
        rows.into_iter()
            .map(|row| {
                Ok(Versioned {
                    version: Section::MUTATIONS.version_of(&row.key, self.0.host())?,
                    content: self.0.mutation(row.value)?,
                })
            })
            .collect()
    }

    async fn annotations(&self, span: Span) -> Result<Vec<Versioned<Annotation>>, Fault> {
        let rows = self.0.store().scan(annotation_keys(span)).await?;
        rows.into_iter()
            .map(|row| {
                Ok(Versioned {
                    version: Section::ANNOTATIONS.version_of(&row.key, self.0.host())?,
                    content: decoded(row.value, self.0.host())?,
                })
            })
            .collect()
    }

    pub fn keep_coordinators(&self, coordinators: u64) -> Result<(), Fault> {
        self.keep(&COORDINATORS, &coordinators)
    }

    pub fn keep_generation(&self, generation: Generation) -> Result<(), Fault> {
        self.keep(&GENERATION, &generation)
    }

    pub fn keep_compacted(&self, compacted: Version) -> Result<(), Fault> {
        self.keep(&COMPACTED, &compacted.0)
    }

    pub fn keep_lock(&self, lock: Option<u64>) -> Result<(), Fault> {
        self.keep(&LOCKED, &lock)
    }

    pub fn keep_enrolment(&self, enrolment: Enrolment) -> Result<(), Fault> {
        self.keep(&REGISTERED, &enrolment)
    }

    pub fn keep_knob(&self, key: &ConfigKey, knob: &Knob) -> Result<(), Fault> {
        let key = Section::KNOBS.knob(key);
        self.0.store().set(&key, &knob.document)
    }

    pub fn keep_mutation(&self, place: Place, mutation: &Mutation) -> Result<(), Fault> {
        self.0.store().set(&place.key(), &mutation.document)
    }

    pub fn keep_annotation(&self, annotation: &Versioned<Annotation>) -> Result<(), Fault> {
        let moment = Moment::new(annotation.version)?;
        let key = Section::ANNOTATIONS.versioned(moment, &[]);
        self.keep(&key, &annotation.content)
    }

    pub fn apply(&self, mutation: &Mutation) -> Result<(), Fault> {
        match &mutation.change {
            Change::Set(knob) => self.keep_knob(&mutation.key, knob),
            Change::Clear => self.0.store().clear(&Section::KNOBS.knob(&mutation.key)),
        }
    }

    pub fn forget(&self, span: Span) -> Result<(), Fault> {
        self.0.store().clear_range(mutation_keys(span))?;
        self.0.store().clear_range(annotation_keys(span))
    }

    pub async fn commit(&self) -> Result<(), Fault> {
        self.0.store().commit().await
    }

    async fn recorded<V: Coded>(&self, key: &Bytes, initial: V) -> Result<V, Fault> {
        match self.0.store().read(key).await? {
            Some(stored) => decoded(stored, self.0.host()),
            None => {
                self.keep(key, &initial)?;
                self.commit().await?;
                Ok(initial)
            }
        }
    }

    fn keep(&self, key: &Bytes, value: &impl Coded) -> Result<(), Fault> {
        let document = Document::containing(ProtocolVersion::CURRENT, value);
        self.0.store().set(key, &document)
    }
}

pub fn read_knobs(
    dialect: &impl Dialect,
    section: &Section,
    rows: Vec<Row>,
    host: &impl Host,
) -> Result<BTreeMap<ConfigKey, Knob>, Fault> {
    rows.into_iter()
        .map(|row| {
            let key = ConfigKey::decoded(section.body(&row.key, host)?)?;
            dialect.knob(row.value).map(|knob| (key, knob))
        })
        .collect()
}

pub fn decoded<V: Coded>(document: Bytes, host: &impl Host) -> Result<V, Fault> {
    Document::open(document, host).and_then(|document| V::decoded(document.body))
}

pub fn mutation_keys(span: Span) -> Range<Bytes> {
    let Range { start, end } = span.bounds();
    Place::first(start).key()..Place::first(end).key()
}

fn annotation_keys(span: Span) -> Range<Bytes> {
    let Range { start, end } = span.bounds();
    Section::ANNOTATIONS.versioned(start, &[])..Section::ANNOTATIONS.versioned(end, &[])
}
