use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_coordination::{
    ask::Ask,
    codec::{Coded, Document, ProtocolVersion},
    store::Store,
};
use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_runtime::{
    crew::Crew,
    event::{Event, Reporter, Severity},
    fault::Fault,
    host::{Host, Setting},
    priority::Priority,
    promise::Promised,
    tasks::checkpoint,
};
use futures::{
    Stream, StreamExt,
    future::{Either, select},
};

use crate::{
    archive::{Section, decoded, read_knobs},
    dialect::Dialect,
    follower::Snapshot,
    key::ConfigKey,
    mutation::{Change, Knob, Mutation, Versioned},
    path::ConfigPath,
};

const PATH: Bytes = Bytes::from_static(b"configPath");
const SEEN: Bytes = Bytes::from_static(b"lastSeenVersion");
const CHANGED: Fault = Fault::genuine(ErrorCode::LOCAL_CONFIG_CHANGED);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Receipt {
    Snapshot,
    Changes,
    Mutation,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Effect {
    Immediate,
    AfterRestart,
}

pub trait Workplace: Dialect {
    type Host: Host;
    type Store: Store;

    fn host(&self) -> &Self::Host;
    fn store(&self) -> &Self::Store;
    fn count(&self, receipt: Receipt);
    fn parse(&self, name: &Bytes, text: &Bytes) -> Result<Knob, Fault>;
    fn effect_of(&self, name: &Bytes) -> Effect;
    fn turn(&self, name: &Bytes, knob: &Knob) -> Result<(), Fault>;
    fn reset_test_knobs(&self);
}

#[derive(Clone, Debug, PartialEq)]
pub struct Replacement {
    pub snapshot: Snapshot,
    pub version: Version,
    pub restart_delay: f64,
}

impl Coded for Replacement {
    fn write(&self, output: &mut Vec<u8>) {
        self.snapshot.write(output);
        self.version.0.write(output);
        self.restart_delay.write(output);
    }

    fn read(input: &mut Bytes) -> Result<Self, Fault> {
        Ok(Self {
            snapshot: Snapshot::read(input)?,
            version: Version(i64::read(input)?),
            restart_delay: f64::read(input)?,
        })
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Update {
    pub mutations: Vec<Versioned<Mutation>>,
    pub version: Version,
    pub restart_delay: f64,
}

impl Coded for Update {
    fn write(&self, output: &mut Vec<u8>) {
        self.mutations.write(output);
        self.version.0.write(output);
        self.restart_delay.write(output);
    }

    fn read(input: &mut Bytes) -> Result<Self, Fault> {
        Ok(Self {
            mutations: Vec::read(input)?,
            version: Version(i64::read(input)?),
            restart_delay: f64::read(input)?,
        })
    }
}

pub enum LocalRequest {
    Replace(Ask<Replacement, ()>),
    Update(Ask<Update, ()>),
}

#[derive(Clone, Debug, Default)]
pub struct Overrides {
    path: ConfigPath,
    knobs: BTreeMap<ConfigKey, Knob>,
}

impl Overrides {
    pub fn along(path: ConfigPath) -> Self {
        Self {
            path,
            knobs: BTreeMap::new(),
        }
    }

    pub fn path(&self) -> &ConfigPath {
        &self.path
    }

    pub fn set(&mut self, key: ConfigKey, knob: Knob) {
        self.knobs.insert(key, knob);
    }

    pub fn clear(&mut self, key: &ConfigKey) {
        self.knobs.remove(key);
    }

    pub fn install(&self, place: &impl Workplace) -> Result<(), Fault> {
        self.of(None)
            .try_for_each(|(name, knob)| turn_if_valid(place, name, knob))?;
        self.path
            .classes()
            .iter()
            .flat_map(|class| self.of(Some(class)))
            .try_for_each(|(name, knob)| place.turn(name, knob))
    }

    fn of(&self, class: Option<&Bytes>) -> impl Iterator<Item = (&Bytes, &Knob)> {
        self.knobs
            .iter()
            .filter(move |(key, _)| key.class.as_ref() == class)
            .map(|(key, knob)| (&key.knob, knob))
    }
}

struct Desk<P: Workplace> {
    place: P,
    manual: BTreeMap<Bytes, Knob>,
    overrides: RefCell<Overrides>,
    seen: Cell<Version>,
    loading: Crew,
    loaded: RefCell<Option<Promised<()>>>,
}

pub struct LocalConfiguration<P: Workplace>(Rc<Desk<P>>);

impl<P: Workplace> LocalConfiguration<P> {
    pub fn new(place: P, path: ConfigPath, manual: BTreeMap<Bytes, Bytes>) -> Result<Self, Fault> {
        let manual = manual
            .into_iter()
            .map(|(name, text)| Ok(parsed(&place, &name, &text)?.map(|knob| (name, knob))))
            .filter_map(Result::transpose)
            .collect::<Result<_, Fault>>()?;
        Ok(Self(Rc::new(Desk {
            place,
            manual,
            overrides: RefCell::new(Overrides::along(path)),
            seen: Cell::default(),
            loading: Crew::default(),
            loaded: RefCell::default(),
        })))
    }

    pub fn path(&self) -> ConfigPath {
        self.0.path()
    }

    pub fn seen(&self) -> Version {
        self.0.seen.get()
    }

    pub fn load(&self) -> Promised<()> {
        self.0.clone().loaded()
    }

    pub fn update(&self, update: Update) -> impl Future<Output = Result<(), Fault>> + use<P> {
        let desk = self.0.clone();
        async move { desk.extend(update).await }
    }

    pub fn consume<R>(&self, requests: R) -> impl Future<Output = Result<(), Fault>> + use<P, R>
    where
        R: Stream<Item = Result<LocalRequest, Fault>> + Unpin,
    {
        self.0.clone().consume(requests)
    }
}

impl<P: Workplace> Drop for LocalConfiguration<P> {
    fn drop(&mut self) {
        self.0.loading.dismiss();
    }
}

impl<P: Workplace> Desk<P> {
    fn path(&self) -> ConfigPath {
        self.overrides.borrow().path().clone()
    }

    fn loaded(self: Rc<Self>) -> Promised<()> {
        let known = self.loaded.borrow().clone();
        known.unwrap_or_else(|| {
            let loaded = self.loading.launch(self.clone().load());
            *self.loaded.borrow_mut() = Some(loaded.clone());
            loaded
        })
    }

    async fn consume(
        self: Rc<Self>,
        requests: impl Stream<Item = Result<LocalRequest, Fault>> + Unpin,
    ) -> Result<(), Fault> {
        let serving = Box::pin(self.serve(requests));
        match select(serving, self.place.store().failure()).await {
            Either::Left((ended, _)) | Either::Right((ended, _)) => ended
                .and_then(|()| Err(Fault::violated("a local configuration is consumed forever"))),
        }
    }

    async fn serve(
        self: &Rc<Self>,
        mut requests: impl Stream<Item = Result<LocalRequest, Fault>> + Unpin,
    ) -> Result<(), Fault> {
        self.clone().loaded().await?;
        while let Some(request) = requests.next().await.transpose()? {
            match request {
                LocalRequest::Replace(ask) => {
                    self.replace(ask.question).await?;
                    ask.reply.answer(());
                }
                LocalRequest::Update(ask) => {
                    self.extend(ask.question).await?;
                    ask.reply.answer(());
                }
            }
            checkpoint().await;
        }
        Ok(())
    }

    async fn load(self: Rc<Self>) -> Result<(), Fault> {
        let seen = self.stored_version().await?;
        let stored = self.place.store().read(&PATH).await?;
        let stored = stored.map(|stored| decoded::<ConfigPath>(stored, self.place.host()));
        match stored.transpose()? {
            Some(path) if path == self.path() => self.restore().await?,
            Some(_) => {
                self.forget().await?;
                self.keep_path().await?;
            }
            None => self.keep_path().await?,
        }
        self.install(seen)
    }

    async fn stored_version(&self) -> Result<Version, Fault> {
        match self.place.store().read(&SEEN).await? {
            Some(stored) => decoded(stored, self.place.host()).map(Version),
            None => {
                self.keep_version(Version::default())?;
                self.place.store().commit().await?;
                Ok(Version::default())
            }
        }
    }

    async fn restore(&self) -> Result<(), Fault> {
        let section = Section::OVERRIDES;
        let rows = self.place.store().scan(section.everything()).await?;
        let stored = read_knobs(&self.place, &section, rows, self.place.host())?;
        let mut overrides = self.overrides.borrow_mut();
        stored
            .into_iter()
            .for_each(|(key, knob)| overrides.set(key, knob));
        Ok(())
    }

    async fn forget(&self) -> Result<(), Fault> {
        let store = self.place.store();
        store.clear(&PATH)?;
        store.clear_range(Section::OVERRIDES.everything())?;
        store.commit().await
    }

    async fn keep_path(&self) -> Result<(), Fault> {
        let document = Document::containing(ProtocolVersion::CURRENT, &self.path());
        self.place.store().set(&PATH, &document)?;
        self.place.store().commit().await
    }

    fn keep_version(&self, version: Version) -> Result<(), Fault> {
        let document = Document::containing(ProtocolVersion::CURRENT, &version.0);
        self.place.store().set(&SEEN, &document)
    }

    async fn replace(&self, replacement: Replacement) -> Result<(), Fault> {
        let seen = self.seen.get();
        match replacement.version > seen {
            true => self.adopt(replacement).await,
            false => {
                self.place.host().report(
                    Event::new(Severity::Alarm, c"LocalConfigGotOldSnapshot")
                        .detail(c"NewSnapshotVersion", replacement.version.0)
                        .detail(c"LastSeenVersion", seen.0),
                );
                Ok(())
            }
        }
    }

    async fn adopt(&self, replacement: Replacement) -> Result<(), Fault> {
        self.place.count(Receipt::Snapshot);
        let store = self.place.store();
        store.clear_range(Section::OVERRIDES.everything())?;
        let effect = replacement
            .snapshot
            .0
            .into_iter()
            .map(|(key, knob)| self.keep_knob(key, knob))
            .try_fold(Effect::Immediate, |effect, next| {
                next.map(|next| stronger(effect, next))
            })?;
        self.finish(effect, replacement.version, replacement.restart_delay)
            .await
    }

    async fn extend(&self, update: Update) -> Result<(), Fault> {
        self.place.count(Receipt::Changes);
        let effect = update
            .mutations
            .into_iter()
            .map(|mutation| self.receive(mutation))
            .try_fold(Effect::Immediate, |effect, next| {
                next.map(|next| stronger(effect, next))
            })?;
        self.finish(effect, update.version, update.restart_delay)
            .await
    }

    fn receive(&self, mutation: Versioned<Mutation>) -> Result<Effect, Fault> {
        let seen = self.seen.get();
        match mutation.version > seen {
            true => self.apply(mutation),
            false => {
                self.place.host().report(
                    Event::new(Severity::Alarm, c"LocalConfigGotRepeatedChange")
                        .by(Reporter::Nobody)
                        .detail(c"NewChangeVersion", mutation.version.0)
                        .detail(c"LastSeenVersion", seen.0),
                );
                Ok(Effect::Immediate)
            }
        }
    }

    fn apply(&self, mutation: Versioned<Mutation>) -> Result<Effect, Fault> {
        self.place.count(Receipt::Mutation);
        self.place.host().report(addition(&mutation));
        let Mutation { key, change, .. } = mutation.content;
        match change {
            Change::Set(knob) => self.keep_knob(key, knob),
            Change::Clear => {
                self.place.store().clear(&Section::OVERRIDES.knob(&key))?;
                self.overrides.borrow_mut().clear(&key);
                Ok(self.place.effect_of(&key.knob))
            }
        }
    }

    fn keep_knob(&self, key: ConfigKey, knob: Knob) -> Result<Effect, Fault> {
        let place = Section::OVERRIDES.knob(&key);
        self.place.store().set(&place, &knob.document)?;
        let effect = self.place.effect_of(&key.knob);
        self.overrides.borrow_mut().set(key, knob);
        Ok(effect)
    }

    async fn finish(
        &self,
        effect: Effect,
        version: Version,
        restart_delay: f64,
    ) -> Result<(), Fault> {
        self.keep_version(version)?;
        self.place.store().commit().await?;
        match effect {
            Effect::Immediate => self.install(version),
            Effect::AfterRestart => {
                if restart_delay > 0.0 {
                    let delay = self
                        .place
                        .host()
                        .pause(restart_delay, Priority::DEFAULT_DELAY);
                    delay.await?;
                }
                Err(CHANGED)
            }
        }
    }

    fn install(&self, version: Version) -> Result<(), Fault> {
        self.seen.set(version);
        match self.place.host().setting() {
            Setting::Simulated => self.place.reset_test_knobs(),
            Setting::Real => {}
        }
        self.overrides.borrow().install(&self.place)?;
        self.manual
            .iter()
            .try_for_each(|(name, knob)| self.place.turn(name, knob))
    }
}

fn turn_if_valid(place: &impl Workplace, name: &Bytes, knob: &Knob) -> Result<(), Fault> {
    place.turn(name, knob).or_else(|fault| match fault.code {
        ErrorCode::INVALID_OPTION_VALUE => {
            place.host().report(
                Event::new(Severity::Alarm, c"InvalidKnobOptionValue")
                    .by(Reporter::Nobody)
                    .detail(c"KnobName", name)
                    .detail(c"KnobValue", &knob.text),
            );
            Ok(())
        }
        _ => Err(fault),
    })
}

fn parsed(place: &impl Workplace, name: &Bytes, text: &Bytes) -> Result<Option<Knob>, Fault> {
    place.parse(name, text).map(Some).or_else(|fault| {
        let complaint = match fault.code {
            ErrorCode::INVALID_OPTION => Event::new(Severity::Alarm, c"UnrecognizedKnobOption")
                .by(Reporter::Nobody)
                .detail(c"Knob", name),
            ErrorCode::INVALID_OPTION_VALUE => Event::new(Severity::Alarm, c"InvalidKnobValue")
                .by(Reporter::Nobody)
                .detail(c"Knob", name)
                .detail(c"Value", text),
            _ => Err(fault)?,
        };
        place.host().report(complaint);
        Ok(None)
    })
}

fn stronger(left: Effect, right: Effect) -> Effect {
    match (left, right) {
        (Effect::Immediate, Effect::Immediate) => Effect::Immediate,
        (Effect::AfterRestart, _) | (_, Effect::AfterRestart) => Effect::AfterRestart,
    }
}

fn addition(mutation: &Versioned<Mutation>) -> Event {
    let Mutation { key, change, .. } = &mutation.content;
    let event = Event::info(c"LocalConfigAddingChange")
        .detail(c"ConfigClass", key.class_label())
        .detail(c"Version", mutation.version.0)
        .detail(c"KnobName", &key.knob);
    match change {
        Change::Set(knob) => event
            .detail(c"Op", "Set".to_owned())
            .detail(c"KnobValue", &knob.text),
        Change::Clear => event,
    }
}
