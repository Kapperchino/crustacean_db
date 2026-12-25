use std::{cell::RefCell, rc::Rc};

use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Odds, Operation, Site},
    priority::Priority,
};
use futures::future::{Either, select, try_join};

use crate::{
    codec::{Coded, Document, ProtocolVersion},
    coordinators::{Coordinators, majority},
    state::{CoordinatedState, StateSettings},
    tally::Tally,
};

const CONFLICT: Fault = Fault::genuine(ErrorCode::COORDINATED_STATE_CONFLICT);
const MOVED: Fault = Fault::genuine(ErrorCode::COORDINATORS_CHANGED);
const TIMED_OUT: Fault = Fault::genuine(ErrorCode::NEW_COORDINATORS_TIMED_OUT);
const CREATION_LIMIT: f64 = 30.0;
const HESITATION: f64 = 5.0;
const AFTER_CREATION: Site = Site {
    component: "CoordinatedState",
    number: 5,
};
const AFTER_INTENTION: Site = Site {
    component: "CoordinatedState",
    number: 6,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Residence {
    MaybeTo,
    Active,
    MovingFrom,
    Unrecognised(i32),
}

impl Coded for Residence {
    fn write(&self, output: &mut Vec<u8>) {
        let mode: i32 = match self {
            Self::MaybeTo => 1,
            Self::Active => 2,
            Self::MovingFrom => 3,
            Self::Unrecognised(mode) => *mode,
        };
        mode.write(output);
    }

    fn read(input: &mut Bytes) -> Result<Self, Fault> {
        i32::read(input).map(|mode| match mode {
            1 => Self::MaybeTo,
            2 => Self::Active,
            3 => Self::MovingFrom,
            _ => Self::Unrecognised(mode),
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Movable {
    pub value: Bytes,
    pub residence: Residence,
    pub other: Option<Bytes>,
}

impl Movable {
    pub fn active(value: Bytes) -> Self {
        Self {
            value,
            residence: Residence::Active,
            other: None,
        }
    }

    pub fn stored(contents: Bytes, host: &impl Host) -> Result<Self, Fault> {
        match contents.is_empty() {
            true => Ok(Self::active(contents)),
            false => {
                let document = Document::open(contents.clone(), host)?;
                match document.version < ProtocolVersion::MOVABLE_STATE {
                    true => Ok(Self::active(contents)),
                    false => Self::decoded(document.body),
                }
            }
        }
    }

    pub fn opened(contents: Bytes, host: &impl Host) -> Result<Self, Fault> {
        let document = Document::open(contents, host)?;
        (document.version >= ProtocolVersion::MOVABLE_STATE)
            .then_some(document.body)
            .ok_or_else(|| Fault::violated("the state has a movable format"))
            .and_then(Self::decoded)
    }

    pub fn document(&self) -> Bytes {
        Document::containing(ProtocolVersion::MOVABLE_STATE_V2, self)
    }

    pub fn renamed(self, old_key: &Bytes, new_key: &Bytes) -> Option<Self> {
        let other = self.other?;
        let rest = other.strip_prefix(old_key.as_ref())?;
        Some(Self {
            other: Some([new_key, rest].concat().into()),
            value: self.value,
            residence: self.residence,
        })
    }
}

impl Coded for Movable {
    fn write(&self, output: &mut Vec<u8>) {
        self.value.write(output);
        self.residence.write(output);
        self.other.write(output);
    }

    fn read(input: &mut Bytes) -> Result<Self, Fault> {
        Ok(Self {
            value: Bytes::read(input)?,
            residence: Residence::read(input)?,
            other: Option::read(input)?,
        })
    }
}

#[derive(Clone)]
struct Written {
    value: Bytes,
    document: Bytes,
}

pub struct MovableState<C: Coordinators> {
    coordinators: C,
    settings: StateSettings,
    state: Rc<CoordinatedState<C>>,
    written: RefCell<Option<Written>>,
}

impl<C: Coordinators> MovableState<C> {
    pub fn new(coordinators: C, settings: StateSettings) -> Rc<Self> {
        Rc::new(Self {
            state: CoordinatedState::new(coordinators.clone(), settings),
            coordinators,
            settings,
            written: RefCell::default(),
        })
    }

    pub fn state(&self) -> &Rc<CoordinatedState<C>> {
        &self.state
    }

    pub async fn read(self: Rc<Self>) -> Result<Bytes, Fault> {
        let stored = Movable::stored(self.state.clone().read().await?, self.coordinators.host())?;
        match (stored.residence, stored.other) {
            (Residence::MaybeTo, Some(other)) => {
                let connection = self.coordinators.normalized(&other)?;
                self.move_from(&self.state, &connection, stored.value).await
            }
            (Residence::MaybeTo, None) => Err(Fault::violated("a moving state names its new home")),
            (Residence::Active | Residence::MovingFrom | Residence::Unrecognised(_), _) => {
                Ok(stored.value)
            }
        }
    }

    pub fn replace(&self, value: Bytes) -> impl Future<Output = Result<(), Fault>> + 'static {
        let document = Movable::active(value.clone()).document();
        *self.written.borrow_mut() = Some(Written {
            value,
            document: document.clone(),
        });
        self.state.clone().replace(document)
    }

    pub async fn relocate(self: Rc<Self>, connection: Bytes) -> Result<(), Fault> {
        let connection = self.coordinators.normalized(&connection)?;
        let host = self.coordinators.host();
        let old = CoordinatedState::new(self.coordinators.clone(), self.settings);
        let new = CoordinatedState::new(self.coordinators.elsewhere(&connection)?, self.settings);
        let mut limit = host.pause(CREATION_LIMIT, Priority::DEFAULT_DELAY);
        let written = self
            .written
            .borrow()
            .clone()
            .expect("the state is written before it is moved");
        self.trace(c"StartMove", &connection);
        let occupant = within(&mut limit, new.clone().read()).await?;
        match occupant.is_empty() {
            true => self.trace(c"FinishedRead", &connection),
            false => Err(Fault::violated("the new coordinators are uninitialized"))?,
        }
        let arrival = Movable {
            value: written.value.clone(),
            residence: Residence::MovingFrom,
            other: Some(self.coordinators.connection()),
        };
        within(&mut limit, new.clone().replace(arrival.document())).await?;
        hesitate(host, AFTER_CREATION).await?;
        match old.clone().read().await? == written.document {
            true => self
                .move_from(&old, &connection, written.value)
                .await
                .map(|_| ()),
            false => {
                host.report(Event::info(c"QuorumChangeAbortedByConcurrency"));
                Err(CONFLICT)
            }
        }
    }

    async fn move_from(
        &self,
        state: &Rc<CoordinatedState<C>>,
        connection: &Bytes,
        value: Bytes,
    ) -> Result<Bytes, Fault> {
        let intention = Movable {
            value,
            residence: Residence::MaybeTo,
            other: Some(connection.clone()),
        };
        state.clone().replace(intention.document()).await?;
        hesitate(self.coordinators.host(), AFTER_INTENTION).await?;
        self.trace(c"ChangingQuorum", connection);
        let locked = self.coordinators.lock_configuration();
        try_join(locked, forward_all(&self.coordinators, connection)).await?;
        self.trace(c"ChangedQuorum", connection);
        Err(MOVED)
    }

    fn trace(&self, kind: &'static std::ffi::CStr, connection: &Bytes) {
        self.coordinators
            .host()
            .report(Event::info(kind).detail(c"ConnectionString", connection));
    }
}

pub fn forward_all<C: Coordinators>(coordinators: &C, connection: &Bytes) -> Operation<()> {
    let count = coordinators.count();
    let mut tally =
        Tally::new((0..count).map(|coordinator| coordinators.forward(coordinator, connection)));
    Box::pin(async move { tally.until_given(majority(count)).await })
}

async fn within<T>(
    limit: &mut Operation<()>,
    work: impl Future<Output = Result<T, Fault>>,
) -> Result<T, Fault> {
    let work = std::pin::pin!(work);
    match select(limit, work).await {
        Either::Left((elapsed, _)) => elapsed.and(Err(TIMED_OUT)),
        Either::Right((outcome, _)) => outcome,
    }
}

async fn hesitate(host: &impl Host, site: Site) -> Result<(), Fault> {
    match host.misbehaves(site, Odds::Usual) {
        true => host.pause(HESITATION, Priority::DEFAULT_DELAY).await,
        false => Ok(()),
    }
}
