use std::{cell::Cell, rc::Rc};

use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    crew::Crew,
    event::Event,
    fault::Fault,
    host::{Host, Odds, Operation, Site},
    priority::Priority,
    question::Question,
};
use futures::future::pending;

use crate::{
    coordinators::{Coordinators, majority},
    generation::Generation,
    register::Register,
    tally::Tally,
};

const CONFLICT: Fault = Fault::genuine(ErrorCode::COORDINATED_STATE_CONFLICT);
const COMPONENT: &str = "CoordinatedState";
const BEFORE_READ: Site = site(1);
const AFTER_READ: Site = site(2);
const BEFORE_WRITE: Site = site(3);
const AFTER_WRITE: Site = site(4);

const fn site(number: u32) -> Site {
    Site {
        component: COMPONENT,
        number,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Slowness {
    Occasional,
    Constant,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Lag {
    pub slowness: Slowness,
    pub longest: f64,
}

impl Lag {
    pub fn occurs(&self, host: &impl Host, site: Site) -> bool {
        self.slowness == Slowness::Constant || host.misbehaves(site, Odds::Usual)
    }

    pub fn wait(&self, host: &impl Host) -> Operation<()> {
        host.pause(self.longest * host.uniform(), Priority::DEFAULT_DELAY)
    }

    pub async fn suffer(&self, host: &impl Host, site: Site) -> Result<(), Fault> {
        match self.occurs(host, site) {
            true => self.wait(host).await,
            false => Ok(()),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct StateSettings {
    pub lag: Lag,
    pub conflict_interval: f64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stage {
    Fresh,
    Reading,
    Read(Lease),
    Replacing,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum History {
    Blank,
    Written,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Hope {
    Possible,
    Doomed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Lease {
    generation: Generation,
    history: History,
    hope: Hope,
}

impl Lease {
    fn granted(generation: Generation, seen: &Register) -> Self {
        Self {
            generation,
            history: match seen.written.number {
                0 => History::Blank,
                _ => History::Written,
            },
            hope: Hope::Possible,
        }
        .after(seen)
    }

    fn after(self, seen: &Register) -> Self {
        match seen.written > self.generation {
            true => Self {
                hope: Hope::Doomed,
                ..self
            },
            false => self,
        }
    }

    fn witnesses(&self, count: usize) -> usize {
        match self.history {
            History::Blank => count,
            History::Written => majority(count),
        }
    }
}

pub fn consensus<'a>(
    replies: impl Iterator<Item = &'a Register>,
    count: usize,
) -> Option<Register> {
    let (blank, written): (Vec<_>, Vec<_>) =
        replies.partition(|register| register.written.number == 0);
    let deciding = match (
        blank.len() >= count.div_ceil(2),
        written.len() >= majority(count),
    ) {
        (true, _) => blank,
        (false, true) => written,
        (false, false) => Vec::new(),
    };
    deciding
        .into_iter()
        .max_by_key(|register| (register.written, register.promised))
        .cloned()
}

pub struct CoordinatedState<C: Coordinators> {
    coordinators: C,
    settings: StateSettings,
    stage: Cell<Stage>,
    highest: Cell<u64>,
    crew: Crew,
}

impl<C: Coordinators> CoordinatedState<C> {
    pub fn new(coordinators: C, settings: StateSettings) -> Rc<Self> {
        Rc::new(Self {
            coordinators,
            settings,
            stage: Cell::new(Stage::Fresh),
            highest: Cell::new(0),
            crew: Crew::default(),
        })
    }

    pub fn highest_seen(&self) -> u64 {
        self.highest.get()
    }

    pub fn close(&self) {
        self.crew.dismiss();
    }

    pub async fn read(self: Rc<Self>) -> Result<Bytes, Fault> {
        assert_eq!(self.stage.replace(Stage::Reading), Stage::Fresh);
        let latest = self.poll(Generation::ZERO).await?;
        let generation = Generation {
            number: self.notice(&latest) + 1,
            owner: self.coordinators.fresh_identity(),
        };
        self.highest.set(generation.number);
        let seen = self.poll(generation).await?;
        self.notice(&seen);
        self.stage
            .set(Stage::Read(Lease::granted(generation, &seen)));
        Ok(seen.value.unwrap_or_default())
    }

    pub async fn conflict(self: Rc<Self>) -> Result<(), Fault> {
        let mut lease = self.lease();
        while lease.hope == Hope::Possible {
            self.coordinators
                .host()
                .pause(self.settings.conflict_interval, Priority::DEFAULT_DELAY)
                .await?;
            let seen = self.poll(Generation::ZERO).await?;
            match self.stage.get() {
                Stage::Replacing => pending().await,
                Stage::Fresh | Stage::Reading | Stage::Read(_) => {}
            }
            self.notice(&seen);
            lease = lease.after(&seen);
        }
        Ok(())
    }

    pub async fn replace(self: Rc<Self>, value: Bytes) -> Result<(), Fault> {
        let lease = self.lease();
        self.stage.set(Stage::Replacing);
        let generation = lease.generation;
        let newest = self.write(&lease, value).await?;
        self.coordinators.host().report(
            Event::info(c"CoordinatedStateSet")
                .detail(c"Gen", generation.number as i64)
                .detail(c"Wgen", newest.number as i64)
                .detail(c"Genu", generation.owner.label())
                .detail(c"Wgenu", newest.owner.label())
                .detail(c"Cgen", self.highest.get() as i64),
        );
        match newest == generation {
            true => Ok(()),
            false => {
                self.highest.set(self.highest.get().max(newest.number));
                Err(CONFLICT)
            }
        }
    }

    fn lease(&self) -> Lease {
        match self.stage.get() {
            Stage::Read(lease) => lease,
            stage => panic!("the state must have been read, but it is {stage:?}"),
        }
    }

    fn notice(&self, seen: &Register) -> u64 {
        let highest = self
            .highest
            .get()
            .max(seen.written.number)
            .max(seen.promised.number);
        self.highest.set(highest);
        highest
    }

    async fn poll(&self, generation: Generation) -> Result<Register, Fault> {
        let count = self.coordinators.count();
        let replies = (0..count).map(|coordinator| {
            let (coordinators, lag) = (self.coordinators.clone(), self.settings.lag);
            self.crew.launch(async move {
                lag.suffer(coordinators.host(), BEFORE_READ).await?;
                let Question {
                    answer,
                    request: _request,
                } = coordinators.read(coordinator, generation);
                let register = answer.await?;
                lag.suffer(coordinators.host(), AFTER_READ).await?;
                Ok(register)
            })
        });
        Tally::new(replies)
            .until(|tally| consensus(tally.given(), count))
            .await
    }

    async fn write(&self, lease: &Lease, value: Bytes) -> Result<Generation, Fault> {
        let count = self.coordinators.count();
        let generation = lease.generation;
        let replies = (0..count).map(|coordinator| {
            let (coordinators, lag) = (self.coordinators.clone(), self.settings.lag);
            let value = value.clone();
            self.crew.launch(async move {
                lag.suffer(coordinators.host(), BEFORE_WRITE).await?;
                let Question {
                    answer,
                    request: _request,
                } = coordinators.write(coordinator, generation, &value);
                let newest = answer.await?;
                lag.suffer(coordinators.host(), AFTER_WRITE).await?;
                Ok(newest)
            })
        });
        let mut tally = Tally::new(replies);
        tally.until_given(lease.witnesses(count)).await?;
        Ok(tally.given().copied().max().unwrap_or_default())
    }
}
