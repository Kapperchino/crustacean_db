use std::{cell::Cell, future::pending, rc::Rc, time::Duration};

use bytes::Bytes;
use crustacean_backup::database::{Database, Dialect, Privilege, Transaction, persevere};
use crustacean_core::version::Version;
use crustacean_management::maintenance::EVERY_FAILURE;
use crustacean_runtime::{
    event::{Event, Repetition, Severity},
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use futures::{FutureExt, select_biased};

use crate::{fitness::Calling, roster::ServerId, tracker::Answer};

pub type TransactionOf<D> = <D as Database>::Transaction;

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Health {
    pub failed: Answer,
    pub undesired: Answer,
    pub misconfigured: Answer,
    pub wiggling: Answer,
}

impl Health {
    pub const SOUND: Self = Self {
        failed: Answer::No,
        undesired: Answer::No,
        misconfigured: Answer::No,
        wiggling: Answer::No,
    };

    pub fn is_unhealthy(self) -> Answer {
        self.failed.or(self.undesired)
    }

    pub fn label(self) -> &'static str {
        match (self.failed, self.undesired, self.wiggling) {
            (Answer::Yes, _, _) => "Failed",
            (Answer::No, Answer::Yes, _) => "Undesired",
            (Answer::No, Answer::No, Answer::Yes) => "Wiggling",
            (Answer::No, Answer::No, Answer::No) => "Healthy",
        }
    }
}

#[repr(i32)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Recorded {
    Nothing,
    Healthy,
    Unhealthy,
}

#[repr(i32)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Change {
    Fewer = -1,
    More = 1,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Vacancy {
    pub fresh_versions: i64,
    pub recheck_delay: f64,
}

pub trait Vitals: 'static {
    type Host: Host;
    type Database: Database;

    fn host(&self) -> &Self::Host;
    fn database(&self) -> Self::Database;
    fn server(&self) -> ServerId;
    fn calling(&self) -> Calling;
    fn address(&self) -> String;
    fn zone(&self) -> Option<Bytes>;
    fn sheltered_zone(&self) -> Option<Bytes>;
    fn shelter_changed(&self) -> Operation<()>;
    fn is_shelter_settled(&self) -> Answer;
    fn end_shelter(&self);
    fn forget_shelter(&self);
    fn recorded(&self) -> Recorded;
    fn record(&self, health: Health);
    fn count_unhealthy(&self, change: Change);
    fn recruit_again(&self);
    fn want_teams(&self);
    fn revived(&self) -> Operation<()>;
    fn lost(&self) -> Operation<()>;
    fn is_available(&self) -> Answer;
    fn vacancy(&self) -> Vacancy;
    fn is_vacant(&self, transaction: &TransactionOf<Self::Database>) -> Operation<Answer>;
    fn shards(&self) -> i32;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Shelter {
    Absent,
    Own,
    Everywhere,
    Elsewhere,
}

impl Shelter {
    fn over(vitals: &impl Vitals) -> Self {
        let sheltered = vitals.sheltered_zone();
        match &sheltered {
            None => Self::Absent,
            Some(_) if vitals.zone() == sheltered => Self::Own,
            Some(zone) if zone == EVERY_FAILURE => Self::Everywhere,
            Some(_) => Self::Elsewhere,
        }
    }

    fn covers(self) -> Answer {
        match self {
            Self::Own | Self::Everywhere => Answer::Yes,
            Self::Absent | Self::Elsewhere => Answer::No,
        }
    }
}

enum Pulse {
    Shifted,
    Vacated,
    ShelterChanged,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Watch {
    Kept,
    Over,
}

struct Monitor<V> {
    vitals: V,
    health: Rc<Cell<Health>>,
    added: Version,
}

impl<V: Vitals> Monitor<V> {
    fn report(&self, event: Event) {
        self.vitals.host().report(event);
    }

    fn note_ignored(&self, moment: &'static str, repetition: Repetition) {
        self.report(
            Event::info(c"SSFailureTracker")
                .repeated(repetition)
                .detail(c"IgnoredFailure", moment)
                .detail(c"ServerID", self.vitals.server().short())
                .detail(c"Status", self.health.get().label()),
        );
    }

    fn set_failed(&self, failed: Answer) {
        self.health.set(Health {
            failed,
            ..self.health.get()
        });
    }

    fn take_shelter(&self) -> Answer {
        let shelter = Shelter::over(&self.vitals);
        match shelter.covers() {
            Answer::Yes => self.set_failed(Answer::No),
            Answer::No => {}
        }
        if shelter == Shelter::Everywhere {
            self.note_ignored(
                "BeforeChooseWhen",
                Repetition::OncePer(Duration::from_secs(1)),
            );
        }
        shelter.covers()
    }

    fn count(&self) {
        let vitals = &self.vitals;
        let change = match (
            vitals.calling(),
            vitals.recorded(),
            self.health.get().is_unhealthy(),
        ) {
            (Calling::Storage, Recorded::Unhealthy, Answer::No) => {
                Some((Change::Fewer, Event::info(c"StorageServerBecomeHealthy")))
            }
            (Calling::Storage, Recorded::Nothing | Recorded::Healthy, Answer::Yes) => Some((
                Change::More,
                Event::new(Severity::Warning, c"StorangeServerUnhealthy"),
            )),
            _ => None,
        };
        if let Some((change, event)) = change {
            self.report(
                event
                    .detail(c"ServerID", vitals.server().short())
                    .detail(c"ServerIpAddress", vitals.address()),
            );
            vitals.count_unhealthy(change);
        }
    }

    fn publish(&self) {
        let vitals = &self.vitals;
        let health = self.health.get();
        vitals.record(health);
        if health.failed == Answer::Yes {
            self.report(
                Event::info(c"RestartRecruiting")
                    .detail(c"FailedServerID", vitals.server().short())
                    .detail(c"IsTSS", (vitals.calling() == Calling::Twin) as i64),
            );
            vitals.recruit_again();
        }
    }

    async fn vacated(&self) -> Result<(), Fault> {
        match self.health.get().is_unhealthy() {
            Answer::Yes => await_vacancy(&self.vitals, self.added).await,
            Answer::No => pending().await,
        }
    }

    async fn feel(&self, sheltered: Answer) -> Result<Pulse, Fault> {
        let shifted = match (self.health.get().failed, sheltered) {
            (Answer::Yes, _) => self.vitals.revived(),
            (Answer::No, Answer::No) => self.vitals.lost(),
            (Answer::No, Answer::Yes) => pending().boxed_local(),
        };
        let mut shifted = shifted.fuse();
        let mut vacated = self.vacated().boxed_local().fuse();
        let mut changed = self.vitals.shelter_changed().fuse();
        select_biased! {
            shifted = shifted => shifted.map(|()| Pulse::Shifted),
            vacated = vacated => vacated.map(|()| Pulse::Vacated),
            changed = changed => changed.map(|()| Pulse::ShelterChanged),
        }
    }

    fn excuse(&self) {
        let vitals = &self.vitals;
        let sheltered = vitals.sheltered_zone();
        match (sheltered, vitals.is_shelter_settled()) {
            (Some(zone), _) if zone == EVERY_FAILURE => {
                self.note_ignored("InsideChooseWhen", Repetition::Every);
                self.set_failed(Answer::No);
            }
            (Some(_), Answer::Yes) => {
                vitals.end_shelter();
                self.report(Event::info(c"MaintenanceZoneCleared"));
                vitals.forget_shelter();
            }
            (Some(_), Answer::No) | (None, _) => {}
        }
    }

    fn shift(&self) {
        let vitals = &self.vitals;
        match self.health.get().failed {
            Answer::Yes => self.set_failed(Answer::No),
            Answer::No => {
                self.set_failed(Answer::Yes);
                self.excuse();
            }
        }
        if self.health.get().is_unhealthy() == Answer::No {
            vitals.want_teams();
        }
        let event = Event::new(Severity::Debug, c"StatusMapChange");
        vitals.host().mention(event, |event| {
            event
                .detail(c"ServerID", vitals.server().short())
                .detail(c"Status", self.health.get().label())
                .detail(c"Available", (vitals.is_available() == Answer::Yes) as i64)
        });
    }

    async fn turn(&self) -> Result<Watch, Fault> {
        let sheltered = self.take_shelter();
        self.count();
        self.publish();
        match self.feel(sheltered).await? {
            Pulse::Shifted => {
                self.shift();
                Ok(Watch::Kept)
            }
            Pulse::Vacated => Ok(Watch::Over),
            Pulse::ShelterChanged => Ok(Watch::Kept),
        }
    }
}

pub async fn monitor(
    vitals: impl Vitals,
    health: Rc<Cell<Health>>,
    added: Version,
) -> Result<(), Fault> {
    let monitor = Monitor {
        vitals,
        health,
        added,
    };
    while monitor.turn().await? == Watch::Kept {}
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Tenancy {
    Occupied,
    Vacant,
}

async fn look<V: Vitals>(
    vitals: &V,
    transaction: &TransactionOf<V::Database>,
    added: Version,
) -> Result<Tenancy, Fault> {
    let vacancy = vitals.vacancy();
    let version = transaction.read_version().await?;
    let vacant = match version.0 > added.0 + vacancy.fresh_versions {
        true => {
            let vacant = vitals.is_vacant(transaction).await?;
            let shards = vitals.shards();
            let event = Event::new(Severity::Verbose, c"WaitForAllDataRemoved").unnamed();
            vitals.host().mention(event, |event| {
                event
                    .detail(c"Server", vitals.server().short())
                    .detail(c"CanRemove", (vacant == Answer::Yes) as i64)
                    .detail(c"Shards", shards as i64)
            });
            match (shards, vacant) {
                (..0, _) => Err(Fault::violated("a server holds no fewer than zero shards"))?,
                (0, vacant) => vacant,
                _ => Answer::No,
            }
        }
        false => Answer::No,
    };
    match vacant {
        Answer::Yes => Ok(Tenancy::Vacant),
        Answer::No => {
            let host = vitals.host();
            host.pause(vacancy.recheck_delay, Priority::DATA_DISTRIBUTION)
                .await?;
            transaction.reset()?;
            Ok(Tenancy::Occupied)
        }
    }
}

pub async fn await_vacancy(vitals: &impl Vitals, added: Version) -> Result<(), Fault> {
    let transaction = vitals.database().begin(Dialect::ReadsItsWrites);
    let privileges = [Privilege::FirstInLine, Privilege::SystemKeys];
    let mut tenancy = Tenancy::Occupied;
    while tenancy == Tenancy::Occupied {
        tenancy = persevere(&transaction, &privileges, async |transaction| {
            look(vitals, transaction, added).await
        })
        .await?;
    }
    Ok(())
}
