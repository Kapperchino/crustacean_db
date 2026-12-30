use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    rc::Rc,
};

use crustacean_core::{
    tag::{Locality, Tag},
    version::Version,
};
use crustacean_log::{
    generation::Generation,
    identity::LogId,
    rejoining::Primacy,
    shared::Shared,
    station::{Meter, Milestone, Redirection, Station},
};
use crustacean_log_system::pops::Goal;
use crustacean_native_files::disk::Disk;
use crustacean_redwood_tree::foundation::Mode;
use crustacean_runtime::{
    crew::Crew,
    event::Event,
    fault::Fault,
    host::{Host, Operation},
    promise::Promised,
    trigger::{Trigger, Watched},
};
use crustacean_storage::queue::DiskQueue;
use crustacean_wire::{interface::log::TLogInterface, uid::Uid};
use crustacean_worker::role::{Departure, Ending, Role};
use futures::future::try_join;

use crate::{counters::Counters, household::Household, voice::Voice};

use super::{deadline::Condition, engine::Engine, keeper::Rails, realm::Realm};

pub const COUNTERS: [&std::ffi::CStr; 6] = [
    c"BytesInput",
    c"BytesDurable",
    c"BlockingPeeks",
    c"BlockingPeekTimeouts",
    c"EmptyPeeks",
    c"NonEmptyPeeks",
];

pub fn log_id(id: Uid) -> LogId {
    LogId([id.first, id.second])
}

#[derive(Default)]
pub struct Outlook {
    realm: RefCell<Option<Rc<Realm>>>,
    changed: Trigger,
}

impl Outlook {
    pub fn get(&self) -> Option<Rc<Realm>> {
        self.realm.borrow().clone()
    }

    pub fn set(&self, realm: Option<Realm>) {
        let former = self.realm.replace(realm.map(Rc::new));
        self.changed.fire();
        drop(former);
    }

    pub fn next_change(&self) -> Promised<()> {
        self.changed.next()
    }
}

pub struct Terms {
    pub remote_tag: Tag,
    pub primacy: Primacy,
    pub recruitment: Uid,
}

pub struct Berth {
    pub id: Uid,
    pub terms: Terms,
    pub household: Rc<Household>,
    pub crew: Rc<Crew>,
    pub outlook: Outlook,
    pub counters: Rc<Counters>,
    pub locality: Cell<Locality>,
    pub routers_popped: Cell<Version>,
    pub pop_routers_to: Cell<Version>,
    pub halted: Trigger,
    removed: RefCell<Promised<()>>,
}

impl Berth {
    pub fn new(household: &Rc<Household>, id: Uid, terms: Terms) -> Rc<Self> {
        Rc::new(Self {
            id,
            terms,
            household: household.clone(),
            crew: Rc::default(),
            outlook: Outlook::default(),
            counters: Rc::new(Counters::named(&COUNTERS)),
            locality: Cell::new(Locality::INVALID),
            routers_popped: Cell::new(Version(0)),
            pop_routers_to: Cell::new(Version(0)),
            halted: Trigger::default(),
            removed: RefCell::new(Promised::never()),
        })
    }

    pub fn voice(&self) -> Voice {
        Voice {
            host: self.household.host().clone(),
            id: self.id,
        }
    }

    pub fn rails(&self) -> Rails {
        Rails {
            voice: self.voice(),
            network: self.household.network.clone(),
        }
    }

    pub fn removed(&self) -> Promised<()> {
        self.removed.borrow().clone()
    }

    pub fn follow_removal(&self, removed: Promised<()>) {
        self.removed.replace(removed);
    }

    pub fn remove_after(&self, further: Operation<()>) {
        let both = try_join(self.removed(), further);
        let joined = Promised::launch(self.household.host(), async move { both.await.map(drop) });
        self.removed.replace(joined);
    }

    pub fn pop_routers_now(&self, version: Version, known_committed: Version) {
        if let Some(realm) = self.outlook.get() {
            let goal = Goal {
                up_to: version,
                known_committed,
            };
            realm.pop(self.terms.remote_tag, goal, self.locality.get());
        }
    }
}

pub struct Mooring(pub Rc<Berth>);

impl Station for Mooring {
    fn count(&self, meter: Meter, amount: i64) {
        let place = match meter {
            Meter::BytesInput => 0,
            Meter::BytesDurable => 1,
            Meter::BlockingPeeks => 2,
            Meter::BlockingPeekTimeouts => 3,
            Meter::EmptyPeeks => 4,
            Meter::NonEmptyPeeks => 5,
        };
        let now = self.0.household.host().now();
        self.0.counters.add(now, place, amount);
    }

    fn reach(&self, _milestone: Milestone, _version: Version) {}

    fn measure_blocking(&self, _tag: Tag, _seconds: f64) {}

    fn adopt(&self, work: Operation<()>) {
        self.0.crew.add(work);
    }

    fn pop_routers(&self, version: Version, known_committed: Version) {
        let berth = &self.0;
        let is_wanted = berth.terms.primacy == Primacy::Remote
            || berth.routers_popped.get() < berth.pop_routers_to.get();
        match (is_wanted, berth.outlook.get()) {
            (true, Some(_)) => {
                berth.routers_popped.set(version);
                berth.pop_routers_now(version, known_committed);
            }
            (false, _) | (true, None) => {}
        }
    }

    fn is_removed(&self) -> bool {
        self.0.removed().outcome().is_some()
    }

    fn end(&self) {
        self.0.household.end(Ending {
            role: Role::TransactionLog,
            id: self.0.id,
            reason: "Error".to_owned(),
            departure: Departure::Expected,
            fault: None,
        });
    }

    fn redirect(&self, tag: Tag, to: Version) -> Redirection {
        match self.0.outlook.get() {
            None => Redirection::Unavailable,
            Some(realm) => realm
                .share(tag, to)
                .map_or(Redirection::Unmapped, Redirection::To),
        }
    }
}

pub struct Era {
    pub generation: Rc<Generation<Voice>>,
    pub berth: Rc<Berth>,
    pub interface: TLogInterface,
}

pub struct House {
    pub household: Rc<Household>,
    pub id: Uid,
    pub instance: i64,
    pub shared: Rc<Shared<Voice>>,
    pub engine: Rc<dyn Engine>,
    pub queue: Rc<DiskQueue<Disk>>,
    pub crew: Rc<Crew>,
    pub condition: Rc<Watched<Condition>>,
    pub encryption: Cell<Option<Mode>>,
    pub eras: RefCell<BTreeMap<LogId, Rc<Era>>>,
}

impl House {
    pub fn voice(&self) -> Voice {
        self.shared.host.clone()
    }

    pub fn every_era(&self) -> Vec<Rc<Era>> {
        self.eras.borrow().values().cloned().collect()
    }

    pub fn enroll(&self, era: &Rc<Era>) {
        self.eras
            .borrow_mut()
            .insert(era.generation.settings.id, era.clone());
        self.shared.registry.enroll(era.generation.clone());
    }

    pub fn stop_every_log(&self, successor: Uid) {
        self.every_era().into_iter().for_each(|era| {
            let Era {
                generation, berth, ..
            } = era.as_ref();
            if !generation.stopped.is_settled() {
                let realm = berth.outlook.get();
                let stopped = Event::info(c"TLogStoppedByNewRecruitment")
                    .detail(c"LogId", generation.settings.id)
                    .detail(c"StoppedId", generation.settings.id.to_string())
                    .detail(c"RecruitedId", successor.abbreviated())
                    .detail(c"EndEpoch", i64::from(realm.is_some()));
                self.voice().report(stopped);
                realm
                    .filter(|_| berth.terms.primacy == Primacy::Remote)
                    .into_iter()
                    .for_each(|realm| berth.remove_after(realm.lock_every_log()));
                if !generation.committing.is_settled() {
                    generation.committing.settle(Err(REMOVED));
                }
            }
            generation.retire();
            berth.halted.fire();
            generation.interruptions.interrupt();
        });
    }

    pub fn remove(&self, era: &Era) -> Result<(), Fault> {
        era.generation.depart();
        era.berth.crew.dismiss();
        let forgotten = self.eras.borrow_mut().remove(&era.generation.settings.id);
        drop(forgotten);
        match self.shared.remove(&era.generation) {
            0 => Err(REMOVED),
            _ => Ok(()),
        }
    }
}

pub const REMOVED: Fault = Fault::genuine(crustacean_core::error::ErrorCode::WORKER_REMOVED);
