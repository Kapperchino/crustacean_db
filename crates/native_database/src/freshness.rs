use std::{
    cell::{Cell, RefCell},
    rc::Rc,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
};

use crustacean_backup::database::{Dialect, Transaction};
use crustacean_core::version::Version;
use crustacean_native_client::{
    batching::Contact,
    read_version::{Renewing, renew},
};
use crustacean_native_network::station::Native;
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Hosted, Operation},
    priority::Priority,
};
use crustacean_wire::{domain::Flag, interface::proxy::GetReadVersionReply};
use futures::{FutureExt, TryFutureExt};

use crate::{
    database::{Acquaintance, NativeDatabase},
    transaction::NativeTransaction,
    tuning::{Regard, Tuning},
    versions::Urgency,
};

const SKIP_CACHE: i32 = 1_102;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Upkeep {
    #[default]
    Missing,
    Running,
}

#[derive(Clone, Copy, Debug, Default, PartialEq)]
struct Confirmation {
    version: Version,
    time: f64,
}

#[derive(Default)]
pub struct Common(Mutex<Confirmation>);

impl Common {
    fn known(&self) -> MutexGuard<'_, Confirmation> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn confirm(&self, version: Version, time: f64) {
        let mut known = self.known();
        if version >= known.version {
            *known = Confirmation {
                version,
                time: known.time.max(time),
            };
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Sharing {
    #[default]
    Alone,
    WithOtherDatabases,
}

#[derive(Default)]
pub struct Memory {
    common: RefCell<Arc<Common>>,
    sharing: Cell<Sharing>,
    contacted: Cell<f64>,
    batch_throttled: Cell<Option<f64>>,
    default_throttled: Cell<Option<f64>>,
    upkeep: Cell<Upkeep>,
}

impl Memory {
    pub fn sharing(&self) -> Sharing {
        self.sharing.get()
    }

    pub fn share(&self) -> Arc<Common> {
        self.sharing.set(Sharing::WithOtherDatabases);
        self.common.borrow().clone()
    }

    pub fn adopt(&self, common: Arc<Common>) {
        self.sharing.set(Sharing::WithOtherDatabases);
        self.common.replace(common);
    }

    pub fn confirm(&self, version: Version, time: f64) {
        self.common.borrow().confirm(version, time);
    }

    fn confirmed(&self) -> f64 {
        self.common.borrow().known().time
    }

    pub fn learn(&self, reply: &GetReadVersionReply, asked: f64, now: f64) {
        self.contacted.set(asked);
        self.confirm(reply.version, asked);
        [
            (reply.batch_throttled, &self.batch_throttled),
            (reply.default_throttled, &self.default_throttled),
        ]
        .into_iter()
        .filter(|(flag, _)| *flag == Flag::On)
        .for_each(|(_, throttled)| throttled.set(Some(now)));
    }

    fn has_cooled_down(&self, urgency: Urgency, now: f64, tuning: &Tuning) -> bool {
        let throttled = match urgency {
            Urgency::Immediate => None,
            Urgency::Batch => self.batch_throttled.get(),
            Urgency::Default => self.default_throttled.get(),
        };
        throttled.is_none_or(|since| now - since > tuning.throttle_memory)
    }

    fn fresh(&self, now: f64, tuning: &Tuning) -> Option<Version> {
        let Confirmation { version, time } = *self.common.borrow().known();
        let is_fresh = now - time <= tuning.freshness.longest_lag;
        (is_fresh && version != Version::default()).then_some(version)
    }

    pub fn recall(&self, database: &NativeDatabase, urgency: Urgency) -> Option<Version> {
        let now = database.host().now();
        let tuning = database.tuning();
        let is_usable =
            tuning.cache == Regard::Heeded && self.has_cooled_down(urgency, now, tuning);
        match is_usable {
            false => None,
            true => {
                if self.upkeep.replace(Upkeep::Running) == Upkeep::Missing {
                    let renewer = Renewer(Rc::new(Workshop {
                        host: database.host().clone(),
                        database: database.acquaintance(),
                        transaction: RefCell::default(),
                        pause: Cell::new(tuning.first_pause),
                        tuning: *tuning,
                    }));
                    database.employ(renew(renewer, tuning.freshness));
                }
                self.fresh(now, tuning)
            }
        }
    }
}

struct Workshop {
    host: Native,
    database: Acquaintance,
    transaction: RefCell<Option<NativeTransaction>>,
    pause: Cell<f64>,
    tuning: Tuning,
}

#[derive(Clone)]
struct Renewer(Rc<Workshop>);

impl Hosted for Renewer {
    type Host = Native;

    fn host(&self) -> &Native {
        &self.0.host
    }
}

impl Renewer {
    fn remembered(&self, moment: impl Fn(&Memory) -> f64) -> f64 {
        let database = self.0.database.meet();
        database.map_or(0.0, |database| moment(database.memory()))
    }

    fn work(&self, ask: impl FnOnce(&NativeTransaction) -> Operation<()>) -> Operation<()> {
        let transaction = self.0.transaction.borrow().clone();
        let asked = transaction.as_ref().map(ask);
        async move { asked.ok_or(Fault::CANCELLED)?.await }.boxed_local()
    }
}

impl Renewing for Renewer {
    fn is_off(&self) -> bool {
        false
    }

    fn refresh(&self) -> Operation<()> {
        self.0.transaction.take();
        let renewer = self.clone();
        async move {
            renewer.pause(0.0, Priority::DEFAULT_DELAY).await?;
            let database = renewer.0.database.meet().ok_or(Fault::CANCELLED)?;
            let transaction = NativeTransaction::begin(&database, Dialect::Native);
            transaction.option(SKIP_CACHE, None)?;
            renewer.0.transaction.replace(Some(transaction));
            Ok(())
        }
        .boxed_local()
    }

    fn confirmed(&self) -> f64 {
        self.remembered(Memory::confirmed)
    }

    fn contacted(&self) -> f64 {
        self.remembered(|memory| memory.contacted.get())
    }

    fn describe(&self, contact: Contact, now: f64) {
        let before = Event::new(Severity::Debug, c"BackgroundGrvUpdaterBefore").unnamed();
        self.report(
            before
                .detail(c"CurTime", now)
                .detail(c"LastTime", contact.confirmed)
                .detail(c"GrvDelay", contact.delay)
                .detail(c"Gap", now - contact.confirmed)
                .detail(
                    c"Bound",
                    self.0.tuning.freshness.longest_lag - contact.delay,
                ),
        );
    }

    fn read_version(&self) -> Operation<()> {
        self.work(|transaction| transaction.read_version().map_ok(drop).boxed_local())
    }

    fn renewed(&self, asked: f64, delay: f64) {
        if let Some(database) = self.0.database.meet() {
            database.memory().contacted.set(asked);
        }
        self.0.pause.set(self.0.tuning.first_pause);
        let renewed = Event::new(Severity::Debug, c"BackgroundGrvUpdaterSuccess").unnamed();
        self.report(renewed.detail(c"GrvDelay", delay));
    }

    fn lament(&self, fault: Fault) {
        self.report(
            Event::info(c"BackgroundGrvUpdaterTxnError")
                .unnamed()
                .because(fault),
        );
    }

    fn recover(&self, fault: Fault) -> Operation<()> {
        self.work(|transaction| transaction.recover(fault))
    }

    fn back_off(&self) -> Operation<()> {
        let pause = self.0.pause.get();
        self.0
            .pause
            .set((pause * self.0.tuning.pauses.factor).min(self.0.tuning.pauses.longest));
        self.pause(pause * self.uniform(), Priority::DEFAULT_DELAY)
    }

    fn fail(&self, fault: Fault) {
        self.report(
            Event::info(c"BackgroundGrvUpdaterFailed")
                .unnamed()
                .because(fault),
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_version_is_remembered_for_a_short_time() {
        let memory = Memory::default();
        assert_eq!(memory.fresh(0.0, &Tuning::default()), None);
        memory.confirm(Version(7), 10.0);
        memory.confirm(Version(5), 11.0);
        assert_eq!(memory.fresh(10.05, &Tuning::default()), Some(Version(7)));
        assert_eq!(memory.fresh(10.2, &Tuning::default()), None);
    }

    #[test]
    fn databases_that_share_a_memory_know_the_same_version() {
        let [first, second] = [Memory::default(), Memory::default()];
        first.confirm(Version(7), 10.0);
        assert_eq!(second.fresh(10.0, &Tuning::default()), None);
        second.adopt(first.share());
        first.confirm(Version(9), 10.0);
        assert_eq!(second.fresh(10.0, &Tuning::default()), Some(Version(9)));
        assert_eq!(second.sharing(), Sharing::WithOtherDatabases);
    }

    #[test]
    fn a_throttled_client_asks_again_for_a_while() {
        let memory = Memory::default();
        memory.batch_throttled.set(Some(10.0));
        assert!(!memory.has_cooled_down(Urgency::Batch, 20.0, &Tuning::default()));
        assert!(memory.has_cooled_down(Urgency::Default, 20.0, &Tuning::default()));
        assert!(memory.has_cooled_down(Urgency::Batch, 71.0, &Tuning::default()));
    }
}
