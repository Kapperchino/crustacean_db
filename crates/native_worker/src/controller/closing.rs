use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use crustacean_core::version::Version;
use crustacean_log_system::{
    durability::Durable,
    ending::{Recovery, extra_locks},
    epoch_end::{Archive, Delivery, Heritage, Resolve, end_epoch},
    history::{Generation, History, LogFormat, LogSet, Reach, Status},
    rejoining::welcome_back,
};
use crustacean_runtime::{
    event::Event, eventual::Eventual, fault::Fault, host::Operation, trigger::Trigger,
};
use crustacean_wire::{
    domain::Flag,
    interface::{
        core_state::{CoreLogSet, CoreState, FormerLogs},
        log_system::{KnownTLog, LogSystemConfig, OldTLogConfiguration, TLogSet},
    },
};
use futures::{
    FutureExt,
    future::{ready, select_all},
};

use super::{
    berths::{Berths, Lock, NativeReunion, Standing},
    court::no_logs,
    dominion::Dominion,
    lineage::{Ended, Lineage},
};
use crate::voice::Voice;

const LATE: f64 = 60.0;
const FORCED: &str = "a controller without C++ does not force a recovery";

pub type Predecessor = Rc<RefCell<Option<Rc<Lineage>>>>;

pub struct Closing {
    dominion: Rc<Dominion>,
    config: LogSystemConfig,
    predecessor: Predecessor,
    changed: Rc<Trigger>,
    berths: Rc<Berths>,
    rejoins: RefCell<Rc<Eventual<()>>>,
    locks: RefCell<Vec<Rc<Lock>>>,
    trackers: RefCell<Vec<Eventual<()>>>,
    changes: RefCell<Vec<Operation<()>>>,
    next: RefCell<Option<Rc<Lineage>>>,
    obstacle: Cell<Option<Fault>>,
}

fn log_set(set: &CoreLogSet) -> TLogSet {
    let logs = set.logs.iter().map(|id| KnownTLog {
        id: *id,
        interface: None,
    });
    TLogSet {
        logs: logs.collect(),
        log_routers: Vec::new(),
        write_anti_quorum: set.write_anti_quorum,
        replication_factor: set.replication_factor,
        policy: set.policy.clone(),
        localities: set.localities.clone(),
        is_local: set.is_local,
        locality: set.locality,
        start_version: set.start_version,
        satellite_tag_locations: set.satellite_tag_locations.clone(),
        log_version: set.log_version.clone(),
        backup_workers: Vec::new(),
    }
}

fn old_logs(FormerLogs { logs, recover_at }: &FormerLogs) -> OldTLogConfiguration {
    OldTLogConfiguration {
        log_sets: logs.log_sets.iter().map(log_set).collect(),
        epoch_begin: logs.epoch_begin,
        epoch_end: logs.epoch_end,
        log_router_tags: logs.log_router_tags,
        pseudo_localities: logs.pseudo_localities.clone(),
        transaction_state_tags: logs.transaction_state_tags,
        epoch: logs.epoch,
        recover_at: *recover_at,
    }
}

fn configured(former: &CoreState) -> LogSystemConfig {
    LogSystemConfig {
        kind: former.kind,
        log_sets: former.log_sets.iter().map(log_set).collect(),
        log_router_tags: former.log_router_tags,
        old_logs: former.former.iter().map(old_logs).collect(),
        stopped: Flag::On,
        pseudo_localities: former.pseudo_localities.clone(),
        transaction_state_tags: former.transaction_state_tags,
        epoch: former.recovery_count,
        ..no_logs()
    }
}

fn outline(set: &TLogSet) -> LogSet<'_> {
    LogSet {
        locality: set.locality,
        reach: match set.is_local {
            Flag::On => Reach::Local,
            Flag::Off => Reach::Remote,
        },
        start: set.start_version,
        format: LogFormat(set.log_version.format as u32),
        placement: None,
        servers: &[],
        routers: &[],
        backups: &[],
    }
}

fn history(config: &LogSystemConfig) -> History<'_> {
    let old = config.old_logs.iter().map(|old| Generation {
        sets: old.log_sets.iter().map(outline).collect(),
        end: old.epoch_end,
        router_tags: old.log_router_tags as usize,
        transaction_state_tags: old.transaction_state_tags as usize,
    });
    History {
        sets: config.log_sets.iter().map(outline).collect(),
        transaction_state_tags: config.transaction_state_tags as usize,
        old: old.collect(),
        status: Status::Stopped,
        recover_at: None,
        recovered_at: None,
    }
}

impl Closing {
    pub fn new(dominion: &Rc<Dominion>, predecessor: Predecessor, changed: Rc<Trigger>) -> Self {
        let config = configured(&dominion.ledger.former.borrow());
        Self {
            berths: Berths::of(dominion.network(), &config),
            dominion: dominion.clone(),
            config,
            predecessor,
            changed,
            rejoins: RefCell::new(Rc::new(Eventual::ready(()))),
            locks: RefCell::default(),
            trackers: RefCell::default(),
            changes: RefCell::default(),
            next: RefCell::default(),
            obstacle: Cell::default(),
        }
    }

    pub async fn end(self) -> Result<(), Fault> {
        end_epoch(self).await
    }

    fn locked(&self) -> Result<Vec<Rc<Lock>>, Fault> {
        let voice = &self.dominion.voice;
        let current = self.config.log_sets.iter();
        let current = current.map(|set| Lock::on(voice, &self.berths, set, Standing::Current));
        let extra = extra_locks(&history(&self.config)).into_iter();
        let extra = extra.map(|origin| {
            let old = &self.config.old_logs[origin.generation - 1];
            let end = old.epoch_end;
            let set = &old.log_sets[origin.set];
            let locking = Event::info(c"EpochEndLockExtra").unnamed();
            self.dominion
                .report(locking.detail(c"Locality", i64::from(set.locality.0)));
            Lock::on(voice, &self.berths, set, Standing::Former { end })
        });
        current.chain(extra).collect()
    }
}

impl Archive for Closing {
    type Host = Voice;

    fn host(&self) -> &Voice {
        &self.dominion.voice
    }

    fn heritage(&self) -> Heritage {
        match self.config.log_sets.is_empty() {
            true => Heritage::Nothing,
            false => Heritage::Logs,
        }
    }

    fn found(&self) {
        let (voice, network) = (&self.dominion.voice, self.dominion.network());
        let logs = Lineage::unfounded(voice, network, self.config.kind);
        self.next.replace(Some(logs));
        self.publish();
    }

    fn resolve(&self) -> Resolve {
        Resolve::Ordinary
    }

    fn survive(&self) {}

    fn open(&self) {
        let (voice, inboxes) = (&self.dominion.voice, &self.dominion.court.inboxes);
        let reunion = NativeReunion::new(voice, inboxes, &self.berths);
        let rejoins = Eventual::launch(welcome_back(reunion, LATE));
        self.rejoins.replace(Rc::new(rejoins));
        match self.locked() {
            Ok(locks) => {
                let watched = locks.iter().flat_map(|lock| lock.watch());
                self.trackers.replace(watched.collect());
                self.locks.replace(locks);
            }
            Err(fault) => self.obstacle.set(Some(fault)),
        }
    }

    fn lock_older_generations(&self) -> Result<usize, Fault> {
        Err(Fault::violated(FORCED))
    }

    fn durable(&self, _generation: usize) -> Option<Durable> {
        None
    }

    fn durable_change(&self, _generation: usize) -> Operation<()> {
        ready(Err(Fault::violated(FORCED))).boxed_local()
    }

    fn fall_back(&self, _generation: usize) -> Result<(), Fault> {
        Err(Fault::violated(FORCED))
    }

    fn survey(&self, end: Option<Version>) -> Vec<Durable> {
        let locks = self.locks.borrow();
        let current = locks.iter().take(self.config.log_sets.len());
        let local = current.filter(|lock| lock.set.is_local == Flag::On);
        let local: Vec<&Rc<Lock>> = local.collect();
        let durable = local.iter().filter_map(|lock| lock.durable(end)).collect();
        let changes = local.iter().flat_map(|lock| lock.changes());
        self.changes.replace(changes.collect());
        durable
    }

    fn news(&self) -> Operation<()> {
        let changes = self.changes.take();
        let obstacle = self.obstacle.get();
        async move {
            obstacle.map_or(Ok(()), Err)?;
            select_all(changes).await.0
        }
        .boxed_local()
    }

    fn delivery(&self) -> Delivery {
        Delivery::ToEveryLog
    }

    fn compose(&self, recovery: Recovery) {
        let ended = Ended {
            config: self.config.clone(),
            recover_at: recovery.recover_at,
            known_committed: recovery.known_committed,
            berths: self.berths.clone(),
            locks: self.locks.borrow().clone(),
            rejoins: self.rejoins.borrow().clone(),
        };
        let next = Lineage::ended(&self.dominion.voice, self.dominion.network(), ended);
        self.next.replace(Some(next));
    }

    fn settle_recovery_version(&self, recovery: Recovery) -> Result<Version, Fault> {
        Ok(recovery.recover_at)
    }

    fn informed_logs(&self) -> usize {
        0
    }

    fn inform(&self, _log: usize) -> Operation<()> {
        ready(Ok(())).boxed_local()
    }

    fn publish(&self) {
        self.predecessor.replace(self.next.take());
        self.changed.fire();
    }
}
