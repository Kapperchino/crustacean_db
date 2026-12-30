use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use bytes::{BufMut, Bytes, BytesMut};
use crustacean_core::{
    tag::{Locality, Tag},
    version::Version,
};
use crustacean_log_system::{
    bookkeeping::{Epoch, Era, Milestones},
    popped::{Servers, popped_transaction_state},
};
use crustacean_native_network::station::NativeNetwork;
use crustacean_runtime::{
    eventual::Eventual, fault::Fault, host::Operation, last_first::LastFirst, trigger::Trigger,
};
use crustacean_wire::{
    address::Host as Machine,
    domain::Flag,
    interface::{
        core_state::{CoreLogSet, CoreState, FormerLogs, OldCoreLogs},
        log_system::{KnownTLog, LogSystemConfig, LogSystemKind, OldTLogConfiguration, TLogSet},
        settings::EncryptionKind,
    },
    streaming::Streamed,
    table,
    uid::Uid,
};
use futures::{
    FutureExt,
    future::{select, select_all},
};

use super::{
    berths::{Berths, Lock},
    court::no_logs,
};
use crate::voice::Voice;

const LONGEST_WAIT: f64 = 1.0;
const FIRST_STATE_TAG: Tag = Tag {
    locality: Locality::TRANSACTION_STATE,
    id: 0,
};
const PROTOCOL: usize = 8;
const LOGS_VALUE: u64 = 0x0FDB_00B0_6201_0001;

table!(streamed LogAddress => { id: Uid, host: Machine, port: u16, flags: u16 });

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OldLogs {
    Recorded,
    Dropped,
}

pub struct Lineage {
    pub voice: Voice,
    pub network: NativeNetwork,
    pub config: RefCell<LogSystemConfig>,
    pub recover_at: Version,
    pub known_committed: Version,
    pub berths: Rc<Berths>,
    pub locks: Vec<Rc<Lock>>,
    pub changed: Trigger,
    pub backed_up: Trigger,
    pub recovered: RefCell<Eventual<()>>,
    pub old_logs: Cell<OldLogs>,
    rejoins: RefCell<Rc<Eventual<()>>>,
}

pub struct Ended {
    pub config: LogSystemConfig,
    pub recover_at: Version,
    pub known_committed: Version,
    pub berths: Rc<Berths>,
    pub locks: Vec<Rc<Lock>>,
    pub rejoins: Rc<Eventual<()>>,
}

fn stored(log: &KnownTLog) -> LogAddress {
    let place = log.interface.as_ref();
    let place = place.map(|log| log.peek.endpoint.addresses.primary.clone());
    let nowhere = Machine {
        ip: std::net::Ipv4Addr::UNSPECIFIED.into(),
    };
    LogAddress {
        id: log.id,
        port: place.as_ref().map_or(0, |place| place.port),
        flags: place.as_ref().map_or(0, |place| place.flags),
        host: place.map_or(nowhere, |place| place.host),
    }
}

fn addresses(sets: &[TLogSet]) -> Vec<LogAddress> {
    let logs = sets.iter().flat_map(|set| &set.logs);
    logs.map(stored).collect()
}

fn core_set(set: &TLogSet) -> CoreLogSet {
    CoreLogSet {
        logs: set.logs.iter().map(|log| log.id).collect(),
        write_anti_quorum: set.write_anti_quorum,
        replication_factor: set.replication_factor,
        policy: set.policy.clone(),
        localities: set.localities.clone(),
        is_local: set.is_local,
        locality: set.locality,
        start_version: set.start_version,
        satellite_tag_locations: set.satellite_tag_locations.clone(),
        log_version: set.log_version.clone(),
    }
}

fn current_set(set: &TLogSet) -> CoreLogSet {
    let interfaces = set.logs.iter().filter_map(|log| log.interface.as_ref());
    CoreLogSet {
        localities: interfaces.map(|log| log.locality.clone()).collect(),
        ..core_set(set)
    }
}

fn former(old: &OldTLogConfiguration) -> FormerLogs {
    FormerLogs {
        logs: OldCoreLogs {
            log_sets: old.log_sets.iter().map(core_set).collect(),
            log_router_tags: old.log_router_tags,
            epoch_end: old.epoch_end,
            pseudo_localities: old.pseudo_localities.clone(),
            transaction_state_tags: old.transaction_state_tags,
            epoch: old.epoch,
            epoch_begin: old.epoch_begin,
        },
        recover_at: old.recover_at,
    }
}

fn era(old: &OldTLogConfiguration) -> Era {
    let workers = old.log_sets.iter().map(|set| set.backup_workers.len());
    Era {
        epoch: Epoch(old.epoch),
        begin: old.epoch_begin,
        end: old.epoch_end,
        recover_at: old.recover_at,
        backup_workers: workers.sum(),
    }
}

impl Lineage {
    pub fn ended(voice: &Voice, network: &NativeNetwork, ended: Ended) -> Rc<Self> {
        Rc::new(Self {
            voice: voice.clone(),
            network: network.clone(),
            config: RefCell::new(ended.config),
            recover_at: ended.recover_at,
            known_committed: ended.known_committed,
            berths: ended.berths,
            locks: ended.locks,
            changed: Trigger::default(),
            backed_up: Trigger::default(),
            recovered: RefCell::new(Eventual::ready(())),
            old_logs: Cell::new(OldLogs::Recorded),
            rejoins: RefCell::new(ended.rejoins),
        })
    }

    pub fn unfounded(voice: &Voice, network: &NativeNetwork, kind: LogSystemKind) -> Rc<Self> {
        let nothing = Ended {
            config: LogSystemConfig {
                kind,
                stopped: Flag::On,
                ..no_logs()
            },
            recover_at: Version(0),
            known_committed: Version(0),
            berths: Berths::nobody(),
            locks: Vec::new(),
            rejoins: Rc::new(Eventual::ready(())),
        };
        Self::ended(voice, network, nothing)
    }

    pub fn founded(old: &Self, config: LogSystemConfig) -> Rc<Self> {
        let founded = Ended {
            config,
            recover_at: Version::LAST,
            known_committed: Version(0),
            berths: old.berths.clone(),
            locks: Vec::new(),
            rejoins: Rc::new(Eventual::ready(())),
        };
        Self::ended(&old.voice, &old.network, founded)
    }

    pub fn stop_rejoins(&self) {
        self.rejoins.replace(Rc::new(Eventual::ready(())));
    }

    pub fn disturbance(&self) -> Operation<()> {
        let news = select(self.changed.next(), self.berths.joined.next());
        async move { news.await.factor_first().0 }.boxed_local()
    }

    pub fn popped(&self) -> Operation<Version> {
        let config = self.config.borrow();
        let old = config.old_logs.iter().map(|old| &old.log_sets);
        let generations = [&config.log_sets].into_iter().chain(old);
        let generations = generations.filter(|sets| !sets.is_empty());
        let generations: LastFirst<Servers> = generations
            .map(|sets| {
                let berths = sets.iter().flat_map(|set| self.berths.manned(set));
                let popped = berths.map(|berth| Eventual::launch(berth.popped(FIRST_STATE_TAG)));
                popped.collect()
            })
            .collect();
        let voice = self.voice.clone();
        async move { popped_transaction_state(&voice, generations, LONGEST_WAIT).await }
            .boxed_local()
    }

    pub fn end(&self) -> Version {
        Version(self.recover_at.0 + 1)
    }

    pub fn described(&self) -> LogSystemConfig {
        let config = self.berths.fill(self.config.borrow().clone());
        match self.old_logs.get() {
            OldLogs::Recorded => config,
            OldLogs::Dropped => LogSystemConfig {
                old_logs: Vec::new(),
                ..config
            },
        }
    }

    pub fn names(&self) -> String {
        let config = self.config.borrow();
        let logs = config.log_sets.iter().flat_map(|set| &set.logs);
        let names: Vec<String> = logs.map(|log| log.id.abbreviated()).collect();
        names.join(", ")
    }

    pub fn logs_value(&self) -> Bytes {
        let config = self.described();
        let old: Vec<LogAddress> = config
            .old_logs
            .iter()
            .flat_map(|old| addresses(&old.log_sets))
            .collect();
        let mut output = BytesMut::new();
        output.put_u64_le(LOGS_VALUE);
        addresses(&config.log_sets).write(&mut output);
        old.write(&mut output);
        output.freeze()
    }

    fn is_recovered(&self) -> bool {
        let config = self.config.borrow();
        self.recovered.borrow().is_settled() && config.epoch == config.oldest_backup_epoch
    }

    pub fn shares_logs_with(&self, published: &Bytes) -> Result<bool, Fault> {
        let mut input = published.slice(PROTOCOL.min(published.len())..);
        let known = Vec::<LogAddress>::read(&mut input)
            .map_err(|_| Fault::violated("the published list of logs is readable"))?;
        let config = self.config.borrow();
        let mut logs = config.log_sets.iter().flat_map(|set| &set.logs);
        Ok(logs.any(|log| known.iter().any(|known| known.id == log.id)))
    }

    pub fn forget_recovered(&self) -> Result<(), Fault> {
        let eras: Vec<Era> = self.config.borrow().old_logs.iter().map(era).collect();
        let milestones = Milestones {
            recovered: Version(0),
            remote_recovered: Version::LAST,
            oldest_backup: Epoch(self.config.borrow().oldest_backup_epoch),
        };
        let needed = milestones.needed(&self.voice, &eras)?;
        self.config.borrow_mut().old_logs.truncate(needed);
        Ok(())
    }

    pub fn core_state(
        &self,
        recovery_count: u64,
        encryption: EncryptionKind,
    ) -> Result<CoreState, Fault> {
        self.recovered
            .borrow()
            .outcome()
            .cloned()
            .unwrap_or(Ok(()))?;
        let config = self.config.borrow();
        let sets = config.log_sets.iter().filter(|set| !set.logs.is_empty());
        let old = match self.is_recovered() {
            true => Vec::new(),
            false => config.old_logs.iter().map(former).collect(),
        };
        Ok(CoreState {
            log_sets: sets.map(current_set).collect(),
            log_router_tags: config.log_router_tags,
            former: old,
            recovery_count,
            kind: config.kind,
            pseudo_localities: config.pseudo_localities.clone(),
            transaction_state_tags: config.transaction_state_tags,
            encryption,
            ..CoreState::unwritten()
        })
    }

    pub fn state_change(&self) -> Operation<()> {
        let recovered = self.recovered.borrow().clone();
        let mut changes = vec![self.backed_up.next().boxed_local()];
        if !recovered.is_settled() {
            changes.push(recovered.into_future().boxed_local());
        }
        async move { select_all(changes).await.0 }.boxed_local()
    }

    pub fn state_written(&self, state: &CoreState) {
        if state.former.is_empty() {
            self.old_logs.set(OldLogs::Dropped);
        }
    }

    pub fn set_oldest_backup_epoch(&self, epoch: u64) {
        self.config.borrow_mut().oldest_backup_epoch = epoch;
        self.backed_up.fire();
    }
}
