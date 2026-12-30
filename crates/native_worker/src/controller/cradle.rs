use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use crustacean_core::{
    error::ErrorCode,
    tag::{Locality, Tag},
    version::Version,
};
use crustacean_log_system::{
    durability::Durable,
    founding::{
        BackupWorkers, Blueprint, Cradle, Horizon, Locks, Order, Regions, RemoteLogs, Satellites,
        Tempo, found_epoch,
    },
    inheritance::{Heir, Layout, StateTags, Succession},
    placement::{Placement, Realm},
    roster::Attributes,
};
use crustacean_native_network::{service::Place, station::NativeNetwork};
use crustacean_runtime::{
    event::Event,
    eventual::Eventual,
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use crustacean_transport::failure::Endurance;
use crustacean_transport::station::Station;
use crustacean_wire::{
    domain::Flag,
    interface::{
        log::{TLogInterface, TLogRecoveryFinishedRequest},
        log_system::{KnownTLog, LogSystemConfig, LogSystemKind, OldTLogConfiguration, TLogSet},
        recruitment::{InitializeTLogRequest, RecruitFromConfigurationReply},
        worker::WorkerInterface,
    },
    reply::{ReplyPromise, Request},
};
use futures::{
    FutureExt,
    future::{ready, select_all, try_join_all},
};

use super::{
    berths::Standing,
    dominion::Dominion,
    lineage::Lineage,
    translation::{filtered, log_policy, log_version, spill_type, store_type},
};
use crate::{
    epoch::{attributes, policy},
    insistence::insist_unless_failed,
    voice::Voice,
};

pub const RECRUITING: Endurance = Endurance {
    seconds: 0.4,
    slope: 0.1,
};
const LONGEST_RECOVERY: f64 = 20.0;
const ONE_REGION: &str = "a controller without C++ founds the logs of one region";

type Points = Rc<Vec<Version>>;

pub struct NativeCradle {
    dominion: Rc<Dominion>,
    old: Rc<Lineage>,
    recruits: RecruitFromConfigurationReply,
    next: RefCell<LogSystemConfig>,
    shares: RefCell<Vec<Vec<Tag>>>,
    stored: RefCell<Vec<Tag>>,
    primaries: RefCell<Eventual<Vec<TLogInterface>>>,
    founded: RefCell<Option<Rc<Lineage>>>,
    obstacle: Cell<Option<Fault>>,
}

pub async fn failing_with<T>(
    answer: impl Future<Output = Result<T, Fault>>,
    code: ErrorCode,
) -> Result<T, Fault> {
    answer.await.map_err(|_| Fault::genuine(code))
}

async fn called<Q: Request>(
    network: NativeNetwork,
    place: Place,
    request: impl Fn(ReplyPromise<Q::Reply>) -> Q,
) -> Result<Q::Reply, Fault>
where
    Q::Reply: Clone + 'static,
{
    let answer = insist_unless_failed(network, place, RECRUITING, request);
    failing_with(answer, ErrorCode::CLUSTER_RECOVERY_FAILED).await
}

fn seat(log: &TLogInterface) -> KnownTLog {
    KnownTLog {
        id: log.id,
        interface: Some(log.clone()),
    }
}

impl NativeCradle {
    pub fn new(dominion: &Rc<Dominion>, old: &Rc<Lineage>) -> Result<Self, Fault> {
        Ok(Self {
            recruits: dominion.recruits()?,
            dominion: dominion.clone(),
            old: old.clone(),
            next: RefCell::new(super::court::no_logs()),
            shares: RefCell::default(),
            stored: RefCell::default(),
            primaries: RefCell::new(Eventual::ready(Vec::new())),
            founded: RefCell::default(),
            obstacle: Cell::default(),
        })
    }

    pub async fn found(self) -> Result<Rc<Lineage>, Fault> {
        found_epoch(&self).await?;
        let founded = self.founded.take();
        founded.ok_or_else(|| Fault::violated("a founded epoch has logs"))
    }

    fn workers(&self) -> &[WorkerInterface] {
        &self.recruits.logs
    }

    fn after_known(&self) -> Version {
        Version(self.old.known_committed.0 + 1)
    }

    fn primary<T>(&self, change: impl FnOnce(&mut TLogSet) -> T) -> Result<T, Fault> {
        let mut next = self.next.borrow_mut();
        let primary = next.log_sets.first_mut();
        let primary = primary.ok_or_else(|| Fault::violated("an epoch has primary logs"))?;
        Ok(change(primary))
    }

    fn generations(&self) -> Vec<OldTLogConfiguration> {
        let old = self.old.config.borrow();
        let latest = old.log_sets.first().map(|first| OldTLogConfiguration {
            epoch_begin: first.start_version,
            epoch_end: self.after_known(),
            recover_at: self.old.recover_at,
            log_router_tags: old.log_router_tags,
            transaction_state_tags: old.transaction_state_tags,
            pseudo_localities: old.pseudo_localities.clone(),
            epoch: old.epoch,
            log_sets: old.log_sets.clone(),
        });
        latest.into_iter().chain(old.old_logs.clone()).collect()
    }

    fn succession(&self) -> Succession {
        let old = self.old.config.borrow();
        let next = self.next.borrow();
        let older = old.old_logs.iter().map(|old| old.transaction_state_tags);
        let inherited = older.fold(old.transaction_state_tags, i32::max);
        let state = StateTags {
            inherited: vec![Layout::Split(inherited as usize)],
            current: Layout::Split(next.transaction_state_tags as usize),
        };
        Succession {
            region: self.dominion.primary_locality.get(),
            tags: self.dominion.tags.borrow().clone(),
            old_router_tags: old.log_router_tags as usize,
            router_tags: next.log_router_tags as usize,
            state: (!old.log_sets.is_empty()).then_some(state),
        }
    }

    fn finish(&self, logs: &[TLogInterface]) -> Eventual<()> {
        let network = self.dominion.network();
        let finished = logs.iter().map(|log| {
            let place = network.station().place(&log.recovery_finished());
            let finished = called(network.clone(), place, |reply| {
                TLogRecoveryFinishedRequest { reply }
            });
            Eventual::launch(async move { finished.await.map(drop) })
        });
        Eventual::all(finished.collect())
    }
}

impl Locks for NativeCradle {
    fn durable(&self, lock: usize) -> Option<Durable> {
        self.old.locks[lock].durable(None)
    }

    fn durable_change(&self, lock: usize) -> Operation<()> {
        let changes = self.old.locks[lock].changes();
        async move { select_all(changes).await.0 }.boxed_local()
    }

    fn start_after(&self, lock: usize, known_committed: Version) {
        let earliest = Version(known_committed.0 + 1).min(self.old.locks[lock].end());
        let mut next = self.next.borrow_mut();
        let primary = next.log_sets.first_mut().into_iter();
        primary.for_each(|primary| primary.start_version = primary.start_version.min(earliest));
    }
}

impl Cradle for NativeCradle {
    type Host = Voice;
    type Stall = Eventual<()>;

    fn host(&self) -> &Voice {
        &self.dominion.voice
    }

    fn create(&self) {
        let recruitment = self.dominion.voice.host.random_id();
        self.old.config.borrow_mut().recruitment = recruitment;
        let old = self.old.config.borrow();
        self.next.replace(LogSystemConfig {
            kind: LogSystemKind::TagPartitioned,
            recruitment,
            recovered_at: Some(self.old.recover_at),
            transaction_state_tags: self.workers().len() as i32,
            epoch: self.dominion.recovery_count() + 1,
            oldest_backup_epoch: old.oldest_backup_epoch,
            ..super::court::no_logs()
        });
    }

    fn order(&self) -> Order {
        let plan = self.dominion.plan.borrow();
        let numbers = &plan.configuration().numbers;
        Order {
            logs: self.workers().len(),
            desired_routers: usize::try_from(numbers.log_routers).unwrap_or_default(),
            regions: Regions::One,
            backups: match numbers.backup_workers {
                0 => BackupWorkers::Disabled,
                _ => BackupWorkers::Enabled,
            },
            satellites: Satellites::None,
        }
    }

    fn lay_out(&self, blueprint: &Blueprint) -> Result<(), Fault> {
        let plan = self.dominion.plan.borrow();
        let numbers = &plan.configuration().numbers;
        let primary = TLogSet {
            logs: Vec::new(),
            log_routers: Vec::new(),
            write_anti_quorum: numbers.log_anti_quorum,
            replication_factor: numbers.log_replicas,
            policy: log_policy(&plan),
            localities: Vec::new(),
            is_local: Flag::On,
            locality: self.dominion.primary_locality.get(),
            start_version: self.after_known(),
            satellite_tag_locations: Vec::new(),
            log_version: log_version(&plan),
            backup_workers: Vec::new(),
        };
        let generations = self.generations();
        let mut next = self.next.borrow_mut();
        next.expected_log_sets = blueprint.log_sets as i32;
        next.log_router_tags = blueprint.router_tags as i32;
        next.pseudo_localities = blueprint.sharing.clone();
        next.log_sets = vec![primary];
        next.old_logs = generations;
        Ok(())
    }

    fn stale_lock(&self) -> Option<usize> {
        let region = self.dominion.primary_locality.get();
        let mut locks = self.old.locks.iter();
        let position = locks.position(|lock| lock.set.locality == region);
        position.filter(|position| {
            let lock = &self.old.locks[*position];
            (lock.standing, lock.set.is_local) != (Standing::Current, Flag::On)
        })
    }

    fn expect_stall(&self) -> Eventual<()> {
        let dominion = self.dominion.clone();
        Eventual::launch(async move {
            let host = &dominion.voice;
            host.pause(LONGEST_RECOVERY, Priority::DEFAULT_DELAY)
                .await?;
            dominion.stalled.set(Flag::On);
            Ok(())
        })
    }

    fn horizon(&self) -> Horizon {
        let start = self.primary(|primary| primary.start_version);
        Horizon {
            start: start.unwrap_or(self.after_known()),
            epoch_end: self.after_known(),
            locality: self.dominion.primary_locality.get(),
            old_router_tags: self.old.config.borrow().log_router_tags as usize,
        }
    }

    fn recruit_old_routers(&self) {
        self.obstacle.set(Some(Fault::violated(ONE_REGION)));
    }

    fn note_unreachable_region(&self) {}

    fn announce_change(&self) {
        self.old.changed.fire();
    }

    fn old_recover_points(&self) -> Vec<Version> {
        let next = self.next.borrow();
        next.old_logs.iter().map(|old| old.recover_at).collect()
    }

    fn choose_primary_tags(&self) -> Result<(), Fault> {
        let policy = self.primary(|primary| policy(&primary.policy))?;
        let policy = policy.ok_or_else(|| Fault::violated("a set of logs has a policy"))?;
        let workers = self.workers().iter();
        let localities: Vec<Attributes> =
            workers.map(|worker| attributes(&worker.locality)).collect();
        let realm = Realm::new(
            self.dominion.primary_locality.get(),
            Vec::<Vec<usize>>::new().into(),
        );
        let mut placement = Placement::new(realm, policy, &localities);
        let voice = &self.dominion.voice;
        let mut draw = |count: usize| voice.between(0..count as i64) as usize;
        let succession = self.succession();
        let count = localities.len();
        let shares = succession.recovered(Heir::Primary, count, &mut placement, &mut draw);
        self.shares.replace(shares);
        self.stored.replace(succession.stored(Heir::Primary));
        Ok(())
    }

    fn recruit_primary(&self, points: &[Version]) {
        let points: Points = Rc::new(points.to_vec());
        let plan = self.dominion.plan.borrow();
        let numbers = &plan.configuration().numbers;
        let next = self.next.borrow();
        let start = next.log_sets.first().map(|primary| primary.start_version);
        let shares = self.shares.take().into_iter();
        let recruited = self.workers().iter().zip(shares).enumerate();
        let recruited = recruited.map(|(index, (worker, share))| {
            let network = self.dominion.network();
            self.dominion.report(
                Event::info(c"PrimaryTLogReplies")
                    .detail(c"WorkerID", worker.log.endpoint.token.abbreviated()),
            );
            let request = InitializeTLogRequest {
                recruitment: next.recruitment,
                recover_from: self.old.described(),
                recover_at: self.old.recover_at,
                known_committed: self.old.known_committed,
                epoch: next.epoch,
                recover_tags: share,
                all_tags: self.stored.borrow().clone(),
                store_type: store_type(numbers.log_engine),
                remote_tag: Tag {
                    locality: Locality::REMOTE_LOG,
                    id: index as u16,
                },
                locality: self.dominion.primary_locality.get(),
                is_primary: Flag::On,
                start_version: start.unwrap_or(self.after_known()),
                log_router_tags: next.log_router_tags,
                reply: ReplyPromise::to(crustacean_wire::uid::Uid::default()),
                log_version: log_version(&plan),
                spill_type: spill_type(&plan),
                transaction_state_tags: next.transaction_state_tags,
                recovery_transaction_version: self.dominion.bounds.get().first,
                old_generation_recover_at: Vec::clone(&points),
            };
            let place = network.station().place(&worker.log);
            called(network.clone(), place, move |reply| InitializeTLogRequest {
                reply,
                ..request.clone()
            })
        });
        let recruited: Vec<_> = recruited.collect();
        self.primaries
            .replace(Eventual::launch(try_join_all(recruited)));
    }

    fn recruit_satellites(&self, _points: &[Version]) -> Result<(), Fault> {
        Err(Fault::violated(ONE_REGION))
    }

    fn satellites(&self) -> Operation<()> {
        ready(Err(Fault::violated(ONE_REGION))).boxed_local()
    }

    fn seat_satellites(&self) -> Result<(), Fault> {
        Err(Fault::violated(ONE_REGION))
    }

    fn primary(&self) -> Operation<()> {
        let (primaries, obstacle) = (self.primaries.borrow().clone(), self.obstacle.get());
        async move {
            obstacle.map_or(Ok(()), Err)?;
            primaries.await.map(drop)
        }
        .boxed_local()
    }

    fn seat_primary(&self) -> Result<(), Fault> {
        let primaries = self.primaries.borrow().outcome().cloned();
        let primaries = primaries.unwrap_or_else(|| Ok(Vec::new()))?;
        let workers = self.workers().to_vec();
        self.primary(|set| {
            set.logs = primaries.iter().map(seat).collect();
            let localities = workers.iter().map(|worker| &worker.locality);
            set.localities = localities
                .map(|locality| filtered(&set.policy, locality))
                .collect();
        })?;
        Ok(())
    }

    fn tempo(&self) -> Tempo {
        Tempo::Usual
    }

    fn track_primary(&self) {
        let logs = self.primaries.borrow().outcome().cloned();
        let logs = logs.and_then(Result::ok).unwrap_or_default();
        let founded = Lineage::founded(&self.old, self.next.replace(super::court::no_logs()));
        founded.recovered.replace(self.finish(&logs));
        self.founded.replace(Some(founded));
    }

    fn found_remote(&self, _points: &[Version]) -> RemoteLogs {
        RemoteLogs::CopyLater
    }

    fn remote_recovery(&self) -> Operation<()> {
        ready(Err(Fault::violated(ONE_REGION))).boxed_local()
    }

    fn stay_alone(&self) {}
}
