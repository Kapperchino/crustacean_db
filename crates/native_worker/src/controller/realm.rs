use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use crustacean_cluster_controller::{
    amendment::watch_configuration,
    disturbance::relay_disturbances,
    epoch::{Backlog, Tolerance},
    incumbents::Stage,
    office::Reply,
    recovery::{Heritage, Predecessor as Known, Realm, Recovery, Rehearsal},
    refusal::Refusal,
    relocation::relocate_coordinators,
};
use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_native_network::service::Remote;
use crustacean_runtime::{
    event::{Event, Severity},
    eventual::Eventual,
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
    promise::Promised,
    trigger::Trigger,
};
use crustacean_transport::failure::Endurance;
use crustacean_wire::{
    address::RequestStream,
    greeting::ProtocolVersion,
    interface::{core_state::CoreState, proxy::CommitTransactionRequest, settings::EncryptionMode},
};
use futures::{
    FutureExt,
    future::{pending, select_all, try_join},
};

use super::{
    attendance::await_loss,
    closing::{Closing, Predecessor},
    delegation::induct,
    dominion::{Creation, Dominion, Founding, Status},
    lineage::Lineage,
    log_keeper::track_logs,
    ministry::{Ministry, Watchtower},
    registry::keep_registered,
    scribe::first_transaction,
    workshop::rebuild,
};
use crate::{log_adapter::StateCommit, voice::Voice};

const TOLERANCE: Tolerance = Tolerance {
    overridden: 0.0,
    stopping: 1000.0,
    slowing: 100.0,
    seconds_each: 0.1,
    calming: 50.0,
};
const SHORTEST_RECOVERY: f64 = 0.085;
const SLOW_RECOVERY: f64 = 4.0;
const LOWEST_PROTOCOL: u64 = 0x0FDB_00B0_7300_0000;
const FORSAKEN: Endurance = Endurance {
    seconds: 0.4,
    slope: -0.4 / (8.0 * 3600.0),
};

struct Ahead<T>(Option<Eventual<T>>);

impl<T: Clone + 'static> Ahead<T> {
    fn awaited(&self) -> Operation<T> {
        let expected = self.0.clone();
        expected.map_or(pending().boxed_local(), |expected| {
            expected.into_future().boxed_local()
        })
    }
}

struct NativeRealm {
    dominion: Rc<Dominion>,
    predecessor: Predecessor,
    popped: RefCell<Eventual<Version>>,
    predecessor_changed: Rc<Trigger>,
    epoch_end: RefCell<Ahead<()>>,
    registration: RefCell<Ahead<()>>,
    disturbances: RefCell<Ahead<()>>,
    minimum: RefCell<Eventual<()>>,
    commitment: RefCell<Eventual<Reply>>,
    message: RefCell<Option<Promised<Rc<StateCommit>>>>,
    rehearsal: RefCell<Option<Eventual<()>>>,
    duration: Cell<f64>,
}

async fn commit(dominion: Rc<Dominion>, request: CommitTransactionRequest) -> Result<Reply, Fault> {
    let first = dominion.frontends.borrow().commit_proxies.first().cloned();
    let first = first.ok_or_else(|| Fault::violated("a recovery has a commit proxy"))?;
    let place = dominion.voice.host.place(&first.commit);
    let remote: Remote<CommitTransactionRequest> = Remote::at(dominion.network(), place);
    let answer = remote.attempt(|reply| CommitTransactionRequest { reply, ..request });
    Ok(match answer.await {
        Ok(_) => Reply::Accepted,
        Err(fault) => {
            let refused = Event::new(Severity::Warning, c"MasterRecoveryCommitRefused");
            dominion.report(refused.because(fault));
            Reply::Declined
        }
    })
}

async fn first_loss(
    dominion: Rc<Dominion>,
    streams: Vec<RequestStream>,
    code: ErrorCode,
) -> Result<(), Fault> {
    let court = &dominion.court;
    let losses = streams
        .iter()
        .map(|stream| await_loss(court, stream, FORSAKEN));
    select_all(losses).await.0?;
    Err(Fault::genuine(code))
}

fn claimed(former: &CoreState, current: &CoreState) -> CoreState {
    let own = ProtocolVersion::PLAIN.0;
    let next = CoreState {
        recovery_count: current.recovery_count + 1,
        ..current.clone()
    };
    match former.newest_protocol == CoreState::NO_PROTOCOL || former.newest_protocol < own {
        true => CoreState {
            newest_protocol: own,
            lowest_protocol: LOWEST_PROTOCOL,
            ..next
        },
        false => next,
    }
}

impl NativeRealm {
    fn new(dominion: Rc<Dominion>) -> Self {
        Self {
            dominion,
            predecessor: Rc::default(),
            popped: RefCell::new(Eventual::ready(Version(1))),
            predecessor_changed: Rc::default(),
            epoch_end: RefCell::new(Ahead(None)),
            registration: RefCell::new(Ahead(None)),
            disturbances: RefCell::new(Ahead(None)),
            minimum: RefCell::new(Eventual::ready(())),
            commitment: RefCell::new(Eventual::ready(Reply::Declined)),
            message: RefCell::default(),
            rehearsal: RefCell::default(),
            duration: Cell::default(),
        }
    }

    fn known(&self) -> Result<Rc<Lineage>, Fault> {
        let predecessor = self.predecessor.borrow().clone();
        predecessor.ok_or_else(|| Fault::violated("a recovery knows its predecessor"))
    }

    fn end_epoch(&self) {
        let closing = Closing::new(
            &self.dominion,
            self.predecessor.clone(),
            self.predecessor_changed.clone(),
        );
        self.epoch_end
            .replace(Ahead(Some(Eventual::launch(closing.end()))));
    }

    fn lock_announcement(&self) -> Event {
        let ledger = &self.dominion.ledger;
        let former = ledger.former.borrow();
        self.dominion
            .announce(Status::LockingCoordinatedState)
            .detail(c"TLogs", former.log_sets.len())
            .detail(
                c"ActiveGenerations",
                ledger.current.borrow().former.len() + 1,
            )
            .detail(c"MyRecoveryCount", former.recovery_count as i64 + 2)
            .detail(c"ForceRecovery", 0_i64)
    }

    fn rely_on(&self, streams: Vec<RequestStream>, code: ErrorCode) {
        let watched = first_loss(self.dominion.clone(), streams, code);
        self.dominion.crew.add(watched);
    }
}

impl Realm for NativeRealm {
    type Host = Voice;

    fn host(&self) -> &Voice {
        &self.dominion.voice
    }

    fn enter(&self, stage: Stage) -> Result<(), Fault> {
        let dominion = &self.dominion;
        dominion.stage.set(stage);
        let logs = || dominion.logs().map(|logs| logs.names());
        let bounds = dominion.bounds.get();
        let entered = match stage {
            Stage::Uninitialized | Stage::ReadingState => {
                dominion.announce(Status::ReadingCoordinatedState)
            }
            Stage::LockingState => self.lock_announcement(),
            Stage::Recruiting => {
                let state = dominion.ledger.current.borrow();
                Event::info(c"ProtocolVersionCompatibilityChecked")
                    .detail(
                        c"NewestProtocolVersion",
                        format!("{:016x}", state.newest_protocol),
                    )
                    .detail(
                        c"LowestCompatibleProtocolVersion",
                        format!("{:016x}", state.lowest_protocol),
                    )
                    .tracked("SWVersionCompatibilityChecked".to_owned())
            }
            Stage::RecoveryTransaction => dominion.announce(Status::RecoveryTransaction).detail(
                c"PrimaryLocality",
                i64::from(dominion.primary_locality.get().0),
            ),
            Stage::WritingState => dominion
                .announce(Status::WritingCoordinatedState)
                .detail(c"TLogList", logs()?),
            Stage::AcceptingCommits
            | Stage::AllLogsRecruited
            | Stage::StorageRecovered
            | Stage::FullyRecovered => Event::info(c"MasterRecoveryCommit")
                .detail(c"TLogs", logs()?)
                .detail(c"RecoveryCount", dominion.recovery_count() as i64)
                .detail(c"RecoveryTransactionVersion", bounds.first.0),
        };
        dominion.report(entered);
        Ok(())
    }

    fn read_state(&self) -> Operation<()> {
        self.dominion.ledger.clone().read().boxed_local()
    }

    fn inherit(&self) -> Result<(), Fault> {
        let former = self.dominion.ledger.former.borrow();
        let is_too_new = former.lowest_protocol > ProtocolVersion::PLAIN.0
            && former.lowest_protocol != CoreState::NO_PROTOCOL;
        match is_too_new {
            true => {
                let refused = Event::new(Severity::Alarm, c"IncompatibleProtocolVersion");
                self.dominion.report(refused);
                Err(Fault::INTERNAL)
            }
            false => {
                if !former.log_sets.is_empty() {
                    let kind = former.encryption;
                    self.dominion
                        .court
                        .settle_encryption(EncryptionMode { kind });
                }
                Ok(())
            }
        }
    }

    fn settle_backlog(&self) -> Operation<()> {
        let backlog = Backlog {
            old_generations: self.dominion.ledger.current.borrow().former.len(),
            tolerance: TOLERANCE,
        };
        let voice = self.dominion.voice.clone();
        async move { backlog.hold(voice).await.map(drop) }.boxed_local()
    }

    fn lock_state(&self) -> Operation<()> {
        let ledger = self.dominion.ledger.clone();
        let next = claimed(&ledger.former.borrow(), &ledger.current.borrow());
        self.end_epoch();
        async move {
            ledger
                .write(
                    next,
                    crustacean_cluster_controller::log_recovery::Finality::Interim,
                )
                .await
        }
        .boxed_local()
    }

    fn predecessor(&self) -> Known {
        match self.predecessor.borrow().is_some() {
            true => Known::Known,
            false => Known::Unknown,
        }
    }

    fn predecessor_change(&self) -> Operation<()> {
        self.predecessor_changed.next().boxed_local()
    }

    fn follow_predecessor(&self) -> Result<(), Fault> {
        let relayed = relay_disturbances(Watchtower {
            dominion: self.dominion.clone(),
            predecessor: self.known()?,
        });
        self.disturbances
            .replace(Ahead(Some(Eventual::launch(relayed))));
        Ok(())
    }

    fn start_minimum_duration(&self) -> Result<(), Fault> {
        let voice = &self.dominion.voice;
        let rest = voice.pause(SHORTEST_RECOVERY, Priority::DEFAULT_DELAY);
        self.minimum.replace(Eventual::launch(rest));
        self.popped
            .replace(Eventual::launch(self.known()?.popped()));
        Ok(())
    }

    fn announce(&self) -> Result<(), Fault> {
        let predecessor = self.predecessor.borrow().clone();
        let registered = predecessor.map(|predecessor| {
            Eventual::launch(keep_registered(self.dominion.clone(), predecessor))
        });
        self.registration.replace(Ahead(registered));
        self.dominion.registering.fire();
        Ok(())
    }

    fn rebuild(&self) -> Operation<()> {
        let predecessor = self.predecessor.borrow().clone();
        let popped = self.popped.borrow().clone();
        let rebuilt = predecessor
            .map(|predecessor| rebuild(self.dominion.clone(), predecessor, popped).boxed_local());
        rebuilt.unwrap_or(pending().boxed_local())
    }

    fn announcement(&self) -> Operation<()> {
        self.registration.borrow().awaited()
    }

    fn epoch_end(&self) -> Operation<()> {
        self.epoch_end.borrow().awaited()
    }

    fn settle(&self) -> Result<Heritage, Fault> {
        self.registration.replace(Ahead(None));
        self.epoch_end.replace(Ahead(None));
        let frontends = self.dominion.frontends.borrow();
        let has_everyone = !frontends.commit_proxies.is_empty()
            && !frontends.grv_proxies.is_empty()
            && !frontends.resolvers.is_empty();
        has_everyone
            .then_some(match self.dominion.creation.get() {
                Creation::Now => Heritage::Created,
                Creation::Before => Heritage::Inherited,
            })
            .ok_or_else(|| {
                Refusal::contradiction("a recovery recruits proxies and resolvers").into()
            })
    }

    fn commit(&self) -> Result<(), Fault> {
        let dominion = &self.dominion;
        let request = first_transaction(dominion)?;
        dominion.report(Event::info(c"MasterRecoveryCommit"));
        self.commitment
            .replace(Eventual::launch(commit(dominion.clone(), request)));
        let logs = dominion.logs()?;
        let sets = logs.config.borrow().log_sets.clone();
        let interfaces = sets.iter().flat_map(|set| &set.logs);
        let interfaces = interfaces.filter_map(|log| log.interface.as_ref());
        let frontends = dominion.frontends.borrow().clone();
        self.rely_on(
            interfaces.map(|log| log.wait_failure()).collect(),
            ErrorCode::TLOG_FAILED,
        );
        let resolvers = frontends.resolvers.into_iter();
        self.rely_on(
            resolvers.map(|resolver| resolver.wait_failure).collect(),
            ErrorCode::RESOLVER_FAILED,
        );
        let commit_proxies = frontends.commit_proxies.iter();
        self.rely_on(
            commit_proxies.map(|proxy| proxy.wait_failure()).collect(),
            ErrorCode::COMMIT_PROXY_FAILED,
        );
        let grv_proxies = frontends.grv_proxies.iter();
        self.rely_on(
            grv_proxies.map(|proxy| proxy.wait_failure()).collect(),
            ErrorCode::GRV_PROXY_FAILED,
        );
        dominion.crew.add(keep_registered(dominion.clone(), logs));
        dominion.registering.fire();
        Ok(())
    }

    fn rehearse(&self) -> Operation<()> {
        let metadata = self.dominion.metadata();
        let message = metadata.map(|metadata| {
            let message = metadata.log.next_message();
            let store = metadata.world.store;
            self.message.replace(Some(message.clone()));
            self.rehearsal
                .replace(Some(Eventual::launch(store.commit())));
            message
        });
        async move { message?.await.map(drop) }.boxed_local()
    }

    fn rehearsal(&self) -> Rehearsal {
        let rehearsal = self.rehearsal.borrow();
        match rehearsal.as_ref().is_some_and(Eventual::is_settled) {
            true => Rehearsal::Over,
            false => Rehearsal::Underway,
        }
    }

    fn acknowledge(&self) -> Rehearsal {
        let message = self.message.take().and_then(|message| message.outcome());
        let message = message.and_then(Result::ok).into_iter();
        message.for_each(|message| message.acknowledged.settle(Ok(())));
        self.rehearsal()
    }

    fn confirmation(&self) -> Operation<Reply> {
        let commitment = self.commitment.borrow().clone();
        let inducted = induct(self.dominion.clone());
        async move {
            let (reply, ()) = try_join(commitment.into_future(), inducted).await?;
            Ok(reply)
        }
        .boxed_local()
    }

    fn track_logs(&self) -> Result<(), Fault> {
        let minimum = self.minimum.borrow().clone();
        let tracked = track_logs(self.dominion.clone(), self.known()?, minimum);
        self.dominion.crew.add(tracked);
        Ok(())
    }

    fn durable(&self) -> Operation<()> {
        self.dominion.durable.promised().boxed_local()
    }

    fn serve(&self, duration: f64) -> Result<(), Fault> {
        let dominion = &self.dominion;
        self.duration.set(duration);
        let severity = match duration > SLOW_RECOVERY {
            true => Severity::Alarm,
            false => Severity::Info,
        };
        let took = Event::new(severity, c"MasterRecoveryDuration");
        dominion.report(
            took.detail(c"RecoveryDuration", duration)
                .tracked("MasterRecoveryDuration".to_owned()),
        );
        let accepting = dominion.announce(Status::AcceptingCommits);
        dominion.report(accepting.detail(c"RecoveryDuration", duration));
        let old = dominion.ledger.current.borrow().former.len();
        dominion.report(
            Event::info(c"MasterRecoveryAvailable")
                .detail(c"NumOfOldGensOfLogs", old)
                .detail(c"AvailableAtVersion", dominion.bounds.get().first.0)
                .tracked("MasterRecoveryAvailable".to_owned()),
        );
        dominion
            .logs()?
            .set_oldest_backup_epoch(dominion.recovery_count());
        let ministry = Ministry::open(dominion, &dominion.logs()?)?;
        dominion.crew.add(relocate_coordinators(ministry.clone()));
        dominion.crew.add(watch_configuration(ministry));
        dominion.registering.fire();
        Ok(())
    }
}

pub async fn recover(founding: Founding) -> Result<(), Fault> {
    let realm = NativeRealm::new(Dominion::found(founding)?);
    Recovery { realm }.run().await
}
