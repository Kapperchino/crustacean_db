use std::{cell::RefCell, rc::Rc};

use crustacean_cluster_controller::{
    accession::{Chancery, Claim, Durability, Field, Proposal, Tenure, register},
    incumbents::Stage,
    publication::publish_logs,
    records::{Connection, Records},
    registrar::{Proxies, Registry, Standing},
    worker::WorkerId,
};
use crustacean_native_database::blueprint::Plan;
use crustacean_runtime::host::Host;
use crustacean_runtime::{
    event::Event, eventual::Eventual, fault::Fault, host::Operation, promise::Promised,
};
use crustacean_transport::station::Station;
use crustacean_wire::{
    domain::Flag,
    interface::{
        coordination::{ClientDbInfo, TenantMode},
        core_state::CoreState,
        database_info::{RecoveryState, ServerDbInfo},
        log_system::LogSystemConfig,
        master::MasterInterface,
    },
    uid::Uid,
};
use futures::{FutureExt, future::ready};

use super::{
    court::{ClientNews, Court},
    dominion::{Blueprint, Dominion, Frontends},
    lineage::Lineage,
    ministry::Ministry,
};
use crate::voice::Voice;

struct NativeRegistry {
    dominion: Rc<Dominion>,
    logs: Rc<Lineage>,
    summons: RefCell<Promised<()>>,
    ministry: Ministry,
    publication: RefCell<Eventual<()>>,
}

struct Filing {
    court: Rc<Court>,
    tenure: Tenure,
    master: Uid,
    stage: Stage,
    logs: LogSystemConfig,
    frontends: Frontends,
    recovery_count: u64,
    plan: Option<Plan>,
    prior: Vec<Uid>,
    stalled: Flag,
    draft: RefCell<ServerDbInfo>,
}

fn identity(master: &MasterInterface) -> Uid {
    master.get_commit_version().endpoint.token
}

fn worker_id(id: Uid) -> WorkerId {
    WorkerId([id.first, id.second])
}

pub fn state_of(stage: Stage) -> RecoveryState {
    match stage {
        Stage::Uninitialized => RecoveryState::Uninitialized,
        Stage::ReadingState => RecoveryState::ReadingCoordinatedState,
        Stage::LockingState => RecoveryState::LockingCoordinatedState,
        Stage::Recruiting => RecoveryState::Recruiting,
        Stage::RecoveryTransaction => RecoveryState::RecoveryTransaction,
        Stage::WritingState => RecoveryState::WritingCoordinatedState,
        Stage::AcceptingCommits => RecoveryState::AcceptingCommits,
        Stage::AllLogsRecruited => RecoveryState::AllLogsRecruited,
        Stage::StorageRecovered => RecoveryState::StorageRecovered,
        Stage::FullyRecovered => RecoveryState::FullyRecovered,
    }
}

fn prior_logs(state: &CoreState) -> Vec<Uid> {
    let older = state.former.iter().flat_map(|former| &former.logs.log_sets);
    let sets = state.log_sets.iter().chain(older);
    sets.flat_map(|set| set.logs.clone()).collect()
}

impl NativeRegistry {
    fn filing(&self, proxies: Proxies) -> Filing {
        let dominion = &self.dominion;
        let court = &dominion.court;
        let registrations = dominion.registrations.get() + 1;
        dominion.registrations.set(registrations);
        let frontends = dominion.frontends.borrow().clone();
        let provisional = dominion.provisional.borrow().clone();
        let (frontends, prior) = match proxies {
            Proxies::Permanent => (frontends, Vec::new()),
            Proxies::Provisional => (
                Frontends {
                    resolvers: frontends.resolvers,
                    ..provisional
                },
                prior_logs(&dominion.ledger.former.borrow()),
            ),
        };
        let plan = dominion.plan.borrow().clone();
        Filing {
            court: court.clone(),
            tenure: Tenure {
                master: worker_id(identity(&dominion.master)),
                registrations,
            },
            master: identity(&dominion.master),
            stage: dominion.stage.get(),
            logs: self.logs.described(),
            frontends,
            recovery_count: dominion.recovery_count(),
            plan: Some(plan).filter(|_| dominion.blueprint.get() == Blueprint::Read),
            prior,
            stalled: dominion.stalled.get(),
            draft: RefCell::new(ServerDbInfo::clone(&court.news.get().0)),
        }
    }
}

impl Registry for NativeRegistry {
    type Host = Voice;

    fn host(&self) -> &Voice {
        &self.dominion.voice
    }

    fn listen(&self) {
        self.summons.replace(self.dominion.registering.next());
    }

    fn summons(&self) -> Operation<()> {
        self.summons.borrow().clone().boxed_local()
    }

    fn announce(&self) -> Result<(), Fault> {
        let config = self.logs.described();
        let bounds = self.dominion.bounds.get();
        self.dominion.report(
            Event::info(c"UpdateRegistration")
                .detail(c"RecoveryCount", self.dominion.recovery_count() as i64)
                .detail(c"OldestBackupEpoch", config.oldest_backup_epoch as i64)
                .detail(c"Logs", self.logs.names())
                .detail(c"OldGenerations", config.old_logs.len())
                .detail(
                    c"CStateUpdated",
                    i64::from(self.dominion.durable.is_settled()),
                )
                .detail(c"RecoveryTxnVersion", bounds.first.0)
                .detail(c"LastEpochEnd", bounds.end.0),
        );
        Ok(())
    }

    fn standing(&self) -> Standing {
        match (
            self.dominion.durable.is_settled(),
            self.dominion.stage.get() >= Stage::AcceptingCommits,
        ) {
            (false, _) => Standing::Unrecorded,
            (true, false) => Standing::Recorded,
            (true, true) => Standing::Serving,
        }
    }

    fn publish_logs(&self) {
        let ministry = self.ministry.clone();
        let published = publish_logs(ministry.clone(), ministry.database(Connection::Server));
        self.publication.replace(Eventual::launch(published));
    }

    fn register(&self, proxies: Proxies) -> Operation<()> {
        let filing = self.filing(proxies);
        let claim = Claim {
            tenure: filing.tenure,
            stage: filing.stage,
            old_generations: filing.logs.old_logs.len(),
            proposal: match filing.plan {
                Some(_) => Proposal::Present,
                None => Proposal::Absent,
            },
        };
        ready(register(&filing, claim)).boxed_local()
    }
}

impl Filing {
    fn clients(&self) -> ClientDbInfo {
        let current = self.court.client_news.get().0;
        let tenancy = self.court.plan.borrow().configuration().numbers.tenant_mode;
        ClientDbInfo {
            commit_proxies: self.frontends.commit_proxies.clone(),
            grv_proxies: self.frontends.grv_proxies.clone(),
            tenant_mode: TenantMode {
                mode: tenancy as u32,
            },
            ..ClientDbInfo::clone(&current)
        }
    }
}

impl Chancery for Filing {
    fn acknowledge(&self) {
        self.court.voice().report(
            Event::info(c"MasterRegistrationReceived")
                .detail(c"MasterId", self.master.abbreviated())
                .detail(c"Resolvers", self.frontends.resolvers.len())
                .detail(c"RecoveryState", state_of(self.stage) as i64)
                .detail(c"RegistrationCount", self.tenure.registrations)
                .detail(c"CommitProxies", self.frontends.commit_proxies.len())
                .detail(c"GrvProxies", self.frontends.grv_proxies.len())
                .detail(c"RecoveryCount", self.recovery_count as i64),
        );
    }

    fn known(&self) -> Tenure {
        Tenure {
            master: worker_id(identity(&self.court.news.get().0.master)),
            registrations: self.court.registrations.get(),
        }
    }

    fn turn_away(&self) {
        let lost = Event::info(c"MasterRegistrationNotFound");
        self.court.voice().report(
            lost.detail(c"MasterId", self.master.abbreviated())
                .detail(c"RegCount", self.tenure.registrations)
                .detail(c"ExistingRegCount", self.court.registrations.get()),
        );
    }

    fn count_generations(&self) {}

    fn record(&self) {
        self.court.registrations.set(self.tenure.registrations);
        self.court.stalled.set(self.stalled);
    }

    fn configure(&self, durability: Durability) {
        let plan = self.plan.iter();
        plan.for_each(|plan| {
            self.court.plan.replace(plan.clone());
            match durability {
                Durability::Tentative => {}
                Durability::Committed => {
                    self.court.settled_plan.set(true);
                    self.court.exclude(plan);
                }
            }
        });
    }

    fn draft(&self) {}

    fn differs(&self, field: Field) -> bool {
        let draft = self.draft.borrow();
        match field {
            Field::Stage => draft.recovery_state != state_of(self.stage),
            Field::PriorLogServers => draft.prior_committed_logs != self.prior,
            Field::Clients => *self.court.client_news.get().0 != self.clients(),
            Field::LogSystem => draft.log_system != self.logs,
            Field::Resolvers => draft.resolvers != self.frontends.resolvers,
            Field::RecoveryCount => draft.recovery_count != self.recovery_count,
        }
    }

    fn amend(&self, field: Field) {
        let mut draft = self.draft.borrow_mut();
        match field {
            Field::Stage => draft.recovery_state = state_of(self.stage),
            Field::PriorLogServers => draft.prior_committed_logs = self.prior.clone(),
            Field::Clients => {
                let clients = ClientDbInfo {
                    id: self.court.host().random_id(),
                    ..self.clients()
                };
                draft.client = clients.clone();
                self.court.client_news.set(ClientNews(Rc::new(clients)));
            }
            Field::LogSystem => draft.log_system = self.logs.clone(),
            Field::Resolvers => draft.resolvers = self.frontends.resolvers.clone(),
            Field::RecoveryCount => draft.recovery_count = self.recovery_count,
        }
    }

    fn publish(&self) {
        let draft = self.draft.borrow().clone();
        self.court.publish(|news| *news = draft);
    }

    fn reconsider(&self) {
        self.court.review();
    }
}

pub async fn keep_registered(dominion: Rc<Dominion>, logs: Rc<Lineage>) -> Result<(), Fault> {
    let registry = NativeRegistry {
        ministry: Ministry::open(&dominion, &logs)?,
        publication: RefCell::new(Eventual::ready(())),
        dominion,
        logs,
        summons: RefCell::new(Promised::never()),
    };
    crustacean_cluster_controller::registrar::keep_registered(registry).await
}
