use std::{cell::RefCell, rc::Rc};

use crustacean_cluster_controller::{
    incumbents::Stage,
    log_recovery::{Census, Finality, LogKeeper, LogRecovery, Survey},
};
use crustacean_runtime::{event::Event, eventual::Eventual, fault::Fault, host::Operation};
use crustacean_wire::interface::core_state::CoreState;
use futures::FutureExt;

use super::{
    berths::dismiss,
    dominion::{Dominion, Status},
    lineage::Lineage,
};

const GENERATIONS: &str = "MasterRecoveryGenerations";

struct NativeKeeper {
    dominion: Rc<Dominion>,
    old: Rc<Lineage>,
    logs: Rc<Lineage>,
    minimum: Eventual<()>,
    recovery_count: u64,
    state: RefCell<CoreState>,
}

impl LogKeeper for NativeKeeper {
    fn survey(&self) -> Result<Survey, Fault> {
        self.logs.forget_recovered()?;
        let encryption = self.dominion.encryption().kind;
        let state = self.logs.core_state(self.recovery_count, encryption)?;
        let expected = self.logs.config.borrow().expected_log_sets;
        let census = Census {
            log_sets: state.log_sets.len(),
            expected_log_sets: usize::try_from(expected).unwrap_or_default(),
            old_generations: state.former.len(),
        };
        self.state.replace(state);
        Ok(Survey {
            census,
            change: self.logs.state_change(),
        })
    }

    fn write(&self, finality: Finality) -> Operation<()> {
        let state = self.state.borrow().clone();
        let expected = self.logs.config.borrow().expected_log_sets;
        self.dominion.report(
            Event::info(c"TrackTlogRecovery")
                .unnamed()
                .detail(c"FinalUpdate", i64::from(finality == Finality::Final))
                .detail(c"NewState.tlogs", state.log_sets.len())
                .detail(c"NewState.OldTLogs", state.former.len())
                .detail(c"Expected.tlogs", i64::from(expected))
                .detail(c"RecoveryCount", state.recovery_count as i64),
        );
        self.dominion
            .ledger
            .clone()
            .write(state, finality)
            .boxed_local()
    }

    fn declare_durable(&self) {
        if !self.dominion.durable.is_settled() {
            self.dominion.durable.settle(Ok(()));
        }
    }

    fn minimum_duration(&self) -> Operation<()> {
        self.minimum.clone().into_future().boxed_local()
    }

    fn release_old_logs(&self) -> Result<(), Fault> {
        self.logs.state_written(&self.state.borrow());
        Ok(())
    }

    fn stage(&self) -> Stage {
        self.dominion.stage.get()
    }

    fn advance(&self, stage: Stage) {
        let dominion = &self.dominion;
        dominion.stage.set(stage);
        let status = match stage {
            Stage::FullyRecovered => Status::FullyRecovered,
            Stage::StorageRecovered => Status::StorageRecovered,
            _ => Status::AllLogsRecruited,
        };
        dominion.report(dominion.announce(status));
        if stage == Stage::FullyRecovered {
            let single = Event::info(c"MasterRecoveryGenerations");
            let single = single.detail(c"ActiveGenerations", 1_i64);
            dominion.report(single.tracked(GENERATIONS.to_owned()));
        }
    }

    fn register(&self) {
        self.dominion.registering.fire();
    }

    fn retire(&self) {
        self.old.stop_rejoins();
        let inboxes = self.dominion.court.inboxes.clone();
        let mut asked = inboxes.rejoins.take();
        while let Some(rejoining) = asked {
            dismiss(rejoining.caller);
            asked = inboxes.rejoins.take();
        }
    }
}

pub async fn track_logs(
    dominion: Rc<Dominion>,
    old: Rc<Lineage>,
    minimum: Eventual<()>,
) -> Result<(), Fault> {
    let keeper = NativeKeeper {
        recovery_count: dominion.recovery_count() + 1,
        logs: dominion.logs()?,
        dominion,
        old,
        minimum,
        state: RefCell::new(CoreState::unwritten()),
    };
    LogRecovery { keeper }.track().await
}
