use std::{cell::RefCell, rc::Rc};

use crustacean_cluster_controller::reign::{
    Acquaintance, Dynasty, Palace, Suspicion, Tenure, Vigilance,
};
use crustacean_core::error::ErrorCode;
use crustacean_native_network::service::{Asked, Caller};
use crustacean_runtime::{
    crew::Crew,
    event::{Event, Severity},
    eventual::Eventual,
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use crustacean_transport::failure::Endurance;
use crustacean_wire::{
    domain::Flag,
    interface::{common::Void, master::MasterInterface},
};
use futures::{
    FutureExt,
    future::{pending, select},
};

use super::{
    attendance::await_loss, court::Court, dominion::Founding, electors::Electors,
    generation::Ledger, realm::recover, throne::recruit_master,
};
use crate::{voice::Voice, whereabouts::Whereabouts};

const VIGILANCE: Vigilance = Vigilance {
    reaction: 0.4,
    slope_during_recovery: 0.1,
    seconds_until_certain: 8.0 * 3600.0,
};
const INTERLUDE: f64 = 0.035;
const SPIN_DELAY: f64 = 1.0;

struct Regent {
    master: MasterInterface,
    crew: Rc<Crew>,
    recovery: Eventual<()>,
    respite: Eventual<()>,
}

impl Drop for Regent {
    fn drop(&mut self) {
        self.recovery.cancel();
        self.crew.dismiss();
    }
}

pub struct NativePalace {
    court: Rc<Court>,
    voice: Voice,
    whereabouts: Whereabouts,
    successor: Rc<RefCell<Option<MasterInterface>>>,
    regent: RefCell<Option<Regent>>,
    word: Rc<RefCell<Option<Caller<Void>>>>,
}

fn awaited(eventual: Option<Eventual<()>>) -> Operation<()> {
    eventual.map_or(pending().boxed_local(), |eventual| {
        eventual.into_future().boxed_local()
    })
}

impl NativePalace {
    fn name(&self) -> String {
        let regent = self.regent.borrow();
        let master = regent.as_ref().map(|regent| &regent.master);
        let id = master.map(|master| master.get_commit_version().endpoint.token);
        id.unwrap_or_default().abbreviated()
    }

    fn step(&self) -> Event {
        Event::info(c"CCWDB")
    }

    fn proclaim(&self, master: &MasterInterface) {
        self.court.publish(|news| {
            news.master = master.clone();
            news.master_lifetime.count += 1;
            news.client.grv_proxies = Vec::new();
            news.client.commit_proxies = Vec::new();
            news.client.history = Vec::new();
            news.client.forward = None;
            news.resolvers = Vec::new();
            news.recovery_count = 0;
            news.recovery_state =
                crustacean_wire::interface::database_info::RecoveryState::Uninitialized;
            news.log_system = super::court::no_logs();
            news.prior_committed_logs = Vec::new();
        });
        let news = self.court.news.get().0;
        let lifetime = &news.master_lifetime;
        self.voice.report(
            self.step()
                .detail(
                    c"NewMaster",
                    master.get_commit_version().endpoint.token.to_string(),
                )
                .detail(
                    c"Lifetime",
                    format!(
                        "{}#{}",
                        lifetime.cluster_controller.abbreviated(),
                        lifetime.count
                    ),
                )
                .detail(c"ChangeID", news.id.abbreviated()),
        );
    }
}

impl Palace for NativePalace {
    type Host = Voice;

    fn host(&self) -> &Voice {
        &self.voice
    }

    fn recruit(&self) -> Operation<()> {
        self.voice.report(self.step());
        self.regent.replace(None);
        self.voice
            .report(self.step().detail(c"Recruiting", "Master"));
        let (court, successor) = (self.court.clone(), self.successor.clone());
        async move {
            let master = recruit_master(court).await?;
            successor.replace(Some(master));
            Ok(())
        }
        .boxed_local()
    }

    fn enthrone(&self) -> Result<(), Fault> {
        let master = self
            .successor
            .take()
            .ok_or_else(|| Fault::violated("a recruited master is enthroned"))?;
        self.court.registrations.set(0);
        self.court.stalled.set(Flag::Off);
        self.proclaim(&master);
        let crew = Rc::new(Crew::default());
        let electors = Electors::of(&self.court.household.network, &self.whereabouts.current());
        let voice = self.master_voice(&master);
        let recovery = recover(Founding {
            court: self.court.clone(),
            ledger: Ledger::new(voice.clone(), electors, crew.clone()),
            voice,
            crew: crew.clone(),
            master: master.clone(),
            coordinators: self.whereabouts.current().to_string().into(),
        });
        let respite = self.voice.pause(SPIN_DELAY, Priority::DEFAULT_DELAY);
        self.regent.replace(Some(Regent {
            master,
            crew,
            recovery: Eventual::launch(recovery),
            respite: Eventual::launch(respite),
        }));
        self.voice
            .report(self.step().detail(c"Watching", self.name()));
        Ok(())
    }

    fn note_recovery(&self) {}

    fn recovery(&self) -> Operation<()> {
        let regent = self.regent.borrow();
        awaited(regent.as_ref().map(|regent| regent.recovery.clone()))
    }

    fn acquaintance(&self) -> Acquaintance {
        match self.court.registrations.get() {
            0 => Acquaintance::Unregistered,
            _ => Acquaintance::Registered,
        }
    }

    fn downfall(&self, suspicion: Suspicion) -> Operation<()> {
        let regent = self.regent.borrow();
        let watched = regent.as_ref().map(|regent| {
            let endurance = Endurance {
                seconds: suspicion.reaction,
                slope: suspicion.slope,
            };
            let loss = await_loss(&self.court, &regent.master.wait_failure, endurance);
            select(loss, self.court.deposing.next())
                .map(|end| end.factor_first().0)
                .boxed_local()
        });
        watched.unwrap_or(pending().boxed_local())
    }

    fn news(&self) -> Operation<()> {
        self.court.news.next_change().boxed_local()
    }

    fn dispatch(&self) -> Operation<()> {
        let (inboxes, word) = (self.court.inboxes.clone(), self.word.clone());
        async move {
            let Asked { caller, .. } = inboxes.backups.next().await?;
            word.replace(Some(caller));
            Ok(())
        }
        .boxed_local()
    }

    fn acknowledge(&self) -> Result<(), Fault> {
        let caller = self.word.take().into_iter();
        caller.for_each(|caller| caller.answer(Ok(Void {})));
        Ok(())
    }

    fn desertion(&self) -> Operation<()> {
        let regent = self.regent.borrow();
        let failure = regent.as_ref().map(|regent| regent.crew.failure());
        failure.map_or(pending().boxed_local(), FutureExt::boxed_local)
    }

    fn tenure(&self) -> Tenure {
        self.court.tenure.get()
    }

    fn note_loss(&self) {
        let master = self.court.master.borrow().clone();
        self.court.bereaved.replace(master);
        let lost = Event::new(Severity::Warning, c"DetectedFailedRecovery");
        self.voice.report(lost.detail(c"OldMaster", self.name()));
    }

    fn note_failure(&self, fault: Fault) {
        self.voice
            .report(self.step().because(fault).detail(c"Master", self.name()));
    }

    fn abandon(&self) {
        let regent = self.regent.borrow();
        regent.iter().for_each(|regent| regent.recovery.cancel());
    }

    fn settle_actors(&self) -> Operation<()> {
        self.voice.pause(0.0, Priority::DEFAULT_DELAY)
    }

    fn clear_actors(&self) {
        let regent = self.regent.borrow();
        regent.iter().for_each(|regent| regent.crew.dismiss());
    }

    fn rest(&self) -> Operation<()> {
        let regent = self.regent.borrow();
        awaited(regent.as_ref().map(|regent| regent.respite.clone()))
    }

    fn dismiss_requests(&self) {}
}

impl NativePalace {
    fn master_voice(&self, master: &MasterInterface) -> Voice {
        Voice {
            host: self.voice.host.clone(),
            id: master.get_commit_version().endpoint.token,
        }
    }
}

pub fn dynasty(court: &Rc<Court>, whereabouts: Whereabouts) -> Dynasty<NativePalace> {
    Dynasty {
        palace: NativePalace {
            court: court.clone(),
            voice: court.voice(),
            whereabouts,
            successor: Rc::default(),
            regent: RefCell::default(),
            word: Rc::default(),
        },
        vigilance: VIGILANCE,
        interlude: INTERLUDE,
    }
}

pub fn is_restart(fault: Fault) -> bool {
    fault.code == ErrorCode::RESTART_CLUSTER_CONTROLLER
}
