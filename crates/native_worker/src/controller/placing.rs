use std::{cell::RefCell, rc::Rc};

use crustacean_cluster_controller::{
    placement::{Planner, Request, Storage},
    refusal::Refusal,
    satellites::SatelliteChoice,
    scene::Patience,
    vacancy::{Attempt, Persistence, Vacancy},
};
use crustacean_native_database::blueprint::Plan;
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Operation},
};
use crustacean_wire::{domain::Flag, interface::recruitment::RecruitFromConfigurationReply};
use futures::FutureExt;

use super::{
    court::{Court, attribute},
    scene::Picture,
};
use crate::voice::Voice;

type Recruits = Rc<RefCell<Option<RecruitFromConfigurationReply>>>;

#[derive(Clone)]
struct Placing {
    court: Rc<Court>,
    voice: Voice,
    plan: Plan,
    request: Request,
    recruits: Recruits,
}

impl Placing {
    fn recruits(&self) -> Result<RecruitFromConfigurationReply, Refusal> {
        let picture = Picture::of(&self.court, self.plan.clone());
        let scene = picture.scene();
        let placed = Planner { scene: &scene }.place(self.request)?;
        let has_regions = !self.plan.configuration().regions.is_empty();
        let home = attribute(&self.court.household.locality, b"dcid");
        Ok(RecruitFromConfigurationReply {
            logs: picture.interfaces(&placed.logs),
            satellite_logs: picture.interfaces(&placed.satellite_logs),
            commit_proxies: picture.interfaces(&placed.frontend.commit_proxies),
            grv_proxies: picture.interfaces(&placed.frontend.grv_proxies),
            resolvers: picture.interfaces(&placed.frontend.resolvers),
            storage_servers: picture.interfaces(&placed.storage),
            old_log_routers: picture.interfaces(&placed.old_log_routers),
            datacenter: home.filter(|_| has_regions),
            satellite_fallback: match placed.satellite_choice {
                SatelliteChoice::Configured => Flag::Off,
                SatelliteChoice::Fallback => Flag::On,
            },
            backup_workers: picture.interfaces(&placed.backups),
        })
    }
}

impl Vacancy for Placing {
    type Host = Voice;

    fn host(&self) -> &Voice {
        &self.voice
    }

    fn attempt(&self) -> Result<Attempt, Fault> {
        match self.recruits() {
            Ok(recruits) => {
                self.recruits.replace(Some(recruits));
                Ok(Attempt::Filled)
            }
            Err(Refusal::NoMoreServers) => Ok(Attempt::Unavailable),
            Err(Refusal::OperationFailed) => Ok(Attempt::Inadequate),
            Err(refusal) => {
                let fault = Fault::from(refusal);
                let failed = Event::error(c"RecruitFromConfigurationError").because(fault);
                self.voice.report(failed);
                Err(fault)
            }
        }
    }

    fn patience(&self) -> Patience {
        self.court.patience()
    }

    fn queue(&self) -> Operation<()> {
        let missing = Event::new(Severity::Warning, c"RecruitFromConfigurationNotAvailable");
        self.voice
            .report(missing.because(Refusal::NoMoreServers.into()));
        let placing = self.clone();
        async move {
            let mut attempt = Attempt::Unavailable;
            while attempt != Attempt::Filled {
                placing.court.reviewing.next().await?;
                attempt = placing.attempt()?;
            }
            Ok(())
        }
        .boxed_local()
    }

    fn note_retry(&self, refusal: Refusal) {
        let ready = match self.court.patience() {
            Patience::Exhausted => 1_i64,
            Patience::Waiting => 0,
        };
        let retrying = Event::info(c"RecruitFromConfigurationRetry").because(refusal.into());
        self.voice
            .report(retrying.detail(c"GoodRecruitmentTimeReady", ready));
    }
}

pub async fn place(
    court: Rc<Court>,
    plan: Plan,
    storage: Storage,
    router_tags: i32,
) -> Result<RecruitFromConfigurationReply, Fault> {
    let recruits = Recruits::default();
    let interlude = court.interlude();
    let placing = Placing {
        voice: court.voice(),
        court,
        plan,
        request: Request {
            storage,
            old_log_routers: usize::try_from(router_tags).unwrap_or_default(),
        },
        recruits: recruits.clone(),
    };
    let persistence = Persistence {
        vacancy: placing,
        interlude,
    };
    persistence.fill().await?;
    let recruits = recruits.take();
    recruits.ok_or_else(|| Fault::violated("a filled vacancy has recruits"))
}
