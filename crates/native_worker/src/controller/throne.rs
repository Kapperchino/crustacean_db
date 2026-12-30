use std::{cell::RefCell, rc::Rc};

use crustacean_cluster_controller::{
    class::{Fitness, Role},
    mastership::{Mastership, Nominee, Protocol, Residence, Throne},
    office::Reply,
    roles::{Sharing, Vacancy},
    scene::Patience,
    usage::Usage,
    worker::Reach,
};
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Operation},
};
use crustacean_transport::failure::Endurance;
use crustacean_wire::{
    domain::Flag,
    interface::{
        master::MasterInterface,
        recruitment::RecruitMasterRequest,
        worker::{WorkerDetails, WorkerInterface},
    },
};
use futures::FutureExt;

use super::{
    court::{Court, attribute},
    scene::Picture,
};
use crate::{insistence::insist_unless_failed, voice::Voice};

const PROTOCOL: Protocol = Protocol {
    expected: Fitness::Unset,
    retry: 0.035,
    spin: 1.0,
};
const AT_ONCE: Endurance = Endurance {
    seconds: 0.0,
    slope: 0.0,
};

pub struct NativeThrone {
    court: Rc<Court>,
    voice: Voice,
    nominee: RefCell<Option<WorkerInterface>>,
    reply: Rc<RefCell<Option<MasterInterface>>>,
    crowned: Rc<RefCell<Option<MasterInterface>>>,
}

impl NativeThrone {
    fn chosen(&self, picture: &Picture) -> Result<(WorkerDetails, Fitness), Fault> {
        let scene = picture.scene();
        let controller = scene.cluster.controller;
        let vacancy = Vacancy {
            role: Role::Master,
            data_center: controller.data_center,
            demand: Reach::Restarting,
        };
        let bereaved = self.court.bereaved.borrow().clone();
        let used = [controller.process, bereaved.as_deref()];
        let mut usage: Usage = used.into_iter().flatten().map(Some).collect();
        let sharing = Sharing::default();
        let lead = scene
            .roles()
            .recruit_lead(vacancy, Fitness::Never, &mut usage, &sharing)?;
        let details = picture.details(lead.worker.index).clone();
        Ok((details, lead.worker.fitness(Role::Master)))
    }
}

impl Throne for NativeThrone {
    type Host = Voice;

    fn host(&self) -> &Voice {
        &self.voice
    }

    fn patience(&self) -> Patience {
        self.court.patience()
    }

    fn nominate(&self) -> Result<Nominee, Fault> {
        let plan = self.court.plan.borrow().clone();
        let picture = Picture::of(&self.court, plan);
        let (details, fitness) = self.chosen(&picture)?;
        let process = attribute(&details.worker.locality, b"processid");
        let own = attribute(&self.court.household.locality, b"processid");
        let residence = match process == own {
            true => Residence::Controller,
            false => Residence::Elsewhere,
        };
        self.nominee.replace(Some(details.worker));
        Ok(Nominee { fitness, residence })
    }

    fn summon(&self) -> Operation<Reply> {
        let nominee = self.nominee.borrow().clone();
        let lifetime = self.court.news.get().0.master_lifetime.clone();
        let network = self.court.household.network.clone();
        let kept = self.reply.clone();
        let summoned = nominee.map(|nominee| {
            let process = attribute(&nominee.locality, b"processid");
            self.court.master.replace(process);
            let place = self.court.host().place(&nominee.sequencer);
            async move {
                let request = |reply| RecruitMasterRequest {
                    lifetime: lifetime.clone(),
                    force_recovery: Flag::Off,
                    reply,
                };
                let answer = insist_unless_failed(network, place, AT_ONCE, request).await;
                let reply = answer.as_ref().map_or(Reply::Declined, |_| Reply::Accepted);
                kept.replace(answer.ok());
                Ok(reply)
            }
            .boxed_local()
        });
        summoned.unwrap_or_else(|| async { Ok(Reply::Declined) }.boxed_local())
    }

    fn forced_failure(&self) -> Operation<()> {
        self.court.deposing.next().boxed_local()
    }

    fn crown(&self) {
        let master = self.reply.take();
        self.court.bereaved.take();
        master.iter().for_each(|master| {
            let id = master.get_commit_version().endpoint.token.abbreviated();
            let address = self
                .court
                .host()
                .place(&master.wait_failure)
                .contact
                .primary;
            self.voice
                .report(Event::info(c"RecruitNewMaster").detail(c"Recruited", id));
            self.voice.report(
                Event::info(c"RecruitedMasterWorker")
                    .detail(c"Address", address.to_string())
                    .tracked("RecruitedMasterWorker".to_owned()),
            );
        });
        self.crowned.replace(master);
    }
}

pub async fn recruit_master(court: Rc<Court>) -> Result<MasterInterface, Fault> {
    let crowned = Rc::new(RefCell::new(None));
    let throne = NativeThrone {
        voice: court.voice(),
        court,
        nominee: RefCell::default(),
        reply: Rc::default(),
        crowned: crowned.clone(),
    };
    let mastership = Mastership {
        throne,
        protocol: PROTOCOL,
    };
    mastership.settle().await?;
    crowned
        .take()
        .ok_or_else(|| Fault::violated("a settled mastership has a master"))
}
