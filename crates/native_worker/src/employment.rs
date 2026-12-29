use std::rc::Rc;

use crustacean_core::error::ErrorCode;
use crustacean_native_network::service::Inbox;
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use crustacean_wire::{
    address::RequestStream, interface::common::Void, reply::ReplyPromise, uid::Uid,
};
use crustacean_worker::{
    role::{Beginning, Ending, Role, Trait},
    supervision::{Aftermath, Disk, StorageTimeout, Verdict},
};

use crate::{duties::Vigil, household::Household};

const REFRESH: f64 = 60.0;
const FINISHED: Fault = Fault::genuine(ErrorCode::SUCCESS);

pub struct Post {
    pub role: Role,
    pub id: Uid,
}

impl Post {
    pub fn show(&self, host: &impl Host, name: &'static str, stream: &RequestStream) {
        let token = stream.endpoint.token;
        let shown = Event::info(c"DumpToken")
            .about([self.id.first, self.id.second])
            .detail(c"Name", name)
            .detail(c"Token", token.to_string());
        host.report(shown);
    }

    pub fn employ(self, household: &Rc<Household>, work: Operation<()>) {
        let Self { role, id } = self;
        let employer = household.clone();
        household.crew.add(async move {
            let reported = work.await.err().unwrap_or(FINISHED);
            let verdict = Verdict::on(
                role,
                reported,
                || Disk::Responsive,
                StorageTimeout::Tolerated,
            );
            employer.end(Ending {
                role,
                id,
                reason: "Error".to_owned(),
                departure: verdict.departure,
                fault: Some(verdict.fault),
            });
            match verdict.aftermath {
                Aftermath::KeepRunning => Ok(()),
                Aftermath::StopWorker => Err(verdict.fault),
            }
        });
    }

    pub fn begin(&self, household: &Household) {
        self.begin_with(household, Vec::new());
    }

    pub fn begin_with(&self, household: &Household, traits: Vec<Trait>) {
        household.begin(Beginning {
            role: self.role,
            id: self.id,
            worker: household.worker.get().copied().unwrap_or_default(),
            origination: "Recruited".to_owned(),
            traits,
        });
    }
}

pub async fn refresh(host: impl Host, role: Role, id: Uid) -> Result<(), Fault> {
    loop {
        host.pause(REFRESH, Priority::DEFAULT_DELAY).await?;
        let refreshed = Event::info(c"Role")
            .about([id.first, id.second])
            .detail(c"Transition", "Refresh")
            .detail(c"As", role.name());
        host.report(refreshed);
    }
}

pub async fn await_failure(inbox: Inbox<ReplyPromise<Void>>) -> Result<(), Fault> {
    let vigil = Vigil::default();
    loop {
        vigil.join(inbox.next().await?.caller);
    }
}
