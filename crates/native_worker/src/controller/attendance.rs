use std::rc::Rc;

use crustacean_cluster_controller::attendance::{Post, Presence, attend};
use crustacean_native_network::{service::Place, station::Native};
use crustacean_runtime::{
    event::Event,
    eventual::Eventual,
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use crustacean_transport::{
    failure::Endurance,
    station::{Availability, Station},
};
use crustacean_wire::{
    address::RequestStream,
    interface::worker::{FailureWatch, ProcessClass, RegisterWorkerReply, WorkerInterface},
};
use crustacean_worker::vitality::{Patient, Pulse, Rounds};
use futures::{FutureExt, future::pending};

use super::court::{Court, Process, printed};
use crate::{class::Class, insistence::insist_unless_failed};

const REACTION: Endurance = Endurance {
    seconds: 1.0,
    slope: 0.0,
};
const ROUNDS: Rounds = Rounds {
    interval: 1.0,
    priority: Priority::DEFAULT_ENDPOINT,
};

struct Subject {
    court: Rc<Court>,
    place: Place,
    endurance: Endurance,
}

impl Patient for Subject {
    type Host = Native;

    fn host(&self) -> &Native {
        self.court.host()
    }

    fn pulse(&self) -> Operation<Pulse> {
        let network = self.court.household.network.clone();
        let (place, endurance) = (self.place, self.endurance);
        async move {
            let request = |reply| FailureWatch { reply };
            let answer = insist_unless_failed(network, place, endurance, request).await;
            Ok(answer.map_or(Pulse::Lost, |_| Pulse::Beating))
        }
        .boxed_local()
    }

    fn mourn(&self) {}
}

struct Attendee {
    court: Rc<Court>,
    process: Process,
    worker: WorkerInterface,
    class: ProcessClass,
    is_own: Ownership,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Ownership {
    Ours,
    Foreign,
}

impl Attendee {
    fn storage(&self) -> Place {
        self.court.host().place(&self.worker.storage)
    }
}

impl Post for Attendee {
    type Host = Native;

    fn host(&self) -> &Native {
        self.court.host()
    }

    fn failure(&self) -> Operation<()> {
        match self.is_own {
            Ownership::Ours => pending().boxed_local(),
            Ownership::Foreign => await_loss(&self.court, &self.worker.wait_failure, REACTION),
        }
    }

    fn enter(&self) {
        let court = &self.court;
        court.roster.list(&self.process, &self.worker, &self.class);
    }

    fn presence(&self) -> Presence {
        let failures = self.court.household.network.failures();
        match failures.of_endpoint(self.storage().endpoint()) {
            Availability::Available => Presence::Available,
            Availability::Failed => Presence::Unavailable,
        }
    }

    fn presence_change(&self) -> Operation<()> {
        let failures = self.court.household.network.failures().clone();
        let endpoint = self.storage().endpoint();
        let wanted = match self.presence() {
            Presence::Available => Availability::Failed,
            Presence::Unavailable => Availability::Available,
        };
        failures.until(endpoint, wanted).boxed_local()
    }

    fn welcome_back(&self) {
        let mut roll = self.court.roll.borrow_mut();
        let enrolled = roll.get_mut(&self.process).into_iter();
        enrolled.for_each(|enrolled| enrolled.reboots += 1);
    }

    fn strike_off(&self) {
        let failed = self.court.roll.borrow_mut().remove(&self.process);
        self.court.forget_master(&self.process);
        self.court.roster.strike(&self.process);
        let place = self.court.host().place(&self.worker.wait_failure);
        let reported = Event::info(c"ClusterControllerWorkerFailed")
            .about(self.court.about())
            .detail(c"ProcessId", printed(self.process.clone()))
            .detail(c"ProcessClass", Class::coded(self.class.class).name())
            .detail(c"Address", place.contact.primary.to_string());
        self.court.host().report(reported);
        let reader = self.worker.database_info.endpoint.clone();
        self.court.readers.borrow_mut().leave(reader);
        failed.into_iter().for_each(|failed| {
            let reply = RegisterWorkerReply {
                class: failed.details.class,
                priority: failed.priority,
            };
            let caller = failed.caller.into_iter();
            caller.for_each(|caller| caller.answer(Ok(reply.clone())));
        });
    }
}

pub fn await_loss(
    court: &Rc<Court>,
    wait_failure: &RequestStream,
    endurance: Endurance,
) -> Operation<()> {
    let subject = Subject {
        court: court.clone(),
        place: court.host().place(wait_failure),
        endurance,
    };
    async move { ROUNDS.until_failure(&subject).await }.boxed_local()
}

pub fn watch(
    court: &Rc<Court>,
    process: Process,
    worker: WorkerInterface,
    class: ProcessClass,
) -> Eventual<()> {
    let place = court.host().place(&worker.wait_failure);
    let is_own = match place.contact.primary == court.host().contact().primary {
        true => Ownership::Ours,
        false => Ownership::Foreign,
    };
    let attendee = Attendee {
        court: court.clone(),
        process,
        worker,
        class,
        is_own,
    };
    Eventual::launch(async move { attend(attendee).await as Result<(), Fault> })
}
