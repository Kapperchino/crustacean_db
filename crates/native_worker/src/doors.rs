use std::rc::Rc;

use crustacean_core::{address::Contact, error::ErrorCode};
use crustacean_native_coordinator::presence::stream;
use crustacean_native_network::service::{Asked, Inbox, Notices};
use crustacean_runtime::{
    event::{Event, Severity},
    host::Host,
    priority::Priority,
};
use crustacean_transport::station::Station;
use crustacean_wire::{
    address::RequestStream, identity::Identified, reply::Request, uid::Uid, value::Member,
};
use crustacean_worker::role::Role;

use crate::household::Household;

#[derive(Clone)]
pub struct Doors(pub Rc<Household>);

impl Doors {
    pub fn own(&self) -> Contact {
        self.0.host().contact()
    }

    pub fn at(&self, token: Uid) -> RequestStream {
        stream(self.own())(token)
    }

    pub fn attend<Q: Request + 'static>(
        &self,
        priority: Priority,
        answer: impl Fn(Asked<Q>) + 'static,
    ) -> RequestStream {
        let inbox = Inbox::open(&self.0.network, priority);
        let place = self.at(inbox.token());
        self.0.crew.add(async move {
            loop {
                answer(inbox.next().await?);
            }
        });
        place
    }

    pub fn hear<M: Identified + Member + 'static>(
        &self,
        priority: Priority,
        note: impl Fn(M) + 'static,
    ) -> RequestStream {
        let notices = Notices::open(&self.0.network, priority);
        let place = self.at(notices.token());
        self.0.crew.add(async move {
            loop {
                note(notices.next().await?);
            }
        });
        place
    }

    pub fn turn_away<Q: Request + 'static>(&self, role: Role) -> RequestStream {
        let host = self.0.host().clone();
        self.attend(Priority::WORKER, move |asked: Asked<Q>| {
            let refused = Event::new(Severity::Alarm, c"RecruitmentRefused")
                .unnamed()
                .detail(c"Role", role.name())
                .detail(c"Reason", "this program cannot play the role");
            host.report(refused);
            asked.caller.answer(Err(ErrorCode::RECRUITMENT_FAILED));
        })
    }

    pub fn decline<Q: Request + 'static>(
        &self,
        service: &'static str,
        answer: ErrorCode,
    ) -> RequestStream {
        let host = self.0.host().clone();
        self.attend(Priority::DEFAULT_ENDPOINT, move |asked: Asked<Q>| {
            let refused = Event::new(Severity::Warning, c"WorkerServiceRefused")
                .unnamed()
                .detail(c"Service", service);
            host.report(refused);
            asked.caller.answer(Err(answer));
        })
    }
}
