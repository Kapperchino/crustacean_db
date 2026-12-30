use std::{cell::RefCell, collections::VecDeque, rc::Rc};

use crustacean_cluster_controller::status_desk::{Queue, StatusDesk, StatusPace, serve_status};
use crustacean_core::error::ErrorCode;
use crustacean_knobs::table;
use crustacean_native_network::service::{Asked, Caller};
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Operation},
};
use crustacean_wire::interface::cluster::{StatusReply, StatusRequest};
use futures::FutureExt;

use super::{clerk::Clerk, document::Inquiry, staff::Staff};
use crate::{controller::court::Court, voice::Voice};

const UNANSWERED: Result<String, Fault> = Err(Fault::genuine(ErrorCode::OPERATION_FAILED));

pub struct NativeStatusDesk {
    court: Rc<Court>,
    voice: Voice,
    asked: Rc<RefCell<VecDeque<Asked<StatusRequest>>>>,
    accepted: RefCell<Vec<Caller<StatusReply>>>,
    answer: Rc<RefCell<Result<String, Fault>>>,
}

impl NativeStatusDesk {
    fn inquiry(&self) -> Inquiry {
        let court = &self.court;
        let mut visitors = court.visitors.borrow_mut();
        let interval = &table::COORDINATOR_REGISTER_INTERVAL;
        let patience = 2.0 * court.household.knobs.get(interval);
        visitors.forget_before(court.host().now() - patience);
        Inquiry {
            clerk: Clerk::new(self.voice.clone(), court.household.network.clone()),
            staff: Staff::of(court),
            database: court.database.clone(),
            cluster: court.cluster.clone(),
            stock: court.stock.borrow().clone(),
            knobs: court.knobs.borrow().as_ref().map(|knobs| knobs.report()),
            clients: visitors.clients(),
            issues: visitors.issues(),
            lag: 0,
            knobs_in_use: court.household.knobs.clone(),
        }
    }
}

impl StatusDesk for NativeStatusDesk {
    type Host = Voice;

    fn host(&self) -> &Voice {
        &self.voice
    }

    fn pace(&self) -> StatusPace {
        let knobs = &self.court.household.knobs;
        StatusPace {
            interval: knobs.get(&table::STATUS_MIN_TIME_BETWEEN_REQUESTS),
            requests_per_second: knobs.get(&table::MAX_STATUS_REQUESTS_PER_SECOND),
        }
    }

    fn request(&self) -> Operation<()> {
        let (court, asked) = (self.court.clone(), self.asked.clone());
        async move {
            let next = court.inboxes.statuses.next().await?;
            asked.borrow_mut().push_back(next);
            Ok(())
        }
        .boxed_local()
    }

    fn count_first(&self) {}

    fn accept(&self) {
        let next = self.asked.borrow_mut().pop_front().into_iter();
        let mut accepted = self.accepted.borrow_mut();
        accepted.extend(next.map(|asked| asked.caller));
    }

    fn queue(&self) -> Queue {
        match self.court.inboxes.statuses.has_mail() {
            true => Queue::Waiting,
            false => Queue::Empty,
        }
    }

    fn take(&self) {
        let next = self.court.inboxes.statuses.take();
        self.asked.borrow_mut().extend(next);
    }

    fn refuse(&self) {
        let crowded = Event::new(Severity::Alarm, c"TooManyStatusRequests").unnamed();
        self.voice
            .report(crowded.detail(c"BatchSize", self.accepted() as i64));
        let refused = self.asked.borrow_mut().pop_front().into_iter();
        refused.for_each(|asked| asked.caller.answer(Err(ErrorCode::SERVER_OVERLOADED)));
    }

    fn accepted(&self) -> usize {
        self.accepted.borrow().len()
    }

    fn survey(&self) -> Operation<()> {
        let (inquiry, answer) = (self.inquiry(), self.answer.clone());
        let voice = self.voice.clone();
        async move {
            let document = inquiry.answer().await;
            let text =
                document.map(|document| String::from_utf8_lossy(&document.to_text()).into_owned());
            let failure = text.as_ref().err().into_iter();
            failure.for_each(|fault| {
                voice.report(Event::error(c"StatusError").unnamed().because(*fault));
            });
            drop(answer.replace(text));
            Ok(())
        }
        .boxed_local()
    }

    fn answer_last(&self) {
        let caller = self.accepted.borrow_mut().pop().into_iter();
        caller.for_each(|caller| {
            let answer = self.answer.borrow().clone();
            let reply = answer.map(|document| StatusReply { document });
            caller.answer(reply.map_err(|fault| fault.code));
        });
    }

    fn report_failure(&self, fault: &Fault) {
        self.voice
            .report(Event::error(c"StatusServerError").unnamed().because(*fault));
    }
}

pub fn tell(court: &Rc<Court>) {
    let desk = NativeStatusDesk {
        court: court.clone(),
        voice: court.voice(),
        asked: Rc::default(),
        accepted: RefCell::default(),
        answer: Rc::new(RefCell::new(UNANSWERED)),
    };
    court.crew.add(serve_status(desk));
}
