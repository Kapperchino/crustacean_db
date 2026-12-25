use std::{pin::pin, rc::Rc};

use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    crew::Crew,
    event::Event,
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
    promise::Promised,
    tasks::checkpoint,
};
use futures::{
    Stream, StreamExt,
    future::{Either, pending, select},
};

use crate::{
    ask::{Ask, Reply},
    crowd::{Crowd, Entrance},
    election::{Candidacy, Contacting, ElectionRequest, Forward, Inquiry, Lookup, Pulse, Visit},
    leader::{Leader, change_of},
    nomination::{Heartbeat, Nomination, Round, Tempo, Tidings},
    office::{Audience, Office},
    visits::{Attendance, Contact, Visits},
};

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct SeatSettings {
    pub tempo: Tempo,
    pub crowd_limit: usize,
    pub usual_crowd: f64,
    pub clearing_time: f64,
    pub contact_patience: f64,
    pub visit_interval: f64,
}

enum Occurrence<O: Office> {
    Request(ElectionRequest<O>),
    Round,
    Reminder,
    Attendance,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Need {
    Needed,
    Unneeded,
}

type Pursuing<O> = <<O as Office>::Audience as Audience>::Pursuit;

pub struct Seat<O: Office> {
    attendance: Promised<()>,
    pursuit: Option<Pursuing<O>>,
    crew: Crew,
    visits: Rc<Visits<O>>,
    reminder: Operation<()>,
    round: Option<Operation<()>>,
    crowd: Crowd,
    nomination: Nomination,
    settings: SeatSettings,
    office: O,
    key: Bytes,
}

impl<O: Office> Seat<O> {
    pub fn new(office: O, key: Bytes, settings: SeatSettings) -> Self {
        let reminder = office.host().pause(
            settings.clearing_time / settings.usual_crowd,
            Priority::DEFAULT_DELAY,
        );
        let contact = Contact::starting(office.host().now(), settings.contact_patience);
        let visits = Visits::new(office.clone(), contact, settings.visit_interval);
        Self {
            attendance: visits.next_attendance(),
            pursuit: None,
            crew: Crew::default(),
            visits,
            reminder,
            round: None,
            crowd: Crowd::new(settings.crowd_limit),
            nomination: Nomination::new(settings.tempo),
            settings,
            office,
            key,
        }
    }

    pub async fn run(
        self,
        mut requests: impl Stream<Item = ElectionRequest<O>> + Unpin,
    ) -> Result<(), Fault> {
        let mut seat = self;
        let mut need = Need::Needed;
        while need == Need::Needed {
            need = match seat.next_occurrence(&mut requests).await? {
                Occurrence::Request(request) => seat.handle(request),
                Occurrence::Round => seat.conclude_round(),
                Occurrence::Reminder => seat.remind(),
                Occurrence::Attendance => seat.notice_attendance(),
            };
            checkpoint().await;
        }
        Ok(())
    }

    async fn next_occurrence(
        &mut self,
        requests: &mut (impl Stream<Item = ElectionRequest<O>> + Unpin),
    ) -> Result<Occurrence<O>, Fault> {
        let round = pin!(async {
            match &mut self.round {
                Some(round) => round.await,
                None => pending().await,
            }
        });
        let signals = select(round, select(&mut self.reminder, &mut self.attendance));
        match select(requests.next(), signals).await {
            Either::Left((request, _)) => request
                .map(Occurrence::Request)
                .ok_or(Fault::genuine(ErrorCode::BROKEN_PROMISE)),
            Either::Right((Either::Left((round, _)), _)) => round.map(|()| Occurrence::Round),
            Either::Right((Either::Right((Either::Left((reminder, _)), _)), _)) => {
                reminder.map(|()| Occurrence::Reminder)
            }
            Either::Right((Either::Right((Either::Right((attendance, _)), _)), _)) => {
                attendance.map(|()| Occurrence::Attendance)
            }
        }
    }

    fn handle(&mut self, request: ElectionRequest<O>) -> Need {
        match request {
            ElectionRequest::Visit(visit) => self.receive(visit),
            ElectionRequest::Inquiry(inquiry) => self.inquire(inquiry),
            ElectionRequest::Nominee(ask) => self.name_nominee(ask),
            ElectionRequest::Candidacy(ask) => self.stand(ask),
            ElectionRequest::Pulse(ask) => self.hear(ask),
            ElectionRequest::Forward(ask) => self.forward(ask),
        }
    }

    fn receive(&mut self, visit: Visit<O>) -> Need {
        let known = visit.lookup.known;
        match self.visits.has_news_beyond(known) {
            true => self.visits.audience().inform(visit.visitor),
            false => {
                self.pursue(&visit.contacts);
                self.crew
                    .rely_on(self.visits.clone().receive(known, visit.visitor));
            }
        }
        Need::Needed
    }

    fn inquire(&mut self, inquiry: Inquiry<O>) -> Need {
        let known = inquiry.lookup.known;
        match self.visits.leader_unknown_to(known) {
            Some(leader) => inquiry.reply.answer(Some(leader)),
            None => {
                self.pursue(&inquiry.contacts);
                self.crew
                    .rely_on(self.visits.clone().inquire(known, inquiry.reply));
            }
        }
        Need::Needed
    }

    fn name_nominee(&mut self, ask: Ask<Lookup, Option<Leader>>) -> Need {
        match self.nomination.nominee_unknown_to(ask.question.known) {
            Some(nominee) => ask.reply.answer(Some(nominee.clone())),
            None => match self.join(ask.reply) {
                Entrance::Waiting => self.begin_round(),
                Entrance::Dispersed => {}
            },
        }
        Need::Needed
    }

    fn stand(&mut self, ask: Ask<Candidacy, Option<Leader>>) -> Need {
        let Candidacy {
            candidate,
            known,
            previous,
            ..
        } = ask.question;
        self.begin_round();
        self.nomination.stand(candidate, previous);
        match self.nomination.nominee_unknown_to(known) {
            Some(nominee) => ask.reply.answer(Some(nominee.clone())),
            None => {
                self.join(ask.reply);
            }
        }
        Need::Needed
    }

    fn hear(&mut self, ask: Ask<Pulse, bool>) -> Need {
        let Pulse {
            leader, previous, ..
        } = ask.question;
        self.begin_round();
        let heartbeat = self.nomination.hear(leader, previous);
        match heartbeat {
            Heartbeat::FromNominee => self.visits.contact().confirm(self.office.host().now()),
            Heartbeat::FromOther => {}
        }
        ask.reply.answer(heartbeat == Heartbeat::FromNominee);
        Need::Needed
    }

    fn forward(&mut self, ask: Ask<Forward, ()>) -> Need {
        let connection = ask.question.connection;
        self.crowd
            .tell_all(Some(&Leader::elsewhere(connection.clone())));
        self.visits
            .audience()
            .redirect(self.office.fresh_identity(), &connection);
        ask.reply.answer(());
        self.rest()
    }

    fn conclude_round(&mut self) -> Need {
        match self.nomination.is_idle() && self.crowd.is_empty() {
            true => {
                self.office.host().report(
                    Event::info(c"EndingLeaderNomination")
                        .detail(c"Key", &self.key)
                        .detail(c"HasConnectedClients", self.visits.attendance() as i64),
                );
                self.rest()
            }
            false => {
                let round = self.nomination.conclude();
                self.announce(&round);
                self.round = Some(
                    self.office
                        .host()
                        .pause(round.wait, Priority::DEFAULT_DELAY),
                );
                Need::Needed
            }
        }
    }

    fn announce(&mut self, round: &Round) {
        let nominee = self.nomination.nominee();
        match round.tidings {
            Tidings::Unchanged => {}
            Tidings::Changed => {
                self.office.host().report(
                    Event::info(c"NominatingLeader")
                        .detail(c"NextNominee", change_of(nominee).label())
                        .detail(
                            c"CurrentNominee",
                            change_of(round.previous.as_ref()).label(),
                        )
                        .detail(c"Key", &self.key),
                );
                self.crowd.tell_all(nominee);
            }
        }
    }

    fn remind(&mut self) -> Need {
        let crowd = self.settings.usual_crowd.max(self.crowd.len() as f64);
        self.reminder = self
            .office
            .host()
            .pause(self.settings.clearing_time / crowd, Priority::DEFAULT_DELAY);
        self.nomination
            .nominee()
            .into_iter()
            .for_each(|nominee| self.crowd.tell_first(nominee));
        Need::Needed
    }

    fn notice_attendance(&mut self) -> Need {
        self.attendance = self.visits.next_attendance();
        match (self.visits.attendance(), &self.round) {
            (Attendance::Empty, None) => {
                self.office
                    .host()
                    .report(Event::info(c"LeaderRegisterUnneeded").detail(c"Key", &self.key));
                Need::Unneeded
            }
            _ => Need::Needed,
        }
    }

    fn rest(&mut self) -> Need {
        match self.visits.attendance() {
            Attendance::Empty => Need::Unneeded,
            Attendance::Occupied => {
                self.round = None;
                Need::Needed
            }
        }
    }

    fn pursue(&mut self, contacts: &Contacting<O>) {
        self.pursuit
            .get_or_insert_with(|| self.visits.audience().pursue(contacts));
    }

    fn begin_round(&mut self) {
        self.round
            .get_or_insert_with(|| self.office.host().pause(0.0, Priority::DEFAULT_DELAY));
    }

    fn join(&mut self, reply: Reply<Option<Leader>>) -> Entrance {
        self.crowd
            .join(reply, self.nomination.nominee(), self.office.host())
    }
}

impl<O: Office> Drop for Seat<O> {
    fn drop(&mut self) {
        self.visits.contact().close();
    }
}
