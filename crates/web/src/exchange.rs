use std::{
    cell::{Cell, RefCell},
    ffi::CStr,
    rc::Rc,
    time::Instant,
};

use bytes::Bytes;
use crustacean_runtime::{
    actor::Actor,
    event::{Event, Value},
    fault::Fault,
    host::{Host, Odds, Site},
    priority::Priority,
    witness::witnessed,
};

use crate::{
    allowance::Allowance,
    connection::{Connection, Letter, Network, Note, Pace, Verbosity},
    faults::MISMATCHED_ID,
    message::{Request, Response},
    reading::Reader,
};

const SHORT_SENDS: Site = Site {
    component: "HTTP",
    number: 2,
};
const SHORT_SEND_ODDS: Odds = Odds::Chance(0.01);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Sending {
    Underway,
    Finished,
    Overtaken,
}

struct Trail<N: Note>(RefCell<N>);

impl<N: Note> Trail<N> {
    fn note(&self, name: &'static CStr, value: impl Into<Value>) {
        self.0.borrow_mut().write(name, value.into());
    }
}

pub struct Line<N: Network> {
    pub network: N,
    pub connection: N::Connection,
    pub allowance: Rc<dyn Allowance>,
    pub sent: Rc<Cell<i64>>,
}

struct Course {
    started: Instant,
    sent: Cell<i64>,
    sending: Cell<Sending>,
}

impl<N: Network> Line<N> {
    pub async fn exchange(self, request: Request) -> Result<Response, Fault> {
        let trail = Trail(RefCell::new(self.network.begin_note(c"HTTPRequest")));
        trail.note(c"DebugID", self.connection.id());
        trail.note(c"RemoteAddress", self.connection.peer());
        trail.note(c"Verb", request.verb.name());
        trail.note(c"Resource", &request.resource);
        trail.note(c"RequestContentLen", request.content.len());
        let course = Course {
            started: Instant::now(),
            sent: Cell::new(0),
            sending: Cell::new(Sending::Underway),
        };
        let lament = |fault: Fault| {
            self.lament(&request, &course, fault);
            trail.0.borrow_mut().blame(fault);
        };
        let answered = self.converse(&request, &course, &trail);
        witnessed(lament, answered).await
    }

    async fn converse(
        &self,
        request: &Request,
        course: &Course,
        trail: &Trail<N::Note>,
    ) -> Result<Response, Fault> {
        let knobs = self.network.knobs();
        let mut headers = request.headers.clone();
        let id = (!knobs.request_id.is_empty()).then(|| self.request_id());
        id.iter().for_each(|id| {
            headers.set(knobs.request_id.clone(), id.clone());
            trail.note(c"RequestIDSent", id);
        });
        headers.set("Content-Length", request.content.len().to_string());
        let request = &Request {
            headers,
            ..request.clone()
        };
        self.announce(request);
        let letter = self.connection.write(&request.header(), &request.content);
        let reader = Reader::new(self.network.clone(), self.connection.clone());
        let reading = Actor::launch(reader.response(request.verb.expectation()));
        while course.sending.get() == Sending::Underway {
            let sending = match reading.outcome() {
                Some(outcome) => self.stop_sending(request, &letter, outcome),
                None => self.send(&letter, course).await?,
            };
            course.sending.set(sending);
        }
        let mut response = reading.await?;
        if course.sending.get() == Sending::Overtaken {
            response.headers.set("Connection", "close");
        }
        let elapsed = course.started.elapsed().as_secs_f64();
        trail.note(c"ResponseCode", i64::from(response.status));
        trail.note(c"ResponseContentLen", response.bytes);
        trail.note(c"Elapsed", elapsed);
        let identified = match &id {
            Some(id) => self.identify(request, &response, id, trail),
            None => Ok(()),
        };
        self.conclude(request, &response, course, identified);
        identified.map(|()| response)
    }

    fn request_id(&self) -> Bytes {
        let id = self.network.unique_id();
        [&id[..8], &id[8..12], &id[12..16], &id[16..20], &id[20..]]
            .join("-")
            .into()
    }

    fn stop_sending(
        &self,
        request: &Request,
        letter: &<N::Connection as Connection>::Letter,
        outcome: Result<Response, Fault>,
    ) -> Sending {
        self.network.host().report(
            Event::info(c"HTTPRequestConectionClosing")
                .unnamed()
                .detail(c"Ready", 1_i64)
                .detail(c"Error", i64::from(outcome.is_err()))
                .detail(c"QueueEmpty", i64::from(letter.is_sent()))
                .detail(c"Verb", request.verb.name()),
        );
        self.connection.close();
        Sending::Overtaken
    }

    async fn send(
        &self,
        letter: &<N::Connection as Connection>::Letter,
        course: &Course,
    ) -> Result<Sending, Fault> {
        let host = self.network.host();
        let is_short =
            self.network.pace() == Pace::Usual && host.misbehaves(SHORT_SENDS, SHORT_SEND_ODDS);
        let limit = match is_short {
            true => host.between(1..10),
            false => self.network.knobs().send_bytes as i64,
        };
        if let Some(allowed) = self.allowance.allow(limit) {
            allowed.await?;
        }
        let sent = self.connection.send(letter, limit as usize)? as i64;
        self.sent.set(self.sent.get() + sent);
        self.allowance.give_back(limit - sent);
        course.sent.set(course.sent.get() + sent);
        match letter.is_sent() {
            true => Ok(Sending::Finished),
            false => {
                self.connection.writable().await?;
                if let Some(rest) = host.give_way(Priority::WRITE_SOCKET) {
                    rest.await?;
                }
                Ok(Sending::Underway)
            }
        }
    }

    fn identify(
        &self,
        request: &Request,
        response: &Response,
        sent: &Bytes,
        trail: &Trail<N::Note>,
    ) -> Result<(), Fault> {
        let name = &self.network.knobs().request_id;
        let received = response.headers.find(name).cloned().unwrap_or_default();
        trail.note(c"RequestIDReceived", &received);
        let is_server_error = (500..600).contains(&response.status);
        match received == sent || is_server_error && received.is_empty() {
            true => Ok(()),
            false => {
                self.network.host().report(
                    Event::error(c"HTTPRequestFailedIDMismatch")
                        .unnamed()
                        .because(MISMATCHED_ID)
                        .detail(c"DebugID", self.connection.id())
                        .detail(c"RemoteAddress", self.connection.peer())
                        .detail(c"Verb", request.verb.name())
                        .detail(c"Resource", &request.resource)
                        .detail(c"RequestContentLen", request.content.len())
                        .detail(c"ResponseCode", i64::from(response.status))
                        .detail(c"ResponseContentLen", response.bytes)
                        .detail(c"RequestIDSent", sent)
                        .detail(c"RequestIDReceived", &received),
                );
                Err(MISMATCHED_ID)
            }
        }
    }

    fn is_told(&self, verbosity: Verbosity) -> bool {
        self.network.knobs().verbosity >= verbosity
    }

    fn announce(&self, request: &Request) {
        let id = self.connection.id();
        let resource = String::from_utf8_lossy(&request.resource);
        if self.is_told(Verbosity::Requests) {
            let (verb, bytes) = (request.verb, request.content.len());
            println!("[{id}] HTTP starting {verb} {resource} ContentLen:{bytes}");
        }
        if self.is_told(Verbosity::Everything) {
            request.headers.iter().for_each(|(name, value)| {
                let (name, value) = (
                    String::from_utf8_lossy(name),
                    String::from_utf8_lossy(value),
                );
                println!("Request Header: {name}: {value}");
            });
        }
    }

    fn conclude(
        &self,
        request: &Request,
        response: &Response,
        course: &Course,
        identified: Result<(), Fault>,
    ) {
        let id = self.connection.id();
        let (verb, resource) = (request.verb, String::from_utf8_lossy(&request.resource));
        if self.is_told(Verbosity::Outcomes) {
            let failure = match identified {
                Ok(()) => "",
                Err(_) => "*ERROR*=http_bad_request_id ",
            };
            println!(
                "[{id}] HTTP {failure}code={} early={}, time={} {verb} {resource} contentLen={} \
                 [{} out, response content len {}]",
                response.status,
                course.sending.get() == Sending::Overtaken,
                course.started.elapsed().as_secs_f64(),
                request.content.len(),
                course.sent.get(),
                response.bytes,
            );
        }
        if self.is_told(Verbosity::Everything) {
            println!("[{id}] HTTP RESPONSE:  {verb} {resource}\n{response}");
        }
    }

    fn lament(&self, request: &Request, course: &Course, fault: Fault) {
        if self.is_told(Verbosity::Outcomes) && fault != MISMATCHED_ID {
            println!(
                "[{}] HTTP *ERROR*={} early={}, time={}s {} {} contentLen={} [{} out]",
                self.connection.id(),
                fault.code.0,
                course.sending.get() == Sending::Overtaken,
                course.started.elapsed().as_secs_f64(),
                request.verb,
                String::from_utf8_lossy(&request.resource),
                request.content.len(),
                course.sent.get(),
            );
        }
    }
}
