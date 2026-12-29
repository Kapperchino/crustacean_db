use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    actor::Actor,
    deadline::{TIMED_OUT, within},
    event::{Event, Repetition, Severity},
    fault::Fault,
    host::Host,
    priority::Priority,
};

use super::url::{Openness, RestUrl, Trouble};
use crate::{
    allowance::Unlimited,
    blob::pool::{Pool, Reusable},
    connection::{Connection, Network},
    destination::Destination,
    exchange::Line,
    faults::{CONNECTION_FAILED, LOOKUP_FAILED, NOT_ACCEPTED, REQUEST_FAILED, UNAUTHORIZED},
    message::{Headers, Request, Response, Verb},
    retrying::{Backoff, TOO_MANY_REQUESTS, is_worth_retrying, requested_seconds},
};

const INVALID_URL: Fault = Fault::genuine(ErrorCode(1526));
const UNSUPPORTED_PROTOCOL: Fault = Fault::genuine(ErrorCode(1530));
const LONGEST_WAIT_SECONDS: f64 = 60.0;
const TIMEOUT: i32 = 408;
const ACCEPTED: i32 = 200;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Detail {
    None,
    Info,
    Debug,
    Verbose,
}

impl From<i32> for Detail {
    fn from(level: i32) -> Self {
        match level {
            ..1 => Self::None,
            1 => Self::Info,
            2 => Self::Debug,
            3.. => Self::Verbose,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct RestKnobs {
    pub pooled_connections: i32,
    pub connect_tries: i32,
    pub connect_seconds: i32,
    pub connection_seconds: i32,
    pub request_tries: i32,
    pub request_seconds: i32,
    pub detail: i32,
    pub openness: Openness,
}

struct Pooled<C> {
    connection: Reusable<C>,
    peer: String,
}

pub struct RestClient<N: Network> {
    network: N,
    knobs: RestKnobs,
    pools: RefCell<BTreeMap<Destination, Pool<N::Connection>>>,
}

pub struct Posting {
    pub url: String,
    pub headers: Headers,
    pub body: Bytes,
}

fn event(kind: &'static std::ffi::CStr) -> Event {
    Event::info(kind).unnamed()
}

impl<N: Network> RestClient<N> {
    pub fn new(network: N, knobs: RestKnobs) -> Self {
        Self {
            network,
            knobs,
            pools: RefCell::default(),
        }
    }

    fn trace(&self, detail: Detail, describe: impl FnOnce() -> Event) {
        if Detail::from(self.knobs.detail) >= detail {
            self.network.host().report(describe());
        }
    }

    pub async fn post(self: Rc<Self>, posting: Posting) -> Result<Response, Fault> {
        let host = self.network.host();
        let url = read_url(host, &posting.url, self.knobs)?;
        let body = String::from_utf8_lossy(&posting.body).into_owned();
        self.trace(Detail::Debug, || {
            event(c"RESTClientOp")
                .detail(c"Op", "\"DoPost\"")
                .detail(c"Url", url.told(&body))
                .detail(c"IsSecure", url.security as i64)
        });
        self.trace(Detail::Verbose, || {
            event(c"RESTDoRequestImpl").detail(c"Url", url.told(&body))
        });
        let mut headers = posting.headers;
        headers.set("Host", url.destination.host.clone());
        let request = Request {
            verb: Verb::Post,
            resource: url.resource.clone().into(),
            headers,
            content: posting.body,
        };
        let limit = self.knobs.request_tries.min(self.knobs.connect_tries);
        let mut backoff = Backoff::default();
        let mut tries = 1;
        let mut accepted = None;
        while accepted.is_none() {
            let peer = RefCell::new(None);
            accepted = match self.attempt(&url, &request, &peer).await {
                Ok(response) if response.status == ACCEPTED => Some(response),
                answer => {
                    let failure = Failure {
                        url: &url,
                        peer: peer.take(),
                        answer,
                        tries,
                    };
                    let wait = failure.remedy(limit, &mut backoff);
                    let is_counted = !failure.is_refused_for_haste();
                    failure.report(host, wait);
                    match wait {
                        Some(wait) => host.pause(wait, Priority::DEFAULT_DELAY).await?,
                        None => Err(failure.verdict())?,
                    }
                    tries += i32::from(is_counted);
                    None
                }
            };
        }
        accepted.ok_or_else(|| Fault::violated("an accepted request has a response"))
    }

    async fn attempt(
        &self,
        url: &RestUrl,
        request: &Request,
        peer: &RefCell<Option<String>>,
    ) -> Result<Response, Fault> {
        let host = self.network.host();
        let limit = f64::from(self.knobs.connect_seconds);
        let pooled = within(host, limit, self.connect(url)).await?;
        peer.replace(Some(pooled.peer));
        let line = Line {
            network: self.network.clone(),
            connection: pooled.connection.connection.clone(),
            allowance: Rc::new(Unlimited),
            sent: Rc::new(Cell::new(0)),
        };
        let asked = Actor::launch(line.exchange(request.clone()));
        let response = within(host, f64::from(self.knobs.request_seconds), asked).await?;
        if response.is_reusable() {
            self.give_back(url, pooled.connection);
        }
        Ok(response)
    }

    fn placed(&self, url: &RestUrl, event: Event) -> Event {
        event
            .detail(c"Host", url.destination.host.clone())
            .detail(c"Service", url.destination.service.clone())
    }

    fn pooled(&self, url: &RestUrl) -> Option<Reusable<N::Connection>> {
        let now = self.network.host().now();
        let pools = self.pools.borrow();
        let pool = pools.get(&url.destination)?;
        let mut pooled = pool.take();
        while pooled.as_ref().is_some_and(|known| known.expires <= now) {
            pooled = pool.take();
        }
        let pooled = pooled?;
        self.trace(Detail::Debug, || {
            self.placed(url, event(c"RESTUtilReuseConn"))
                .detail(c"RemoteEndpoint", pooled.connection.peer())
                .detail(c"ExpireIn", pooled.expires - now)
                .detail(c"NumConnsInPool", pool.len())
        });
        Some(pooled)
    }

    async fn connect(&self, url: &RestUrl) -> Result<Pooled<N::Connection>, Fault> {
        self.trace(Detail::Verbose, || {
            self.placed(url, event(c"RESTUtilConnectStart"))
                .detail(c"IsSecure", url.security as i64)
                .detail(c"ConnectPoolNumKeys", self.pools.borrow().len())
        });
        let connection = match self.pooled(url) {
            Some(pooled) => pooled,
            None => {
                let connection = self.network.connect(&url.destination, url.security).await?;
                connection.greet().await?;
                let host = self.network.host();
                let created = event(c"RESTTUilCreateNewConn").repeated(Repetition::OncePerMinute);
                host.report(
                    self.placed(url, created)
                        .detail(c"RemoteEndpoint", connection.peer())
                        .detail(c"ConnPoolSize", self.pools.borrow().len()),
                );
                Reusable {
                    connection,
                    expires: host.now() + f64::from(self.knobs.connection_seconds),
                }
            }
        };
        Ok(Pooled {
            peer: connection.connection.peer(),
            connection,
        })
    }

    fn give_back(&self, url: &RestUrl, connection: Reusable<N::Connection>) {
        self.trace(Detail::Verbose, || {
            self.placed(url, event(c"RESTUtilReturnConnStart"))
                .detail(c"ConnectPoolNumKeys", self.pools.borrow().len())
        });
        let remaining = connection.expires - self.network.host().now();
        let mut pools = self.pools.borrow_mut();
        let known = pools.get(&url.destination).map_or(0, Pool::len);
        let has_room = known == 0 || known < self.knobs.pooled_connections as usize;
        if remaining > 0.0 && has_room {
            let pool = pools.entry(url.destination.clone()).or_default();
            pool.give_back(connection);
            let cached = pool.len();
            self.trace(Detail::Debug, || {
                self.placed(url, event(c"RESTUtilReturnConnToPool"))
                    .detail(c"ConnPoolSize", pools.len())
                    .detail(c"CachedConns", cached)
                    .detail(c"TimeToExpire", remaining)
            });
        }
    }
}

pub fn read_url(host: &impl Host, text: &str, knobs: RestKnobs) -> Result<RestUrl, Fault> {
    let detail = Detail::from(knobs.detail);
    if detail >= Detail::Verbose {
        host.report(event(c"RESTParseURI").detail(c"URI", text.to_owned()));
    }
    let url = RestUrl::parse(text, knobs.openness).map_err(|trouble| match trouble {
        Trouble::UnknownProtocol(protocol) => {
            let kind = c"RESTConnectionTypeUnsupportedPrototocol";
            host.report(event(kind).detail(c"Protocol", protocol));
            UNSUPPORTED_PROTOCOL
        }
        Trouble::OpenProtocol(protocol) => {
            let kind = c"RESTUtilsUnSupportedNotSecureConn";
            let refused = Event::new(Severity::Alarm, kind).unnamed();
            host.report(refused.detail(c"Protocol", protocol));
            UNSUPPORTED_PROTOCOL
        }
        Trouble::Malformed(explanation) => {
            host.report(
                Event::new(Severity::Alarm, c"RESTUtilParseError")
                    .unnamed()
                    .detail(c"URI", text.to_owned())
                    .detail(c"Error", explanation),
            );
            INVALID_URL
        }
    })?;
    if detail >= Detail::Debug {
        host.report(
            event(c"RESTUtilParseURI")
                .detail(c"URI", text.to_owned())
                .detail(c"Host", url.destination.host.clone())
                .detail(c"Service", url.destination.service.clone())
                .detail(c"Resource", url.resource.clone())
                .detail(c"ReqParameters", url.parameters.clone())
                .detail(c"ConnectionType", url.connection_kind()),
        );
    }
    Ok(url)
}

struct Failure<'a> {
    url: &'a RestUrl,
    peer: Option<String>,
    answer: Result<Response, Fault>,
    tries: i32,
}

impl Failure<'_> {
    fn is_refused_for_haste(&self) -> bool {
        let answer = self.answer.as_ref();
        answer.is_ok_and(|response| response.status == TOO_MANY_REQUESTS)
    }

    fn remedy(&self, limit: i32, backoff: &mut Backoff) -> Option<f64> {
        let is_transient = self.answer.as_ref().map_or(true, |response| {
            is_worth_retrying(response) || response.status == TIMEOUT
        });
        let answer = self.answer.as_ref().ok();
        let requested = answer.and_then(|answer| requested_seconds(&answer.headers));
        let seconds = backoff.next(LONGEST_WAIT_SECONDS);
        (is_transient && self.tries < limit).then(|| seconds.max(requested.unwrap_or(0.0)))
    }

    fn report(&self, host: &impl Host, wait: Option<f64>) {
        let kind = match wait {
            Some(_) => c"RESTClientFailedRetryable",
            None => c"RESTClientRequestFailed",
        };
        let event = Event::new(Severity::Warning, kind)
            .unnamed()
            .repeated(Repetition::OncePerMinute);
        let event = match &self.answer {
            Err(fault) => event.because(*fault),
            Ok(response) => event.detail(c"ResponseCode", i64::from(response.status)),
        };
        let event = event.detail(c"ConnectionEstablished", i64::from(self.peer.is_some()));
        let event = match &self.peer {
            Some(peer) => event.detail(c"RemoteEndpoint", peer.clone()),
            None => event.detail(c"RemoteHost", self.url.destination.host.clone()),
        };
        let event = event
            .detail(c"Verb", Verb::Post.name())
            .detail(c"Resource", self.url.resource.clone())
            .detail(c"ThisTry", i64::from(self.tries));
        let answer = self.answer.as_ref().ok();
        let told = answer.and_then(|answer| answer.headers.get("Retry-After"));
        let event = match (wait, told) {
            (Some(_), Some(told)) => event.detail(c"RetryAfterHeader", told),
            _ => event,
        };
        host.report(match wait {
            Some(seconds) => event.detail(c"RetryDelay", seconds),
            None => event,
        });
    }

    fn verdict(&self) -> Fault {
        match self.answer.as_ref().map(|response| response.status) {
            Ok(406) => NOT_ACCEPTED,
            Ok(401) => UNAUTHORIZED,
            Err(&TIMED_OUT) if self.peer.is_none() => CONNECTION_FAILED,
            Err(&fault) if [TIMED_OUT, CONNECTION_FAILED, LOOKUP_FAILED].contains(&fault) => fault,
            _ => REQUEST_FAILED,
        }
    }
}
