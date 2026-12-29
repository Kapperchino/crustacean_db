use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use bytes::Bytes;
use crustacean_runtime::{
    actor::Actor,
    deadline::{TIMED_OUT, within},
    event::{Event, Repetition, Severity},
    fault::Fault,
    host::Host,
    permits::Permits,
    priority::Priority,
    witness::witnessed,
};

use crate::{
    allowance::{Allowance, SpeedLimit},
    blob::{
        address::{Address, Credentials, Signature},
        credentials::{Files, look_up},
        knobs::{BlobKnobs, Knob},
        pool::{Pool, PoolKey, Pools, Reusable},
        signing::{Canonical, Signing},
    },
    connection::{Connection, Network, WireId},
    destination::{Destination, Security},
    exchange::Line,
    faults::{
        CONNECTION_FAILED, CREDENTIALS_MISSING, LOOKUP_FAILED, NOT_ACCEPTED, REQUEST_FAILED,
        UNAUTHORIZED,
    },
    message::{Headers, Request, Response, Verb},
    retrying::{Backoff, TOO_MANY_REQUESTS, is_worth_retrying, requested_seconds},
    tunnel::tunnel,
    utc::Utc,
};

#[derive(Clone, Debug)]
pub struct StoreKnobs {
    pub defaults: BlobKnobs,
    pub signature: Signature,
    pub encryption: String,
    pub deletions: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Tally {
    Successful,
    Failed,
    New,
    Expired,
    Reused,
    FastRetry,
}

pub trait Store: Network {
    type Files: Files;

    fn store_knobs(&self) -> &StoreKnobs;
    fn credential_files(&self) -> Option<Self::Files>;
    fn pools(&self) -> Rc<Pools<Self::Connection>>;
    fn sent(&self) -> Rc<Cell<i64>>;
    fn count(&self, tally: Tally);
    fn measure(&self, seconds: f64);
}

pub struct Limits<H: Host> {
    pub writes: SpeedLimit<H>,
    pub reads: SpeedLimit<H>,
    pub deletions: SpeedLimit<H>,
    requests: SpeedLimit<H>,
    sending: Rc<SpeedLimit<H>>,
}

impl<H: Host> Limits<H> {
    fn new(host: &H, knobs: &BlobKnobs) -> Self {
        let limit = |knob| SpeedLimit::new(host.clone(), i64::from(knobs[knob]));
        Self {
            requests: limit(Knob::RequestsPerSecond),
            writes: limit(Knob::WriteRequestsPerSecond),
            reads: limit(Knob::ReadRequestsPerSecond),
            deletions: limit(Knob::DeleteRequestsPerSecond),
            sending: Rc::new(limit(Knob::MaxSendBytesPerSecond)),
        }
    }
}

pub async fn granted(limit: &impl Allowance) -> Result<(), Fault> {
    match limit.allow(1) {
        Some(allowed) => allowed.await,
        None => Ok(()),
    }
}

pub struct Errand {
    pub verb: Verb,
    pub resource: String,
    pub headers: Headers,
    pub content: Bytes,
    pub successes: &'static [i32],
}

impl Errand {
    pub fn new(verb: Verb, resource: String, successes: &'static [i32]) -> Self {
        Self {
            verb,
            resource: match resource.as_str() {
                "" => "/".into(),
                _ => resource,
            },
            headers: Headers::default(),
            content: Bytes::new(),
            successes,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Origin {
    New,
    Pool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Haste {
    Patient,
    Hasty,
}

struct Contact {
    id: WireId,
    peer: String,
    since: f64,
}

struct Attempt {
    origin: Cell<Origin>,
    haste: Cell<Haste>,
    started: f64,
    contact: RefCell<Option<Contact>>,
    target: RefCell<String>,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Remedy {
    Hurry,
    Wait,
    GiveUp,
}

pub struct Endpoint<S: Store> {
    pub address: Address,
    pub limits: Limits<S::Host>,
    pub uploads: Rc<Permits<S::Host>>,
    pub lists: Rc<Permits<S::Host>>,
    pub store: S,
    requests: Rc<Permits<S::Host>>,
    credentials: RefCell<Option<Credentials>>,
    pool: Rc<Pool<S::Connection>>,
}

impl<S: Store> Endpoint<S> {
    pub fn open(store: S, address: Address) -> Self {
        let knobs = &address.knobs;
        let is_shared = address.proxy.is_none() && knobs[Knob::GlobalConnectionPool] != 0;
        let pool = match is_shared {
            true => store.pools().shared(PoolKey {
                destination: address.destination.clone(),
                region: address.region.clone(),
                security: security_of(knobs),
            }),
            false => Rc::default(),
        };
        let permits = |knob| Permits::new(store.host().clone(), i64::from(knobs[knob]));
        Self {
            limits: Limits::new(store.host(), knobs),
            requests: permits(Knob::ConcurrentRequests),
            uploads: permits(Knob::ConcurrentUploads),
            lists: permits(Knob::ConcurrentLists),
            credentials: RefCell::new(address.credentials.clone()),
            address,
            pool,
            store,
        }
    }

    pub fn knob(&self, knob: Knob) -> i64 {
        i64::from(self.address.knobs[knob])
    }

    fn seconds(&self, knob: Knob) -> f64 {
        f64::from(self.address.knobs[knob])
    }

    fn proxy_host(&self) -> String {
        let proxy = self.address.proxy.as_ref();
        proxy.map_or(String::new(), |proxy| proxy.host.clone())
    }

    fn pooled(&self) -> Option<Reusable<S::Connection>> {
        let now = self.store.host().now();
        let mut pooled = self.pool.take();
        while pooled.as_ref().is_some_and(|known| known.expires <= now) {
            self.store.count(Tally::Expired);
            pooled = self.pool.take();
        }
        pooled
    }

    async fn connect(&self, attempt: &Attempt) -> Result<Reusable<S::Connection>, Fault> {
        let host = self.store.host();
        match self.pooled() {
            Some(pooled) => {
                attempt.origin.set(Origin::Pool);
                self.store.count(Tally::Reused);
                host.report(
                    Event::info(c"S3BlobStoreEndpointReusingConnected")
                        .unnamed()
                        .repeated(Repetition::OncePerMinute)
                        .detail(c"RemoteEndpoint", pooled.connection.peer())
                        .detail(c"ExpiresIn", pooled.expires - host.now())
                        .detail(c"Proxy", self.proxy_host()),
                );
                Ok(pooled)
            }
            None => {
                self.store.count(Tally::New);
                let connection = self.open_connection().await?;
                connection.greet().await?;
                let life = self.knob(Knob::MaxConnectionLife);
                host.report(
                    Event::info(c"S3BlobStoreEndpointNewConnectionSuccess")
                        .unnamed()
                        .repeated(Repetition::OncePerMinute)
                        .detail(c"RemoteEndpoint", connection.peer())
                        .detail(c"ExpiresIn", life)
                        .detail(c"Proxy", self.proxy_host()),
                );
                self.refresh_credentials().await?;
                Ok(Reusable {
                    connection,
                    expires: host.now() + life as f64,
                })
            }
        }
    }

    async fn open_connection(&self) -> Result<S::Connection, Fault> {
        let Address {
            destination,
            proxy,
            knobs,
            ..
        } = &self.address;
        let is_secure = knobs.is_secure();
        self.store.host().mention(
            Event::new(Severity::Debug, c"S3BlobStoreEndpointBuildingNewConnection").unnamed(),
            |event| {
                event
                    .detail(c"UseProxy", i64::from(proxy.is_some()))
                    .detail(c"TLS", i64::from(is_secure))
                    .detail(c"Host", destination.host.clone())
                    .detail(c"Service", destination.service.clone())
            },
        );
        match (proxy, destination.service.as_str()) {
            (Some(_), "") => {
                eprintln!("ERROR: Port can't be empty when using HTTP proxy.");
                Err(CONNECTION_FAILED)
            }
            (Some(proxy), _) if is_secure => tunnel(&self.store, destination, proxy).await,
            (Some(proxy), _) => self.store.connect(proxy, Security::Open).await,
            (None, service) => {
                let service = match (service, knobs[Knob::SecureConnection]) {
                    ("", 0) => "http",
                    ("", _) => "https",
                    (service, _) => service,
                };
                let destination = Destination {
                    service: service.into(),
                    ..destination.clone()
                };
                self.store.connect(&destination, security_of(knobs)).await
            }
        }
    }

    async fn refresh_credentials(&self) -> Result<(), Fault> {
        let uses_kit = self.knob(Knob::SdkAuth) != 0;
        let given = self.address.credentials.as_ref();
        let incomplete = given.filter(|given| given.key.is_empty() || given.secret.is_empty());
        match (uses_kit, incomplete, self.store.credential_files()) {
            (true, ..) => {
                let event = Event::error(c"S3BlobStoreNoSDK").unnamed();
                self.store.host().report(event);
                Err(CREDENTIALS_MISSING)
            }
            (false, Some(given), Some(files)) => {
                let host = &self.address.destination.host;
                let found = look_up(&files, given, host).await?;
                self.credentials.replace(Some(found));
                Ok(())
            }
            (false, ..) => Ok(()),
        }
    }

    fn composed(&self, errand: &Errand) -> Request {
        let mut headers = errand.headers.clone();
        headers.set("Host", self.address.destination.host.clone());
        headers.set("Accept", "application/xml");
        self.address.headers.iter().for_each(|(name, value)| {
            headers.append(name.clone(), value.clone());
        });
        Request {
            verb: errand.verb,
            resource: Bytes::new(),
            headers,
            content: errand.content.clone(),
        }
    }

    fn signed(&self, errand: &Errand, mut request: Request, target: &str) -> Request {
        let signature = self.store.store_knobs().signature;
        if let Some(credentials) = &*self.credentials.borrow() {
            if !credentials.token.is_empty() {
                let token = credentials.token.clone();
                request.headers.set("x-amz-security-token", token);
            }
            let signing = Signing {
                credentials,
                region: &self.address.region,
                verb: errand.verb,
                resource: &errand.resource,
                moment: Utc::now(),
            };
            signing.sign(signature, &mut request.headers);
        }
        Request {
            resource: Bytes::copy_from_slice(target.as_bytes()),
            ..request
        }
    }

    fn target(&self, errand: &Errand) -> String {
        let signature = self.store.store_knobs().signature;
        let target = Canonical::of(&errand.resource, signature).target();
        let is_plainly_proxied =
            self.address.proxy.is_some() && self.knob(Knob::SecureConnection) == 0;
        match is_plainly_proxied {
            true => format!("http://{}{target}", self.address.destination),
            false => target,
        }
    }

    async fn attempt(
        &self,
        errand: &Errand,
        request: &Request,
        attempt: &Attempt,
        timeout: f64,
    ) -> Result<Response, Fault> {
        let host = self.store.host();
        let limit = self.seconds(Knob::ConnectTimeout);
        let reusable = within(host, limit, self.connect(attempt)).await?;
        let connection = reusable.connection.clone();
        attempt.contact.replace(Some(Contact {
            id: connection.id(),
            peer: connection.peer(),
            since: host.timer(),
        }));
        let target = self.target(errand);
        attempt.target.replace(target.clone());
        let request = self.signed(errand, request.clone(), &target);
        granted(&self.limits.requests).await?;
        let line = Line {
            network: self.store.clone(),
            connection,
            allowance: self.limits.sending.clone(),
            sent: self.store.sent(),
        };
        let asked = Actor::launch(line.exchange(request));
        if asked.outcome().is_some() && attempt.origin.get() == Origin::Pool {
            attempt.haste.set(Haste::Hasty);
        }
        let response = within(host, timeout, asked).await?;
        match response.is_reusable() && reusable.expires > host.now() {
            true => self.pool.give_back(reusable),
            false => self.store.count(Tally::Expired),
        }
        Ok(response)
    }

    fn timeout_seconds(&self, bytes: usize) -> f64 {
        let share = self.knob(Knob::MaxSendBytesPerSecond) / self.knob(Knob::ConcurrentUploads);
        let upload_seconds = bytes as i64 / (1 + share);
        self.knob(Knob::RequestTimeoutMin).max(3 * upload_seconds) as f64
    }

    pub async fn request(&self, errand: Errand) -> Result<Response, Fault> {
        let host = self.store.host();
        let request = self.composed(&errand);
        let timeout = self.timeout_seconds(errand.content.len());
        let requests = self.requests.clone();
        let _permit = requests.take(1, Priority::DEFAULT_YIELD).await?;
        let mut backoff = Backoff::default();
        let mut tries = 1;
        let mut accepted = None;
        while accepted.is_none() {
            let attempt = Attempt {
                origin: Cell::new(Origin::New),
                haste: Cell::new(Haste::Patient),
                started: host.timer(),
                contact: RefCell::new(None),
                target: RefCell::new(errand.resource.clone()),
            };
            let lament = |fault| {
                let event = Event::info(c"S3BlobStoreDoRequestError").unnamed();
                host.report(event.because(fault));
            };
            let attempted = self.attempt(&errand, &request, &attempt, timeout);
            let answer = witnessed(lament, attempted).await;
            let ended = host.timer();
            attempt
                .contact
                .borrow()
                .iter()
                .for_each(|contact| self.store.measure(ended - contact.since));
            accepted = match answer {
                Ok(response) if errand.successes.contains(&response.status) => {
                    self.store.count(Tally::Successful);
                    Some(response)
                }
                answer => {
                    self.store.count(Tally::Failed);
                    let failure = Failure {
                        errand: &errand,
                        attempt: &attempt,
                        answer,
                        ended,
                        tries,
                        timeout,
                    };
                    tries += self.recover(failure, &mut backoff).await?;
                    None
                }
            };
        }
        accepted.ok_or_else(|| Fault::violated("an accepted request has a response"))
    }

    async fn recover(&self, failure: Failure<'_>, backoff: &mut Backoff) -> Result<i64, Fault> {
        let host = self.store.host();
        let tries = self.knob(Knob::RequestTries);
        let remedy = failure.remedy(tries.min(self.knob(Knob::ConnectTries)));
        let event = self.complaint(&failure, remedy);
        match remedy {
            Remedy::Hurry => {
                self.store.count(Tally::FastRetry);
                host.report(event);
                host.pause(0.0, Priority::DEFAULT_DELAY).await?;
                Ok(0)
            }
            Remedy::Wait => {
                let limit = self.seconds(match failure.answer {
                    Err(CONNECTION_FAILED) => Knob::MaxDelayConnectionFailed,
                    _ => Knob::MaxDelayRetryableError,
                });
                let answer = failure.answer.as_ref().ok();
                let requested = answer.and_then(|answer| {
                    let told = answer.headers.get("Retry-After")?.clone();
                    Some((told, requested_seconds(&answer.headers)?))
                });
                let least = requested.as_ref().map_or(0.0, |(_, seconds)| *seconds);
                let seconds = backoff.next(limit).max(least);
                let event = match &requested {
                    Some((told, _)) => event.detail(c"RetryAfterHeader", told),
                    None => event,
                };
                host.report(event.detail(c"RetryDelay", seconds));
                host.pause(seconds, Priority::DEFAULT_DELAY).await?;
                Ok(i64::from(
                    answer.is_none_or(|answer| answer.status != TOO_MANY_REQUESTS),
                ))
            }
            Remedy::GiveUp => {
                host.report(event);
                Err(self.verdict(&failure))
            }
        }
    }

    fn verdict(&self, failure: &Failure<'_>) -> Fault {
        let is_connected = failure.attempt.contact.borrow().is_some();
        match failure.answer.as_ref().map(|response| response.status) {
            Ok(406) => NOT_ACCEPTED,
            Ok(401) => UNAUTHORIZED,
            Err(&TIMED_OUT) if !is_connected => {
                self.store.host().report(
                    Event::new(Severity::Warning, c"S3BlobStoreEndpointConnectTimeout")
                        .unnamed()
                        .repeated(Repetition::OncePerMinute)
                        .detail(c"Timeout", failure.timeout as i64),
                );
                CONNECTION_FAILED
            }
            Err(&fault) if [TIMED_OUT, CONNECTION_FAILED, LOOKUP_FAILED].contains(&fault) => fault,
            _ => REQUEST_FAILED,
        }
    }

    fn complaint(&self, failure: &Failure<'_>, remedy: Remedy) -> Event {
        let kind = match remedy {
            Remedy::Hurry => c"S3BlobStoreEndpointRequestFailedFastRetryable",
            Remedy::Wait => c"S3BlobStoreEndpointRequestFailedRetryable",
            Remedy::GiveUp => c"S3BlobStoreEndpointRequestFailed",
        };
        let event = Event::new(Severity::Warning, kind)
            .unnamed()
            .repeated(Repetition::OncePerMinute);
        let event = match &failure.answer {
            Err(fault) => event.because(*fault),
            Ok(response) => event.detail(c"ResponseCode", i64::from(response.status)),
        };
        let Failure {
            errand, attempt, ..
        } = failure;
        let contact = attempt.contact.borrow();
        let event = event
            .detail(c"ConnectionEstablished", i64::from(contact.is_some()))
            .detail(
                c"ReusingConn",
                i64::from(attempt.origin.get() == Origin::Pool),
            );
        let event = match &*contact {
            Some(contact) => event
                .detail(c"ConnID", contact.id)
                .detail(c"ConnectDuration", contact.since - attempt.started)
                .detail(c"ReqDuration", failure.ended - contact.since)
                .detail(c"RemoteEndpoint", contact.peer.clone()),
            None => event.detail(c"RemoteHost", self.address.destination.host.clone()),
        };
        event
            .detail(c"Verb", errand.verb.name())
            .detail(c"Resource", errand.resource.clone())
            .detail(c"ThisTry", failure.tries)
            .detail(c"URI", attempt.target.borrow().clone())
            .detail(c"Proxy", self.proxy_host())
    }
}

struct Failure<'a> {
    errand: &'a Errand,
    attempt: &'a Attempt,
    answer: Result<Response, Fault>,
    ended: f64,
    tries: i64,
    timeout: f64,
}

impl Failure<'_> {
    fn remedy(&self, limit: i64) -> Remedy {
        let is_transient = self.answer.as_ref().map_or(true, is_worth_retrying);
        let is_hasty = self.answer.is_err() && self.attempt.haste.get() == Haste::Hasty;
        match (is_transient && self.tries < limit, is_hasty) {
            (true, true) => Remedy::Hurry,
            (true, false) => Remedy::Wait,
            (false, _) => Remedy::GiveUp,
        }
    }
}

fn security_of(knobs: &BlobKnobs) -> Security {
    match knobs.is_secure() {
        true => Security::Encrypted,
        false => Security::Open,
    }
}
