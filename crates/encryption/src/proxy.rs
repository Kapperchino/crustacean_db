use std::{
    cell::{Cell, RefCell},
    ffi::CStr,
    rc::Rc,
};

use crustacean_core::chained::ChainedSet;
use crustacean_runtime::{
    assertion::asserting,
    crew::Crew,
    event::{Event, Length, Reporter, Severity},
    fault::Fault,
    host::{Host, Odds, Operation, Site},
    priority::Priority,
};
use futures::{
    FutureExt,
    future::{Either, select},
};

use crate::{
    cache::KeyCache,
    fault::{CHECK_VALUE_MISMATCH, KEY_NOT_FOUND, KEYS_FETCH_FAILED, Setback, TIMED_OUT},
    inquiry::{Halt, Health, Inquiry, KeyRing, ProxyRequest, Reach, Reply, UniqueId},
    key::{CheckValue, CipherKey, DatedKey, DomainId, Grant, Interval, KeyAddress, Validity},
    metadata::{Metadata, MetadataCache},
    trail::{Step, Trail},
};

const COMPONENT: &str = "keys";
const EAGERNESS: f64 = 0.01;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Tally {
    KnownKeyMisses,
    KnownKeyHits,
    LatestKeyMisses,
    LatestKeyHits,
    KeysRefreshed,
    ErrorsReplied,
    KeyRefreshErrors,
    MetadataHits,
    MetadataMisses,
    MetadataRefreshed,
    MetadataRefreshErrors,
    HealthCheckErrors,
    HealthChecks,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Lookup {
    KnownKeys,
    LatestKeys,
    Metadata,
}

pub trait Port: 'static {
    fn next_request(&self) -> Operation<ProxyRequest>;
    fn companions(&self) -> Operation<()>;
    fn known_keys(&self, wanted: &[KeyAddress], trace: Option<UniqueId>) -> Operation<Vec<Grant>>;
    fn latest_keys(&self, wanted: &[DomainId], trace: Option<UniqueId>) -> Operation<Vec<Grant>>;
    fn metadata(&self, wanted: &[DomainId], trace: Option<UniqueId>) -> Operation<Vec<Metadata>>;
    fn check_value(&self, secret: &[u8]) -> Result<CheckValue, Fault>;
    fn unique_id(&self) -> UniqueId;
    fn count(&self, tally: Tally, amount: usize);
    fn time(&self, lookup: Lookup, seconds: f64);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Duty {
    KeysAndMetadata,
    MetadataOnly,
    Nothing,
}

#[derive(Clone, Copy, Debug)]
pub struct Settings {
    pub id: UniqueId,
    pub kms: UniqueId,
    pub duty: Duty,
    pub key_lifetime: i64,
    pub key_refresh_interval: i64,
    pub health_interval: i64,
    pub health_timeout: f64,
    pub metadata_lifetime: i64,
    pub metadata_refresh_interval: i64,
    pub longest_event: Length,
}

#[derive(Clone, Copy)]
enum Mischief {
    EagerKeyRefresh,
    EagerMetadataRefresh,
}

impl Mischief {
    fn strikes(self, host: &impl Host) -> bool {
        let number = match self {
            Self::EagerKeyRefresh => 0,
            Self::EagerMetadataRefresh => 1,
        };
        let site = Site {
            component: COMPONENT,
            number,
        };
        host.misbehaves(site, Odds::Chance(EAGERNESS))
    }
}

#[derive(Clone, Copy)]
enum Ending {
    Cancelled,
    Failed(Fault),
    Halted,
}

struct Parting<'a> {
    handlers: &'a Crew,
    leaving: &'a Crew,
}

impl Drop for Parting<'_> {
    fn drop(&mut self) {
        self.handlers.hand_over(self.leaving);
    }
}

struct Epitaph<H: Host> {
    host: H,
    ending: Ending,
}

impl<H: Host> Epitaph<H> {
    fn write(&self, fault: Fault) {
        self.host
            .report(Event::info(c"EKPTerminated").because(fault));
    }
}

impl<H: Host> Drop for Epitaph<H> {
    fn drop(&mut self) {
        match self.ending {
            Ending::Halted => {}
            Ending::Cancelled => self.write(Fault::CANCELLED),
            Ending::Failed(fault) => self.write(fault),
        }
    }
}

#[derive(Clone, Copy)]
enum Occasion {
    KnownKeys,
    LatestKeys,
    KeyRefresh,
    Metadata,
    MetadataRefresh,
}

impl Occasion {
    fn complaint(self, setback: Setback, fault: Fault) -> Event {
        let (fatal, tolerated) = match self {
            Self::KnownKeys => (
                Event::info(c"GetCipherKeysByKeyIds"),
                Event::info(c"GetCipherKeysByKeyIds"),
            ),
            Self::LatestKeys => (
                Event::info(c"GetLatestCipherKeys"),
                Event::info(c"GetLatestCipherKeys"),
            ),
            Self::KeyRefresh => (
                Event::new(Severity::Warning, c"RefreshEKsError").by(Reporter::Nobody),
                Event::info(c"RefreshEKs").by(Reporter::Nobody),
            ),
            Self::Metadata => (
                Event::info(c"GetLatestBlobMetadataUnexpectedError"),
                Event::info(c"GetLatestBlobMetadataExpectedError"),
            ),
            Self::MetadataRefresh => (
                Event::info(c"RefreshBlobMetadataError").by(Reporter::Nobody),
                Event::info(c"RefreshBlobMetadata").by(Reporter::Nobody),
            ),
        };
        match (setback, self) {
            (Setback::Fatal, _) => fatal.because(fault),
            (Setback::Unreachable | Setback::Refused, Self::Metadata) => tolerated.because(fault),
            (Setback::Unreachable | Setback::Refused, _) => {
                tolerated.detail(c"ErrorCode", i64::from(fault.code.0))
            }
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Shift {
    Working,
    Over,
}

impl From<&ProxyRequest> for Shift {
    fn from(request: &ProxyRequest) -> Self {
        match request {
            ProxyRequest::Halt(_) => Self::Over,
            _ => Self::Working,
        }
    }
}

pub struct KeyProxy<H, P> {
    host: H,
    port: P,
    settings: Settings,
    keys: RefCell<KeyCache>,
    metadata: RefCell<MetadataCache>,
    health: Cell<Health>,
}

impl<H: Host, P: Port> KeyProxy<H, P> {
    pub fn new(host: H, port: P, settings: Settings) -> Rc<Self> {
        Rc::new(Self {
            host,
            port,
            settings,
            keys: RefCell::default(),
            metadata: RefCell::default(),
            health: Cell::new(Health {
                kms: Reach::Unreachable,
                proxy: Reach::Unreachable,
                updated: -1.0,
            }),
        })
    }

    pub async fn serve(self: Rc<Self>) -> Result<(), Fault> {
        let (upkeep, handlers, leaving) = <(Crew, Crew, Crew)>::default();
        upkeep.add(self.clone().refresh_keys_regularly());
        upkeep.add(self.clone().refresh_metadata_regularly());
        upkeep.add(self.clone().check_health_regularly());
        let mut trouble = select(handlers.failure(), self.port.companions())
            .map(|trouble| trouble.factor_first().0);
        let mut epitaph = Epitaph {
            host: self.host.clone(),
            ending: Ending::Cancelled,
        };
        let _parting = Parting {
            handlers: &handlers,
            leaving: &leaving,
        };
        epitaph.ending = match asserting(self.work(&handlers, &mut trouble)).await {
            Ok(()) => Ending::Halted,
            Err(fault) => Ending::Failed(fault),
        };
        Ok(())
    }

    async fn work(
        self: &Rc<Self>,
        handlers: &Crew,
        trouble: &mut (impl Future<Output = Result<(), Fault>> + Unpin),
    ) -> Result<(), Fault> {
        let mut shift = Shift::Working;
        while shift == Shift::Working {
            shift = match select(self.port.next_request(), &mut *trouble).await {
                Either::Left((request, _)) => self.accept(request?, handlers)?,
                Either::Right((trouble, _)) => {
                    trouble?;
                    Err(Fault::violated("the companions never finish"))?
                }
            };
        }
        Ok(())
    }

    fn accept(self: &Rc<Self>, request: ProxyRequest, handlers: &Crew) -> Result<Shift, Fault> {
        self.admit(&request)?;
        let (proxy, shift) = (self.clone(), Shift::from(&request));
        match request {
            ProxyRequest::KnownKeys(inquiry) => handlers.rely_on(proxy.answer_known(inquiry)),
            ProxyRequest::LatestKeys(inquiry) => handlers.rely_on(proxy.answer_latest(inquiry)),
            ProxyRequest::Metadata(inquiry) => handlers.rely_on(proxy.answer_metadata(inquiry)),
            ProxyRequest::Health(reply) => reply.send(Ok(self.health.get())),
            ProxyRequest::Halt(Halt { requester, reply }) => {
                self.host
                    .report(Event::info(c"EKPHalted").detail(c"ReqID", requester));
                reply.send(Ok(()));
            }
        }
        Ok(shift)
    }

    fn admit(&self, request: &ProxyRequest) -> Result<(), Fault> {
        match (self.settings.duty, request) {
            (Duty::Nothing, _)
            | (Duty::MetadataOnly, ProxyRequest::KnownKeys(_) | ProxyRequest::LatestKeys(_)) => {
                Err(Fault::violated("the cluster serves this request"))
            }
            (Duty::MetadataOnly | Duty::KeysAndMetadata, _) => Ok(()),
        }
    }

    async fn answer_known(
        self: Rc<Self>,
        inquiry: Inquiry<KeyAddress, KeyRing>,
    ) -> Result<(), Fault> {
        let wanted: ChainedSet<KeyAddress> = inquiry.wanted.into_iter().collect();
        let mut trail = Trail::following(
            &self.host,
            c"GetByKeyIds",
            inquiry.trace,
            self.settings.longest_event,
        );
        trail.count(c"NKeys", wanted.len());
        wanted
            .keys()
            .for_each(|address| trail.address(Step::Queried, *address));
        let sorted = self.keys.borrow().sort_known(&wanted, self.host.now());
        sorted
            .hits
            .iter()
            .for_each(|dated| trail.address(Step::Cached, dated.key.address));
        self.port.count(Tally::KnownKeyHits, sorted.hits.len());
        self.port.count(Tally::KnownKeyMisses, sorted.missing.len());
        let hits = sorted.hits.len();
        let found = self
            .fetch_known(&sorted.missing, inquiry.trace, &mut trail)
            .await
            .map(|fetched| KeyRing {
                keys: sorted
                    .hits
                    .into_iter()
                    .chain(fetched)
                    .map(|dated| DatedKey {
                        validity: Validity::ENDLESS,
                        ..dated
                    })
                    .collect(),
                hits,
            });
        self.answer(Occasion::KnownKeys, inquiry.reply, found)
    }

    async fn answer_latest(
        self: Rc<Self>,
        inquiry: Inquiry<DomainId, KeyRing>,
    ) -> Result<(), Fault> {
        let wanted: ChainedSet<DomainId> = inquiry.wanted.into_iter().collect();
        let mut trail = Trail::following(
            &self.host,
            c"GetByDomIds",
            inquiry.trace,
            self.settings.longest_event,
        );
        trail.count(c"NKeys", wanted.len());
        wanted
            .keys()
            .for_each(|domain| trail.note(format_args!("{}.{}", Step::Queried, domain.0)));
        let sorted = self.keys.borrow().sort_latest(&wanted, self.host.now());
        sorted
            .hits
            .iter()
            .for_each(|dated| trail.dated(Step::Cached, dated));
        self.port.count(Tally::LatestKeyHits, sorted.hits.len());
        self.port
            .count(Tally::LatestKeyMisses, sorted.missing.len());
        let hits = sorted.hits.len();
        let found = self
            .fetch_latest(&sorted.missing, inquiry.trace, &mut trail)
            .await
            .map(|fetched| KeyRing {
                keys: sorted.hits.into_iter().chain(fetched).collect(),
                hits,
            });
        self.answer(Occasion::LatestKeys, inquiry.reply, found)
    }

    fn answer(
        &self,
        occasion: Occasion,
        reply: Reply<KeyRing>,
        found: Result<KeyRing, Fault>,
    ) -> Result<(), Fault> {
        if let Err(fault) = found {
            self.absorb(occasion, fault)?;
            self.port.count(Tally::ErrorsReplied, 1);
        }
        reply.send(found);
        Ok(())
    }

    async fn fetch_known(
        &self,
        missing: &ChainedSet<KeyAddress>,
        trace: Option<UniqueId>,
        trail: &mut Trail<H>,
    ) -> Result<Vec<DatedKey>, Fault> {
        let wanted: Vec<KeyAddress> = missing.keys().copied().collect();
        let grants = match wanted.is_empty() {
            true => Vec::new(),
            false => {
                self.timed(Lookup::KnownKeys, self.port.known_keys(&wanted, trace))
                    .await?
            }
        };
        let fetched = grants
            .into_iter()
            .map(|grant| {
                let address = grant.key.address;
                if !missing.contains(&address) {
                    Err(self.unexpected(c"GetCipherKeysByKeyIdsMappingNotFound", address.domain))?;
                }
                let dated = self.dated(grant, Interval::Endless)?;
                self.keys.borrow_mut().remember_known(dated.clone());
                trail.dated(Step::Inserted, &dated);
                Ok(dated)
            })
            .collect::<Result<Vec<_>, Fault>>()?;
        self.heard_of(fetched.len());
        Ok(fetched)
    }

    async fn fetch_latest(
        &self,
        missing: &ChainedSet<DomainId>,
        trace: Option<UniqueId>,
        trail: &mut Trail<H>,
    ) -> Result<Vec<DatedKey>, Fault> {
        let wanted: Vec<DomainId> = missing.keys().copied().collect();
        let grants = match wanted.is_empty() {
            true => Vec::new(),
            false => {
                self.timed(Lookup::LatestKeys, self.port.latest_keys(&wanted, trace))
                    .await?
            }
        };
        let fetched = grants
            .into_iter()
            .map(|grant| {
                let domain = grant.key.address.domain;
                if !missing.contains(&domain) {
                    Err(self.unexpected(c"GetLatestCipherKeysDomainIdNotFound", domain))?;
                }
                self.adopt_latest(grant, trail)
            })
            .collect::<Result<Vec<_>, Fault>>()?;
        self.heard_of(fetched.len());
        Ok(fetched)
    }

    fn unexpected(&self, kind: &'static CStr, domain: DomainId) -> Fault {
        self.host
            .report(Event::error(kind).detail(c"DomainId", domain.0));
        KEYS_FETCH_FAILED
    }

    fn adopt_latest(&self, grant: Grant, trail: &mut Trail<H>) -> Result<DatedKey, Fault> {
        let refresh = Interval::from(grant.refresh_after);
        let dated = self.dated(grant, refresh)?;
        self.keys.borrow_mut().remember_latest(dated.clone());
        trail.dated(Step::Inserted, &dated);
        Ok(dated)
    }

    fn dated(&self, grant: Grant, refresh: Interval) -> Result<DatedKey, Fault> {
        let key = self.checked(grant.key)?;
        let validity = Validity::starting(
            self.host.now() as i64,
            self.settings.key_lifetime,
            refresh,
            Interval::from(grant.expire_after),
        );
        self.host.report(
            Event::info(c"InsertIntoBaseCipherIdCache")
                .by(Reporter::Nobody)
                .detail(c"DomId", key.address.domain.0)
                .detail(c"BaseCipherId", key.address.key.0.to_string())
                .detail(c"BaseCipherLen", key.secret.len())
                .detail(c"BaseCipherKCV", i64::from(key.check.0))
                .detail(c"RefreshAt", i64::MAX)
                .detail(c"ExpireAt", validity.expire_at),
        );
        Ok(DatedKey { key, validity })
    }

    fn checked(&self, key: CipherKey) -> Result<CipherKey, Fault> {
        let computed = self.port.check_value(&key.secret)?;
        match computed == key.check {
            true => Ok(key),
            false => {
                self.host.report(
                    Event::new(Severity::Alarm, c"BlobCipherKeyInitBaseCipherKCVMismatch")
                        .by(Reporter::Nobody)
                        .detail(c"DomId", key.address.domain.0)
                        .detail(c"BaseCipherId", key.address.key.0.to_string())
                        .detail(c"Computed", i64::from(computed.0))
                        .detail(c"BaseCipherKCV", i64::from(key.check.0)),
                );
                Err(CHECK_VALUE_MISMATCH)
            }
        }
    }

    async fn timed<T>(&self, lookup: Lookup, work: Operation<T>) -> Result<T, Fault> {
        let started = self.host.now();
        let found = work.await?;
        self.port.time(lookup, self.host.now() - started);
        Ok(found)
    }

    fn absorb(&self, occasion: Occasion, fault: Fault) -> Result<(), Fault> {
        let setback = Setback::from(fault);
        if setback == Setback::Unreachable {
            self.health.set(self.sighting(Reach::Unreachable));
        }
        self.host.report(occasion.complaint(setback, fault));
        match setback {
            Setback::Fatal => Err(fault),
            Setback::Unreachable | Setback::Refused => Ok(()),
        }
    }

    fn heard_of(&self, items: usize) {
        if items > 0 {
            self.health.set(self.sighting(Reach::Connected));
        }
    }

    fn sighting(&self, kms: Reach) -> Health {
        Health {
            kms,
            proxy: Reach::Connected,
            updated: self.host.now(),
        }
    }

    async fn refresh_keys_regularly(self: Rc<Self>) -> Result<(), Fault> {
        let interval = self.settings.key_refresh_interval as f64;
        self.host.pause(interval, Priority::DEFAULT_DELAY).await?;
        loop {
            self.refresh_keys().await?;
            self.host.pause(interval, Priority::DEFAULT_DELAY).await?;
        }
    }

    async fn refresh_keys(&self) -> Result<(), Fault> {
        let trace = self.port.unique_id();
        let mut trail = self.refreshing(c"RefreshEKsStart", trace);
        let due = self.keys_due();
        let outcome = self.renew_keys(&due, trace, &mut trail).await;
        if let Err(fault) = outcome {
            self.absorb(Occasion::KeyRefresh, fault)?;
            self.port.count(Tally::KeyRefreshErrors, 1);
        }
        Ok(())
    }

    fn refreshing(&self, kind: &'static CStr, trace: UniqueId) -> Trail<H> {
        Trail::starting(
            &self.host,
            Event::info(kind)
                .limited_to(self.settings.longest_event)
                .detail(c"KmsConnInf", self.settings.kms)
                .detail(c"DebugId", trace),
        )
    }

    fn keys_due(&self) -> Vec<DomainId> {
        let now = self.host.now();
        let next_cycle = now as i64 + self.settings.key_refresh_interval;
        let mut keys = self.keys.borrow_mut();
        let due = keys
            .latest()
            .filter(|(_, dated)| {
                Mischief::EagerKeyRefresh.strikes(&self.host)
                    || dated.validity.ends_before(next_cycle)
            })
            .map(|(domain, _)| *domain)
            .inspect(|domain| {
                self.host.report(
                    Event::info(c"RefreshEKs")
                        .by(Reporter::Nobody)
                        .detail(c"Id", domain.0),
                );
            })
            .collect();
        keys.discard_expired_latest(now);
        due
    }

    async fn renew_keys(
        &self,
        due: &[DomainId],
        trace: UniqueId,
        trail: &mut Trail<H>,
    ) -> Result<(), Fault> {
        if due.is_empty() {
            let event = Event::new(Severity::Debug, c"RefreshEKsEmptyRefresh");
            self.host.report(event.by(Reporter::Nobody));
        } else {
            let grants = self
                .timed(Lookup::LatestKeys, self.port.latest_keys(due, Some(trace)))
                .await?;
            let renewed = grants.len();
            grants
                .into_iter()
                .try_for_each(|grant| self.renew_key(grant, trail))?;
            self.port.count(Tally::KeysRefreshed, renewed);
            self.heard_of(renewed);
            trail.count(c"NumKeys", renewed);
        }
        Ok(())
    }

    fn renew_key(&self, grant: Grant, trail: &mut Trail<H>) -> Result<(), Fault> {
        let domain = grant.key.address.domain;
        let retained = self.keys.borrow().has_latest(&domain);
        match retained {
            true => self.adopt_latest(grant, trail).map(|_| ()),
            false => {
                self.host.report(
                    Event::info(c"RefreshEKsDomainIdNotFound").detail(c"DomainId", domain.0),
                );
                Ok(())
            }
        }
    }

    async fn check_health_regularly(self: Rc<Self>) -> Result<(), Fault> {
        let interval = self.settings.health_interval as f64;
        self.host.pause(interval, Priority::DEFAULT_DELAY).await?;
        loop {
            self.check_health().await?;
            self.host
                .pause_about(interval, Priority::DEFAULT_DELAY)
                .await?;
        }
    }

    async fn check_health(&self) -> Result<(), Fault> {
        let age = self.host.now() - self.health.get().updated;
        if age >= self.settings.health_interval as f64 {
            let kms = self.probe().await?;
            let (known, seen) = (self.health.get(), self.sighting(kms));
            if (known.kms, known.proxy) != (seen.kms, seen.proxy) {
                self.host.report(
                    Event::info(c"KmsConnectorHealthStatusChange")
                        .by(Reporter::Nobody)
                        .detail(c"OldStatus", known.to_string())
                        .detail(c"NewStatus", seen.to_string()),
                );
            }
            self.health.set(seen);
        }
        Ok(())
    }

    async fn probe(&self) -> Result<Reach, Fault> {
        let trace = self.port.unique_id();
        self.port.count(Tally::HealthChecks, 1);
        let answered = self
            .fetch_system_key(trace)
            .await
            .and_then(|grant| self.adopt_latest(grant, &mut Trail::silent(&self.host)));
        match answered {
            Ok(_) => Ok(Reach::Connected),
            Err(fault) => {
                self.host.report(
                    Event::new(Severity::Warning, c"KMSHealthCheckError")
                        .by(Reporter::Nobody)
                        .because(fault),
                );
                match Setback::from(fault) {
                    Setback::Fatal => Err(fault),
                    Setback::Unreachable | Setback::Refused => {
                        self.port.count(Tally::HealthCheckErrors, 1);
                        Ok(Reach::Unreachable)
                    }
                }
            }
        }
    }

    async fn fetch_system_key(&self, trace: UniqueId) -> Result<Grant, Fault> {
        let lookup = self.port.latest_keys(&[DomainId::SYSTEM], Some(trace));
        let deadline = self
            .host
            .pause(self.settings.health_timeout, Priority::DEFAULT_DELAY);
        let grants = match select(lookup, deadline).await {
            Either::Left((grants, _)) => grants?,
            Either::Right((deadline, _)) => deadline.and(Err(TIMED_OUT))?,
        };
        let first = grants
            .into_iter()
            .next()
            .ok_or_else(|| self.unhealthy(c"KMSHealthCheckResponseEmpty"))?;
        match first.key.address.domain {
            DomainId::SYSTEM => Ok(first),
            _ => Err(self.unhealthy(c"KMSHealthCheckNoSystemKeyFound")),
        }
    }

    fn unhealthy(&self, kind: &'static CStr) -> Fault {
        self.host
            .report(Event::new(Severity::Warning, kind).by(Reporter::Nobody));
        KEY_NOT_FOUND
    }

    async fn answer_metadata(
        self: Rc<Self>,
        inquiry: Inquiry<DomainId, Vec<Metadata>>,
    ) -> Result<(), Fault> {
        let wanted: ChainedSet<DomainId> = inquiry.wanted.into_iter().collect();
        let mut trail = Trail::following(
            &self.host,
            c"GetBlobMetadata",
            inquiry.trace,
            self.settings.longest_event,
        );
        trail.count(c"NKeys", wanted.len());
        wanted
            .keys()
            .for_each(|domain| trail.note(format_args!("BMQ{}", domain.0)));
        let sorted =
            self.metadata
                .borrow()
                .sort(&wanted, self.host.now(), self.settings.metadata_lifetime);
        sorted
            .hits
            .iter()
            .for_each(|metadata| trail.note(format_args!("BMC{}", metadata.domain.0)));
        self.port.count(Tally::MetadataHits, sorted.hits.len());
        self.port.count(Tally::MetadataMisses, sorted.missing.len());
        let found = self
            .fetch_metadata(&sorted.missing, inquiry.trace, &mut trail)
            .await
            .map(|fetched| sorted.hits.into_iter().chain(fetched).collect());
        if let Err(fault) = found {
            self.absorb(Occasion::Metadata, fault)?;
        }
        inquiry.reply.send(found);
        Ok(())
    }

    async fn fetch_metadata(
        &self,
        wanted: &[DomainId],
        trace: Option<UniqueId>,
        trail: &mut Trail<H>,
    ) -> Result<Vec<Metadata>, Fault> {
        let fetched = match wanted.is_empty() {
            true => Vec::new(),
            false => {
                self.timed(Lookup::Metadata, self.port.metadata(wanted, trace))
                    .await?
            }
        };
        fetched.iter().for_each(|metadata| {
            self.remember_metadata(metadata);
            trail.note(format_args!("BMI{}", metadata.domain.0));
        });
        self.heard_of(fetched.len());
        Ok(fetched)
    }

    fn remember_metadata(&self, metadata: &Metadata) {
        self.metadata
            .borrow_mut()
            .remember(metadata.clone(), self.host.now());
    }

    async fn refresh_metadata_regularly(self: Rc<Self>) -> Result<(), Fault> {
        let interval = self.settings.metadata_refresh_interval as f64;
        loop {
            self.host.pause(interval, Priority::WORKER).await?;
            let _abandoned = self.refresh_metadata().now_or_never();
        }
    }

    async fn refresh_metadata(&self) -> Result<(), Fault> {
        let mut trail = self.refreshing(c"RefreshBlobMetadataStart", self.settings.id);
        let due = self.metadata_due();
        let outcome = self.renew_metadata(&due, &mut trail).await;
        if let Err(fault) = outcome {
            self.absorb(Occasion::MetadataRefresh, fault)?;
            self.port.count(Tally::MetadataRefreshErrors, 1);
        }
        Ok(())
    }

    fn metadata_due(&self) -> Vec<DomainId> {
        let now = self.host.now() as i64;
        let next_cycle = (now + self.settings.metadata_refresh_interval) as f64;
        let mut cache = self.metadata.borrow_mut();
        let due = cache
            .iter()
            .filter(|metadata| {
                Mischief::EagerMetadataRefresh.strikes(&self.host)
                    || metadata.ends_before(next_cycle)
            })
            .map(|metadata| metadata.domain)
            .collect();
        cache.discard_lasting_until(now as f64);
        due
    }

    async fn renew_metadata(&self, due: &[DomainId], trail: &mut Trail<H>) -> Result<(), Fault> {
        if !due.is_empty() {
            let trace = Some(self.settings.id);
            let renewed = self
                .timed(Lookup::Metadata, self.port.metadata(due, trace))
                .await?;
            renewed.iter().for_each(|metadata| {
                self.remember_metadata(metadata);
                trail.note(format_args!("BM{}", metadata.domain.0));
            });
            self.port.count(Tally::MetadataRefreshed, renewed.len());
            self.heard_of(renewed.len());
            trail.count(c"nKeys", renewed.len());
        }
        Ok(())
    }
}
