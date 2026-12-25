use std::{
    cell::RefCell,
    collections::{BTreeMap, btree_map::Entry},
    ffi::CStr,
    fmt,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_runtime::{
    crew::Crew,
    event::{Event, Length, Reporter},
    fault::Fault,
    host::{Host, Odds, Operation, Setting, Site},
    priority::Priority,
};

use crate::{
    fault::{CONNECTION_FAILED, KEY_NOT_FOUND},
    inquiry::{Inquiry, KmsRequest, Reply, UniqueId, WantedKey},
    key::{CheckValue, CipherKey, DomainId, Grant, KeyAddress, KeyId, Redacted},
    metadata::Metadata,
    trail::{Step, Trail},
};

const COMPONENT: &str = "kms";
const OMISSION: f64 = 0.01;
const NETWORK_DELAY: f64 = 1.0;
const REFRESH_SPREAD: f64 = 30.0;
const EXPIRY_SPREAD: f64 = 10.0;
const EVEN: f64 = 0.5;
const NEVER: i64 = -1;
const KNOWN_KEYS_EVENT: Length = Length::UpTo(100_000);
const LATEST_KEYS_EVENT: Length = Length::UpTo(16_384);

#[derive(Clone, PartialEq, Eq)]
pub struct VaultKey {
    pub id: KeyId,
    pub secret: Bytes,
    pub check: CheckValue,
}

impl fmt::Debug for VaultKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("VaultKey")
            .field("id", &self.id)
            .field("secret", &Redacted::from(&self.secret[..]))
            .field("check", &self.check)
            .finish()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Pace {
    Normal,
    Hurried,
}

#[derive(Clone, Copy)]
enum Accident {
    Nothing,
    Omission,
    Disconnection,
}

pub trait Vault: 'static {
    fn next_request(&self) -> Operation<KmsRequest>;
    fn key(&self, key: KeyId) -> Option<VaultKey>;
    fn key_of(&self, domain: DomainId) -> Option<VaultKey>;
    fn invent_metadata(&self, domain: DomainId) -> Metadata;
    fn pace(&self) -> Pace;
}

pub type Locations = Rc<RefCell<BTreeMap<DomainId, Metadata>>>;

#[derive(Clone, Copy)]
enum Mischief {
    StaleAtOnce,
    NeverExpiring,
    LostMetadata,
}

impl Mischief {
    fn strikes(self, host: &impl Host) -> bool {
        let (number, odds) = match self {
            Self::StaleAtOnce => (0, Odds::Usual),
            Self::NeverExpiring => (1, Odds::Usual),
            Self::LostMetadata => (2, Odds::Chance(OMISSION)),
        };
        let site = Site {
            component: COMPONENT,
            number,
        };
        host.misbehaves(site, odds)
    }
}

#[derive(Clone, Copy)]
struct Terms {
    refresh_after: i64,
    expire_after: i64,
}

impl Terms {
    fn draw(host: &impl Host, lifetime: i64) -> Self {
        let now = host.now() as i64;
        let refresh_after = match Mischief::StaleAtOnce.strikes(host) {
            true => now,
            false => now + lifetime,
        };
        let expire_after = match Mischief::NeverExpiring.strikes(host) {
            true => NEVER,
            false => refresh_after + lifetime,
        };
        Self {
            refresh_after,
            expire_after,
        }
    }

    fn grant(self, domain: DomainId, key: VaultKey) -> Grant {
        Grant {
            key: CipherKey {
                address: KeyAddress {
                    domain,
                    key: key.id,
                },
                secret: key.secret,
                check: key.check,
            },
            refresh_after: Some(self.refresh_after),
            expire_after: Some(self.expire_after),
        }
    }
}

struct Findings<H: Host> {
    grants: Result<Vec<Grant>, Fault>,
    trail: Trail<H>,
}

pub struct SimulatedKms<H, V> {
    host: H,
    vault: V,
    locations: Locations,
    lifetime: i64,
}

impl<H: Host, V: Vault> SimulatedKms<H, V> {
    pub fn new(host: H, vault: V, locations: Locations, lifetime: i64) -> Rc<Self> {
        Rc::new(Self {
            host,
            vault,
            locations,
            lifetime,
        })
    }

    pub async fn serve(self: Rc<Self>) -> Result<(), Fault> {
        let lookups = Crew::default();
        loop {
            let request = self.vault.next_request().await?;
            let kms = self.clone();
            match request {
                KmsRequest::KnownKeys(inquiry) => {
                    let findings = kms.known(&inquiry);
                    lookups.rely_on(kms.deliver(inquiry.reply, findings));
                }
                KmsRequest::LatestKeys(inquiry) => {
                    let findings = kms.latest(&inquiry);
                    lookups.rely_on(kms.deliver(inquiry.reply, findings));
                }
                KmsRequest::Metadata(inquiry) => lookups.rely_on(kms.describe(inquiry)),
            }
        }
    }

    async fn deliver(
        self: Rc<Self>,
        reply: Reply<Vec<Grant>>,
        Findings { grants, trail }: Findings<H>,
    ) -> Result<(), Fault> {
        self.host
            .pause_about(NETWORK_DELAY, Priority::DEFAULT_DELAY)
            .await?;
        reply.send(grants);
        drop(trail);
        Ok(())
    }

    fn trail(&self, kind: &'static CStr, trace: Option<UniqueId>, length: Length) -> Trail<H> {
        Trail::following(&self.host, kind, trace, length)
    }

    fn known(&self, inquiry: &Inquiry<WantedKey, Vec<Grant>>) -> Findings<H> {
        let trail = self.trail(c"SimKmsGetByKeyIds", inquiry.trace, KNOWN_KEYS_EVENT);
        let terms = self.terms(c"SimKmsEKLookupById");
        self.grants(trail, &inquiry.wanted, |wanted| {
            let key = self.vault.key(wanted.key).ok_or_else(|| {
                let event = Event::info(c"SimKmsEKLookupByIdsKeyNotFound")
                    .detail(c"DomId", wanted.domain.map(|domain| domain.0))
                    .detail(c"BaseCipherId", wanted.key.0.to_string());
                self.unknown(event)
            })?;
            let domain = wanted
                .domain
                .ok_or_else(|| Fault::violated("a key lookup names a domain"))?;
            Ok(terms.grant(domain, key))
        })
    }

    fn latest(&self, inquiry: &Inquiry<DomainId, Vec<Grant>>) -> Findings<H> {
        let trail = self.trail(c"SimKmsGetsByDomIds", inquiry.trace, LATEST_KEYS_EVENT);
        let terms = self.terms(c"SimKmsEKLookupByDomainId");
        self.grants(trail, &inquiry.wanted, |domain| {
            let domain = Some(*domain)
                .filter(|domain| *domain >= DomainId::DEFAULT)
                .ok_or(KEY_NOT_FOUND)?;
            let key = self.vault.key_of(domain).ok_or_else(|| {
                let event = Event::info(c"SimKmsEKLookupByDomainIdKeyNotFound");
                self.unknown(event.detail(c"DomId", domain.0))
            })?;
            Ok(terms.grant(domain, key))
        })
    }

    fn grants<T>(
        &self,
        mut trail: Trail<H>,
        wanted: &[T],
        grant: impl Fn(&T) -> Result<Grant, Fault>,
    ) -> Findings<H> {
        let grants = wanted
            .iter()
            .map(grant)
            .inspect(|grant| {
                grant
                    .iter()
                    .for_each(|grant| trail.address(Step::Resulted, grant.key.address));
            })
            .collect();
        Findings { grants, trail }
    }

    fn terms(&self, kind: &'static CStr) -> Terms {
        let terms = Terms::draw(&self.host, self.lifetime);
        self.host.report(
            Event::info(kind)
                .by(Reporter::Nobody)
                .detail(c"RefreshAt", terms.refresh_after)
                .detail(c"ExpireAt", terms.expire_after),
        );
        terms
    }

    fn unknown(&self, event: Event) -> Fault {
        self.host.report(event.by(Reporter::Nobody));
        KEY_NOT_FOUND
    }

    async fn describe(
        self: Rc<Self>,
        inquiry: Inquiry<DomainId, Vec<Metadata>>,
    ) -> Result<(), Fault> {
        let kind = c"SimKmsBlobMetadataLookup";
        let _trail = self.trail(kind, inquiry.trace, Length::Usual);
        let found = inquiry
            .wanted
            .iter()
            .map(|domain| self.location(*domain))
            .collect();
        self.host
            .pause(self.host.uniform(), Priority::DEFAULT_DELAY)
            .await?;
        inquiry.reply.send(self.garbled(found));
        Ok(())
    }

    fn location(&self, domain: DomainId) -> Metadata {
        let mut locations = self.locations.borrow_mut();
        let now = self.host.now();
        match locations.entry(domain) {
            Entry::Vacant(vacant) => vacant.insert(self.vault.invent_metadata(domain)).clone(),
            Entry::Occupied(occupied) => {
                let metadata = occupied.into_mut();
                if now >= metadata.expire_at {
                    metadata.refresh_at = now + self.host.uniform() * REFRESH_SPREAD;
                    metadata.expire_at = metadata.refresh_at + self.host.uniform() * EXPIRY_SPREAD;
                }
                metadata.clone()
            }
        }
    }

    fn garbled(&self, found: Vec<Metadata>) -> Result<Vec<Metadata>, Fault> {
        match self.accident() {
            Accident::Nothing => Ok(found),
            Accident::Disconnection => Err(CONNECTION_FAILED),
            Accident::Omission => {
                let kept = self.below(found.len());
                let omitted = found.len() - kept;
                Ok((0..omitted).fold(found, |mut found, _| {
                    found.swap_remove(self.below(found.len()));
                    found
                }))
            }
        }
    }

    fn accident(&self) -> Accident {
        let possible =
            (self.host.setting(), self.vault.pace()) == (Setting::Simulated, Pace::Normal);
        match possible && Mischief::LostMetadata.strikes(&self.host) {
            false => Accident::Nothing,
            true if self.host.uniform() < EVEN => Accident::Omission,
            true => Accident::Disconnection,
        }
    }

    fn below(&self, length: usize) -> usize {
        self.host.between(0..length as i64) as usize
    }
}
