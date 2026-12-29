use std::{ffi::CStr, future::pending};

use crustacean_core::{chained::ChainedSet, error::ErrorCode};
use crustacean_encryption::{
    inquiry::UniqueId,
    key::{DatedKey, DomainId, KeyAddress},
};
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Operation},
};
use futures::{FutureExt, select_biased};

use crate::key::{Details, Salt};

const UNAVAILABLE: Fault = Fault::genuine(ErrorCode::ENCRYPT_OPS_ERROR);
const MISSING: Fault = Fault::genuine(ErrorCode::ENCRYPT_KEY_NOT_FOUND);
const UNFETCHED: Fault = Fault::genuine(ErrorCode::ENCRYPT_KEYS_FETCH_FAILED);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Kind {
    Latest,
    Known,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Presence {
    Available,
    Unavailable,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Answer {
    Keys(Vec<DatedKey>),
    Refused(Fault),
}

pub trait KeyDesk: Host {
    type Key: Clone + 'static;

    fn presence(&self) -> Presence;
    fn proxy(&self) -> Option<UniqueId>;
    fn changed(&self) -> Operation<()>;
    fn usage(&self) -> String;
    fn latest(&self, domain: DomainId) -> Option<Self::Key>;
    fn known(&self, details: Details) -> Option<Self::Key>;
    fn ask_latest(&self, domains: &[DomainId]) -> Operation<Answer>;
    fn ask_known(&self, keys: &[KeyAddress]) -> Operation<Answer>;
    fn keep_latest(&self, key: &DatedKey) -> Result<Self::Key, Fault>;
    fn keep_known(&self, key: &DatedKey, salt: Salt) -> Result<Self::Key, Fault>;
    fn withholds(&self, domain: DomainId) -> bool;
    fn measure(&self, kind: Kind, seconds: f64);
}

struct Names {
    unavailable: &'static CStr,
    absent: &'static CStr,
    refused: &'static CStr,
    failed: &'static CStr,
}

impl From<Kind> for Names {
    fn from(kind: Kind) -> Self {
        match kind {
            Kind::Latest => Self {
                unavailable: c"GetLatestEncryptCipherKeysServerDBInfoNotAvailable",
                absent: c"GetLatestEncryptCipherKeysEncryptKeyProxyNotPresent",
                refused: c"GetLatestEncryptCipherKeysRequestFailed",
                failed: c"GetLatestEncryptCipherKeysCaughtError",
            },
            Kind::Known => Self {
                unavailable: c"GetEncryptCipherKeysServerDBInfoNotAvailable",
                absent: c"GetEncryptCipherKeysEncryptKeyProxyNotPresent",
                refused: c"GetEncryptCipherKeysRequestFailed",
                failed: c"GetEncryptCipherKeysCaughtError",
            },
        }
    }
}

fn plain(severity: Severity, kind: &'static CStr) -> Event {
    Event::new(severity, kind).unnamed()
}

fn check_presence(desk: &impl KeyDesk, kind: Kind) -> Result<(), Fault> {
    match desk.presence() {
        Presence::Available => Ok(()),
        Presence::Unavailable => {
            desk.report(plain(Severity::Error, Names::from(kind).unavailable));
            Err(UNAVAILABLE)
        }
    }
}

fn accept(desk: &impl KeyDesk, answer: Answer, kind: Kind) -> Result<Vec<DatedKey>, Fault> {
    match answer {
        Answer::Keys(keys) => Ok(keys),
        Answer::Refused(fault) => {
            let refused = Names::from(kind).refused;
            desk.report(plain(Severity::Warning, refused).because(fault));
            Err(fault)
        }
    }
}

fn withhold(desk: &impl KeyDesk, wanted: &[KeyAddress]) -> Result<(), Fault> {
    let withheld = wanted.iter().find(|wanted| desk.withholds(wanted.domain));
    match withheld {
        None => Ok(()),
        Some(withheld) => {
            let event = plain(Severity::Info, c"GetEncryptCipherKeysSimulatedError");
            desk.report(event.detail(c"DomainId", withheld.domain.0));
            Err(match desk.uniform() < 0.5 {
                true => UNFETCHED,
                false => MISSING,
            })
        }
    }
}

enum Wanted<'a> {
    Latest(&'a [DomainId]),
    Known(&'a [KeyAddress]),
}

impl Wanted<'_> {
    fn kind(&self) -> Kind {
        match self {
            Self::Latest(_) => Kind::Latest,
            Self::Known(_) => Kind::Known,
        }
    }

    async fn ask(&self, desk: &impl KeyDesk) -> Result<Vec<DatedKey>, Fault> {
        match self {
            Self::Latest(domains) => {
                let answer = desk.ask_latest(domains).await?;
                accept(desk, answer, Kind::Latest)
            }
            Self::Known(keys) => {
                let answer = desk.ask_known(keys).await?;
                let answer = accept(desk, answer, Kind::Known)?;
                withhold(desk, keys)?;
                Ok(answer)
            }
        }
    }

    async fn ask_proxy(&self, desk: &impl KeyDesk) -> Result<Vec<DatedKey>, Fault> {
        let names = Names::from(self.kind());
        match desk.proxy() {
            None => {
                let event = plain(Severity::Info, names.absent);
                desk.report(event.detail(c"UsageType", desk.usage()));
                pending().await
            }
            Some(_) => match self.ask(desk).await {
                Ok(keys) => Ok(keys),
                Err(fault) => {
                    desk.report(plain(Severity::Info, names.failed).because(fault));
                    match fault.code {
                        ErrorCode::BROKEN_PROMISE => pending().await,
                        _ => Err(fault),
                    }
                }
            },
        }
    }

    async fn fetch(&self, desk: &impl KeyDesk) -> Result<Vec<DatedKey>, Fault> {
        let mut fetched = None;
        while fetched.is_none() {
            let mut asking = Box::pin(self.ask_proxy(desk)).fuse();
            let mut moving = Box::pin(proxy_moved(desk)).fuse();
            fetched = select_biased! {
                keys = asking => Some(keys?),
                moved = moving => moved.map(|()| None)?,
            };
        }
        Ok(fetched.unwrap_or_default())
    }
}

async fn proxy_moved(desk: &impl KeyDesk) -> Result<(), Fault> {
    let previous = desk.proxy();
    let mut current = previous;
    while current == previous {
        desk.changed().await?;
        current = desk.proxy();
    }
    let id = |proxy: Option<UniqueId>| proxy.unwrap_or(UniqueId([0, 0]));
    desk.report(
        plain(
            Severity::Info,
            c"GetEncryptCipherKeysEncryptKeyProxyChanged",
        )
        .detail(c"PreviousProxyId", id(previous))
        .detail(c"CurrentProxyId", id(current)),
    );
    Ok(())
}

struct Place<W, K> {
    wanted: W,
    key: Option<K>,
}

fn filled<W, K>(places: Vec<Place<W, K>>) -> Result<Vec<K>, Fault> {
    places
        .into_iter()
        .map(|place| place.key.ok_or(MISSING))
        .collect()
}

pub async fn latest_keys<D: KeyDesk>(
    desk: D,
    domains: Vec<DomainId>,
) -> Result<Vec<D::Key>, Fault> {
    check_presence(&desk, Kind::Latest)?;
    let mut places: Vec<Place<DomainId, D::Key>> = domains
        .into_iter()
        .map(|domain| Place {
            wanted: domain,
            key: desk.latest(domain),
        })
        .collect();
    let missing: Vec<DomainId> = places
        .iter()
        .filter(|place| place.key.is_none())
        .map(|place| place.wanted)
        .collect();
    if !missing.is_empty() {
        let started = desk.now();
        for dated in Wanted::Latest(&missing).fetch(&desk).await? {
            let domain = dated.key.address.domain;
            let vacant = places
                .iter_mut()
                .find(|place| place.wanted == domain && place.key.is_none());
            if let Some(place) = vacant {
                place.key = Some(desk.keep_latest(&dated)?);
            }
        }
        let lost = places.iter().find(|place| place.key.is_none());
        if let Some(place) = lost {
            let event = plain(Severity::Warning, c"GetLatestEncryptCipherKeysKeyMissing");
            desk.report(event.detail(c"DomainId", place.wanted.0));
        }
        lost.map_or(Ok(()), |_| Err(MISSING))?;
        desk.measure(Kind::Latest, desk.now() - started);
    }
    filled(places)
}

pub async fn known_keys<D: KeyDesk>(desk: D, wanted: Vec<Details>) -> Result<Vec<D::Key>, Fault> {
    check_presence(&desk, Kind::Known)?;
    let mut places: Vec<Place<Details, D::Key>> = wanted
        .into_iter()
        .map(|details| Place {
            wanted: details,
            key: desk.known(details),
        })
        .collect();
    let address = |details: Details| KeyAddress {
        domain: details.domain,
        key: details.key,
    };
    let mut missing = ChainedSet::default();
    places
        .iter()
        .filter(|place| place.key.is_none())
        .for_each(|place| {
            missing.insert(address(place.wanted), ());
        });
    if !missing.is_empty() {
        let started = desk.now();
        let missing: Vec<KeyAddress> = missing.keys().copied().collect();
        let fetched = Wanted::Known(&missing).fetch(&desk).await?;
        for place in places.iter_mut().filter(|place| place.key.is_none()) {
            let sought = address(place.wanted);
            let found = fetched.iter().rfind(|dated| dated.key.address == sought);
            if found.is_none() {
                desk.report(
                    plain(Severity::Error, c"GetEncryptCipherKeysKeyMissing")
                        .detail(c"DomainId", sought.domain.0)
                        .detail(c"BaseCipherId", sought.key.0.to_string()),
                );
            }
            let dated = found.ok_or(MISSING)?;
            place.key = Some(desk.keep_known(dated, place.wanted.salt)?);
        }
        desk.measure(Kind::Known, desk.now() - started);
    }
    filled(places)
}
