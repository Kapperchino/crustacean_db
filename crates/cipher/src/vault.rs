use std::ffi::CStr;

use crustacean_core::{
    chained::{ChainedMap, Scatter},
    error::ErrorCode,
};
use crustacean_encryption::key::{CheckValue, DomainId, KeyId, mix};
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::Host,
};

use crate::key::Salt;

const NEVER: i64 = i64::MAX;
const CLOSE_ENOUGH: f64 = 1e-7;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Place {
    key: KeyId,
    salt: Salt,
}

impl Place {
    fn of(key: KeyId, salt: Salt) -> Result<Self, Fault> {
        match key == KeyId::INVALID || salt == Salt::INVALID {
            true => Err(Fault::genuine(ErrorCode::ENCRYPT_INVALID_ID)),
            false => Ok(Self { key, salt }),
        }
    }
}

impl Scatter for Place {
    fn scatter(&self) -> u64 {
        [self.key.0, self.salt.0].into_iter().fold(0, mix)
    }
}

pub trait Cipher: Clone {
    fn salt(&self) -> Salt;
    fn base(&self) -> &[u8];
    fn refresh_at(&self) -> i64;
    fn expire_at(&self) -> i64;
    fn erase(&self);
}

#[derive(Clone, Copy, Debug)]
pub struct Material<'a> {
    pub domain: DomainId,
    pub key: KeyId,
    pub base: &'a [u8],
    pub check: CheckValue,
    pub refresh_at: i64,
    pub expire_at: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Tally {
    Hit = 0,
    Miss = 1,
    Expired = 2,
    LatestHit = 3,
    LatestMiss = 4,
    LatestNeedsRefresh = 5,
}

pub trait Smith {
    type Cipher: Cipher;
    type Host: Host;

    fn host(&self) -> &Self::Host;
    fn forge(&self, material: &Material, salt: Option<Salt>) -> Result<Self::Cipher, Fault>;
    fn tally(&self, tally: Tally);
}

fn has_come(host: &impl Host, moment: i64) -> bool {
    moment != NEVER && host.now() + CLOSE_ENOUGH >= moment as f64
}

struct Drawer<C> {
    ciphers: ChainedMap<Place, C>,
    latest: Option<Place>,
}

impl<C> Default for Drawer<C> {
    fn default() -> Self {
        Self {
            ciphers: ChainedMap::default(),
            latest: None,
        }
    }
}

impl<C: Cipher> Drawer<C> {
    fn known(&mut self, smith: &impl Smith, place: &Place) -> Option<C> {
        let found = self.ciphers.get(place).cloned();
        let (expired, usable): (Option<C>, Option<C>) = match found {
            Some(cipher) if has_come(smith.host(), cipher.expire_at()) => (Some(cipher), None),
            found => (None, found),
        };
        expired.iter().for_each(|_| {
            smith.tally(Tally::Expired);
            self.ciphers.remove(place);
        });
        usable
    }

    fn latest(&mut self, smith: &impl Smith) -> Option<C> {
        let latest = self.latest?;
        let cipher = self.known(smith, &latest)?;
        match has_come(smith.host(), cipher.refresh_at()) {
            false => Some(cipher),
            true => {
                smith.tally(Tally::LatestNeedsRefresh);
                self.latest = None;
                None
            }
        }
    }

    fn unchanged(
        &self,
        host: &impl Host,
        kind: &'static CStr,
        cipher: C,
        material: &Material,
    ) -> Result<C, Fault> {
        match cipher.base().starts_with(material.base) {
            true => Ok(cipher),
            false => {
                let event = Event::info(kind)
                    .detail(c"BaseCipherKeyId", material.key.0.to_string())
                    .detail(c"DomainId", material.domain.0);
                host.report(event);
                Err(Fault::genuine(ErrorCode::ENCRYPT_UPDATE_CIPHER))
            }
        }
    }

    fn keep(&mut self, place: Place, cipher: &C) -> Result<(), Fault> {
        match self.ciphers.insert(place, cipher.clone()) {
            None => Ok(()),
            Some(_) => Err(Fault::violated("a cipher is kept once")),
        }
    }

    fn insert_latest<S>(&mut self, smith: &S, material: &Material) -> Result<Kept<C>, Fault>
    where
        S: Smith<Cipher = C>,
    {
        let latest = self.latest(smith);
        let current =
            latest.filter(|_| self.latest.is_some_and(|latest| latest.key == material.key));
        match current {
            Some(cipher) => {
                let kind = c"BlobCipherUpdatetBaseCipherKey";
                self.unchanged(smith.host(), kind, cipher, material)
                    .map(Kept::Before)
            }
            None => {
                let kind = c"BlobCipherKeyInsertBaseCipherKeyLatest";
                smith
                    .host()
                    .report(material.lasting(material.introduced(kind)));
                let cipher = smith.forge(material, None)?;
                let place = Place::of(material.key, cipher.salt())?;
                self.keep(place, &cipher)?;
                self.latest = Some(place);
                Ok(Kept::Now(cipher))
            }
        }
    }

    fn keep_by<S>(
        &mut self,
        smith: &S,
        material: &Material,
        salt: Option<Salt>,
    ) -> Result<Kept<C>, Fault>
    where
        S: Smith<Cipher = C>,
    {
        match salt {
            None => self.insert_latest(smith, material),
            Some(salt) => self.insert(smith, material, salt),
        }
    }

    fn insert<S>(&mut self, smith: &S, material: &Material, salt: Salt) -> Result<Kept<C>, Fault>
    where
        S: Smith<Cipher = C>,
    {
        let place = Place::of(material.key, salt)?;
        match self.ciphers.get(&place).cloned() {
            Some(cipher) => {
                let kind = c"BlobCipherUpdateBaseCipherKey";
                self.unchanged(smith.host(), kind, cipher, material)
                    .map(Kept::Before)
            }
            None => {
                let event = material
                    .introduced(c"BlobCipherKeyInsertBaseCipherKey")
                    .detail(c"Salt", salt.0.to_string());
                smith.host().report(material.lasting(event));
                let cipher = smith.forge(material, Some(salt))?;
                self.keep(place, &cipher)?;
                Ok(Kept::Now(cipher))
            }
        }
    }

    fn erase(&mut self) {
        self.ciphers.iter().for_each(|(_, cipher)| cipher.erase());
        self.ciphers = ChainedMap::default();
    }
}

enum Kept<C> {
    Before(C),
    Now(C),
}

impl Material<'_> {
    fn introduced(&self, kind: &'static CStr) -> Event {
        Event::info(kind)
            .detail(c"DomainId", self.domain.0)
            .detail(c"BaseCipherId", self.key.0.to_string())
            .detail(c"BaseCipherLen", self.base.len())
            .detail(c"BaseCipherKCV", self.check.0 as usize)
    }

    fn lasting(&self, event: Event) -> Event {
        event
            .detail(c"RefreshAt", self.refresh_at)
            .detail(c"ExpireAt", self.expire_at)
    }
}

pub struct Vault<C> {
    drawers: ChainedMap<DomainId, Drawer<C>>,
    counted: usize,
}

impl<C> Default for Vault<C> {
    fn default() -> Self {
        Self {
            drawers: ChainedMap::default(),
            counted: 0,
        }
    }
}

impl<C: Cipher> Vault<C> {
    pub fn counted(&self) -> usize {
        self.counted
    }

    pub fn insert<S>(
        &mut self,
        smith: &S,
        material: &Material,
        salt: Option<Salt>,
    ) -> Result<C, Fault>
    where
        S: Smith<Cipher = C>,
    {
        let is_invalid = material.domain == DomainId::INVALID
            || material.key == KeyId::INVALID
            || salt == Some(Salt::INVALID);
        match is_invalid {
            true => Err(Fault::genuine(ErrorCode::ENCRYPT_INVALID_ID)),
            false => Ok(()),
        }?;
        let host = smith.host();
        let kept = match self.drawers.get_mut(&material.domain) {
            Some(drawer) => drawer.keep_by(smith, material, salt),
            None => {
                let kind = c"BlobCipherKeyIdCacheInit";
                host.report(Event::info(kind).detail(c"DomainId", material.domain.0));
                let mut drawer = Drawer::default();
                drawer.keep_by(smith, material, salt).inspect(|_| {
                    self.drawers.insert(material.domain, drawer);
                })
            }
        };
        match kept {
            Ok(Kept::Before(cipher)) => Ok(cipher),
            Ok(Kept::Now(cipher)) => {
                self.counted += 1;
                Ok(cipher)
            }
            Err(fault) => {
                let kind = c"BlobCipherInsertCipherKeyFailed";
                let event = Event::new(Severity::Warning, kind)
                    .detail(c"BaseCipherKeyId", material.key.0.to_string())
                    .detail(c"DomainId", material.domain.0);
                let event = match salt {
                    None => event,
                    Some(salt) => event.detail(c"Salt", salt.0.to_string()),
                };
                host.report(event);
                Err(fault)
            }
        }
    }

    pub fn latest<S>(&mut self, smith: &S, domain: DomainId) -> Result<Option<C>, Fault>
    where
        S: Smith<Cipher = C>,
    {
        match (domain, self.drawers.get_mut(&domain)) {
            (DomainId::INVALID, _) => {
                let kind = c"BlobCipherGetLatestCipherKeyInvalidID";
                let event = Event::new(Severity::Warning, kind).detail(c"DomainId", domain.0);
                smith.host().report(event);
                Err(Fault::genuine(ErrorCode::ENCRYPT_INVALID_ID))
            }
            (_, None) => {
                let kind = c"BlobCipherGetLatestCipherKeyDomainNotFound";
                let event = Event::info(kind).detail(c"DomainId", domain.0);
                smith.host().report(event);
                Ok(None)
            }
            (_, Some(drawer)) => {
                let latest = drawer.latest(smith);
                smith.tally(match latest {
                    Some(_) => Tally::LatestHit,
                    None => Tally::LatestMiss,
                });
                Ok(latest)
            }
        }
    }

    pub fn known<S>(
        &mut self,
        smith: &S,
        domain: DomainId,
        key: KeyId,
        salt: Salt,
    ) -> Result<Option<C>, Fault>
    where
        S: Smith<Cipher = C>,
    {
        self.drawers.get_mut(&domain).map_or(Ok(None), |drawer| {
            let known = drawer.known(smith, &Place::of(key, salt)?);
            smith.tally(match known {
                Some(_) => Tally::Hit,
                None => Tally::Miss,
            });
            Ok(known)
        })
    }

    pub fn every(&self, domain: DomainId) -> Vec<C> {
        let drawer = self.drawers.get(&domain);
        let ciphers = drawer.into_iter().flat_map(|drawer| drawer.ciphers.iter());
        ciphers.map(|(_, cipher)| cipher.clone()).collect()
    }

    pub fn reset(&mut self, host: &impl Host, domain: DomainId) -> Result<(), Fault> {
        self.drawers.get_mut(&domain).map_or(Ok(()), |drawer| {
            let counted = self.counted.checked_sub(drawer.ciphers.len());
            self.counted =
                counted.ok_or_else(|| Fault::violated("every kept cipher is counted"))?;
            drawer.erase();
            let kind = c"BlobCipherResetEncryptDomainId";
            host.report(Event::info(kind).detail(c"DomainId", domain.0));
            Ok(())
        })
    }

    pub fn clear(&mut self, host: &impl Host) {
        let kind = c"BlobCipherKeyCacheCleanup";
        host.report(Event::info(kind));
        std::mem::take(&mut self.drawers)
            .iter()
            .for_each(|(domain, drawer)| {
                drawer.ciphers.iter().for_each(|(_, cipher)| cipher.erase());
                host.report(Event::info(kind).detail(c"DomainId", domain.0));
            });
        self.counted = 0;
    }
}
