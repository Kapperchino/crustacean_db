use std::{
    cell::{OnceCell, RefCell},
    rc::Rc,
};

use bytes::{Buf, BufMut, Bytes, BytesMut};
use crustacean_backup::services::Keyring;
use crustacean_cipher::{
    digest::Secret,
    fetching::{Answer, KeyDesk, Kind, Presence, known_keys, latest_keys},
    header::{COUNTER_MODE, Flags, Header, Versions},
    key::{Details, Key, Keys, Salt, Seal, forge},
    stream::{Stream, Vector},
    vault::{Cipher, Material, Smith, Tally, Vault},
};
use crustacean_core::{chained::ChainedSet, error::ErrorCode};
use crustacean_encryption::{
    inquiry::UniqueId,
    key::{CheckValue, CipherKey, DatedKey, DomainId, KeyAddress, KeyId, Validity},
};
use crustacean_granules::cipher::CipherKey as GranuleKey;
use crustacean_native_network::{
    insistence::insist,
    station::{Native, NativeNetwork},
};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Hosted, Operation},
};
use crustacean_wire::interface::{
    coordination::EncryptKeyProxyInterface,
    encryption::{
        BaseCipherDetails, BaseCipherKeysByIdsRequest, BaseCipherName, LatestBaseCipherKeysRequest,
    },
    proxy::MutationRecord,
};
use futures::{FutureExt, TryFutureExt};

use crate::accounts::Accounts;

const UNAUTHENTICATED: Flags = Flags {
    cipher: COUNTER_MODE,
    mode: 0,
    algorithm: 0,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Usage {
    Log,
    LogAfterResolution,
    StateStore,
    Backup,
    Restore,
    Granule,
}

impl Usage {
    fn name(self) -> &'static str {
        match self {
            Self::Log => "TLog",
            Self::LogAfterResolution => "TLogPostResolution",
            Self::StateStore => "KVMemory",
            Self::Backup => "Backup",
            Self::Restore => "Restore",
            Self::Granule => "BlobGranule",
        }
    }
}

pub struct SealedText {
    pub header: Vec<u8>,
    pub contents: Vec<u8>,
}

struct Forged {
    seal: Seal,
    base: Bytes,
    secret: RefCell<Secret>,
    refresh_at: i64,
    expire_at: i64,
}

#[derive(Clone)]
pub struct CipherOf(Rc<Forged>);

impl Cipher for CipherOf {
    fn salt(&self) -> Salt {
        self.0.seal.details.salt
    }

    fn base(&self) -> &[u8] {
        &self.0.base
    }

    fn refresh_at(&self) -> i64 {
        self.0.refresh_at
    }

    fn expire_at(&self) -> i64 {
        self.0.expire_at
    }

    fn erase(&self) {
        self.0.secret.borrow_mut().fill(0);
    }
}

impl From<&CipherOf> for GranuleKey {
    fn from(cipher: &CipherOf) -> Self {
        Self {
            seal: cipher.0.seal,
            base: cipher.0.base.clone(),
        }
    }
}

impl CipherOf {
    pub fn sealed(&self, mutation: MutationRecord) -> Result<MutationRecord, Fault> {
        let SealedText { header, contents } = self.seal(&encoded(mutation))?;
        Ok(MutationRecord {
            kind: ENCRYPTED,
            first: header.into(),
            second: contents.into(),
        })
    }

    pub fn domain(&self) -> DomainId {
        self.0.seal.details.domain
    }

    pub fn seal(&self, plain: &[u8]) -> Result<SealedText, Fault> {
        self.seal_with(fastrand::u128(..).to_le_bytes(), plain)
    }

    pub fn is_fresh(&self, now: i64) -> bool {
        now < self.0.refresh_at && now < self.0.expire_at
    }

    pub fn seal_with(&self, vector: Vector, plain: &[u8]) -> Result<SealedText, Fault> {
        let secret = self.0.secret.borrow();
        let mut contents = plain.to_vec();
        Stream::new(&secret, &vector).finish(&mut contents)?;
        let keys = Keys {
            text: Key {
                seal: self.0.seal,
                secret: &secret,
            },
            header: None,
        };
        let header = Header::sealed(UNAUTHENTICATED, vector, &keys, &contents)?;
        Ok(SealedText {
            header: header.to_bytes(),
            contents,
        })
    }

    pub fn open(&self, host: &Native, header: &Header, contents: &[u8]) -> Result<Vec<u8>, Fault> {
        let secret = self.0.secret.borrow();
        let keys = Keys {
            text: Key {
                seal: self.0.seal,
                secret: &secret,
            },
            header: None,
        };
        header.admit(host, &Versions::NEWEST, &keys, contents)?;
        let mut plain = contents.to_vec();
        Stream::new(&secret, &header.vector).finish(&mut plain)?;
        Ok(plain)
    }
}

struct KeySmith<'a> {
    host: &'a Native,
    accounts: &'a Accounts,
}

impl Smith for KeySmith<'_> {
    type Cipher = CipherOf;
    type Host = Native;

    fn host(&self) -> &Native {
        self.host
    }

    fn forge(&self, material: &Material, salt: Option<Salt>) -> Result<CipherOf, Fault> {
        let seal = Seal {
            details: Details {
                domain: material.domain,
                key: material.key,
                salt: salt.unwrap_or_else(|| Salt(fastrand::u64(1..))),
            },
            check: material.check,
        };
        Ok(CipherOf(Rc::new(Forged {
            secret: RefCell::new(forge(self.host, &seal, material.base)?),
            base: Bytes::copy_from_slice(material.base),
            refresh_at: material.refresh_at,
            expire_at: material.expire_at,
            seal,
        })))
    }

    fn tally(&self, tally: Tally) {
        self.accounts.count(self.host.now(), tally);
    }
}

const ENCRYPTED: u8 = 23;

pub fn encoded(mutation: MutationRecord) -> Bytes {
    let MutationRecord {
        kind,
        first,
        second,
    } = mutation.abbreviated();
    let mut encoded = BytesMut::with_capacity(9 + first.len() + second.len());
    encoded.put_u8(kind);
    [first, second].iter().for_each(|text| {
        encoded.put_u32_le(text.len() as u32);
        encoded.put_slice(text);
    });
    encoded.freeze()
}

pub fn domain_of(header: &[u8]) -> Result<DomainId, Fault> {
    Header::read(header).map(|header| header.text.details.domain)
}

fn unreadable() -> Fault {
    Fault::genuine(ErrorCode::SERIALIZATION_FAILED)
}

fn decoded(plain: Vec<u8>) -> Result<MutationRecord, Fault> {
    divided(plain.into()).map(|mutation| mutation.expanded())
}

fn divided(mut rest: Bytes) -> Result<MutationRecord, Fault> {
    let kind = rest.try_get_u8().map_err(|_| unreadable())?;
    let mut text = || {
        let length = rest.try_get_u32_le().ok()? as usize;
        (length <= rest.len()).then(|| rest.split_to(length))
    };
    let (first, second) = (text(), text());
    Ok(MutationRecord {
        kind,
        first: first.ok_or_else(unreadable)?,
        second: second.ok_or_else(unreadable)?,
    })
}

#[derive(Default)]
pub struct KeyCache {
    vault: Rc<RefCell<Vault<CipherOf>>>,
    accounts: OnceCell<Accounts>,
}

impl KeyCache {
    pub fn accounts(&self, host: &Native) -> &Accounts {
        self.accounts
            .get_or_init(|| Accounts::open(host, self.vault.clone()))
    }

    fn with<T>(&self, host: &Native, work: impl FnOnce(&mut Vault<CipherOf>, &KeySmith) -> T) -> T {
        let accounts = self.accounts(host);
        work(&mut self.vault.borrow_mut(), &KeySmith { host, accounts })
    }
}

pub trait Keeper: Clone + 'static {
    fn network(&self) -> &NativeNetwork;
    fn proxy(&self) -> Option<EncryptKeyProxyInterface>;
    fn presence(&self) -> Presence;
    fn changed(&self) -> Operation<()>;
    fn cache(&self) -> &KeyCache;
}

#[derive(Clone)]
pub struct Ring<K> {
    keeper: K,
    usage: Usage,
}

fn dated(details: BaseCipherDetails) -> DatedKey {
    DatedKey {
        key: CipherKey {
            address: KeyAddress {
                domain: DomainId(details.domain),
                key: KeyId(details.id),
            },
            secret: details.key,
            check: CheckValue(details.check_value),
        },
        validity: Validity {
            refresh_at: details.refresh_at,
            expire_at: details.expire_at,
        },
    }
}

fn material(dated: &DatedKey) -> Material<'_> {
    Material {
        domain: dated.key.address.domain,
        key: dated.key.address.key,
        base: &dated.key.secret,
        check: dated.key.check,
        refresh_at: dated.validity.refresh_at,
        expire_at: dated.validity.expire_at,
    }
}

impl<K: Keeper> Hosted for Ring<K> {
    type Host = Native;

    fn host(&self) -> &Native {
        self.keeper.network().station()
    }
}

impl<K: Keeper> Ring<K> {
    pub fn new(keeper: K, usage: Usage) -> Self {
        Self { keeper, usage }
    }

    fn keep(&self, key: &DatedKey, salt: Option<Salt>) -> Result<CipherOf, Fault> {
        self.keeper.cache().with(self.host(), |vault, smith| {
            vault.insert(smith, &material(key), salt)
        })
    }

    pub async fn latest(self, domains: &[DomainId]) -> Result<Vec<CipherOf>, Fault> {
        let mut wanted = ChainedSet::default();
        domains.iter().for_each(|domain| {
            wanted.insert(*domain, ());
        });
        latest_keys(self, wanted.keys().copied().collect()).await
    }

    pub async fn known(self, details: Details) -> Result<CipherOf, Fault> {
        let mut keys = known_keys(self, vec![details]).await?;
        keys.pop()
            .ok_or_else(|| Fault::violated("a wanted key is found or missed aloud"))
    }

    pub async fn unsealed(self, header: &[u8], contents: &[u8]) -> Result<MutationRecord, Fault> {
        self.opened(header, contents).await.and_then(decoded)
    }

    pub async fn opened(self, header: &[u8], contents: &[u8]) -> Result<Vec<u8>, Fault> {
        let header = Header::read(header)?;
        let cipher = self.clone().known(header.text.details).await?;
        cipher.open(self.host(), &header, contents)
    }
}

pub struct OpenedRing {
    host: Native,
    ciphers: Vec<CipherOf>,
}

impl OpenedRing {
    pub fn opened(&self, sealed: &Bytes) -> Result<Bytes, Fault> {
        let MutationRecord { first, second, .. } = divided(sealed.clone())?;
        let header = Header::read(&first)?;
        let wanted = |cipher: &&CipherOf| cipher.0.seal.details == header.text.details;
        let cipher = self.ciphers.iter().find(wanted);
        let missing = Fault::genuine(ErrorCode::ENCRYPT_KEY_NOT_FOUND);
        let opened = cipher.ok_or(missing)?.open(&self.host, &header, &second);
        opened.map(Bytes::from)
    }
}

impl Keyring for OpenedRing {
    fn open(&self, sealed: &Bytes) -> Result<Bytes, Fault> {
        self.opened(sealed)
    }
}

impl<K: Keeper> Ring<K> {
    pub async fn prepared(self, sealed: Vec<Bytes>) -> Result<OpenedRing, Fault> {
        let mut wanted: Vec<Details> = Vec::new();
        for text in sealed {
            let header = Header::read(&divided(text)?.first)?;
            if !wanted.contains(&header.text.details) {
                wanted.push(header.text.details);
            }
        }
        Ok(OpenedRing {
            host: self.host().clone(),
            ciphers: known_keys(self, wanted).await?,
        })
    }
}

impl<K: Keeper> KeyDesk for Ring<K> {
    type Key = CipherOf;

    fn presence(&self) -> Presence {
        self.keeper.presence()
    }

    fn proxy(&self) -> Option<UniqueId> {
        let id = self.keeper.proxy()?.id;
        Some(UniqueId([id.first, id.second]))
    }

    fn changed(&self) -> Operation<()> {
        self.keeper.changed()
    }

    fn usage(&self) -> String {
        self.usage.name().to_owned()
    }

    fn latest(&self, domain: DomainId) -> Option<CipherOf> {
        let cache = self.keeper.cache();
        let found = cache.with(self.host(), |vault, smith| vault.latest(smith, domain));
        found.ok().flatten()
    }

    fn known(&self, details: Details) -> Option<CipherOf> {
        let Details { domain, key, salt } = details;
        let cache = self.keeper.cache();
        let found = cache.with(self.host(), |vault, smith| {
            vault.known(smith, domain, key, salt)
        });
        found.ok().flatten()
    }

    fn ask_latest(&self, domains: &[DomainId]) -> Operation<Answer> {
        let network = self.keeper.network().clone();
        let domains: Vec<i64> = domains.iter().map(|domain| domain.0).collect();
        let keeper = self.keeper.proxy();
        async move {
            let keeper = keeper.ok_or_else(|| Fault::violated("a present proxy is asked"))?;
            let place = network.station().place(&keeper.get_latest_keys());
            let asked = insist(network, place, |reply| LatestBaseCipherKeysRequest {
                domains: domains.clone(),
                debug_id: None,
                reply,
            });
            asked
                .map_ok(|reply| match reply.error {
                    None => Answer::Keys(reply.keys.into_iter().map(dated).collect()),
                    Some(code) => Answer::Refused(Fault::genuine(code)),
                })
                .await
        }
        .boxed_local()
    }

    fn ask_known(&self, keys: &[KeyAddress]) -> Operation<Answer> {
        let network = self.keeper.network().clone();
        let wanted = keys.iter().map(|address| BaseCipherName {
            domain: address.domain.0,
            id: address.key.0,
        });
        let (wanted, keeper) = (wanted.collect::<Vec<_>>(), self.keeper.proxy());
        async move {
            let keeper = keeper.ok_or_else(|| Fault::violated("a present proxy is asked"))?;
            let place = network.station().place(&keeper.get_keys_by_ids());
            let asked = insist(network, place, |reply| BaseCipherKeysByIdsRequest {
                ciphers: wanted.clone(),
                debug_id: None,
                reply,
            });
            asked
                .map_ok(|reply| match reply.error {
                    None => Answer::Keys(reply.keys.into_iter().map(dated).collect()),
                    Some(code) => Answer::Refused(Fault::genuine(code)),
                })
                .await
        }
        .boxed_local()
    }

    fn keep_latest(&self, key: &DatedKey) -> Result<CipherOf, Fault> {
        self.keep(key, None)
    }

    fn keep_known(&self, key: &DatedKey, salt: Salt) -> Result<CipherOf, Fault> {
        self.keep(key, Some(salt))
    }

    fn withholds(&self, _domain: DomainId) -> bool {
        false
    }

    fn measure(&self, kind: Kind, seconds: f64) {
        let accounts = self.keeper.cache().accounts(self.host());
        accounts.measure(self.usage, kind, seconds);
    }
}

#[cfg(test)]
mod tests {
    use crustacean_cipher::digest::{check_value, derived};

    use super::*;

    #[test]
    fn what_is_sealed_can_be_opened_only_with_its_key() {
        let cipher = |salt| {
            let base = b"a secret of thirty-two bytes ...";
            let seal = Seal {
                details: Details {
                    domain: DomainId::SYSTEM,
                    key: KeyId(7),
                    salt: Salt(salt),
                },
                check: check_value(base),
            };
            CipherOf(Rc::new(Forged {
                secret: RefCell::new(derived(base, salt)),
                base: Bytes::from_static(base),
                refresh_at: 0,
                expire_at: 0,
                seal,
            }))
        };
        let SealedText { header, contents } = cipher(3).seal(b"a mutation").unwrap();
        assert_eq!(header.len(), 50);
        assert_ne!(contents, b"a mutation");
        let header = Header::read(&header).unwrap();
        assert_eq!(header.text.details.salt, Salt(3));
        let open = |cipher: CipherOf| {
            let mut plain = contents.clone();
            let secret = *cipher.0.secret.borrow();
            Stream::new(&secret, &header.vector)
                .finish(&mut plain)
                .unwrap();
            plain
        };
        assert_eq!(open(cipher(3)), b"a mutation");
        assert_ne!(open(cipher(4)), b"a mutation");
    }
}
