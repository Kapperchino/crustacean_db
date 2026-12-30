use std::{
    cell::RefCell,
    collections::BTreeMap,
    fs, io,
    path::PathBuf,
    rc::Rc,
    str::FromStr,
    time::{SystemTime, UNIX_EPOCH},
};

use crustacean_authorization::{
    cache::{Audited, Auditing, Cache, Post, Verdict, Verifier},
    key_file::{Extent, Files, KeyFile, Written, keep_fresh},
    keys::{Key, KeySet, Registrar, Visibility},
    public_key::PublicKey,
    token::Algorithm,
};
use crustacean_core::{
    address::{Address, Ip},
    error::ErrorCode,
};
use crustacean_runtime::{
    event::{Detail, Event, Repetition, Severity},
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use crustacean_transport::station::Trust;
use crustacean_wire::interface::common::TenantInfo;
use futures::FutureExt;
use ring::signature::{
    ECDSA_P256_SHA256_ASN1, RSA_PKCS1_2048_8192_SHA256, UnparsedPublicKey, VerificationAlgorithm,
};

use crate::station::Native;

const NO_TENANT: i64 = -1;
const UNREADABLE_KEYS: Fault = Fault::genuine(ErrorCode::PKEY_DECODE_ERROR);
const TOO_LARGE: Fault = Fault::genuine(ErrorCode::FILE_TOO_LARGE);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Subnet {
    base: Ip,
    weight: u32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Malformed(pub String);

fn covered(ip: Ip, weight: u32) -> Ip {
    let mask = |bits: u32| {
        let hidden = bits.saturating_sub(weight);
        u128::MAX.checked_shl(hidden).unwrap_or(0)
    };
    match ip {
        Ip::Four(ip) => Ip::Four(ip & mask(u32::BITS) as u32),
        Ip::Six(ip) => Ip::Six((u128::from_be_bytes(ip) & mask(u128::BITS)).to_be_bytes()),
    }
}

impl FromStr for Subnet {
    type Err = Malformed;

    fn from_str(text: &str) -> Result<Self, Malformed> {
        let malformed = || {
            Malformed(format!(
                "{text} is not a valid (use Network-Prefix/netmaskWeight syntax)"
            ))
        };
        let (ip, weight) = text.split_once('/').ok_or_else(malformed)?;
        let ip: std::net::IpAddr = ip.parse().map_err(|_| malformed())?;
        let weight = weight.parse().map_err(|_| malformed())?;
        Ok(Self {
            base: covered(ip.into(), weight),
            weight,
        })
    }
}

impl Subnet {
    fn contains(&self, ip: Ip) -> bool {
        covered(ip, self.weight) == self.base
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Tokens {
    #[default]
    Needed,
    Waived,
}

#[derive(Clone, Debug, PartialEq)]
pub struct AccessRules {
    pub networks: Vec<Subnet>,
    pub key_file: Option<PathBuf>,
    pub tokens: Tokens,
    pub auditing: Auditing,
    pub remembered_tokens: usize,
    pub refresh_seconds: f64,
    pub most_key_bytes: i64,
}

impl Default for AccessRules {
    fn default() -> Self {
        Self {
            networks: Vec::new(),
            key_file: None,
            tokens: Tokens::Needed,
            auditing: Auditing::Every(5.0),
            remembered_tokens: 2_000,
            refresh_seconds: 300.0,
            most_key_bytes: 1 << 20,
        }
    }
}

pub struct Access {
    rules: AccessRules,
    cache: RefCell<Cache>,
    keys: RefCell<BTreeMap<Vec<u8>, PublicKey>>,
}

impl From<AccessRules> for Access {
    fn from(rules: AccessRules) -> Self {
        Self {
            cache: RefCell::new(Cache::new(rules.remembered_tokens)),
            keys: RefCell::default(),
            rules,
        }
    }
}

struct KnownKey(PublicKey);

impl Verifier for KnownKey {
    fn algorithm(&self) -> Option<Algorithm> {
        Some(match self.0 {
            PublicKey::Factored(_) => Algorithm::Factored,
            PublicKey::Curved(_) => Algorithm::Curved,
        })
    }

    fn verify(&self, input: &[u8], signature: &[u8]) -> Result<Verdict, Fault> {
        let (method, key): (&'static dyn VerificationAlgorithm, _) = match &self.0 {
            PublicKey::Factored(key) => (&RSA_PKCS1_2048_8192_SHA256, key),
            PublicKey::Curved(key) => (&ECDSA_P256_SHA256_ASN1, key),
        };
        let verified = UnparsedPublicKey::new(method, key).verify(input, signature);
        Ok(match verified {
            Ok(()) => Verdict::Granted,
            Err(_) => Verdict::Refused,
        })
    }
}

struct Visit<'a> {
    access: &'a Access,
    host: &'a Native,
    peer: Address,
}

fn unix_seconds() -> f64 {
    let since = SystemTime::now().duration_since(UNIX_EPOCH);
    since.map_or(0.0, |since| since.as_secs_f64())
}

impl Post for Visit<'_> {
    type Key = KnownKey;

    fn peer(&self) -> Address {
        self.peer
    }

    fn timer(&self) -> f64 {
        unix_seconds()
    }

    fn key(&self, name: &[u8]) -> Option<KnownKey> {
        self.access.keys.borrow().get(name).cloned().map(KnownKey)
    }

    fn auditing(&self) -> Auditing {
        self.access.rules.auditing
    }

    fn report(&self, event: Event) {
        self.host.report(event);
    }

    fn audit(&self, kind: Audited, details: &[Detail]) {
        let event = match kind {
            Audited::Refusal => Event::new(Severity::Warning, c"InvalidToken"),
            Audited::Usage => Event::info(c"AuditTokenUsed"),
        };
        let details = details.iter().cloned();
        self.host
            .report(details.fold(event.unnamed(), |event, detail| {
                event.detail(detail.name, detail.value)
            }));
    }
}

struct Registry<'a>(&'a Native);

impl Registrar for Registry<'_> {
    fn report(&self, event: Event) {
        self.0.report(event);
    }

    fn check(&self, key: &Key) -> Result<(), String> {
        match key.visibility {
            Visibility::Secret => Ok(()),
            Visibility::Public => PublicKey::read(&key.encoded)
                .map(drop)
                .ok_or_else(|| "the key is not encoded as it should be".to_owned()),
        }
    }
}

impl Access {
    pub fn trust(&self, address: Address) -> Trust {
        let networks = &self.rules.networks;
        let is_trusted =
            networks.is_empty() || networks.iter().any(|subnet| subnet.contains(address.ip));
        match is_trusted {
            true => Trust::Trusted,
            false => Trust::Untrusted,
        }
    }

    pub fn judge(&self, host: &Native, peer: Address, tenant: &TenantInfo) -> Verdict {
        match (self.rules.tokens, &tenant.token) {
            (Tokens::Waived, _) => Verdict::Granted,
            (Tokens::Needed, Some(token)) if tenant.id != NO_TENANT => {
                let visit = Visit {
                    access: self,
                    host,
                    peer,
                };
                let mut cache = self.cache.borrow_mut();
                let verdict = cache.validate(&visit, tenant.id, &token.signed);
                verdict.unwrap_or(Verdict::Refused)
            }
            (Tokens::Needed, _) => Verdict::Refused,
        }
    }

    fn learn(&self, host: &Native, text: &[u8]) -> Result<(), Fault> {
        let set = KeySet::read(text, &[], &Registry(host)).map_err(|_| UNREADABLE_KEYS)?;
        let (public, secret): (Vec<_>, Vec<_>) = set
            .iter()
            .partition(|(_, key)| key.visibility == Visibility::Public);
        let known = public.into_iter().filter_map(|(name, key)| {
            let key = PublicKey::read(&key.encoded)?;
            Some((name.clone(), key))
        });
        let known: BTreeMap<_, _> = known.collect();
        let applied = Event::info(c"AuthzPublicKeySetApply").unnamed();
        host.report(applied.detail(c"NumPublicKeys", known.len()));
        if !secret.is_empty() {
            let event = Event::new(Severity::Alarm, c"AuthzPublicKeySetContainsPrivateKeys");
            host.report(event.unnamed().detail(c"NumPrivateKeys", secret.len()));
        }
        self.keys.replace(known);
        Ok(())
    }

    fn load(&self, host: &Native, path: &PathBuf) -> Result<(), Fault> {
        let size = fs::metadata(path).map_err(|_| Fault::MISSING)?.len();
        match Extent::new(size as i64, self.rules.most_key_bytes) {
            Extent::Empty => {
                let event = Event::new(Severity::Warning, c"AuthzPublicKeySetEmpty").unnamed();
                host.report(event.detail(c"Path", path.display().to_string()));
                Ok(())
            }
            Extent::TooLarge => Err(TOO_LARGE),
            Extent::Fitting(_) => self.learn(host, &fs::read(path).map_err(|_| Fault::IO)?),
        }
    }

    pub fn begin(&self, host: &Native) {
        match &self.rules.key_file {
            None => host.report(Event::info(c"AuthzPublicKeyFileNotSet").unnamed()),
            Some(path) => self.load(host, path).unwrap_or_else(|fault| {
                let event = Event::info(c"AuthzPublicKeySetLoadError").unnamed();
                host.report(event.because(fault));
            }),
        }
        if self.rules.tokens == Tokens::Waived {
            let event = Event::new(Severity::Alarm, c"AuthzTokenlessAccessEnabled");
            host.report(event.unnamed());
        }
    }

    pub async fn keep_fresh(self: Rc<Self>, host: Native) -> Result<(), Fault> {
        match self.rules.key_file.clone() {
            None => std::future::pending().await,
            Some(path) => {
                let file = WatchedKeys {
                    access: self,
                    host,
                    path,
                };
                keep_fresh(file).await.map(|never| match never {})
            }
        }
    }
}

struct WatchedKeys {
    access: Rc<Access>,
    host: Native,
    path: PathBuf,
}

impl WatchedKeys {
    fn run<T: Clone + Send + 'static>(
        &self,
        work: impl FnOnce(PathBuf) -> io::Result<T> + Send + 'static,
    ) -> Operation<T> {
        let (clerk, path) = (self.host.clerk(), self.path.clone());
        async move {
            let done = clerk?.run(Priority::DISK_IO_COMPLETE, move || {
                work(path).map_err(|_| Fault::IO)
            });
            done.await?
        }
        .boxed_local()
    }
}

impl KeyFile for WatchedKeys {
    type Host = Native;

    fn host(&self) -> &Native {
        &self.host
    }

    fn files(&self) -> Files {
        Files::Reachable
    }

    fn interval(&self) -> f64 {
        self.access.rules.refresh_seconds
    }

    fn written(&self) -> Operation<Written> {
        self.run(|path| {
            let written = fs::metadata(path)?.modified()?;
            let since = written.duration_since(UNIX_EPOCH);
            Ok(Written(since.map_or(0, |since| since.as_secs() as i64)))
        })
    }

    fn report_lost(&self) {
        let event = Event::new(Severity::Warning, c"AuthzPublicKeySetRefreshStatError");
        let path = self.path.display().to_string();
        self.host.report(event.unnamed().detail(c"Path", path));
    }

    fn extent(&self) -> Operation<Extent> {
        let largest = self.access.rules.most_key_bytes;
        self.run(move |path| Ok(Extent::new(fs::metadata(path)?.len() as i64, largest)))
    }

    fn report_empty(&self) {
        let event = Event::new(Severity::Warning, c"AuthzPublicKeySetEmpty").unnamed();
        self.host.report(event.repeated(Repetition::OncePerMinute));
    }

    fn adopt(&self, _size: usize) -> Operation<()> {
        let (access, host) = (self.access.clone(), self.host.clone());
        let read = self.run(fs::read);
        async move { access.learn(&host, &read.await?) }.boxed_local()
    }

    fn report_failure(&self, fault: &Fault, count: u32) {
        let event = Event::new(Severity::Warning, c"AuthzPublicKeySetRefreshError").unnamed();
        let event = event.because(*fault);
        self.host
            .report(event.detail(c"ErrorCount", i64::from(count)));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(ip: &str) -> Address {
        format!("{ip}:1").parse().unwrap()
    }

    fn trust(networks: &[&str], ip: &str) -> Trust {
        let networks = networks.iter().map(|text| text.parse().unwrap());
        let rules = AccessRules {
            networks: networks.collect(),
            ..AccessRules::default()
        };
        Access::from(rules).trust(at(ip))
    }

    #[test]
    fn everyone_is_trusted_without_a_list_of_networks() {
        assert_eq!(trust(&[], "1.2.3.4"), Trust::Trusted);
        assert_eq!(trust(&["10.0.0.0/8"], "1.2.3.4"), Trust::Untrusted);
        assert_eq!(trust(&["10.0.0.0/8"], "10.200.3.4"), Trust::Trusted);
        assert_eq!(trust(&["10.9.8.7/8"], "10.200.3.4"), Trust::Trusted);
        assert_eq!(trust(&["1.2.3.4/32"], "1.2.3.5"), Trust::Untrusted);
        assert_eq!(trust(&["0.0.0.0/0"], "9.9.9.9"), Trust::Trusted);
        assert_eq!(trust(&["0.0.0.0/0"], "[fc00::1]"), Trust::Untrusted);
        assert_eq!(trust(&["fc00::/7"], "[fd12::1]"), Trust::Trusted);
    }

    #[test]
    fn a_network_needs_its_weight() {
        let malformed = |text: &str| text.parse::<Subnet>().unwrap_err().0;
        assert!(malformed("10.0.0.0").contains("Network-Prefix/netmaskWeight"));
        assert!(malformed("10.0/8").contains("not a valid"));
        assert!(malformed("10.0.0.0/eight").contains("not a valid"));
    }
}
