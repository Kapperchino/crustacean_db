use std::{
    cell::{Cell, RefCell},
    ops::Range,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_cipher::{
    fetching::{Answer, KeyDesk, Kind, Presence, known_keys, latest_keys},
    key::{Details, Salt},
};
use crustacean_core::error::ErrorCode;
use crustacean_encryption::{
    inquiry::UniqueId,
    key::{CheckValue, CipherKey, DatedKey, DomainId, KeyAddress, KeyId, Validity},
};
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Odds, Operation, Setting, Site},
    priority::Priority,
    promise::Promise,
};
use futures::{
    FutureExt,
    future::{LocalBoxFuture, ready},
};

#[derive(Default)]
struct Office {
    proxy: Cell<Option<UniqueId>>,
    changed: RefCell<Promise<()>>,
    cached: Vec<i64>,
    absent: Vec<i64>,
    asked: RefCell<Vec<Vec<i64>>>,
    kept: RefCell<Vec<i64>>,
    events: RefCell<Vec<String>>,
}

#[derive(Clone)]
struct Desk(Rc<Office>);

impl Host for Desk {
    fn setting(&self) -> Setting {
        Setting::Simulated
    }
    fn spawn(&self, _task: LocalBoxFuture<'static, ()>) {}
    fn now(&self) -> f64 {
        1.0
    }
    fn priority(&self) -> Priority {
        Priority::DEFAULT_DELAY
    }
    fn set_priority(&self, _priority: Priority) {}
    fn pause(&self, _seconds: f64, _priority: Priority) -> Operation<()> {
        ready(Ok(())).boxed_local()
    }
    fn pause_about(&self, _seconds: f64, _priority: Priority) -> Operation<()> {
        ready(Ok(())).boxed_local()
    }
    fn hand_over(&self, _priority: Priority) -> Operation<()> {
        ready(Ok(())).boxed_local()
    }
    fn give_way(&self, _priority: Priority) -> Option<Operation<()>> {
        None
    }
    fn breathe(&self) -> Option<Operation<()>> {
        None
    }
    fn misbehaves(&self, _site: Site, _odds: Odds) -> bool {
        false
    }
    fn uniform(&self) -> f64 {
        0.0
    }
    fn between(&self, range: Range<i64>) -> i64 {
        range.start
    }
    fn skewed(&self, range: Range<i64>) -> i64 {
        range.start
    }
    fn report(&self, event: Event) {
        let kind = event.kind.to_string_lossy().into_owned();
        self.0.events.borrow_mut().push(kind);
    }
}

fn dated(address: KeyAddress) -> DatedKey {
    DatedKey {
        key: CipherKey {
            address,
            secret: Bytes::from_static(b"secret"),
            check: CheckValue(1),
        },
        validity: Validity::ENDLESS,
    }
}

impl Desk {
    fn answer(&self, wanted: Vec<KeyAddress>) -> Operation<Answer> {
        let domains = wanted.iter().map(|wanted| wanted.domain.0).collect();
        self.0.asked.borrow_mut().push(domains);
        let present = |wanted: &KeyAddress| !self.0.absent.contains(&wanted.domain.0);
        let keys = wanted.into_iter().filter(present).map(dated).collect();
        ready(Ok(Answer::Keys(keys))).boxed_local()
    }

    fn keep(&self, key: &DatedKey) -> i64 {
        let domain = key.key.address.domain.0;
        self.0.kept.borrow_mut().push(domain);
        domain
    }
}

impl KeyDesk for Desk {
    type Key = i64;

    fn presence(&self) -> Presence {
        Presence::Available
    }
    fn proxy(&self) -> Option<UniqueId> {
        self.0.proxy.get()
    }
    fn changed(&self) -> Operation<()> {
        self.0.changed.borrow().promised().boxed_local()
    }
    fn usage(&self) -> String {
        "Test".into()
    }
    fn latest(&self, domain: DomainId) -> Option<i64> {
        self.0.cached.contains(&domain.0).then_some(domain.0)
    }
    fn known(&self, details: Details) -> Option<i64> {
        self.latest(details.domain)
    }
    fn ask_latest(&self, domains: &[DomainId]) -> Operation<Answer> {
        let key = KeyId(7);
        let wanted = domains.iter().map(|domain| KeyAddress {
            domain: *domain,
            key,
        });
        self.answer(wanted.collect())
    }
    fn ask_known(&self, keys: &[KeyAddress]) -> Operation<Answer> {
        self.answer(keys.to_vec())
    }
    fn keep_latest(&self, key: &DatedKey) -> Result<i64, Fault> {
        Ok(self.keep(key))
    }
    fn keep_known(&self, key: &DatedKey, _salt: Salt) -> Result<i64, Fault> {
        Ok(self.keep(key))
    }
    fn withholds(&self, _domain: DomainId) -> bool {
        false
    }
    fn measure(&self, _kind: Kind, _seconds: f64) {}
}

const PROXY: Option<UniqueId> = Some(UniqueId([1, 2]));

fn office(cached: &[i64], absent: &[i64]) -> Rc<Office> {
    Rc::new(Office {
        proxy: Cell::new(PROXY),
        cached: cached.to_vec(),
        absent: absent.to_vec(),
        ..Office::default()
    })
}

fn details(domain: i64, salt: u64) -> Details {
    Details {
        domain: DomainId(domain),
        key: KeyId(7),
        salt: Salt(salt),
    }
}

#[test]
fn cached_keys_are_not_asked_for() {
    let office = office(&[1, 2], &[]);
    let wanted = vec![DomainId(2), DomainId(1)];
    let found = latest_keys(Desk(office.clone()), wanted).now_or_never();
    assert_eq!(found, Some(Ok(vec![2, 1])));
    assert!(office.asked.borrow().is_empty());
}

#[test]
fn only_missing_keys_are_asked_for_and_kept() {
    let office = office(&[2], &[]);
    let wanted = [3, 2, 1].map(DomainId).to_vec();
    let found = latest_keys(Desk(office.clone()), wanted).now_or_never();
    assert_eq!(found, Some(Ok(vec![3, 2, 1])));
    assert_eq!(*office.asked.borrow(), [vec![3, 1]]);
    assert_eq!(*office.kept.borrow(), [3, 1]);
}

#[test]
fn a_key_the_proxy_does_not_know_is_an_error() {
    let office = office(&[], &[4]);
    let wanted = vec![details(3, 1), details(4, 1)];
    let found = known_keys(Desk(office.clone()), wanted).now_or_never();
    let missing = Fault::genuine(ErrorCode::ENCRYPT_KEY_NOT_FOUND);
    assert_eq!(found, Some(Err(missing)));
    assert_eq!(*office.events.borrow(), ["GetEncryptCipherKeysKeyMissing"]);
}

#[test]
fn one_base_key_serves_every_salt() {
    let office = office(&[], &[]);
    let wanted = vec![details(3, 1), details(3, 2)];
    let found = known_keys(Desk(office.clone()), wanted).now_or_never();
    assert_eq!(found, Some(Ok(vec![3, 3])));
    assert_eq!(*office.asked.borrow(), [vec![3]]);
    assert_eq!(*office.kept.borrow(), [3, 3]);
}

#[test]
fn keys_are_asked_for_again_when_a_proxy_appears() {
    let office = office(&[], &[]);
    office.proxy.set(None);
    let mut finding = Box::pin(latest_keys(Desk(office.clone()), vec![DomainId(5)]));
    assert_eq!(finding.as_mut().now_or_never(), None);
    assert!(office.asked.borrow().is_empty());
    office.proxy.set(PROXY);
    office.changed.take().settle(Ok(()));
    assert_eq!(finding.now_or_never(), Some(Ok(vec![5])));
    let expected = [
        "GetLatestEncryptCipherKeysEncryptKeyProxyNotPresent",
        "GetEncryptCipherKeysEncryptKeyProxyChanged",
    ];
    assert_eq!(*office.events.borrow(), expected);
}
