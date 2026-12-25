mod bench;

use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    future::poll_fn,
    rc::Rc,
};

use bench::Clock;
use crustacean_encryption::{
    fault::KEY_NOT_FOUND,
    inquiry::{Inquiry, KmsRequest, Reply, WantedKey},
    key::{CheckValue, DomainId, Grant, KeyId},
    metadata::Metadata,
    simulated::{Locations, Pace, SimulatedKms, Vault, VaultKey},
};
use crustacean_runtime::{
    fault::Fault,
    host::Operation,
    promise::{Promise, Promised},
};
use futures::{
    FutureExt, StreamExt,
    channel::mpsc::{UnboundedReceiver, UnboundedSender, unbounded},
};

const KEYS: u64 = 64;
const LIFETIME: i64 = 600;

fn stored(key: u64) -> VaultKey {
    VaultKey {
        id: KeyId(key),
        secret: key.to_string().into(),
        check: CheckValue(key as u32),
    }
}

fn assigned(domain: DomainId) -> u64 {
    1 + domain.0.unsigned_abs() % KEYS
}

#[derive(Clone)]
struct Shelf {
    inbox: Rc<RefCell<UnboundedReceiver<KmsRequest>>>,
    invented: Rc<Cell<u32>>,
}

impl Vault for Shelf {
    fn next_request(&self) -> Operation<KmsRequest> {
        let inbox = self.inbox.clone();
        poll_fn(move |context| inbox.borrow_mut().poll_next_unpin(context))
            .map(|request| request.ok_or(Fault::CANCELLED))
            .boxed_local()
    }

    fn key(&self, key: KeyId) -> Option<VaultKey> {
        (1..=KEYS).contains(&key.0).then(|| stored(key.0))
    }

    fn key_of(&self, domain: DomainId) -> Option<VaultKey> {
        Some(stored(assigned(domain)))
    }

    fn invent_metadata(&self, domain: DomainId) -> Metadata {
        self.invented.set(self.invented.get() + 1);
        Metadata {
            domain,
            base: Some(format!("base {}", domain.0).into()),
            partitions: Vec::new(),
            refresh_at: 10.0,
            expire_at: 20.0,
        }
    }

    fn pace(&self) -> Pace {
        Pace::Normal
    }
}

struct Office {
    clock: Clock,
    shelf: Shelf,
    clients: UnboundedSender<KmsRequest>,
    locations: Locations,
    _serving: Promised<()>,
}

impl Office {
    fn open(locations: Locations) -> Self {
        let (clients, inbox) = unbounded();
        let clock = Clock::default();
        let shelf = Shelf {
            inbox: Rc::new(RefCell::new(inbox)),
            invented: Rc::default(),
        };
        let kms = SimulatedKms::new(clock.clone(), shelf.clone(), locations.clone(), LIFETIME);
        Self {
            _serving: Promised::launch(&clock, kms.serve()),
            clock,
            shelf,
            clients,
            locations,
        }
    }

    fn ask<T, R: Clone + 'static>(
        &self,
        kind: impl FnOnce(Inquiry<T, R>) -> KmsRequest,
        wanted: Vec<T>,
    ) -> Result<R, Fault> {
        let promise = Promise::default();
        let promised = promise.promised();
        let reply = Reply::through(move |outcome| promise.settle(outcome));
        self.clients
            .unbounded_send(kind(Inquiry {
                wanted,
                trace: None,
                reply,
            }))
            .unwrap_or_default();
        assert_eq!(promised.outcome().map(|_| ()), None);
        self.clock.advance(1.5);
        promised.outcome().expect("answered within the delay")
    }
}

fn keys(grants: &[Grant]) -> BTreeMap<DomainId, KeyId> {
    grants
        .iter()
        .map(|grant| (grant.key.address.domain, grant.key.address.key))
        .collect()
}

#[test]
fn every_domain_has_a_key_that_can_be_looked_up_by_id() {
    let office = Office::open(Locations::default());
    let domains: Vec<DomainId> = (-4..200).map(DomainId).collect();
    let latest = office.ask(KmsRequest::LatestKeys, domains.clone());
    let latest = latest.expect("known domains");
    assert_eq!(latest.len(), domains.len());
    let wanted = latest
        .iter()
        .map(|grant| WantedKey {
            domain: Some(grant.key.address.domain),
            key: grant.key.address.key,
        })
        .collect();
    let known = office.ask(KmsRequest::KnownKeys, wanted);
    assert_eq!(keys(&known.expect("known keys")), keys(&latest));
    let terms = [latest[0].refresh_after, latest[0].expire_after];
    assert_eq!(terms, [Some(LIFETIME), Some(2 * LIFETIME)]);
}

#[test]
fn unknown_keys_and_domains_are_refused() {
    let office = Office::open(Locations::default());
    let wanted = [1, KEYS + 1].map(|key| WantedKey {
        domain: Some(DomainId(1)),
        key: KeyId(key),
    });
    let refused = office.ask(KmsRequest::KnownKeys, wanted.to_vec());
    assert_eq!(refused, Err(KEY_NOT_FOUND));
    let refused = office.ask(KmsRequest::LatestKeys, vec![DomainId(1), DomainId(-5)]);
    assert_eq!(refused, Err(KEY_NOT_FOUND));
}

#[test]
fn storage_locations_survive_a_restart_while_their_terms_move() {
    let first = Office::open(Locations::default());
    let ask = |office: &Office| {
        let found = office.ask(KmsRequest::Metadata, vec![DomainId(5)]);
        found.expect("described").swap_remove(0)
    };
    let original = ask(&first);
    let second = Office::open(first.locations.clone());
    assert_eq!(ask(&second), original);
    second.clock.advance(30.0);
    let moved = ask(&second);
    assert_eq!(
        (&moved.base, moved.domain),
        (&original.base, original.domain)
    );
    assert!(moved.refresh_at > 30.0 && moved.expire_at > moved.refresh_at);
    let invented = [&first, &second].map(|office| office.shelf.invented.get());
    assert_eq!(invented, [1, 0]);
}
