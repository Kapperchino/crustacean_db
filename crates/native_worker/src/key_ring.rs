use std::{cell::RefCell, rc::Rc};

use crustacean_cipher::fetching::Presence;
use crustacean_encryption::key::DomainId;
pub use crustacean_native_database::ciphers::{CipherOf, KeyCache, OpenedRing, Usage, domain_of};
use crustacean_native_database::ciphers::{Keeper, Ring};
use crustacean_native_network::station::NativeNetwork;
use crustacean_runtime::host::Operation;
use crustacean_storage::vault::{Envelope, Vault as RecordVault};
use crustacean_wire::interface::{
    coordination::EncryptKeyProxyInterface, settings::EncryptionKind,
};
use futures::FutureExt;

use crate::household::Household;

pub fn mode_name(kind: EncryptionKind) -> &'static str {
    match kind {
        EncryptionKind::Disabled => "disabled",
        EncryptionKind::DomainAware => "domain_aware",
        EncryptionKind::ClusterAware => "cluster_aware",
    }
}

#[derive(Clone)]
pub struct HouseholdKeys(Rc<Household>);

pub type KeyRing = Ring<HouseholdKeys>;

pub fn ring(household: &Rc<Household>, usage: Usage) -> KeyRing {
    Ring::new(HouseholdKeys(household.clone()), usage)
}

impl Keeper for HouseholdKeys {
    fn network(&self) -> &NativeNetwork {
        &self.0.network
    }

    fn proxy(&self) -> Option<EncryptKeyProxyInterface> {
        let news = self.0.news.get()?;
        news.0.client.encrypt_key_proxy.clone()
    }

    fn presence(&self) -> Presence {
        match self.0.news.get() {
            Some(_) => Presence::Available,
            None => Presence::Unavailable,
        }
    }

    fn changed(&self) -> Operation<()> {
        self.0.news.next_change().boxed_local()
    }

    fn cache(&self) -> &KeyCache {
        &self.0.key_cache
    }
}

pub struct SystemVault {
    ring: KeyRing,
    current: Rc<RefCell<Option<CipherOf>>>,
}

impl SystemVault {
    pub fn new(household: &Rc<Household>) -> Self {
        Self {
            ring: ring(household, Usage::StateStore),
            current: Rc::default(),
        }
    }
}

impl RecordVault for SystemVault {
    fn refresh(&self) -> Operation<()> {
        let (ring, current) = (self.ring.clone(), self.current.clone());
        async move {
            let latest = ring.latest(&[DomainId::SYSTEM]).await?.pop();
            current.replace(latest);
            Ok(())
        }
        .boxed_local()
    }

    fn seal(&self, plain: &[u8]) -> Envelope {
        let current = self.current.borrow();
        let cipher = current.as_ref();
        let cipher = cipher.expect("a vault is refreshed before it seals");
        let sealed = cipher.seal(plain).expect("a fresh stream seals once");
        Envelope {
            header: sealed.header,
            contents: sealed.contents,
        }
    }

    fn open(&self, header: &[u8], contents: &[u8]) -> Operation<Vec<u8>> {
        let ring = self.ring.clone();
        let (header, contents) = (header.to_vec(), contents.to_vec());
        async move { ring.opened(&header, &contents).await }.boxed_local()
    }
}
