use std::rc::Rc;

use bytes::Bytes;
use crustacean_core::key::KeyRange;
use crustacean_runtime::{fault::Fault, shared::Shared};
use crustacean_wire::interface::{
    common::{NO_TENANT, TenantInfo},
    proxy::{TenantIdReply, TenantIdRequest},
};

use crate::{
    circle::Weighed,
    database::NativeDatabase,
    errands::{Counter, ask_proxy},
    message::LATEST,
    proxies::commit,
};

const EVERY_KEY: &[u8] = b"\xff\xff";

impl Weighed for TenantIdReply {}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Domain {
    #[default]
    Cluster,
    Tenant(i64),
}

impl Domain {
    pub fn id(self) -> i64 {
        match self {
            Self::Cluster => NO_TENANT,
            Self::Tenant(id) => id,
        }
    }

    pub fn info(self) -> TenantInfo {
        TenantInfo {
            id: self.id(),
            token: None,
        }
    }

    pub fn prefix(self) -> Bytes {
        match self {
            Self::Cluster => Bytes::new(),
            Self::Tenant(id) => Bytes::copy_from_slice(&id.to_be_bytes()),
        }
    }

    pub fn key(self, key: &Bytes) -> Bytes {
        match self {
            Self::Cluster => key.clone(),
            Self::Tenant(id) => [&id.to_be_bytes()[..], key].concat().into(),
        }
    }

    pub fn range(self, range: &KeyRange) -> Result<KeyRange, Fault> {
        let (begin, end) = (self.key(range.begin()), self.key(range.end()));
        KeyRange::new(begin, end).map_err(Fault::genuine)
    }

    pub fn first_within(self, key: Bytes) -> Bytes {
        self.bare(key, b"")
    }

    pub fn end_within(self, key: Bytes) -> Bytes {
        self.bare(key, EVERY_KEY)
    }

    fn bare(self, key: Bytes, outside: &'static [u8]) -> Bytes {
        match self {
            Self::Cluster => key,
            Self::Tenant(id) => {
                let prefix = id.to_be_bytes();
                match key.starts_with(&prefix) {
                    true => key.slice(prefix.len()..),
                    false => Bytes::from_static(outside),
                }
            }
        }
    }
}

struct Registration {
    database: NativeDatabase,
    name: Bytes,
    id: Shared<i64>,
}

#[derive(Clone)]
pub struct NativeTenant(Rc<Registration>);

async fn look_up(database: NativeDatabase, name: Bytes) -> Result<i64, Fault> {
    let request = move |reply| TenantIdRequest {
        reply,
        name: name.clone(),
        minimum_tenant_version: LATEST,
    };
    let asked = ask_proxy(&database, Counter::Commits, commit::TENANT_ID, request);
    asked.await.map(|reply| reply.id)
}

impl NativeTenant {
    pub fn open(database: &NativeDatabase, name: Bytes) -> Self {
        let id = Shared::launch(look_up(database.clone(), name.clone()));
        Self(Rc::new(Registration {
            database: database.clone(),
            name,
            id,
        }))
    }

    pub fn database(&self) -> &NativeDatabase {
        &self.0.database
    }

    pub fn name(&self) -> &Bytes {
        &self.0.name
    }

    pub async fn id(&self) -> Result<i64, Fault> {
        self.0.id.promised().await
    }

    pub async fn domain(&self) -> Result<Domain, Fault> {
        self.id().await.map(Domain::Tenant)
    }
}

pub async fn domain_of(tenant: Option<&NativeTenant>) -> Result<Domain, Fault> {
    match tenant {
        Some(tenant) => tenant.domain().await,
        None => Ok(Domain::Cluster),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keys_move_into_a_tenant_and_back() {
        let domain = Domain::Tenant(258);
        let inside = domain.key(&"a".into());
        assert_eq!(&inside[..], b"\0\0\0\0\0\0\x01\x02a");
        assert_eq!(&domain.first_within(inside.clone())[..], b"a");
        assert_eq!(&domain.end_within(inside)[..], b"a");
        assert_eq!(&domain.first_within("before".into())[..], b"");
        assert_eq!(&domain.end_within("\u{ff}".into())[..], EVERY_KEY);
        assert_eq!(&Domain::Cluster.end_within("k".into())[..], b"k");
    }
}
