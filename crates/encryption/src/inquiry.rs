use std::fmt;

use crustacean_core::number::General;
use crustacean_runtime::{event::Value, fault::Fault};

use crate::{
    key::{DatedKey, DomainId, Grant, KeyAddress, KeyId},
    metadata::Metadata,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct UniqueId(pub [u64; 2]);

impl fmt::Display for UniqueId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self([first, second]) = self;
        write!(formatter, "{first:016x}{second:016x}")
    }
}

impl From<UniqueId> for Value {
    fn from(UniqueId([first, _]): UniqueId) -> Self {
        Self::from(format!("{first:016x}"))
    }
}

pub struct Reply<T>(Box<dyn FnOnce(Result<T, Fault>)>);

impl<T> Reply<T> {
    pub fn through(channel: impl FnOnce(Result<T, Fault>) + 'static) -> Self {
        Self(Box::new(channel))
    }

    pub fn send(self, outcome: Result<T, Fault>) {
        (self.0)(outcome);
    }
}

pub struct Inquiry<T, R> {
    pub wanted: Vec<T>,
    pub trace: Option<UniqueId>,
    pub reply: Reply<R>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeyRing {
    pub keys: Vec<DatedKey>,
    pub hits: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reach {
    Connected,
    Unreachable,
}

impl From<Reach> for i32 {
    fn from(reach: Reach) -> Self {
        match reach {
            Reach::Connected => 1,
            Reach::Unreachable => 0,
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Health {
    pub kms: Reach,
    pub proxy: Reach,
    pub updated: f64,
}

impl fmt::Display for Health {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let [kms, proxy] = [self.kms, self.proxy].map(i32::from);
        let updated = General::brief(self.updated);
        write!(
            formatter,
            "CanConnectToKms({kms}), CanConnectToEKP({proxy}), LastUpdatedTS({updated})"
        )
    }
}

pub struct Halt {
    pub requester: UniqueId,
    pub reply: Reply<()>,
}

pub enum ProxyRequest {
    KnownKeys(Inquiry<KeyAddress, KeyRing>),
    LatestKeys(Inquiry<DomainId, KeyRing>),
    Metadata(Inquiry<DomainId, Vec<Metadata>>),
    Halt(Halt),
    Health(Reply<Health>),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WantedKey {
    pub domain: Option<DomainId>,
    pub key: KeyId,
}

pub enum KmsRequest {
    KnownKeys(Inquiry<WantedKey, Vec<Grant>>),
    LatestKeys(Inquiry<DomainId, Vec<Grant>>),
    Metadata(Inquiry<DomainId, Vec<Metadata>>),
}
