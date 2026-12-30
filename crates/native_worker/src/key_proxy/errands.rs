use std::rc::Rc;

use crustacean_encryption::{
    inquiry::{Inquiry, KmsRequest, Reply, UniqueId, WantedKey},
    key::{DomainId, Grant, KeyAddress},
    metadata::Metadata,
};
use crustacean_runtime::{conveyor::Conveyor, host::Operation, promise::Promise};
use crustacean_wire::uid::Uid;
use futures::FutureExt;

#[derive(Clone)]
pub struct Errands {
    pub id: Uid,
    waiting: Rc<Conveyor<KmsRequest>>,
}

impl Default for Errands {
    fn default() -> Self {
        Self {
            id: Uid::random(),
            waiting: Rc::default(),
        }
    }
}

impl Errands {
    fn send<T, R: Clone + 'static>(
        &self,
        wanted: Vec<T>,
        trace: Option<UniqueId>,
        wrap: impl FnOnce(Inquiry<T, R>) -> KmsRequest,
    ) -> Operation<R> {
        let promise = Promise::default();
        let answered = promise.promised();
        let reply = Reply::through(move |outcome| promise.settle(outcome));
        self.waiting.put(wrap(Inquiry {
            wanted,
            trace,
            reply,
        }));
        answered.boxed_local()
    }

    pub fn known_keys(
        &self,
        wanted: &[KeyAddress],
        trace: Option<UniqueId>,
    ) -> Operation<Vec<Grant>> {
        let wanted = wanted.iter().map(|address| WantedKey {
            domain: Some(address.domain),
            key: address.key,
        });
        self.send(wanted.collect(), trace, KmsRequest::KnownKeys)
    }

    pub fn latest_keys(
        &self,
        wanted: &[DomainId],
        trace: Option<UniqueId>,
    ) -> Operation<Vec<Grant>> {
        self.send(wanted.to_vec(), trace, KmsRequest::LatestKeys)
    }

    pub fn metadata(
        &self,
        wanted: &[DomainId],
        trace: Option<UniqueId>,
    ) -> Operation<Vec<Metadata>> {
        self.send(wanted.to_vec(), trace, KmsRequest::Metadata)
    }

    pub fn next(&self) -> Operation<KmsRequest> {
        let waiting = self.waiting.clone();
        async move { waiting.next().await }.boxed_local()
    }
}
