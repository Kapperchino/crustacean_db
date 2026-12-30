use std::rc::Rc;

use crustacean_backup::{
    restore::{
        batch_requests::{Circular, RequestKnobs, Requests},
        role::Novelty,
    },
    uid::Uid as OfficialId,
};
use crustacean_native_network::station::NativeNetwork;
use crustacean_runtime::host::Operation;
use crustacean_wire::{
    address::RequestStream,
    domain::Flag,
    interface::restore::RestoreCommonReply,
    reply::{ReplyPromise, Request},
};
use futures::{FutureExt, TryFutureExt};

use crate::{insistence::insist, voice::Voice};

use super::surroundings::unique;

pub struct Errand<Q: Request> {
    pub to: OfficialId,
    pub door: RequestStream,
    pub request: Rc<dyn Fn(ReplyPromise<Q::Reply>) -> Q>,
}

pub struct Errands<Q: Request, T> {
    pub network: NativeNetwork,
    pub name: &'static str,
    pub errands: Vec<Errand<Q>>,
    pub answer: fn(&Q::Reply) -> T,
}

pub fn novelty(reply: &RestoreCommonReply) -> Novelty {
    match reply.is_duplicated {
        Flag::On => Novelty::Repeated,
        Flag::Off => Novelty::New,
    }
}

impl<Q, T> Requests for Errands<Q, T>
where
    Q: Request + 'static,
    Q::Reply: Clone + 'static,
    T: Clone + 'static,
{
    type Answer = T;

    fn count(&self) -> usize {
        self.errands.len()
    }

    fn recipient(&self, index: usize) -> OfficialId {
        self.errands[index].to
    }

    fn describe(&self, index: usize) -> String {
        format!("{} to {}", self.name, self.errands[index].to)
    }

    fn send(&self, index: usize) -> Operation<T> {
        let Errand { door, request, .. } = &self.errands[index];
        let (request, answer) = (request.clone(), self.answer);
        let network = self.network.clone();
        let place = network.station().place(door);
        insist(network, place, move |reply| request(reply))
            .map_ok(move |reply| answer(&reply))
            .boxed_local()
    }

    fn renew(&self) {}

    fn unique_id(&self) -> OfficialId {
        unique()
    }
}

impl<Q, T> Errands<Q, T>
where
    Q: Request + 'static,
    Q::Reply: Clone + 'static,
    T: Clone + 'static,
{
    fn circular(self, host: &Voice, knobs: RequestKnobs) -> Circular<'_, Voice, Self> {
        Circular {
            host,
            knobs,
            requests: self,
        }
    }

    pub fn answers(self, host: &Voice, knobs: RequestKnobs) -> Operation<Vec<T>> {
        let host = host.clone();
        async move { self.circular(&host, knobs).answers().await }.boxed_local()
    }

    pub fn deliver(self, host: &Voice, knobs: RequestKnobs) -> Operation<()> {
        let host = host.clone();
        async move { self.circular(&host, knobs).deliver().await }.boxed_local()
    }
}
