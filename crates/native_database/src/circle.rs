use std::{convert::Infallible, rc::Rc};

use bytes::Bytes;
use crustacean_balancing::{
    balancer::balance,
    comparison::{Agreement, Ballot, Examination, Side},
    errand::Terms,
    model::Model,
    outage::Outage,
    proxies::ask_any,
    shares::Shares,
    team::{Answer, Appraisal, Delivery, Distance, Freshness, Panel, Team, Trouble},
};
use crustacean_core::error::ErrorCode;
use crustacean_native_network::{service::Interface, station::Native};
use crustacean_runtime::{
    fault::Fault,
    host::{Hosted, Operation},
    shared::Shared,
};
use crustacean_transport::{failure::Endpoint, station::Availability};
use crustacean_wire::{
    interface::{
        proxy::{
            CommitId, GetReadVersionReply, GlobalConfigReply, HealthMetricsReply, KeyLocationsReply,
        },
        storage::{
            GetKeyReply, GetKeyValuesReply, GetMappedKeyValuesReply, GetValueReply, WatchValueReply,
        },
    },
    reply::{ReplyPromise, Request},
};
use futures::FutureExt;

use crate::knobs::BALANCING;

pub type QueueModel = Model<Native, Infallible>;

thread_local! {
    static OUTAGE: &'static Outage = Box::leak(Box::default());
}

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Weight {
    pub penalty: Option<f64>,
    pub refusal: Option<ErrorCode>,
    pub load: Option<i64>,
}

pub trait Weighed {
    fn weight(&self) -> Weight {
        Weight::default()
    }
}

macro_rules! penalized {
    ($($reply:ty)*) => {
        $(impl Weighed for $reply {
            fn weight(&self) -> Weight {
                Weight {
                    penalty: Some(self.penalty),
                    refusal: self.error,
                    load: None,
                }
            }
        })*
    };
}

penalized!(GetValueReply GetKeyReply GetKeyValuesReply GetMappedKeyValuesReply);

impl Weighed for GetReadVersionReply {
    fn weight(&self) -> Weight {
        Weight {
            load: Some(self.process_busy_time.into()),
            ..Weight::default()
        }
    }
}

impl Weighed for WatchValueReply {}
impl Weighed for KeyLocationsReply {}
impl Weighed for CommitId {}
impl Weighed for HealthMetricsReply {}
impl Weighed for GlobalConfigReply {}

pub struct Heard<T>(Result<Rc<T>, Fault>);

impl<T> Clone for Heard<T> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<T: Weighed + 'static> Answer for Heard<T> {
    fn appraisal(&self) -> Appraisal {
        match &self.0 {
            Err(fault) => Appraisal {
                penalty: None,
                trouble: Some(Trouble::Lost(*fault)),
            },
            Ok(reply) => {
                let Weight {
                    penalty, refusal, ..
                } = reply.weight();
                Appraisal {
                    penalty,
                    trouble: refusal.map(|code| Trouble::Refused(Fault::genuine(code))),
                }
            }
        }
    }

    fn load(&self) -> Option<i64> {
        self.0.as_ref().ok().and_then(|reply| reply.weight().load)
    }
}

pub struct Member {
    pub interface: Rc<Interface>,
    pub distance: Distance,
}

pub struct Circle {
    host: Native,
    members: Vec<Member>,
    freshness: Freshness,
}

impl Circle {
    pub fn of(host: &Native, mut members: Vec<Member>, freshness: Freshness) -> Self {
        members.sort_by_key(|member| member.distance as i32);
        Self {
            host: host.clone(),
            members,
            freshness,
        }
    }

    pub fn members(&self) -> &[Member] {
        &self.members
    }

    pub fn is_empty(&self) -> bool {
        self.members.is_empty()
    }

    fn nearby(&self) -> usize {
        let nearest = self.members.first().map(|member| member.distance);
        let is_nearest = |member: &&Member| Some(member.distance) == nearest;
        self.members.iter().filter(is_nearest).count()
    }
}

pub type Draft<Q> = Rc<dyn Fn(ReplyPromise<<Q as Request>::Reply>) -> Q>;

pub struct Council<Q: Request> {
    circle: Rc<Circle>,
    channel: u32,
    draft: Draft<Q>,
}

impl<Q: Request> Clone for Council<Q> {
    fn clone(&self) -> Self {
        Self {
            circle: self.circle.clone(),
            channel: self.channel,
            draft: self.draft.clone(),
        }
    }
}

impl<Q: Request> Council<Q> {
    pub fn new(
        circle: Rc<Circle>,
        channel: u32,
        draft: impl Fn(ReplyPromise<Q::Reply>) -> Q + 'static,
    ) -> Self {
        Self {
            circle,
            channel,
            draft: Rc::new(draft),
        }
    }

    fn member(&self, member: usize) -> &Member {
        &self.circle.members[member]
    }
}

impl<Q: Request + 'static> Hosted for Council<Q> {
    type Host = Native;

    fn host(&self) -> &Native {
        &self.circle.host
    }
}

impl<Q> Panel for Council<Q>
where
    Q: Request + 'static,
    Q::Reply: Weighed + Clone + 'static,
{
    type Pending = Shared<Heard<Q::Reply>>;
    type Answer = Heard<Q::Reply>;

    fn len(&self) -> usize {
        self.circle.members.len()
    }

    fn endpoint(&self, member: usize) -> Endpoint {
        let interface = &self.member(member).interface;
        interface.channel(self.channel).endpoint()
    }

    fn availability(&self, member: usize) -> Availability {
        let network = self.member(member).interface.network();
        network.failures().of_endpoint(self.endpoint(member))
    }

    fn becomes_available(&self, member: usize) -> Operation<()> {
        let failures = self.member(member).interface.network().failures().clone();
        let returned = failures.until(self.endpoint(member), Availability::Available);
        returned.boxed_local()
    }

    fn ask(&self, member: usize) -> Self::Pending {
        let interface = self.member(member).interface.clone();
        let (channel, draft) = (self.channel, self.draft.clone());
        Shared::launch(async move {
            let answer = interface.attempt(channel, |reply| draft(reply)).await;
            Ok(Heard(answer.map(Rc::new)))
        })
    }

    fn answer(&self, pending: &Self::Pending) -> Operation<Self::Answer> {
        let pending = pending.clone();
        async move { pending.promised().await }.boxed_local()
    }

    fn renew(&self) {}
}

impl<Q> Team for Council<Q>
where
    Q: Request + 'static,
    Q::Reply: Weighed + Clone + 'static,
{
    type Twin = Infallible;
    type Examination = Unexamined<Q::Reply>;

    fn nearby(&self) -> usize {
        self.circle.nearby()
    }

    fn distance(&self, member: usize) -> Distance {
        self.member(member).distance
    }

    fn freshness(&self) -> Freshness {
        self.circle.freshness
    }

    fn describe(&self) -> String {
        let members = self.circle.members.iter();
        let places: Vec<String> = members
            .map(|member| member.interface.place().contact.primary.to_string())
            .collect();
        format!("{} servers: {}", places.len(), places.join(" "))
    }

    fn examine(&self, twin: &Infallible, _: &Self::Pending, _: u64) -> Self::Examination {
        match *twin {}
    }
}

pub struct Unexamined<T> {
    twin: Infallible,
    reply: std::marker::PhantomData<fn() -> T>,
}

impl<T> Clone for Unexamined<T> {
    fn clone(&self) -> Self {
        match self.twin {}
    }
}

impl<T: 'static> Hosted for Unexamined<T> {
    type Host = Native;

    fn host(&self) -> &Native {
        match self.twin {}
    }
}

impl<T: Weighed + 'static> Examination for Unexamined<T> {
    type Answer = Heard<T>;

    fn hear(&self, _: Side) -> Operation<Self::Answer> {
        match self.twin {}
    }

    fn twin_id(&self) -> String {
        match self.twin {}
    }

    fn count_request(&self) {}

    fn count_timeout(&self) {}

    fn blame(&self, _: Side, _: Fault) {}

    fn record_latency(&self, _: f64, _: f64) {}

    fn compare(&self, _: &Self::Answer, _: &Self::Answer) -> Agreement {
        match self.twin {}
    }

    fn team_size(&self) -> usize {
        match self.twin {}
    }

    fn ask_others(&self) -> Vec<Operation<Self::Answer>> {
        match self.twin {}
    }

    fn note_mismatch(&self) {}

    fn note_ballot(&self, _: Ballot) {}

    fn report_mismatch(&self, _: &Self::Answer, _: &Self::Answer) {}
}

impl<Q> Council<Q>
where
    Q: Request + 'static,
    Q::Reply: Weighed + Clone + 'static,
{
    pub async fn balanced(self, model: Option<QueueModel>) -> Result<Rc<Q::Reply>, Fault> {
        let terms = Terms {
            team: self,
            model,
            rules: BALANCING,
            delivery: Delivery::AtLeastOnce,
        };
        balance(terms, OUTAGE.with(|outage| *outage)).await?.0
    }

    pub async fn shared(
        self,
        shares: Rc<Shares>,
        delivery: Delivery,
    ) -> Result<Rc<Q::Reply>, Fault> {
        ask_any(self, shares, BALANCING, delivery).await?.0
    }
}

pub fn datacenter(locality: &crustacean_wire::interface::common::LocalityData) -> Option<Bytes> {
    let mut entries = locality.entries.iter();
    let own = entries.find(|entry| entry.key == b"dcid"[..]);
    own.and_then(|entry| entry.value.clone())
}
