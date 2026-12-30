use std::{convert::Infallible, rc::Rc};

use bytes::Bytes;
use crustacean_balancing::{
    balancer::balance,
    comparison::{Agreement, Ballot, Examination, Side},
    errand::Terms,
    model::Model,
    outage::Outage,
    proxies::ask_any,
    rules::Rules,
    shares::Shares,
    team::{Answer, Appraisal, Delivery, Distance, Freshness, Panel, Team, Trouble},
};
use crustacean_core::error::ErrorCode;
use crustacean_native_network::{service::Interface, station::Native};
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Hosted, Operation},
    shared::Shared,
};
use crustacean_transport::{failure::Endpoint, station::Availability};
use crustacean_wire::interface::common::LocalityData;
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
use futures::{FutureExt, future::select_all};

const SAMPLE_OF_OUTAGES: f64 = 0.01;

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

pub struct Served<T> {
    pub reply: Rc<T>,
    pub by: Rc<Interface>,
}

impl<T> Clone for Served<T> {
    fn clone(&self) -> Self {
        Self {
            reply: self.reply.clone(),
            by: self.by.clone(),
        }
    }
}

pub struct Heard<T>(Result<Served<T>, Fault>);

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
            Ok(served) => {
                let Weight {
                    penalty, refusal, ..
                } = served.reply.weight();
                Appraisal {
                    penalty,
                    trouble: refusal.map(|code| Trouble::Refused(Fault::genuine(code))),
                }
            }
        }
    }

    fn load(&self) -> Option<i64> {
        self.0
            .as_ref()
            .ok()
            .and_then(|served| served.reply.weight().load)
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
    rules: Rules,
}

impl Circle {
    pub fn of(host: &Native, mut members: Vec<Member>, freshness: Freshness, rules: Rules) -> Self {
        members.sort_by_key(|member| member.distance as i32);
        Self {
            host: host.clone(),
            members,
            freshness,
            rules,
        }
    }

    pub fn members(&self) -> &[Member] {
        &self.members
    }

    pub fn is_empty(&self) -> bool {
        self.members.is_empty()
    }

    fn endpoint(&self, member: usize, channel: u32) -> Endpoint {
        self.members[member].interface.channel(channel).endpoint()
    }

    pub fn availability(&self, member: usize, channel: u32) -> Availability {
        let network = self.members[member].interface.network();
        network
            .failures()
            .of_endpoint(self.endpoint(member, channel))
    }

    fn becomes_available(&self, member: usize, channel: u32) -> Operation<()> {
        let network = self.members[member].interface.network();
        let failures = network.failures().clone();
        let returned = failures.until(self.endpoint(member, channel), Availability::Available);
        returned.boxed_local()
    }

    fn describe(&self) -> String {
        let members = self.members.iter();
        let places: Vec<String> = members
            .map(|member| member.interface.place().contact.primary.to_string())
            .collect();
        format!("{} servers: {}", places.len(), places.join(" "))
    }

    pub async fn endure_outage(&self, channel: u32) -> Result<(), Fault> {
        let outage = OUTAGE.with(|outage| *outage);
        let host = &self.host;
        if !outage.is_recent(host.now()) || host.uniform() < SAMPLE_OF_OUTAGES {
            let failed = Event::info(c"AllAlternativesFailed").unnamed();
            host.report(failed.detail(c"Alternatives", self.describe()));
        }
        let members = 0..self.members.len();
        let recoveries = members.map(|member| self.becomes_available(member, channel));
        let recovered = select_all(recoveries).map(|(recovered, _, _)| recovered);
        outage.endure(host, &self.rules, recovered).await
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
        self.circle.endpoint(member, self.channel)
    }

    fn availability(&self, member: usize) -> Availability {
        self.circle.availability(member, self.channel)
    }

    fn becomes_available(&self, member: usize) -> Operation<()> {
        self.circle.becomes_available(member, self.channel)
    }

    fn ask(&self, member: usize) -> Self::Pending {
        let interface = self.member(member).interface.clone();
        let (channel, draft) = (self.channel, self.draft.clone());
        Shared::launch(async move {
            let answer = interface.attempt(channel, |reply| draft(reply)).await;
            Ok(Heard(answer.map(|reply| Served {
                reply: Rc::new(reply),
                by: interface,
            })))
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
        self.circle.describe()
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
            rules: self.circle.rules,
            team: self,
            model,
            delivery: Delivery::AtLeastOnce,
        };
        let heard = balance(terms, OUTAGE.with(|outage| *outage)).await?;
        heard.0.map(|served| served.reply)
    }

    pub async fn shared(
        self,
        shares: Rc<Shares>,
        delivery: Delivery,
    ) -> Result<Served<Q::Reply>, Fault> {
        let rules = self.circle.rules;
        ask_any(self, shares, rules, delivery).await?.0
    }
}

fn entry(locality: &LocalityData, name: &[u8]) -> Option<Bytes> {
    let mut entries = locality.entries.iter();
    let own = entries.find(|entry| entry.key == name);
    own.and_then(|entry| entry.value.clone())
}

pub fn datacenter(locality: &LocalityData) -> Option<Bytes> {
    entry(locality, b"dcid")
}

pub fn zone(locality: &LocalityData) -> Option<Bytes> {
    entry(locality, b"zoneid")
}
