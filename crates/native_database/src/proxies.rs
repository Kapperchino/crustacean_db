use std::rc::Rc;

use crustacean_balancing::{
    rules::Rules,
    shares::{Basis, Shares},
    team::{Delivery, Distance, Freshness},
};
use crustacean_native_client::succession::Acquaintance;
use crustacean_native_network::{
    service::{Interface, Place},
    station::NativeNetwork,
};
use crustacean_runtime::{fault::Fault, host::Host};
use crustacean_wire::{
    address::RequestStream,
    domain::Flag,
    interface::coordination::ClientDbInfo,
    reply::{ReplyPromise, Request},
};

use crate::{
    circle::{Circle, Council, Member, Served, Weighed},
    tuning::Tuning,
};

pub mod commit {
    pub const COMMIT: u32 = 0;
    pub const LOCATIONS: u32 = 2;
    pub const HEALTH: u32 = 6;
    pub const SNAPSHOT: u32 = 7;
    pub const EXCLUSION: u32 = 8;
    pub const SHARD_METRICS: u32 = 9;
    pub const EXPIRE_ID: u32 = 10;
    pub const TENANT_ID: u32 = 11;
    pub const GRANULES: u32 = 12;
}

pub mod grv {
    pub const READ_VERSION: u32 = 0;
    pub const HEALTH: u32 = 2;
    pub const GLOBAL_CONFIG: u32 = 3;
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Generation {
    #[default]
    Regular,
    Provisional,
}

pub struct Bench {
    circle: Rc<Circle>,
    shares: Rc<Shares>,
}

impl Bench {
    fn seated(
        network: &NativeNetwork,
        channels: &[RequestStream],
        basis: Basis,
        most: usize,
        rules: Rules,
    ) -> Self {
        let host = network.station();
        let known: [Place; 0] = [];
        let places: Vec<Place> = channels.iter().map(|it| host.place(it)).collect();
        let places = match Acquaintance::with(&places, &known, most) {
            Acquaintance::Everyone => places,
            Acquaintance::Same | Acquaintance::Renewed => drawn(host, places, most),
        };
        let members: Vec<Member> = places
            .into_iter()
            .map(|place| Member {
                interface: Rc::new(Interface::at(network, place)),
                distance: Distance::Distant,
            })
            .collect();
        let shares = Shares::new(host.clone(), rules, basis, members.len());
        Self {
            circle: Rc::new(Circle::of(host, members, Freshness::AlwaysFresh, rules)),
            shares: Rc::new(shares),
        }
    }

    pub fn circle(&self) -> &Rc<Circle> {
        &self.circle
    }

    pub async fn ask<Q>(
        &self,
        channel: u32,
        delivery: Delivery,
        draft: impl Fn(ReplyPromise<Q::Reply>) -> Q + 'static,
    ) -> Result<Rc<Q::Reply>, Fault>
    where
        Q: Request + 'static,
        Q::Reply: Weighed + Clone + 'static,
    {
        let council = Council::new(self.circle.clone(), channel, draft);
        let served = council.shared(self.shares.clone(), delivery).await?;
        Ok(served.reply)
    }

    pub async fn ask_someone<Q>(
        &self,
        channel: u32,
        delivery: Delivery,
        draft: impl Fn(ReplyPromise<Q::Reply>) -> Q + 'static,
    ) -> Result<Served<Q::Reply>, Fault>
    where
        Q: Request + 'static,
        Q::Reply: Weighed + Clone + 'static,
    {
        let council = Council::new(self.circle.clone(), channel, draft);
        council.shared(self.shares.clone(), delivery).await
    }
}

fn drawn(host: &impl Host, mut places: Vec<Place>, most: usize) -> Vec<Place> {
    (0..most).for_each(|seat| {
        let chosen = host.between(seat as i64..places.len() as i64) as usize;
        places.swap(seat, chosen);
    });
    places.truncate(most);
    places
}

pub struct Proxies {
    pub commit: Bench,
    pub grv: Bench,
    pub first_commit: Option<Rc<Interface>>,
    pub generation: Generation,
}

impl Proxies {
    pub fn of(network: &NativeNetwork, info: Option<&ClientDbInfo>, tuning: &Tuning) -> Self {
        let rules = tuning.balancing;
        let commit = info.map_or(&[][..], |info| &info.commit_proxies);
        let grv = info.map_or(&[][..], |info| &info.grv_proxies);
        let is_provisional = commit.iter().any(|proxy| proxy.provisional == Flag::On)
            || grv.iter().any(|proxy| proxy.provisional == Flag::On);
        let commits: Vec<RequestStream> = commit.iter().map(|proxy| proxy.commit.clone()).collect();
        let grvs: Vec<RequestStream> = grv
            .iter()
            .map(|proxy| proxy.get_read_version.clone())
            .collect();
        let first = commits.first().map(|it| network.station().place(it));
        Self {
            first_commit: first.map(|place| Rc::new(Interface::at(network, place))),
            commit: Bench::seated(
                network,
                &commits,
                Basis::Processor,
                tuning.most_commit_proxies,
                rules,
            ),
            grv: Bench::seated(
                network,
                &grvs,
                Basis::Requests,
                tuning.most_version_proxies,
                rules,
            ),
            generation: match is_provisional {
                true => Generation::Provisional,
                false => Generation::Regular,
            },
        }
    }

    pub fn serve(&self, wanted: Generation) -> bool {
        self.generation == Generation::Regular || wanted == Generation::Provisional
    }
}

pub fn is_same_generation(first: Option<&ClientDbInfo>, second: Option<&ClientDbInfo>) -> bool {
    let commit = |info: &ClientDbInfo| {
        let proxies = info.commit_proxies.iter();
        proxies
            .map(|proxy| proxy.commit.clone())
            .collect::<Vec<_>>()
    };
    let grv = |info: &ClientDbInfo| {
        let proxies = info.grv_proxies.iter();
        proxies
            .map(|proxy| proxy.get_read_version.clone())
            .collect::<Vec<_>>()
    };
    first.map(commit).unwrap_or_default() == second.map(commit).unwrap_or_default()
        && first.map(grv).unwrap_or_default() == second.map(grv).unwrap_or_default()
}
