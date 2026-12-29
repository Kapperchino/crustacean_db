use std::collections::BTreeMap;

use bytes::Bytes;
use crustacean_core::{
    tag::{Locality, Tag},
    version::Version,
};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    last_first::gathered,
    priority::Priority,
};
use futures::future::{pending, try_join4};

use crate::{office::Reply, refusal::Refusal};

pub type DataCenter = Option<Bytes>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Plan {
    Absent,
    Malformed,
    Usable,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Past {
    Nothing,
    Logs,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Charter {
    NeverCreated,
    Missing,
    Invalid,
    Granted,
}

impl Charter {
    pub fn new(plan: Plan, past: Past) -> Self {
        match (plan, past) {
            (Plan::Usable, _) => Self::Granted,
            (Plan::Malformed, _) => Self::Invalid,
            (Plan::Absent, Past::Nothing) => Self::NeverCreated,
            (Plan::Absent, Past::Logs) => Self::Missing,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Crew {
    CommitProxies,
    GrvProxies,
    Resolvers,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reach {
    OneRegion,
    ManyRegions,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Region {
    Primary,
    Remote,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Acquaintance {
    Unknown,
    Known,
}

#[derive(Clone, Copy, Debug)]
pub struct LogPlan {
    pub logs: i32,
    pub desired_routers: i32,
}

impl LogPlan {
    pub fn routers(self) -> i32 {
        self.logs * (self.desired_routers / self.logs.max(1)).max(1)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Domicile {
    pub data_center: DataCenter,
    pub locality: Locality,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Ground {
    Bare(Vec<DataCenter>),
    Settled,
}

impl Ground {
    pub fn new(epoch_end: Version, candidates: Vec<DataCenter>) -> Result<Self, Refusal> {
        match (epoch_end, candidates.is_empty()) {
            (Version(0), _) => Ok(Self::Bare(candidates)),
            (_, true) => Ok(Self::Settled),
            (_, false) => Err(Refusal::contradiction(
                "storage servers are seeded only into an empty database",
            )),
        }
    }
}

#[derive(Debug, Default)]
struct Seedbed(BTreeMap<DataCenter, Tag>);

impl Seedbed {
    fn tag(&self, data_center: &DataCenter) -> Result<Tag, Refusal> {
        let fresh = i8::try_from(self.0.len()).map_err(|_| {
            Refusal::contradiction("the first storage servers are in at most 127 data centers")
        });
        let known = self.0.get(data_center).copied();
        known.map_or_else(
            || {
                fresh.map(|locality| Tag {
                    locality: Locality(locality),
                    id: 0,
                })
            },
            Ok,
        )
    }

    fn plant(&mut self, data_center: DataCenter, tag: Tag) {
        let next = Tag {
            id: tag.id + 1,
            ..tag
        };
        self.0.insert(data_center, next);
    }

    fn domiciles(self) -> Vec<Domicile> {
        let planted = self.0.into_iter();
        planted
            .map(|(data_center, tag)| Domicile {
                data_center,
                locality: tag.locality,
            })
            .collect()
    }
}

pub fn remote_region(primary: &Bytes, regions: &[Bytes]) -> Option<Bytes> {
    match regions {
        [first, second, ..] if primary == first => Some(second.clone()),
        [first, _, ..] => Some(first.clone()),
        _ => None,
    }
}

pub trait Yard: 'static {
    type Host: Host;
    fn host(&self) -> &Self::Host;
    fn plan(&self) -> Plan;
    fn past(&self) -> Past;
    fn announce(&self, charter: Charter) -> Result<(), Fault>;
    fn router_tags(&self) -> Vec<i32>;
    fn place(&self, router_tags: i32) -> Operation<()>;
    fn primary(&self) -> DataCenter;
    fn regions(&self) -> Vec<Bytes>;
    fn settle(&self, remote: DataCenter) -> Result<(), Fault>;
    fn epoch_end(&self) -> Version;
    fn storage(&self) -> Vec<DataCenter>;
    fn seed(&self, candidate: usize, tag: Tag) -> Operation<Reply>;
    fn populate(&self, domiciles: &[Domicile]) -> Result<(), Fault>;
    fn strength(&self, crew: Crew) -> usize;
    fn initialise(&self, crew: Crew, member: usize) -> Operation<()>;
    fn install(&self, crew: Crew) -> Result<(), Fault>;
    fn reach(&self) -> Reach;
    fn acquaintance(&self, region: Region) -> Acquaintance;
    fn acquaint(&self, region: Region) -> Result<(), Fault>;
    fn log_plan(&self) -> LogPlan;
    fn recruit_remote(&self, routers: i32) -> Result<(), Fault>;
    fn begin_epoch(&self) -> Operation<()>;
    fn inform(&self) -> Operation<()>;
}

pub struct Muster<Y> {
    pub yard: Y,
    pub seeding_delay: f64,
}

impl<Y: Yard> Muster<Y> {
    pub async fn run(self) -> Result<(), Fault> {
        let charter = Charter::new(self.yard.plan(), self.yard.past());
        self.yard.announce(charter)?;
        match charter {
            Charter::Granted => self.recruit().await,
            Charter::NeverCreated | Charter::Missing | Charter::Invalid => {
                drop(self);
                pending().await
            }
        }
    }

    async fn recruit(&self) -> Result<(), Fault> {
        let router_tags = self.yard.router_tags().into_iter().max();
        self.yard.place(router_tags.unwrap_or(0)).await?;
        let regions = self.yard.regions();
        let primary = self.yard.primary();
        let remote = primary.and_then(|primary| remote_region(&primary, &regions));
        self.yard.settle(remote)?;
        self.seed().await?;
        try_join4(
            self.enlist(Crew::CommitProxies),
            self.enlist(Crew::GrvProxies),
            self.enlist(Crew::Resolvers),
            self.found_logs(),
        )
        .await?;
        self.yard.inform().await
    }

    async fn seed(&self) -> Result<(), Fault> {
        match Ground::new(self.yard.epoch_end(), self.yard.storage())? {
            Ground::Settled => Ok(()),
            Ground::Bare(candidates) => {
                let mut seedbed = Seedbed::default();
                for (candidate, data_center) in candidates.into_iter().enumerate() {
                    let tag = seedbed.tag(&data_center)?;
                    self.sow(candidate, tag).await?;
                    seedbed.plant(data_center, tag);
                }
                self.yard.populate(&seedbed.domiciles())
            }
        }
    }

    async fn sow(&self, candidate: usize, tag: Tag) -> Result<(), Fault> {
        while self.yard.seed(candidate, tag).await? == Reply::Declined {
            self.yard
                .host()
                .pause(self.seeding_delay, Priority::DEFAULT_DELAY)
                .await?;
        }
        Ok(())
    }

    async fn enlist(&self, crew: Crew) -> Result<(), Fault> {
        let members = 0..self.yard.strength(crew);
        let replies: Vec<Operation<()>> = members
            .map(|member| self.yard.initialise(crew, member))
            .collect();
        gathered(replies).await?;
        self.yard.install(crew)
    }

    async fn found_logs(&self) -> Result<(), Fault> {
        match self.yard.reach() {
            Reach::OneRegion => {}
            Reach::ManyRegions => {
                [Region::Primary, Region::Remote]
                    .into_iter()
                    .try_for_each(|region| match self.yard.acquaintance(region) {
                        Acquaintance::Known => Ok(()),
                        Acquaintance::Unknown => self.yard.acquaint(region),
                    })?;
                self.yard.recruit_remote(self.yard.log_plan().routers())?;
            }
        }
        self.yard.begin_epoch().await
    }
}
