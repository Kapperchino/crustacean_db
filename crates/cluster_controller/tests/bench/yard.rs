use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use bytes::Bytes;
use crustacean_cluster_controller::{
    muster::{
        Acquaintance, Charter, Crew, DataCenter, Domicile, LogPlan, Past, Plan, Reach, Region, Yard,
    },
    office::Reply,
};
use crustacean_core::{tag::Tag, version::Version};
use crustacean_runtime::{fault::Fault, host::Operation, promise::Promise};
use futures::{FutureExt, future::ready};

use crate::bench::Bench;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Work {
    Announce(Charter),
    Place(i32),
    Settle(DataCenter),
    Seed(usize, Tag),
    Populate(Vec<Domicile>),
    Initialise(Crew, usize),
    Install(Crew),
    Acquaint(Region),
    RecruitRemote(i32),
    BeginEpoch,
    Inform,
}

#[derive(Clone)]
pub struct Site {
    pub bench: Bench,
    pub plan: Plan,
    pub past: Past,
    pub router_tags: Vec<i32>,
    pub placed: Promise<()>,
    pub primary: DataCenter,
    pub regions: Vec<Bytes>,
    pub epoch_end: Version,
    pub storage: Vec<DataCenter>,
    pub refusals: Rc<Cell<usize>>,
    pub failing: Option<Crew>,
    pub reach: Reach,
    pub known: Vec<Region>,
    pub work: Rc<RefCell<Vec<Work>>>,
}

impl Site {
    pub fn on(bench: Bench) -> Self {
        let placed = Promise::default();
        placed.settle(Ok(()));
        Self {
            bench,
            plan: Plan::Usable,
            past: Past::Logs,
            router_tags: vec![0],
            placed,
            primary: None,
            regions: Vec::new(),
            epoch_end: Version(5),
            storage: Vec::new(),
            refusals: Rc::default(),
            failing: None,
            reach: Reach::OneRegion,
            known: Vec::new(),
            work: Rc::default(),
        }
    }

    fn log(&self, work: Work) {
        self.work.borrow_mut().push(work);
    }

    fn done(&self, work: Work) -> Operation<()> {
        self.log(work);
        ready(Ok(())).boxed_local()
    }
}

impl Yard for Site {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.bench
    }

    fn plan(&self) -> Plan {
        self.plan
    }

    fn past(&self) -> Past {
        self.past
    }

    fn announce(&self, charter: Charter) -> Result<(), Fault> {
        self.log(Work::Announce(charter));
        Ok(())
    }

    fn router_tags(&self) -> Vec<i32> {
        self.router_tags.clone()
    }

    fn place(&self, router_tags: i32) -> Operation<()> {
        self.log(Work::Place(router_tags));
        self.placed.promised().boxed_local()
    }

    fn primary(&self) -> DataCenter {
        self.primary.clone()
    }

    fn regions(&self) -> Vec<Bytes> {
        self.regions.clone()
    }

    fn settle(&self, remote: DataCenter) -> Result<(), Fault> {
        self.log(Work::Settle(remote));
        Ok(())
    }

    fn epoch_end(&self) -> Version {
        self.epoch_end
    }

    fn storage(&self) -> Vec<DataCenter> {
        self.storage.clone()
    }

    fn seed(&self, candidate: usize, tag: Tag) -> Operation<Reply> {
        self.log(Work::Seed(candidate, tag));
        let left = self.refusals.get().checked_sub(1);
        self.refusals.set(left.unwrap_or(0));
        let reply = left.map_or(Reply::Accepted, |_| Reply::Declined);
        ready(Ok(reply)).boxed_local()
    }

    fn populate(&self, domiciles: &[Domicile]) -> Result<(), Fault> {
        self.log(Work::Populate(domiciles.to_vec()));
        Ok(())
    }

    fn strength(&self, _crew: Crew) -> usize {
        2
    }

    fn initialise(&self, crew: Crew, member: usize) -> Operation<()> {
        self.log(Work::Initialise(crew, member));
        let outcome = match self.failing == Some(crew) {
            true => Err(Fault::IO),
            false => Ok(()),
        };
        ready(outcome).boxed_local()
    }

    fn install(&self, crew: Crew) -> Result<(), Fault> {
        self.log(Work::Install(crew));
        Ok(())
    }

    fn reach(&self) -> Reach {
        self.reach
    }

    fn acquaintance(&self, region: Region) -> Acquaintance {
        match self.known.contains(&region) {
            true => Acquaintance::Known,
            false => Acquaintance::Unknown,
        }
    }

    fn acquaint(&self, region: Region) -> Result<(), Fault> {
        self.log(Work::Acquaint(region));
        Ok(())
    }

    fn log_plan(&self) -> LogPlan {
        LogPlan {
            logs: 3,
            desired_routers: 7,
        }
    }

    fn recruit_remote(&self, routers: i32) -> Result<(), Fault> {
        self.log(Work::RecruitRemote(routers));
        Ok(())
    }

    fn begin_epoch(&self) -> Operation<()> {
        self.done(Work::BeginEpoch)
    }

    fn inform(&self) -> Operation<()> {
        self.done(Work::Inform)
    }
}
