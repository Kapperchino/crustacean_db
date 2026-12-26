use std::{cell::RefCell, ffi::CStr, future::pending};

use bytes::Bytes;
use crustacean_backup::database::{Database, Dialect, Privilege, Transaction, persevere};
use crustacean_core::key::KeyRange;
use crustacean_management::maintenance::{HEALTHY_ZONE, Maintenance};
use crustacean_runtime::{
    event::{Event, Severity},
    eventual::Eventual,
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use crustacean_shard_movement::reports::printable;
use futures::{
    FutureExt,
    future::{Fuse, try_join_all},
    select_biased,
};

use crate::{fitness::Ban, tracker::Answer, vitals::TransactionOf};

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Rolls {
    pub known: usize,
    pub excluded: usize,
    pub failed: usize,
}

#[repr(i32)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Roll {
    Known,
    Excluded,
    Failed,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Enrolment {
    pub excluded: Answer,
    pub failed: Answer,
    pub ban: Ban,
}

pub trait Gate: 'static {
    type Host: Host;

    fn host(&self) -> &Self::Host;
    fn primary(&self) -> Answer;
    fn changed(&self) -> Operation<()>;
    fn open(&self) -> Rolls;
    fn enrolment(&self, roll: Roll, place: usize) -> Enrolment;
    fn ban(&self, roll: Roll, place: usize, ban: Ban);
    fn recruit_again(&self);
}

fn sentence(roll: Roll, enrolment: Enrolment) -> Option<Ban> {
    match (roll, enrolment.excluded, enrolment.failed, enrolment.ban) {
        (Roll::Known, Answer::No, Answer::No, Ban::Wiggling) => None,
        (Roll::Known, Answer::No, Answer::No, _) => Some(Ban::None),
        (Roll::Known, _, _, _) => None,
        (Roll::Excluded, _, Answer::No, _) => Some(Ban::Excluded),
        (Roll::Excluded, _, Answer::Yes, _) => None,
        (Roll::Failed, _, _, _) => Some(Ban::Failed),
    }
}

pub async fn keep_gate(gate: impl Gate) -> Result<(), Fault> {
    loop {
        gate.changed().await?;
        let rolls = gate.open();
        [
            (Roll::Known, rolls.known),
            (Roll::Excluded, rolls.excluded),
            (Roll::Failed, rolls.failed),
        ]
        .into_iter()
        .flat_map(|(roll, length)| (0..length).map(move |place| (roll, place)))
        .for_each(|(roll, place)| {
            if let Some(ban) = sentence(roll, gate.enrolment(roll, place)) {
                gate.ban(roll, place, ban);
            }
        });
        gate.host().report(
            Event::info(c"DDExcludedServersChanged")
                .detail(c"AddressesExcluded", rolls.excluded)
                .detail(c"AddressesFailed", rolls.failed)
                .detail(c"Primary", gate.primary() as i64),
        );
        gate.recruit_again();
    }
}

pub trait Refuge: 'static {
    type Host: Host;
    type Database: Database;

    fn host(&self) -> &Self::Host;
    fn database(&self) -> Self::Database;
    fn versions_per_second(&self) -> f64;
    fn sheltered_zone(&self) -> Option<Bytes>;
    fn shelter(&self, zone: &[u8]);
    fn end_shelter(&self);
}

struct Lookout<R: Refuge> {
    refuge: R,
    watch: RefCell<Eventual<()>>,
}

impl<R: Refuge> Lookout<R> {
    fn announce(&self, kind: &'static CStr) {
        self.refuge.host().report(Event::info(kind));
    }

    fn shelter(&self, maintenance: Maintenance, left: i64) -> Operation<()> {
        let refuge = &self.refuge;
        let seconds = left as f64 / refuge.versions_per_second();
        let expired = refuge.host().pause(seconds, Priority::DATA_DISTRIBUTION);
        if refuge.sheltered_zone().as_ref() != Some(&maintenance.zone) {
            refuge.host().report(
                Event::info(c"MaintenanceZoneStart")
                    .detail(c"ZoneID", printable(&maintenance.zone))
                    .detail(c"EndVersion", maintenance.until.0)
                    .detail(c"Duration", seconds),
            );
            refuge.shelter(&maintenance.zone);
        }
        expired
    }

    fn end(&self, reason: &'static CStr) {
        self.announce(reason);
        self.refuge.end_shelter();
    }

    async fn heed(
        &self,
        transaction: &TransactionOf<R::Database>,
        maintenance: Maintenance,
    ) -> Result<Operation<()>, Fault> {
        match maintenance.covers_every_failure() {
            true => {
                self.announce(c"DataDistributionDisabledForStorageServerFailuresStart");
                Ok(pending().boxed_local())
            }
            false => {
                let left = maintenance.until.0 - transaction.read_version().await?.0;
                match (left, self.refuge.sheltered_zone()) {
                    (1.., _) => Ok(self.shelter(maintenance, left)),
                    (_, Some(_)) => {
                        self.end(c"MaintenanceZoneEndTimeout");
                        Ok(pending().boxed_local())
                    }
                    (_, None) => Ok(pending().boxed_local()),
                }
            }
        }
    }

    fn resume(&self) -> Operation<()> {
        let covering = Maintenance::covers_every_failure_of;
        match self.refuge.sheltered_zone() {
            Some(zone) if covering(&zone) => {
                self.end(c"DataDistributionDisabledForStorageServerFailuresEnd");
            }
            Some(_) => self.end(c"MaintenanceZoneEndManualClear"),
            None => {}
        }
        pending().boxed_local()
    }

    async fn look(&self, transaction: &TransactionOf<R::Database>) -> Result<(), Fault> {
        let maintenance = Maintenance::read(transaction).await?;
        let expired = match maintenance {
            Some(maintenance) => self.heed(transaction, maintenance).await?,
            None => self.resume(),
        };
        let changed = Eventual::launch(transaction.watch(HEALTHY_ZONE));
        self.watch.replace(changed.clone());
        transaction.commit().await?;
        let mut changed = changed.into_future().fuse();
        let mut expired = expired.fuse();
        select_biased! {
            changed = changed => changed?,
            expired = expired => expired?,
        }
        transaction.reset()
    }
}

pub async fn watch_zone(refuge: impl Refuge) -> Result<(), Fault> {
    let transaction = refuge.database().begin(Dialect::ReadsItsWrites);
    let lookout = Lookout {
        refuge,
        watch: RefCell::new(Eventual::ready(())),
    };
    let privileges = [Privilege::ReadSystemKeys, Privilege::LockAware];
    loop {
        persevere(&transaction, &privileges, async |transaction| {
            lookout.look(transaction).await
        })
        .await?;
    }
}

pub trait Registrar: 'static {
    type Host: Host;

    fn host(&self) -> &Self::Host;
    fn primary(&self) -> Answer;
    fn datacenter(&self) -> Option<Bytes>;
    fn replicas(&self) -> i32;
    fn prepared(&self) -> Operation<()>;
    fn calm(&self) -> Operation<()>;
    fn update(&self, replicas: i32) -> Operation<i32>;
}

pub async fn update_replicas(registrar: impl Registrar) -> Result<(), Fault> {
    registrar.prepared().await?;
    registrar.calm().await?;
    let replicas = registrar.replicas();
    let about = |kind| {
        Event::info(kind)
            .detail(c"Primary", registrar.primary() as i64)
            .detail(c"DcId", registrar.datacenter())
            .detail(c"Replicas", registrar.replicas() as i64)
    };
    registrar.host().report(about(c"DDUpdatingReplicas"));
    let last = registrar.update(replicas).await?;
    registrar.host().report(match last == registrar.replicas() {
        true => about(c"DDUpdatedAlready"),
        false => about(c"DDUpdatedReplicas").detail(c"OldReplicas", last as i64),
    });
    Ok(())
}

#[repr(i32)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Acquaintance {
    Foreign,
    Unchanged,
    Changed,
    Recruiting,
    Unknown,
}

pub trait Directory: 'static {
    type Host: Host;

    fn host(&self) -> &Self::Host;
    fn interval(&self) -> f64;
    fn fetch(&self) -> Operation<()>;
    fn removed(&self) -> Operation<()>;
    fn servers(&self) -> usize;
    fn acquaintance(&self, place: usize) -> Acquaintance;
    fn announce_change(&self, place: usize);
    fn admit(&self, place: usize);
    fn close(&self);
}

enum Search {
    Resting(Fuse<Operation<()>>),
    Fetching(Fuse<Operation<()>>),
}

enum Discovery {
    Due,
    Fetched,
    Removed,
}

impl Search {
    fn rest(directory: &impl Directory) -> Self {
        let host = directory.host();
        let rest = host.pause(directory.interval(), Priority::DATA_DISTRIBUTION_LAUNCH);
        Self::Resting(rest.fuse())
    }

    fn begin(directory: &impl Directory) -> Self {
        Self::Fetching(directory.fetch().fuse())
    }

    async fn next(&mut self, directory: &impl Directory) -> Result<Discovery, Fault> {
        let mut removed = async { directory.removed().await }.boxed_local().fuse();
        let (mut step, discovery) = match self {
            Self::Resting(rest) => (rest, Discovery::Due),
            Self::Fetching(fetched) => (fetched, Discovery::Fetched),
        };
        select_biased! {
            done = step => done.map(|()| discovery),
            done = removed => done.map(|()| Discovery::Removed),
        }
    }
}

fn greet(directory: &impl Directory, place: usize) {
    match directory.acquaintance(place) {
        Acquaintance::Foreign | Acquaintance::Unchanged | Acquaintance::Recruiting => {}
        Acquaintance::Changed => directory.announce_change(place),
        Acquaintance::Unknown => directory.admit(place),
    }
}

pub async fn follow_directory(directory: impl Directory) -> Result<(), Fault> {
    let mut search = Search::rest(&directory);
    loop {
        let discovery = search.next(&directory).await?;
        search = match (discovery, search) {
            (Discovery::Due, _) | (Discovery::Removed, Search::Fetching(_)) => {
                Search::begin(&directory)
            }
            (Discovery::Removed, resting) => resting,
            (Discovery::Fetched, _) => {
                (0..directory.servers()).for_each(|place| greet(&directory, place));
                directory.close();
                Search::rest(&directory)
            }
        };
    }
}

pub trait Obituary: 'static {
    type Host: Host;

    fn host(&self) -> &Self::Host;
    fn delay(&self) -> f64;
    fn identity(&self) -> String;
    fn description(&self) -> String;
    fn shards(&self) -> Vec<KeyRange>;
    fn measure(&self, shard: &KeyRange) -> Operation<i64>;
}

pub async fn mourn(obituary: impl Obituary) -> Result<(), Fault> {
    let host = obituary.host();
    host.pause(obituary.delay(), Priority::DEFAULT_DELAY)
        .await?;
    let sizes: Vec<_> = obituary
        .shards()
        .iter()
        .map(|shard| {
            let size = obituary.measure(shard);
            host.report(
                Event::new(Severity::Alarm, c"DDShardLost")
                    .detail(c"ServerTeamID", obituary.identity())
                    .detail(c"ShardBegin", shard.begin())
                    .detail(c"ShardEnd", shard.end()),
            );
            size
        })
        .collect();
    let lost: i64 = try_join_all(sizes).await?.into_iter().sum();
    host.report(
        Event::new(Severity::Alarm, c"DDZeroServerLeftInTeam")
            .detail(c"Team", obituary.description())
            .detail(c"TotalBytesLost", lost),
    );
    Ok(())
}

pub trait Siren: 'static {
    type Host: Host;

    fn host(&self) -> &Self::Host;
    fn patience(&self) -> f64;
    fn lacks_healthy_teams(&self) -> Answer;
    fn changed(&self) -> Operation<()>;
    fn build(&self) -> Operation<()>;
}

pub async fn keep_teams_healthy(siren: impl Siren) -> Result<(), Fault> {
    let lacking = siren.lacks_healthy_teams() as i64;
    siren.host().report(
        Event::info(c"DDMonitorHealthyTeamsStart")
            .unnamed()
            .detail(c"ZeroHealthyTeams", lacking),
    );
    loop {
        let overdue = match siren.lacks_healthy_teams() {
            Answer::Yes => siren
                .host()
                .pause(siren.patience(), Priority::DATA_DISTRIBUTION),
            Answer::No => pending().boxed_local(),
        };
        let next = {
            let mut overdue = overdue.fuse();
            let mut changed = siren.changed().fuse();
            select_biased! {
                due = overdue => due.map(|()| Answer::Yes),
                changed = changed => changed.map(|()| Answer::No),
            }
        };
        if next? == Answer::Yes {
            siren.build().await?;
        }
    }
}

#[repr(i32)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Inquiry {
    ByServers,
    ByWorth,
}

pub trait Counter: 'static {
    fn next(&self) -> Operation<()>;
    fn inquiry(&self) -> Inquiry;
    fn answer_by_servers(&self);
    fn seek(&self);
}

pub async fn serve_teams(counter: impl Counter) -> Result<(), Fault> {
    loop {
        counter.next().await?;
        match counter.inquiry() {
            Inquiry::ByServers => counter.answer_by_servers(),
            Inquiry::ByWorth => counter.seek(),
        }
    }
}
