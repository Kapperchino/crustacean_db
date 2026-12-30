use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use crustacean_core::key::KeyRange;
use crustacean_runtime::{
    event::{Event, Repetition},
    eventual::Eventual,
    fault::Fault,
    host::{Host, Operation},
};
use crustacean_shard_movement::{identity::Id, team::Team};
use crustacean_shard_teams::{
    bulletins::{Obituary, mourn},
    condition::Condition,
    roster::{Configuration, ServerId, Standing},
    team_watch::{Condition as Findings, Ward, watch_team},
    tracker::{Answer, Duty, Holder, Priorities, Trouble},
};
use crustacean_wire::uid::Uid;
use futures::{FutureExt, future::select_all};

use super::{collection::Collection, resident::moved_id};
use crate::voice::Voice;

pub struct Squad {
    pub name: u64,
    pub id: Uid,
    pub servers: Rc<[ServerId]>,
    pub condition: Rc<Condition>,
    pub duty: Duty,
    tracker: RefCell<Option<Eventual<()>>>,
}

impl Squad {
    pub fn new(name: u64, servers: Rc<[ServerId]>, duty: Duty, healthy: i32) -> Self {
        Self {
            name,
            id: Uid::random(),
            servers,
            condition: Rc::new(Condition::healthy(healthy)),
            duty,
            tracker: RefCell::default(),
        }
    }

    pub fn label(&self) -> String {
        format!("{:016x}", self.id.first)
    }

    pub fn moved_ids(&self) -> Vec<Id> {
        self.servers.iter().copied().map(moved_id).collect()
    }

    pub fn is_healthy(&self) -> Answer {
        Answer::from(self.condition.standing() == Standing::Healthy)
    }

    pub fn follow(self: &Rc<Self>, collection: &Rc<Collection>) {
        let lookout = Lookout {
            collection: collection.clone(),
            squad: self.clone(),
            coming: RefCell::default(),
            shards: RefCell::default(),
            mourning: RefCell::default(),
        };
        self.tracker
            .replace(Some(Eventual::launch(watch_team(lookout))));
    }

    pub fn dismiss(&self) {
        let tracker = self.tracker.take();
        tracker.iter().for_each(Eventual::cancel);
    }
}

struct Lookout {
    collection: Rc<Collection>,
    squad: Rc<Squad>,
    coming: RefCell<Vec<Operation<()>>>,
    shards: RefCell<Vec<KeyRange>>,
    mourning: RefCell<Option<Eventual<()>>>,
}

impl Lookout {
    fn team(&self) -> Team {
        Team::assembled(&self.squad.moved_ids(), self.collection.ground())
    }

    fn held(&self) -> Vec<KeyRange> {
        let ownership = self.collection.ownership.borrow();
        ownership.shards_of(&self.team()).collect()
    }
}

impl Ward for Lookout {
    type Host = Voice;

    fn host(&self) -> &Voice {
        &self.collection.voice
    }

    fn duty(&self) -> Duty {
        self.squad.duty
    }

    fn size(&self) -> usize {
        self.squad.servers.len()
    }

    fn usual_size(&self) -> usize {
        self.collection.charter.team_size
    }

    fn name(&self) -> String {
        self.collection.portrait(&self.squad)
    }

    fn label(&self) -> String {
        self.squad.label()
    }

    fn is_primary(&self) -> Answer {
        self.collection.primary()
    }

    fn priorities(&self) -> Priorities {
        self.collection.settings.priorities
    }

    fn is_misconfigured(&self) -> Answer {
        Answer::from(self.squad.condition.configuration() == Configuration::Wrong)
    }

    fn misconfigure(&self, misconfigured: Answer) {
        self.squad.condition.configure(match misconfigured {
            Answer::Yes => Configuration::Wrong,
            Answer::No => Configuration::Right,
        });
    }

    fn is_healthy(&self) -> Answer {
        self.squad.is_healthy()
    }

    fn assess(&self, healthy: Answer) {
        self.squad.condition.assess(match healthy {
            Answer::Yes => Standing::Healthy,
            Answer::No => Standing::Unhealthy,
        });
    }

    fn priority(&self) -> i32 {
        self.squad.condition.priority()
    }

    fn prioritize(&self, priority: i32) {
        self.squad.condition.prioritize(priority);
    }

    fn count_priority(&self, priority: i32, step: i32) {
        let mut ranks = self.collection.ranks.borrow_mut();
        *ranks.entry(priority).or_default() += step;
    }

    fn is_settled(&self) -> Answer {
        Answer::from(self.collection.settling.is_settled())
    }

    fn none_healthy(&self) -> Answer {
        self.collection.none_healthy.get()
    }

    fn signal_none_healthy(&self, none_healthy: Answer) {
        self.collection.none_healthy.set(none_healthy);
    }

    fn signal_none_optimal(&self, none_optimal: Answer) {
        self.collection.none_optimal.set(none_optimal);
    }

    fn count_healthy(&self, step: i32) -> i64 {
        counted(&self.collection.healthy_teams, step)
    }

    fn count_optimal(&self, step: i32) -> i64 {
        counted(&self.collection.optimal_teams, step)
    }

    fn describe_collection(&self) {
        self.collection.report_teams();
    }

    fn examine(&self) -> Findings {
        let residents = self.collection.residents.borrow();
        let members = self.squad.servers.iter();
        let members: Vec<_> = members.map(|id| residents.get(id).cloned()).collect();
        let troubles = members.iter().flat_map(|member| {
            let health = member.as_ref().and_then(|member| member.health.get());
            health.map_or_else(
                || vec![Trouble::Failed],
                |health| {
                    let signs = [
                        (health.failed, Trouble::Failed),
                        (health.undesired, Trouble::Undesired),
                        (health.misconfigured, Trouble::Misconfigured),
                        (health.wiggling, Trouble::Wiggling),
                    ];
                    let present = signs.into_iter().filter(|(sign, _)| *sign == Answer::Yes);
                    present.map(|(_, trouble)| trouble).collect()
                },
            )
        });
        let findings = Findings {
            troubles: troubles.collect(),
            condemned: Answer::from(self.squad.servers.iter().any(|id| {
                let member = residents.get(id);
                member.is_some_and(|member| self.collection.is_condemned(member))
            })),
            fit: Answer::from(members.iter().flatten().all(|member| member.is_optimal())),
        };
        let settling = (!self.collection.settling.is_settled())
            .then(|| self.collection.settling.clone().into_future());
        let changes = members.iter().flatten();
        let changes = changes.map(|member| member.health.next_change().boxed_local());
        let coming = changes
            .chain(settling.map(FutureExt::boxed_local))
            .chain([self.collection.none_healthy.next_change().boxed_local()]);
        self.coming.replace(coming.collect());
        findings
    }

    fn trust(&self, _: usize) -> Result<(), Fault> {
        Ok(())
    }

    fn changed(&self) -> Operation<()> {
        let coming = self.coming.take();
        async move { select_all(coming).await.0 }.boxed_local()
    }

    fn mourn(&self) {
        let lost = Lost {
            collection: self.collection.clone(),
            squad: self.squad.clone(),
        };
        self.mourning.replace(Some(Eventual::launch(mourn(lost))));
    }

    fn stop_mourning(&self) {
        let mourning = self.mourning.take();
        mourning.iter().for_each(Eventual::cancel);
    }

    fn shards(&self) -> usize {
        self.shards.replace(self.held());
        self.shards.borrow().len()
    }

    fn holders(&self, shard: usize) -> Result<Vec<Holder>, Fault> {
        let begin = self.shards.borrow()[shard].begin().clone();
        let tenure = self.collection.ownership.borrow().tenure(&begin).clone();
        let teams = tenure.owners.iter().chain(&tenure.previous);
        teams.map(|team| self.collection.holder(team)).collect()
    }

    fn relocate(&self, shard: usize, priority: i32, left: usize) {
        let keys = self.shards.borrow()[shard].clone();
        let order = self.collection.settings.ranking.repair(keys, priority);
        self.host().report(
            Event::info(c"SendRelocateToDDQueue")
                .repeated(Repetition::OncePer(std::time::Duration::from_secs(1)))
                .detail(c"TraceId", order.trace.to_string())
                .detail(c"ServerPrimary", self.is_primary())
                .detail(c"ServerTeam", self.name())
                .detail(c"KeyBegin", order.keys.begin())
                .detail(c"KeyEnd", order.keys.end())
                .detail(c"Priority", i64::from(priority))
                .detail(c"ServerTeamFailedMachines", self.size() - left)
                .detail(c"ServerTeamOKMachines", left),
        );
        self.collection.orders.put(order);
    }
}

fn counted(count: &Cell<i64>, step: i32) -> i64 {
    count.set(count.get() + i64::from(step));
    assert!(count.get() >= 0, "teams are not counted below zero");
    count.get()
}

struct Lost {
    collection: Rc<Collection>,
    squad: Rc<Squad>,
}

impl Obituary for Lost {
    type Host = Voice;

    fn host(&self) -> &Voice {
        &self.collection.voice
    }

    fn delay(&self) -> f64 {
        self.collection.settings.delays.lament
    }

    fn identity(&self) -> String {
        self.squad.label()
    }

    fn description(&self) -> String {
        self.collection.portrait(&self.squad)
    }

    fn shards(&self) -> Vec<KeyRange> {
        let team = Team::assembled(&self.squad.moved_ids(), self.collection.ground());
        let ownership = self.collection.ownership.borrow();
        ownership.shards_of(&team).collect()
    }

    fn measure(&self, shard: &KeyRange) -> Operation<i64> {
        self.collection.weigh_shard(shard.clone())
    }
}
