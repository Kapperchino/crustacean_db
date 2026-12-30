use std::rc::Rc;

use crustacean_runtime::{
    event::{Event, Severity},
    host::{Host, Operation},
};
use crustacean_shard_movement::{
    identity::Id,
    team::Team,
    world::{InFlight, Party},
};
use crustacean_shard_teams::{
    chooser::Ledger,
    figures::{Crew, Figures, InFlight as Coming},
    metering::measure,
    roster::ServerId,
    tracker::Answer,
};
use futures::{FutureExt, TryFutureExt, future::try_join_all};

use super::{
    collection::Collection,
    gauge::Gauge,
    resident::{Resident, moved_id},
    squad::Squad,
};

const USUAL_PENALTY: f64 = 1.0;

fn coming(in_flight: InFlight) -> Coming {
    match in_flight {
        InFlight::Ignored => Coming::Ignored,
        InFlight::Counted => Coming::Counted(USUAL_PENALTY),
    }
}

#[derive(Clone)]
pub struct NativeParty {
    collection: Rc<Collection>,
    squad: Rc<Squad>,
    members: Rc<[Rc<Resident>]>,
}

impl NativeParty {
    pub fn new(collection: &Rc<Collection>, squad: &Rc<Squad>) -> Self {
        let residents = collection.residents.borrow();
        let members = squad.servers.iter();
        let members = members.filter_map(|id| residents.get(id).cloned());
        Self {
            collection: collection.clone(),
            squad: squad.clone(),
            members: members.collect(),
        }
    }

    fn figures(&self) -> Vec<Figures> {
        let members = self.members.iter();
        members.map(|member| member.figures()).collect()
    }

    fn burden(&self, burden: impl Fn(&Resident)) {
        self.members.iter().for_each(|member| {
            burden(member);
            self.collection.weigh(member);
        });
    }
}

impl Party for NativeParty {
    fn servers(&self) -> Rc<[Id]> {
        self.squad.moved_ids().into()
    }

    fn is_healthy(&self) -> bool {
        self.squad.is_healthy() == Answer::Yes
    }

    fn space_ratio(&self) -> f64 {
        let figures = self.figures();
        Crew::from_iter(&figures).least_ratio(coming(InFlight::Counted))
    }

    fn add_data_in_flight(&self, bytes: i64) {
        self.burden(|member| member.add_in_flight(bytes));
    }

    fn add_reads_in_flight(&self, load: i64) {
        self.burden(|member| member.add_reads_in_flight(load));
    }

    fn load_bytes(&self, in_flight: InFlight) -> i64 {
        let figures = self.figures();
        Crew::from_iter(&figures).load(
            coming(in_flight),
            &self.collection.settings.space,
            &self.collection.voice,
        )
    }

    fn read_load(&self, in_flight: InFlight) -> f64 {
        let figures = self.figures();
        Crew::from_iter(&figures).read_load(coming(in_flight))
    }

    fn refresh(&self) -> Operation<()> {
        let members = self.members.iter();
        let gauges = members.map(|member| Gauge::new(&self.collection, member));
        let measured: Vec<_> = gauges.map(measure).collect();
        try_join_all(measured).map_ok(drop).boxed_local()
    }

    fn description(&self) -> String {
        self.collection.portrait(&self.squad)
    }
}

pub struct Holdings<'a>(pub &'a Collection);

impl Holdings<'_> {
    fn team(&self, servers: &[ServerId]) -> Team {
        let members: Vec<Id> = servers.iter().copied().map(moved_id).collect();
        Team::assembled(&members, self.0.ground())
    }
}

impl Ledger for Holdings<'_> {
    fn has_shards(&self, servers: &[ServerId]) -> bool {
        self.shards(servers) > 0
    }

    fn shards(&self, servers: &[ServerId]) -> usize {
        let ownership = self.0.ownership.borrow();
        ownership.shard_count(&self.team(servers))
    }

    fn short_of_space(&self, pivot: f64) {
        self.0.voice.report(
            Event::new(Severity::Warning, c"DDTeamPivotAvailableSpaceTooSmall")
                .detail(c"PivotAvailableSpaceRatio", pivot)
                .detail(c"TargetAvailableSpaceRatio", self.0.settings.space.target)
                .detail(c"Primary", self.0.primary()),
        );
        self.0.portrait_wanted.fire();
    }
}
