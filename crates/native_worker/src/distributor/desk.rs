use std::{cell::RefCell, rc::Rc};

use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Operation},
    promise::Promise,
};
use crustacean_shard_movement::{
    tuning::Switch,
    world::{Candidate, Hosting, Search as Wishes, Selection, TeamRequest},
};
use crustacean_shard_teams::{
    builder::Side,
    chooser::{
        Breadth, Chooser, Occupancy, Pivots, Preference, Queues, Ranking, Request, Rules,
        ShardLimit, Sources, Stuck, Verdict, ZeroHealthy,
    },
    roster::{ServerId, Team, Wanted},
    shelf::Key,
    team_request::{
        Catch, Demands, Outlook, Phase, Replicas, Search, Source, Stock, TeamDesk, find_team,
    },
    tracker::Answer,
};

use super::{
    collection::{Collection, server_id_of},
    party::{Holdings, NativeParty},
    replication::Wall,
    squad::Squad,
};
use crate::voice::Voice;

type Found = Option<Candidate<NativeParty>>;

pub struct Inquiry {
    pub request: TeamRequest,
    pub answer: Promise<Found>,
}

#[derive(Clone, Copy)]
pub struct Appraisal {
    pub pivots: Pivots,
    updated: f64,
}

impl Appraisal {
    pub fn starting(rules: &Rules) -> Self {
        Self {
            pivots: Pivots {
                space: 0.0,
                cpu: rules.most_cpu,
                least_cpu: f64::MAX,
            },
            updated: 0.0,
        }
    }
}

fn preferred<T>(switch: Switch, otherwise: T, wanted: T) -> T {
    match switch {
        Switch::Off => otherwise,
        Switch::On => wanted,
    }
}

fn chooser<'a>(
    collection: &'a Collection,
    ledger: &'a Holdings<'a>,
) -> Chooser<'a, Voice, Holdings<'a>> {
    Chooser {
        roster: &collection.roster,
        rules: collection.settings.choice,
        side: collection.side,
        host: &collection.voice,
        ledger,
    }
}

struct Desk {
    collection: Rc<Collection>,
    wishes: RefCell<Wishes>,
    answer: Promise<Found>,
    caught: RefCell<Option<Rc<Squad>>>,
}

impl Desk {
    fn give(&self, squad: Option<Rc<Squad>>, source: Source) {
        let hosting = match source {
            Source::Missing => Hosting::Lacks,
            Source::Found => Hosting::Holds,
        };
        let candidate = squad.map(|squad| Candidate {
            party: NativeParty::new(&self.collection, &squad),
            hosting,
        });
        self.answer.settle(Ok(candidate));
    }

    fn complete_sources(&self) -> Vec<ServerId> {
        let wishes = self.wishes.borrow();
        let sources = wishes.complete_sources.iter();
        sources.copied().map(server_id_of).collect()
    }

    fn squad(&self, team: Option<Key<Team>>) -> Option<Rc<Squad>> {
        let squads = self.collection.squads.borrow();
        team.and_then(|team| squads.get(&u64::from(team)).cloned())
    }

    fn request(&self) -> Request {
        let wishes = self.wishes.borrow();
        let is_thorough = match wishes.selection {
            Selection::TrueBest => Switch::On,
            Selection::Any | Selection::CompleteSources => Switch::Off,
        };
        let is_thorough = is_thorough.or(wishes.best_if_moved_out);
        Request {
            sources: match wishes.selection {
                Selection::CompleteSources => Sources::Preferred,
                Selection::Any | Selection::TrueBest => Sources::Ignored,
            },
            breadth: preferred(is_thorough, Breadth::Sample, Breadth::Everything),
            disk: preferred(wishes.least_filled, Preference::Higher, Preference::Lower),
            read: preferred(wishes.least_read, Preference::Higher, Preference::Lower),
            ranking: preferred(wishes.balancing_reads, Ranking::ByLoad, Ranking::ByReadLoad),
            occupancy: preferred(wishes.holding_shards, Occupancy::Any, Occupancy::WithShards),
            shard_limit: ShardLimit::Ignored,
            queues: preferred(wishes.storage_queue_aware, Queues::Ignored, Queues::Avoided),
            zero_healthy: match self.collection.none_healthy.get() {
                Answer::No => ZeroHealthy::No,
                Answer::Yes => ZeroHealthy::Yes,
            },
            inflight_penalty: wishes.penalty,
            complete_sources: self.complete_sources(),
            paused: None,
        }
    }
}

impl TeamDesk for Desk {
    type Host = Voice;

    fn host(&self) -> &Voice {
        &self.collection.voice
    }

    fn settle(&self) -> Operation<()> {
        self.collection.check_teams()
    }

    fn phase(&self) -> Phase {
        let is_ready = self.collection.ready.outcome().is_some();
        match (self.collection.side, is_ready) {
            (Side::Remote, false) => Phase::Preparing,
            (Side::Primary, _) | (Side::Remote, true) => Phase::Started,
        }
    }

    fn answer_unprepared(&self) {
        let team = {
            let roster = self.collection.roster.borrow();
            roster.team_within(&self.complete_sources(), Wanted::Any)
        };
        let squad = self.squad(team);
        let members = squad.as_ref().map(|squad| squad.moved_ids());
        self.host().report(
            Event::info(c"GetTeamNotReady")
                .once_per_second()
                .detail(c"Primary", self.collection.primary())
                .detail(
                    c"Team",
                    members.map_or(String::new(), |members| {
                        crustacean_shard_movement::identity::describe(&members)
                    }),
                ),
        );
        self.give(squad, Source::Found);
    }

    fn refresh_pivots(&self) {
        let now = self.host().now();
        let appraisal = self.collection.appraisal.get();
        if now - appraisal.updated >= self.collection.settings.delays.pivots {
            let holdings = Holdings(&self.collection);
            let pivots = chooser(&self.collection, &holdings).update_pivots(appraisal.pivots);
            self.collection.appraisal.set(Appraisal {
                pivots,
                updated: now,
            });
        }
    }

    fn source(&self) -> Source {
        let residents = self.collection.residents.borrow();
        let wishes = self.wishes.borrow();
        let mut sources = wishes.sources.iter().copied().map(server_id_of);
        match sources.any(|source| residents.contains_key(&source)) {
            true => Source::Found,
            false => Source::Missing,
        }
    }

    fn stock(&self) -> Stock {
        match self.collection.squads.borrow().is_empty() {
            true => Stock::Empty,
            false => Stock::Filled,
        }
    }

    fn replicas(&self) -> Replicas {
        let wishes = self.wishes.borrow();
        let usual = self.collection.charter.team_size as i32;
        let wanted = wishes.keys.as_ref();
        Replicas {
            wanted: wanted.map_or(usual, |keys| self.collection.wanted_replicas(keys)),
            usual,
        }
    }

    fn gather(&self, replicas: i32) -> Option<i32> {
        let gathered = Wall::new(&self.collection).gather(replicas);
        self.caught.replace(gathered.clone());
        gathered.map(|squad| squad.servers.len() as i32)
    }

    fn first_shortage(&self, replicas: i32) -> Option<f64> {
        self.collection.shortages.borrow().get(&replicas).copied()
    }

    fn keep_first_shortage(&self, replicas: i32, since: Option<f64>) {
        let mut shortages = self.collection.shortages.borrow_mut();
        shortages.remove(&replicas);
        shortages.extend(since.map(|since| (replicas, since)));
    }

    fn patience(&self) -> f64 {
        self.collection.settings.delays.large_team
    }

    fn mark_short(&self) {
        let keys = self.wishes.borrow().keys.clone();
        let mut short = self.collection.short.borrow_mut();
        keys.iter().for_each(|keys| {
            short.assign(keys, Answer::Yes);
        });
    }

    fn give_large_team(&self, source: Source, replicas: i32) {
        let gathered = self.caught.take();
        gathered.iter().for_each(|squad| {
            self.host().report(
                Event::info(c"ReplicatingToLargeTeam")
                    .detail(c"Team", self.collection.portrait(squad))
                    .detail(c"Healthy", squad.is_healthy())
                    .detail(c"DesiredReplicas", i64::from(replicas))
                    .detail(
                        c"UnderReplicated",
                        Answer::from((squad.servers.len() as i32) < replicas),
                    ),
            );
        });
        self.give(gathered, source);
    }

    fn search(&self) -> Search {
        let holdings = Holdings(&self.collection);
        let choice = chooser(&self.collection, &holdings).choose(&self.request());
        let stuck = &self.collection.stuck;
        stuck.set(match choice.stuck {
            Stuck::Unchanged => stuck.get(),
            Stuck::Cleared => 0,
            Stuck::Longer => stuck.get() + 1,
        });
        let team = match choice.verdict {
            Verdict::Settled(team) | Verdict::Best(team) => Some(team),
            Verdict::Nothing => None,
        };
        self.caught.replace(self.squad(team));
        Search {
            catch: team.map_or(Catch::Nothing, |_| Catch::Team),
            unmeasured: choice.skipped.unmeasured as i64,
            overlong: choice.skipped.overlong as i64,
        }
    }

    fn demands(&self) -> Demands {
        let wishes = self.wishes.borrow();
        preferred(
            wishes.storage_queue_aware.or(wishes.best_if_moved_out),
            Demands::Usual,
            Demands::Strict,
        )
    }

    fn relent(&self) {
        let mut wishes = self.wishes.borrow_mut();
        wishes.storage_queue_aware = Switch::Off;
        wishes.best_if_moved_out = Switch::Off;
    }

    fn description(&self) -> String {
        format!("{:?}", self.wishes.borrow())
    }

    fn outlook(&self) -> Outlook {
        let pivots = self.collection.appraisal.get().pivots;
        Outlook {
            healthy_teams: self.collection.healthy_teams.get(),
            cpu: pivots.cpu,
            space: pivots.space,
            heeds_queues: Answer::from(self.wishes.borrow().storage_queue_aware.is_on()),
        }
    }

    fn give_catch(&self, source: Source) {
        self.give(self.caught.take(), source);
    }

    fn give_nothing(&self, source: Source) {
        self.give(None, source);
    }

    fn refuse(&self, fault: Fault) {
        if fault.code != ErrorCode::OPERATION_CANCELLED {
            self.answer.settle(Err(fault));
        }
    }
}

fn name_team(collection: &Rc<Collection>, servers: &[ServerId], answer: &Promise<Found>) {
    let team = collection.roster.borrow().team_of(servers);
    let squads = collection.squads.borrow();
    let squad = team.and_then(|team| squads.get(&u64::from(team)).cloned());
    drop(squads);
    answer.settle(Ok(squad.map(|squad| Candidate {
        party: NativeParty::new(collection, &squad),
        hosting: Hosting::Lacks,
    })));
}

pub async fn serve(collection: Rc<Collection>) -> Result<(), Fault> {
    loop {
        let Inquiry { request, answer } = collection.inquiries.next().await?;
        match request {
            TeamRequest::Named { servers, .. } => {
                let servers: Vec<ServerId> = servers.iter().copied().map(server_id_of).collect();
                name_team(&collection, &servers, &answer);
            }
            TeamRequest::Search(wishes) => collection.crew.add(find_team(Desk {
                collection: collection.clone(),
                wishes: RefCell::new(wishes),
                answer,
                caught: RefCell::default(),
            })),
        }
    }
}
