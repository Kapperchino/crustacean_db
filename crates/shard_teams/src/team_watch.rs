use std::{cell::RefCell, rc::Rc};

use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Operation, Setting},
    priority::Priority,
    term::{Farewell, attend},
};

use crate::tracker::{
    Answer, Counting, Duty, Holder, Priorities, Scene, Sighting, Signs, Tally, Tracker, Trouble,
};

pub struct Condition {
    pub troubles: Vec<Trouble>,
    pub condemned: Answer,
    pub fit: Answer,
}

pub trait Ward: 'static {
    type Host: Host;

    fn host(&self) -> &Self::Host;
    fn duty(&self) -> Duty;
    fn size(&self) -> usize;
    fn usual_size(&self) -> usize;
    fn name(&self) -> String;
    fn label(&self) -> String;
    fn is_primary(&self) -> Answer;
    fn priorities(&self) -> Priorities;

    fn is_misconfigured(&self) -> Answer;
    fn misconfigure(&self, misconfigured: Answer);
    fn is_healthy(&self) -> Answer;
    fn assess(&self, healthy: Answer);
    fn priority(&self) -> i32;
    fn prioritize(&self, priority: i32);
    fn count_priority(&self, priority: i32, step: i32);

    fn is_settled(&self) -> Answer;
    fn none_healthy(&self) -> Answer;
    fn signal_none_healthy(&self, none_healthy: Answer);
    fn signal_none_optimal(&self, none_optimal: Answer);
    fn count_healthy(&self, step: i32) -> i64;
    fn count_optimal(&self, step: i32) -> i64;

    fn describe_collection(&self);
    fn examine(&self) -> Condition;
    fn trust(&self, left: usize) -> Result<(), Fault>;
    fn changed(&self) -> Operation<()>;
    fn mourn(&self);
    fn stop_mourning(&self);

    fn shards(&self) -> usize;
    fn holders(&self, shard: usize) -> Result<Vec<Holder>, Fault>;
    fn relocate(&self, shard: usize, priority: i32, left: usize);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Record {
    Skipped,
    Kept,
}

#[derive(Clone, Copy)]
struct Vigil {
    tracker: Tracker,
    record: Record,
}

struct TeamWatch<W> {
    ward: W,
    vigil: RefCell<Vigil>,
}

impl<W: Ward> Farewell for TeamWatch<W> {
    fn part(&self, outcome: Result<(), Fault>) -> Result<(), Fault> {
        if let Err(fault) = outcome {
            self.leave(fault);
        }
        outcome
    }
}

pub async fn watch_team(ward: impl Ward) -> Result<(), Fault> {
    let watch = Rc::new(TeamWatch::begin(ward));
    attend(watch.clone(), watch.serve()).await
}

impl<W: Ward> TeamWatch<W> {
    fn begin(ward: W) -> Self {
        let (duty, size, usual) = (ward.duty(), ward.size(), ward.usual_size());
        let counting = match size == usual {
            true => Counting::Awaited,
            false => Counting::Ignored,
        };
        let (misconfigured, none_healthy) = (ward.is_misconfigured(), ward.none_healthy());
        let record = match (ward.host().setting(), duty) {
            (Setting::Simulated, _) | (_, Duty::Serving) => Record::Kept,
            _ if size <= usual => Record::Kept,
            _ => Record::Skipped,
        };
        let watch = Self {
            vigil: RefCell::new(Vigil {
                tracker: Tracker::new(duty, counting, size, misconfigured, none_healthy),
                record,
            }),
            ward,
        };
        watch.note(|ward| {
            Event::info(c"ServerTeamTrackerStarting")
                .detail(c"Reason", "Initial wait complete (sc)")
                .detail(c"ServerTeam", ward.name())
        });
        watch.ward.count_priority(watch.ward.priority(), 1);
        watch
    }

    async fn serve(self: Rc<Self>) -> Result<(), Fault> {
        loop {
            self.inspect()?;
            self.ward.changed().await?;
            if let Some(turn) = self.ward.host().give_way(Priority::DEFAULT_YIELD) {
                turn.await?;
            }
        }
    }

    fn note(&self, describe: impl FnOnce(&W) -> Event) {
        let record = self.vigil.borrow().record;
        match record {
            Record::Skipped => {}
            Record::Kept => self.ward.host().report(describe(&self.ward)),
        }
    }

    fn inspect(&self) -> Result<(), Fault> {
        let ward = &self.ward;
        self.note(|ward| {
            Event::info(c"ServerTeamHealthChangeDetected")
                .detail(c"ServerTeam", ward.name())
                .detail(c"Primary", ward.is_primary())
                .detail(c"IsReady", ward.is_settled())
        });
        if self.vigil.borrow().record == Record::Kept {
            ward.describe_collection();
        }
        let condition = ward.examine();
        let scene = Scene {
            settled: ward.is_settled(),
            none_healthy: ward.none_healthy(),
            condemned: condition.condemned,
            fit: condition.fit,
        };
        let earlier = self.vigil.borrow().tracker;
        let seen = self.observe(Tally::of(ward.size(), &condition.troubles), scene)?;
        ward.assess(seen.healthy);
        self.report_sighting(&earlier, &seen);
        self.welcome(&seen);
        match seen.changed {
            Answer::No => Ok(()),
            Answer::Yes => self.follow(earlier.signs, &seen, condition.condemned),
        }
    }

    fn observe(&self, tally: Tally, scene: Scene) -> Result<Sighting, Fault> {
        let priorities = self.ward.priorities();
        let mut vigil = self.vigil.borrow_mut();
        let seen = vigil.tracker.observe(tally, scene, &priorities);
        if seen.signs.left == 0 {
            vigil.record = Record::Kept;
        }
        match vigil.tracker.duty {
            Duty::Serving => self.ward.trust(seen.signs.left).map(|()| seen),
            Duty::Discarded | Duty::Redundant => Ok(seen),
        }
    }

    fn report_sighting(&self, earlier: &Tracker, seen: &Sighting) {
        let Self { ward, vigil } = self;
        let discarded = Answer::from(vigil.borrow().tracker.duty != Duty::Serving);
        let event = Event::new(Severity::Verbose, c"TeamHealthChangeDetected");
        ward.host().mention(event, |event| {
            event
                .detail(c"Team", ward.name())
                .detail(c"ServersLeft", seen.signs.left)
                .detail(c"LastServersLeft", earlier.signs.left)
                .detail(c"AnyUndesired", seen.signs.undesired)
                .detail(c"LastAnyUndesired", earlier.signs.undesired)
                .detail(c"AnyWrongConfiguration", seen.signs.misconfigured)
                .detail(c"LastWrongConfiguration", earlier.signs.misconfigured)
                .detail(c"ContainsWigglingServer", seen.signs.wiggling)
                .detail(c"Recheck", seen.recheck)
                .detail(c"BadTeam", discarded)
                .detail(c"LastZeroHealthy", earlier.none_healthy)
                .detail(c"ZeroHealthyTeam", ward.none_healthy())
        });
    }

    fn welcome(&self, seen: &Sighting) {
        let ward = &self.ward;
        if seen.joined_healthy == Answer::Yes {
            ward.count_healthy(1);
            ward.signal_none_healthy(Answer::No);
        }
        if seen.joined_optimal == Answer::Yes {
            ward.count_optimal(1);
            ward.signal_none_optimal(Answer::No);
        }
    }

    fn follow(&self, last: Signs, seen: &Sighting, condemned: Answer) -> Result<(), Fault> {
        let ward = &self.ward;
        let signs = seen.signs;
        self.note(|ward| {
            Event::info(c"ServerTeamHealthChanged")
                .detail(c"ServerTeam", ward.name())
                .detail(c"ServersLeft", signs.left)
                .detail(c"LastServersLeft", last.left)
                .detail(c"ContainsUndesiredServer", signs.undesired)
                .detail(c"ContainsWigglingServer", signs.wiggling)
                .detail(c"HealthyTeamsCount", ward.count_healthy(0))
                .detail(c"IsWrongConfiguration", signs.misconfigured)
        });
        ward.misconfigure(signs.misconfigured);
        self.count(seen);
        self.prioritize(seen.priority);
        let none_healthy = ward.none_healthy();
        self.vigil.borrow_mut().tracker.none_healthy = none_healthy;
        let is_calm = ward
            .is_settled()
            .and(Answer::from(none_healthy == Answer::No));
        match is_calm.or(condemned) {
            Answer::Yes => self.relocate(signs.left, condemned),
            Answer::No => {
                self.note(|ward| {
                    Event::info(c"ServerTeamHealthNotReady")
                        .detail(c"HealthyServerTeamCount", ward.count_healthy(0))
                        .detail(c"ServerTeamID", ward.label())
                });
                Ok(())
            }
        }
    }

    fn count(&self, seen: &Sighting) {
        let ward = &self.ward;
        if seen.optimal_step != 0 {
            let optimal = ward.count_optimal(seen.optimal_step);
            ward.signal_none_optimal(Answer::from(optimal == 0));
        }
        if seen.healthy_step != 0 {
            let healthy = ward.count_healthy(seen.healthy_step);
            ward.signal_none_healthy(Answer::from(healthy == 0));
            if healthy == 0 {
                ward.host().report(
                    Event::new(Severity::Warning, c"ZeroServerTeamsHealthySignalling")
                        .detail(c"SignallingTeam", ward.name())
                        .detail(c"Primary", ward.is_primary()),
                );
            }
            let tracker = self.vigil.borrow().tracker;
            self.note(|ward| {
                Event::info(c"ServerTeamHealthDifference")
                    .detail(c"ServerTeam", ward.name())
                    .detail(c"LastOptimal", tracker.optimal)
                    .detail(c"LastHealthy", tracker.healthy)
                    .detail(c"Optimal", seen.optimal)
                    .detail(c"OptimalTeamCount", ward.count_optimal(0))
            });
        }
    }

    fn prioritize(&self, priority: i32) {
        let ward = &self.ward;
        let last = ward.priority();
        ward.prioritize(priority);
        if last != priority {
            self.change_priority(last, priority);
        }
    }

    fn change_priority(&self, last: i32, priority: i32) {
        let ward = &self.ward;
        let none_left = ward.priorities().none_left;
        ward.count_priority(last, -1);
        ward.count_priority(priority, 1);
        if last == none_left && priority < none_left {
            ward.stop_mourning();
        }
        let (severity, hint) = match priority == none_left {
            true => (Severity::Alarm, "No replicas remain of some data"),
            false => (Severity::Info, "The priority of this team changed"),
        };
        self.note(|ward| {
            Event::new(severity, c"ServerTeamPriorityChange")
                .detail(c"Priority", i64::from(priority))
                .detail(c"Info", ward.name())
                .detail(c"ZeroHealthyServerTeams", ward.none_healthy())
                .detail(c"Hint", hint)
        });
        if priority == none_left && self.vigil.borrow().record == Record::Kept {
            ward.mourn();
        }
    }

    fn relocate(&self, left: usize, condemned: Answer) -> Result<(), Fault> {
        let ward = &self.ward;
        let shards = ward.shards();
        let event = Event::new(Severity::Verbose, c"ServerTeamRelocatingShards");
        ward.host().mention(event, |event| {
            event
                .detail(c"Info", ward.name())
                .detail(c"TeamID", ward.label())
                .detail(c"Shards", shards)
        });
        let duty = self.vigil.borrow().tracker.duty;
        let priorities = ward.priorities();
        (0..shards).try_for_each(|shard| {
            let own = ward.priority();
            let holders = match condemned == Answer::No && own < priorities.failed {
                true => ward.holders(shard)?,
                false => Vec::new(),
            };
            ward.relocate(
                shard,
                priorities.of_shard(own, condemned, &holders, duty),
                left,
            );
            Ok(())
        })
    }

    fn leave(&self, fault: Fault) {
        let ward = &self.ward;
        self.note(|ward| {
            Event::info(c"TeamTrackerStopping")
                .because(fault)
                .detail(c"ServerPrimary", ward.is_primary())
                .detail(c"Team", ward.name())
                .detail(c"Priority", i64::from(ward.priority()))
        });
        ward.count_priority(ward.priority(), -1);
        let tracker = self.vigil.borrow().tracker;
        let counted = Answer::from(tracker.counting != Counting::Ignored);
        if counted.and(ward.is_healthy()) == Answer::Yes && ward.count_healthy(-1) == 0 {
            ward.host().report(
                Event::new(Severity::Warning, c"ZeroTeamsHealthySignalling")
                    .detail(c"ServerPrimary", ward.is_primary())
                    .detail(c"SignallingServerTeam", ward.name()),
            );
            ward.signal_none_healthy(Answer::Yes);
        }
        if counted.and(tracker.optimal) == Answer::Yes {
            let optimal = ward.count_optimal(-1);
            ward.signal_none_optimal(Answer::from(optimal == 0));
        }
    }
}
