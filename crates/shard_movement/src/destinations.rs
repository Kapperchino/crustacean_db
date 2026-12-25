use std::{collections::BTreeSet, task::Poll};

use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    priority::Priority,
};
use futures::poll;

use crate::{
    identity::{Id, describe},
    metrics::Metrics,
    queue::{RelocationQueue, Setback},
    reasons::DESTINATION_NOT_FOUND,
    relocation::Relocation,
    team::{Side, Team},
    tuning::Switch,
    urgency::{Appetite, Cause, Motive},
    world::{Candidate, Counterpart, Hosting, Party, Search, Selection, TeamRequest, World},
};

const PATIENCE: u32 = 50;
const REUSE_ATTEMPTS: u32 = 20;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    Resuming,
    Sharded,
    Plain,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Supply {
    Reused,
    Fresh,
}

#[derive(Clone, Copy, Debug)]
struct ShardPlan {
    shard: u64,
    supply: Supply,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Wellness {
    Healthy,
    Unhealthy,
}

struct Chosen<P> {
    party: P,
    hosting: Hosting,
    wellness: Wellness,
}

struct Prospects<P> {
    chosen: Vec<Chosen<P>>,
    setback: Option<Setback>,
}

impl<P: Party> Prospects<P> {
    fn servers(&self) -> Vec<Id> {
        self.chosen
            .iter()
            .flat_map(|chosen| chosen.party.servers().to_vec())
            .collect()
    }

    fn healthy(&self) -> usize {
        self.chosen
            .iter()
            .filter(|chosen| chosen.wellness == Wellness::Healthy)
            .count()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Obstacle {
    Overloaded,
    Stuck,
}

#[derive(Clone, Copy, Debug, Default)]
struct Attempts {
    overloaded: u32,
    stuck: u32,
}

enum Inquiry {
    Ask(TeamRequest),
    Blocked,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Reply {
    Prompt,
    Late,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Relay {
    Direct,
    ThroughOne,
}

pub struct Destination<P> {
    pub party: P,
    pub relay: Relay,
}

pub struct Choice<P> {
    pub destinations: Vec<Destination<P>>,
    pub shard: u64,
}

pub struct Wishes {
    pub true_best: Switch,
    pub best_if_moved_out: Switch,
    pub debug: u64,
}

impl Wishes {
    pub fn new<W: World>(queue: &RelocationQueue<W>, relocation: &Relocation) -> Self {
        let world = &queue.world;
        let tuning = world.tuning();
        let motive = queue.priorities.motive(relocation.urgency);
        let odds = match motive {
            Some(Motive::TeamUnhealthy) => Some(tuning.unhealthy_best_odds),
            Some(Motive::TeamRedundant) => Some(tuning.redundant_best_odds),
            _ => None,
        };
        let best_if_moved_out = match odds {
            Some(odds) if world.uniform() < odds => Switch::On,
            Some(_) | None => Switch::Off,
        };
        Self {
            true_best: match motive {
                Some(
                    Motive::RebalanceUnderutilizedTeam | Motive::RebalanceReadUnderutilizedTeam,
                ) => Switch::On,
                _ => Switch::Off,
            },
            best_if_moved_out,
            debug: world.random_bits(),
        }
    }
}

pub struct Scout<'a, W: World> {
    queue: &'a RelocationQueue<W>,
    relocation: &'a Relocation,
    wishes: &'a Wishes,
    metrics: &'a Metrics,
    mode: Mode,
}

impl<'a, W: World> Scout<'a, W> {
    pub fn new(
        queue: &'a RelocationQueue<W>,
        relocation: &'a Relocation,
        wishes: &'a Wishes,
        metrics: &'a Metrics,
    ) -> Self {
        let tuning = queue.world.tuning();
        let mode = match (&relocation.restored, tuning.physical_shards) {
            (Some(_), _) => Mode::Resuming,
            (None, Switch::On) => Mode::Sharded,
            (None, Switch::Off) => Mode::Plain,
        };
        Self {
            queue,
            relocation,
            wishes,
            metrics,
            mode,
        }
    }

    pub async fn choose(&self, excluded: &mut BTreeSet<u64>) -> Result<Choice<W::Party>, Fault> {
        let mut plan = ShardPlan {
            shard: 0,
            supply: Supply::Reused,
        };
        let mut attempts = Attempts::default();
        let mut prospects = self.gather(excluded, &mut plan).await?;
        while let Some(obstacle) = self.obstacle(&prospects) {
            self.wait_out(obstacle, &mut attempts, &prospects).await?;
            if self.queue.world.tuning().physical_shards.is_on() {
                excluded.insert(plan.shard);
                plan.supply = self.supply_after(&attempts, plan.supply);
            }
            prospects = self.gather(excluded, &mut plan).await?;
        }
        Ok(self.settle_on(prospects, plan))
    }

    fn supply_after(&self, attempts: &Attempts, supply: Supply) -> Supply {
        match attempts.overloaded + attempts.stuck > REUSE_ATTEMPTS {
            true => {
                self.queue.setbacks.count(Setback::TooManyAttempts);
                Supply::Fresh
            }
            false => supply,
        }
    }

    fn settle_on(&self, prospects: Prospects<W::Party>, plan: ShardPlan) -> Choice<W::Party> {
        let healthy = prospects.healthy() == prospects.chosen.len();
        let hosted = prospects
            .chosen
            .iter()
            .any(|chosen| chosen.hosting == Hosting::Holds);
        let relayable = healthy && hosted;
        Choice {
            destinations: prospects
                .chosen
                .into_iter()
                .map(|chosen| Destination {
                    party: chosen.party,
                    relay: match (self.mode, relayable, chosen.hosting) {
                        (Mode::Plain, true, Hosting::Lacks) => Relay::ThroughOne,
                        _ => Relay::Direct,
                    },
                })
                .collect(),
            shard: plan.shard,
        }
    }

    async fn gather(
        &self,
        excluded: &BTreeSet<u64>,
        plan: &mut ShardPlan,
    ) -> Result<Prospects<W::Party>, Fault> {
        let mut prospects = Prospects {
            chosen: Vec::new(),
            setback: None,
        };
        while prospects.setback.is_none() && prospects.chosen.len() < self.queue.world.collections()
        {
            self.invite(&mut prospects, excluded, plan).await?;
        }
        prospects
            .setback
            .iter()
            .for_each(|setback| self.queue.setbacks.count(*setback));
        Ok(prospects)
    }

    async fn invite(
        &self,
        prospects: &mut Prospects<W::Party>,
        excluded: &BTreeSet<u64>,
        plan: &mut ShardPlan,
    ) -> Result<(), Fault> {
        let index = prospects.chosen.len();
        match self.inquiry(index, plan.shard) {
            Inquiry::Blocked => prospects.setback = Some(Setback::NoPhysicalShard),
            Inquiry::Ask(request) => {
                let mut answer = self.queue.world.find_team(index, &request);
                let (reply, candidate) = match poll!(&mut answer) {
                    Poll::Ready(candidate) => (Reply::Prompt, candidate?),
                    Poll::Pending => (Reply::Late, answer.await?),
                };
                match self.judge(index, reply, candidate, plan.supply) {
                    Err(setback) => prospects.setback = Some(setback),
                    Ok(chosen) => {
                        prospects.setback = (self.mode == Mode::Sharded && index == 0)
                            .then(|| self.assign_shard(&chosen.party, excluded, plan))
                            .flatten();
                        prospects.chosen.push(chosen);
                    }
                }
            }
        }
        Ok(())
    }

    fn inquiry(&self, index: usize, shard: u64) -> Inquiry {
        let keys = self.relocation.keys.clone();
        match (self.mode, &self.relocation.restored, index) {
            (Mode::Resuming, Some(restored), 0) => Inquiry::Ask(TeamRequest::Named {
                servers: restored.primary.clone(),
                keys,
            }),
            (Mode::Resuming, Some(restored), _) => Inquiry::Ask(TeamRequest::Named {
                servers: restored.remote.clone(),
                keys,
            }),
            (Mode::Sharded, _, 1) => {
                assert!(
                    shard != 0 && shard != Id::ANONYMOUS_MOVE.first(),
                    "the primary team chose a physical shard"
                );
                match self
                    .queue
                    .world
                    .counterpart(shard, self.metrics, self.wishes.debug)
                {
                    Counterpart::Unavailable => Inquiry::Blocked,
                    Counterpart::Paired(servers) => {
                        Inquiry::Ask(TeamRequest::Named { servers, keys })
                    }
                    Counterpart::Unpaired => Inquiry::Ask(self.search()),
                }
            }
            _ => Inquiry::Ask(self.search()),
        }
    }

    fn search(&self) -> TeamRequest {
        let tuning = self.queue.world.tuning();
        let relocation = self.relocation;
        let balancing_reads = match relocation.cause {
            Cause::RebalanceRead => Switch::On,
            _ => Switch::Off,
        };
        TeamRequest::Search(Search {
            selection: match (relocation.appetite, self.wishes.true_best) {
                (Appetite::CompleteSources, _) => Selection::CompleteSources,
                (Appetite::NewServers, Switch::On) => Selection::TrueBest,
                (Appetite::NewServers, Switch::Off) => Selection::Any,
            },
            least_filled: Switch::On,
            least_read: tuning.prefer_idle_readers.or(balancing_reads),
            holding_shards: Switch::Off,
            within_shard_limit: Switch::On,
            balancing_reads,
            storage_queue_aware: tuning.storage_queue_aware,
            best_if_moved_out: self.wishes.best_if_moved_out,
            penalty: match self.queue.priorities.motive(relocation.claims.health) {
                Some(Motive::TeamUnhealthy | Motive::TeamTwoLeft) => tuning.unhealthy_penalty,
                Some(Motive::PopulateRegion | Motive::TeamOneLeft | Motive::TeamNoneLeft) => {
                    tuning.critical_penalty
                }
                _ => tuning.healthy_penalty,
            },
            keys: Some(relocation.keys.clone()),
            sources: relocation.sources.clone(),
            complete_sources: relocation.complete_sources.clone(),
        })
    }

    fn report_late(&self, index: usize) {
        let event = Event::info(c"BestTeamNotReady").unnamed();
        let event = match (self.mode, &self.relocation.restored) {
            (Mode::Resuming, Some(restored)) => event
                .detail(c"TeamCollectionIndex", index)
                .detail(c"RestoreDataMoveForDest", describe(&restored.remote)),
            _ => event,
        };
        self.queue.world.report(event);
    }

    fn judge(
        &self,
        index: usize,
        reply: Reply,
        candidate: Option<Candidate<W::Party>>,
        supply: Supply,
    ) -> Result<Chosen<W::Party>, Setback> {
        let unavailable = match index {
            0 => Setback::NoHealthyPrimaryTeam,
            _ => Setback::NoHealthyRemoteTeam,
        };
        match (index, reply) {
            (1.., Reply::Late) => {
                self.report_late(index);
                Err(Setback::RemoteTeamNotReady)
            }
            _ => self.accept(index, candidate.ok_or(unavailable)?, supply, unavailable),
        }
    }

    fn accept(
        &self,
        index: usize,
        Candidate { party, hosting }: Candidate<W::Party>,
        supply: Supply,
        unavailable: Setback,
    ) -> Result<Chosen<W::Party>, Setback> {
        let wellness = match party.is_healthy() {
            true => Wellness::Healthy,
            false => Wellness::Unhealthy,
        };
        match (self.mode, index, supply, wellness) {
            (Mode::Resuming, _, _, Wellness::Unhealthy) => Err(unavailable),
            (Mode::Sharded, 1, Supply::Reused, _) if party.space_ratio() == 0.0 => {
                Err(Setback::RemoteTeamFull)
            }
            (Mode::Sharded, 1, Supply::Reused, Wellness::Unhealthy) => {
                Err(Setback::RemoteTeamUnhealthy)
            }
            _ => Ok(Chosen {
                party,
                hosting,
                wellness,
            }),
        }
    }

    fn assign_shard(
        &self,
        party: &W::Party,
        excluded: &BTreeSet<u64>,
        plan: &mut ShardPlan,
    ) -> Option<Setback> {
        let world = &self.queue.world;
        let shard = match plan.supply {
            Supply::Fresh => Some(world.new_physical_shard(self.wishes.debug)),
            Supply::Reused => world.reusable_physical_shard(
                &Team::assembled(&party.servers(), Side::Primary),
                self.metrics,
                &excluded.iter().copied().collect::<Vec<_>>(),
                self.wishes.debug,
            ),
        };
        match (shard, self.wishes.true_best) {
            (Some(shard), _) => {
                plan.shard = shard;
                None
            }
            (None, Switch::On) => {
                plan.supply = Supply::Fresh;
                Some(Setback::NoPhysicalShard)
            }
            (None, Switch::Off) => Some(Setback::NoPhysicalShard),
        }
    }

    fn obstacle(&self, prospects: &Prospects<W::Party>) -> Option<Obstacle> {
        let fits = self.queue.labour.borrow().can_arrive(
            &prospects.servers(),
            self.relocation.urgency,
            &self.queue.effort,
        );
        let found = prospects.setback.is_none();
        match (found, prospects.healthy() > 0, fits) {
            (true, true, true) => None,
            (true, false, _) => {
                self.queue.setbacks.count(Setback::NothingHealthy);
                Some(match fits {
                    true => Obstacle::Stuck,
                    false => Obstacle::Overloaded,
                })
            }
            (true, true, false) => {
                self.queue.setbacks.count(Setback::Overloaded);
                Some(Obstacle::Overloaded)
            }
            (false, _, true) => Some(Obstacle::Stuck),
            (false, _, false) => Some(Obstacle::Overloaded),
        }
    }

    async fn wait_out(
        &self,
        obstacle: Obstacle,
        attempts: &mut Attempts,
        prospects: &Prospects<W::Party>,
    ) -> Result<(), Fault> {
        let world = &self.queue.world;
        let tuning = world.tuning();
        let report = |event: Event, attempts: &Attempts| {
            event
                .once_per_second()
                .detail(c"WantTrueBestIfMoveout", self.wishes.best_if_moved_out)
                .detail(c"IsRestore", i64::from(self.mode == Mode::Resuming))
                .detail(c"Priority", i64::from(self.relocation.urgency.0))
                .detail(c"StuckCount", i64::from(attempts.stuck))
                .detail(c"DestOverloadedCount", i64::from(attempts.overloaded))
                .detail(c"TeamCollectionId", prospects.chosen.len())
                .detail(
                    c"AnyDestOverloaded",
                    i64::from(obstacle == Obstacle::Overloaded),
                )
                .detail(c"NumOfTeamCollections", world.collections())
        };
        let (event, repeated, pause) = match obstacle {
            Obstacle::Overloaded => {
                attempts.overloaded += 1;
                let severity = match attempts.overloaded > PATIENCE {
                    true => Severity::Info,
                    false => Severity::Debug,
                };
                let limited = tuning.physical_shards.is_on();
                (
                    report(Event::new(severity, c"DestSSBusy"), attempts)
                        .detail(c"Servers", spell(&prospects.servers())),
                    limited && attempts.overloaded > PATIENCE,
                    tuning.overload_pause,
                )
            }
            Obstacle::Stuck => {
                attempts.stuck += 1;
                let severity = match attempts.stuck > PATIENCE {
                    true => Severity::Alarm,
                    false => Severity::Warning,
                };
                (
                    report(Event::new(severity, c"BestTeamStuck"), attempts),
                    attempts.stuck > PATIENCE,
                    tuning.stuck_pause,
                )
            }
        };
        world.report(event);
        match (repeated, self.mode) {
            (true, Mode::Resuming) => Err(Fault::genuine(DESTINATION_NOT_FOUND)),
            _ => world.pause(pause, Priority::DATA_DISTRIBUTION_LAUNCH).await,
        }
    }
}

fn spell(servers: &[Id]) -> String {
    servers.iter().map(|server| format!("{server} ")).collect()
}
