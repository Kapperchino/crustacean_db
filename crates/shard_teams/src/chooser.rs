use std::{cell::RefCell, ffi::CStr};

use crustacean_runtime::{
    event::{Event, Repetition, Severity},
    host::Host,
};

use crate::{
    builder::Side,
    figures::{InFlight, SpaceRules},
    roster::{Admission, Entrance, Pause, Roster, ServerId, Standing, Team, Wanted},
    shelf::Key,
};

#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct Rules {
    pub space: SpaceRules,
    pub space_pivot: f64,
    pub cpu_pivot: f64,
    pub most_cpu: f64,
    pub queue_percentile: f64,
    pub options: usize,
    pub tries: usize,
    pub most_shards: usize,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Pivots {
    pub space: f64,
    pub cpu: f64,
    pub least_cpu: f64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Sources {
    Ignored,
    Preferred,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Breadth {
    Sample,
    Everything,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Preference {
    Lower,
    Higher,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ranking {
    ByLoad,
    ByReadLoad,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Occupancy {
    Any,
    WithShards,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ShardLimit {
    Ignored,
    Preferred,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Queues {
    Ignored,
    Avoided,
}

#[derive(Clone, Debug)]
pub struct Request {
    pub sources: Sources,
    pub breadth: Breadth,
    pub disk: Preference,
    pub read: Preference,
    pub ranking: Ranking,
    pub occupancy: Occupancy,
    pub shard_limit: ShardLimit,
    pub queues: Queues,
    pub inflight_penalty: f64,
    pub complete_sources: Vec<ServerId>,
    pub paused: Option<ServerId>,
    pub zero_healthy: ZeroHealthy,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ZeroHealthy {
    No,
    Yes,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stuck {
    Unchanged,
    Cleared,
    Longer,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Verdict {
    Settled(Key<Team>),
    Best(Key<Team>),
    Nothing,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Skipped {
    pub unmeasured: usize,
    pub overlong: usize,
}

impl Skipped {
    fn over(self, rounds: usize) -> Self {
        Self {
            unmeasured: self.unmeasured * rounds,
            overlong: self.overlong * rounds,
        }
    }
}

impl FromIterator<Backlog> for Skipped {
    fn from_iter<I: IntoIterator<Item = Backlog>>(backlogs: I) -> Self {
        backlogs
            .into_iter()
            .fold(Self::default(), |skipped, backlog| match backlog {
                Backlog::Short => skipped,
                Backlog::Long => Self {
                    overlong: skipped.overlong + 1,
                    ..skipped
                },
                Backlog::Unmeasured => Self {
                    unmeasured: skipped.unmeasured + 1,
                    ..skipped
                },
            })
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Backlog {
    Short,
    Long,
    Unmeasured,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Choice {
    pub verdict: Verdict,
    pub stuck: Stuck,
    pub skipped: Skipped,
}

pub trait Ledger {
    fn has_shards(&self, servers: &[ServerId]) -> bool;
    fn shards(&self, servers: &[ServerId]) -> usize;
    fn short_of_space(&self, pivot: f64);
}

pub struct Chooser<'a, H, L> {
    pub roster: &'a RefCell<Roster>,
    pub rules: Rules,
    pub side: Side,
    pub host: &'a H,
    pub ledger: &'a L,
}

#[derive(Clone, Copy)]
struct Contender {
    position: usize,
    key: Key<Team>,
}

struct Contest {
    candidates: Vec<Contender>,
    longest: Option<i64>,
    all_full: &'static CStr,
}

#[derive(Clone, Copy)]
struct Champion {
    position: usize,
    key: Key<Team>,
    load: i64,
    pause: Pause,
}

struct Outcome {
    champion: Option<Champion>,
    rounds: usize,
}

impl Outcome {
    fn verdict(&self) -> Verdict {
        self.champion
            .map_or(Verdict::Nothing, |champion| Verdict::Best(champion.key))
    }
}

impl<H: Host, L: Ledger> Chooser<'_, H, L> {
    pub fn update_pivots(&self, previous: Pivots) -> Pivots {
        let space = self.space_pivot();
        if space < self.rules.space.target {
            self.ledger.short_of_space(space);
        }
        let pivots = self.cpu_pivot(Pivots { space, ..previous });
        if pivots.cpu > self.rules.most_cpu {
            self.host.report(
                Event::new(Severity::Alarm, c"DDTeamPivotCPUTooHigh")
                    .detail(c"PivotCPU", pivots.cpu)
                    .detail(c"MinTeamAvgCPU", pivots.least_cpu)
                    .detail(c"Primary", self.side as i64),
            );
        }
        self.admit(pivots);
        pivots
    }

    pub fn queue_threshold(&self) -> i64 {
        let mut queues: Vec<_> = {
            let roster = self.roster.borrow();
            let queues = roster.crews().map(|crew| crew.longest_queue());
            queues.map(|queue| queue.unwrap_or(i64::MAX)).collect()
        };
        match queues.len() {
            0 => i64::MAX,
            count => {
                let percentile = self.rules.queue_percentile.clamp(0.0, 1.0);
                let position = ((count - 1) as f64 * (1.0 - percentile)) as usize;
                let threshold = *queues.select_nth_unstable(position).1;
                self.host.report(
                    Event::info(c"StorageQueueAwareGotThreshold")
                        .repeated(Repetition::OncePerFiveSeconds)
                        .detail(c"Threshold", threshold),
                );
                threshold
            }
        }
    }

    pub fn choose(&self, request: &Request) -> Choice {
        let source = match request.sources {
            Sources::Preferred => self.source_team(request, Wanted::Healthy),
            Sources::Ignored => None,
        };
        match source {
            Some(key) => Choice {
                verdict: Verdict::Settled(key),
                stuck: Stuck::Unchanged,
                skipped: Skipped::default(),
            },
            None => self.choose_best(request),
        }
    }

    fn choose_best(&self, request: &Request) -> Choice {
        let longest = match request.queues {
            Queues::Ignored => None,
            Queues::Avoided => Some(self.queue_threshold()),
        };
        let choice = match request.breadth {
            Breadth::Everything => self.best_of_all(request, longest),
            Breadth::Sample => self.best_of_some(request, longest),
        };
        let fallback = match (choice.verdict, request.zero_healthy) {
            (Verdict::Nothing, ZeroHealthy::Yes) => self.source_team(request, Wanted::Any),
            _ => None,
        };
        Choice {
            verdict: fallback.map_or(choice.verdict, Verdict::Settled),
            ..choice
        }
    }

    fn source_team(&self, request: &Request, wanted: Wanted) -> Option<Key<Team>> {
        self.roster
            .borrow()
            .team_within(&request.complete_sources, wanted)
    }

    fn best_of_all(&self, request: &Request, longest: Option<i64>) -> Choice {
        let keys = self.team_keys();
        let start = self.roster.borrow().start(request.disk);
        let start = if start < keys.len() { start } else { 0 };
        let candidates: Vec<_> = (0..keys.len())
            .map(|offset| (start + offset) % keys.len())
            .filter(|position| self.is_admitted(keys[*position], request))
            .map(|position| Contender {
                position,
                key: keys[position],
            })
            .collect();
        let backlogs = candidates
            .iter()
            .map(|contender| self.backlog(contender.key, longest));
        let skipped: Skipped = backlogs.collect();
        let contest = Contest {
            candidates,
            longest,
            all_full: c"GetBestTeamPreferWithinShardLimitFailed",
        };
        let outcome = self.compete(request, &contest);
        let start = outcome.champion.map_or(start, |champion| champion.position);
        self.roster.borrow_mut().start_from(request.disk, start);
        Choice {
            verdict: outcome.verdict(),
            stuck: Stuck::Unchanged,
            skipped: skipped.over(outcome.rounds),
        }
    }

    fn best_of_some(&self, request: &Request, longest: Option<i64>) -> Choice {
        let keys = self.team_keys();
        let mut candidates: Vec<Contender> = Vec::new();
        let mut backlogs = Vec::new();
        let mut failures = 0;
        while candidates.len() < self.rules.options && failures < self.rules.tries {
            let position = self.host.between(0..keys.len() as i64) as usize;
            let key = keys[position];
            let repeated = candidates.iter().any(|held| held.key == key);
            let backlog = self.backlog(key, longest);
            backlogs.push(backlog);
            let usable = self.is_admitted(key, request)
                && !repeated
                && self.is_occupied(key, request)
                && backlog == Backlog::Short;
            match usable {
                true => candidates.push(Contender { position, key }),
                false => failures += 1,
            }
        }
        let stuck = match (candidates.is_empty(), request.zero_healthy) {
            (true, ZeroHealthy::No) => Stuck::Longer,
            _ => Stuck::Cleared,
        };
        let contest = (!candidates.is_empty()).then_some(Contest {
            candidates,
            longest,
            all_full: c"GetBestTeamFromCandidatesPreferWithinShardLimitFailed",
        });
        let outcome = contest.map(|contest| self.compete(request, &contest));
        Choice {
            verdict: outcome.map_or(Verdict::Nothing, |outcome| outcome.verdict()),
            stuck,
            skipped: backlogs.into_iter().collect(),
        }
    }

    fn compete(&self, request: &Request, contest: &Contest) -> Outcome {
        let strongest = |limit: Option<usize>| {
            contest
                .candidates
                .iter()
                .fold(None, |best, Contender { position, key }| {
                    let challenger = self.challenger(*position, *key, request);
                    let wins = self.backlog(*key, contest.longest) == Backlog::Short
                        && self.is_occupied(*key, request)
                        && self.wins(request, best, challenger)
                        && limit.is_none_or(|most| self.shards(*key) <= most);
                    if wins { Some(challenger) } else { best }
                })
        };
        let roomy = match request.shard_limit {
            ShardLimit::Ignored => None,
            ShardLimit::Preferred => strongest(Some(self.rules.most_shards)).or_else(|| {
                self.host.report(Event::info(contest.all_full));
                None
            }),
        };
        let limited = request.shard_limit == ShardLimit::Preferred;
        Outcome {
            champion: roomy.or_else(|| strongest(None)),
            rounds: 1 + usize::from(limited && roomy.is_none()),
        }
    }

    fn team_keys(&self) -> Vec<Key<Team>> {
        self.roster.borrow().team_keys().to_vec()
    }

    fn shards(&self, key: Key<Team>) -> usize {
        let members = self.roster.borrow().members(key);
        self.ledger.shards(&members)
    }

    fn challenger(&self, position: usize, key: Key<Team>, request: &Request) -> Champion {
        let roster = self.roster.borrow();
        Champion {
            position,
            key,
            load: roster.crew(key).load(
                InFlight::Counted(request.inflight_penalty),
                &self.rules.space,
                self.host,
            ),
            pause: roster.pause(key, request.paused),
        }
    }

    fn wins(&self, request: &Request, best: Option<Champion>, challenger: Champion) -> bool {
        best.is_none_or(|best| {
            let outranked = match request.ranking {
                Ranking::ByLoad => None,
                Ranking::ByReadLoad => self.outranked(request.read, best, challenger),
            };
            let lighter = match request.disk {
                Preference::Lower => best.load > challenger.load,
                Preference::Higher => best.load <= challenger.load,
            };
            let spoils = best.pause == Pause::Running && challenger.pause == Pause::Paused;
            outranked.unwrap_or(lighter) && !spoils
        })
    }

    fn outranked(
        &self,
        preference: Preference,
        best: Champion,
        challenger: Champion,
    ) -> Option<bool> {
        let in_flight = match preference {
            Preference::Lower => InFlight::Counted(1.0),
            Preference::Higher => InFlight::Ignored,
        };
        let roster = self.roster.borrow();
        let held = roster.crew(best.key).read_load(in_flight);
        let offered = roster.crew(challenger.key).read_load(in_flight);
        let better = match preference {
            Preference::Lower => held > offered,
            Preference::Higher => held < offered,
        };
        (held != offered).then_some(better)
    }

    fn is_admitted(&self, key: Key<Team>, request: &Request) -> bool {
        let roster = self.roster.borrow();
        let admission = roster.admission(key);
        let space = match request.disk {
            Preference::Lower => admission.space,
            Preference::Higher => Entrance::Open,
        };
        let cpu = match request.read {
            Preference::Lower => admission.cpu,
            Preference::Higher => Entrance::Open,
        };
        let open = [space, cpu] == [Entrance::Open; 2];
        open && roster.team_standing(key) == Standing::Healthy
    }

    fn is_occupied(&self, key: Key<Team>, request: &Request) -> bool {
        match request.occupancy {
            Occupancy::Any => true,
            Occupancy::WithShards => {
                let members = self.roster.borrow().members(key);
                self.ledger.has_shards(&members)
            }
        }
    }

    fn backlog(&self, key: Key<Team>, longest: Option<i64>) -> Backlog {
        longest.map_or(Backlog::Short, |longest| {
            match self.roster.borrow().crew(key).longest_queue() {
                None => Backlog::Unmeasured,
                Some(queue) if queue > longest => Backlog::Long,
                Some(_) => Backlog::Short,
            }
        })
    }

    fn space_pivot(&self) -> f64 {
        let roster = self.roster.borrow();
        let ratio = |key| roster.crew(key).least_ratio(InFlight::Counted(1.0));
        let mut ratios: Vec<_> = roster.healthy_teams().map(ratio).collect();
        let pivot = pivot_position(ratios.len(), self.rules.space_pivot).map(|position| {
            let descending = |left: &f64, right: &f64| right.total_cmp(left);
            *ratios.select_nth_unstable_by(position, descending).1
        });
        pivot.map_or(self.rules.space.least_ratio, |pivot| {
            self.rules
                .space
                .target
                .min(pivot)
                .max(self.rules.space.least_ratio)
        })
    }

    fn cpu_pivot(&self, previous: Pivots) -> Pivots {
        let roster = self.roster.borrow();
        let teams = roster.healthy_teams();
        let mut loads: Vec<_> = teams.map(|key| roster.crew(key).average_cpu()).collect();
        let least_cpu = loads.iter().copied().fold(previous.least_cpu, f64::min);
        let pivot = pivot_position(loads.len(), self.rules.cpu_pivot)
            .map(|position| *loads.select_nth_unstable_by(position, f64::total_cmp).1);
        Pivots {
            cpu: pivot.unwrap_or(self.rules.most_cpu),
            least_cpu,
            ..previous
        }
    }

    fn admit(&self, pivots: Pivots) {
        let most_cpu = pivots.cpu.min(self.rules.most_cpu);
        let mut roster = self.roster.borrow_mut();
        let healthy: Vec<_> = roster.healthy_teams().collect();
        let admissions: Vec<_> = healthy
            .into_iter()
            .map(|key| {
                let crew = roster.crew(key);
                let admission = Admission {
                    space: match crew.has_room(pivots.space, &self.rules.space) {
                        true => Entrance::Open,
                        false => Entrance::Closed,
                    },
                    cpu: match crew.average_cpu() <= most_cpu {
                        true => Entrance::Open,
                        false => Entrance::Closed,
                    },
                };
                (key, admission)
            })
            .collect();
        let roomy = |admission: &&(Key<Team>, Admission)| {
            [admission.1.space, admission.1.cpu] == [Entrance::Open; 2]
        };
        let open = |entrance: fn(&Admission) -> Entrance| {
            let admitted = admissions.iter().map(|(_, admission)| entrance(admission));
            admitted
                .filter(|entrance| *entrance == Entrance::Open)
                .count()
        };
        self.host.report(
            Event::info(c"TeamEligibilityCount")
                .detail(c"TotalTeam", roster.team_keys().len())
                .detail(c"HealthyTeam", admissions.len())
                .detail(
                    c"AllMetricsLowTeam",
                    admissions.iter().filter(roomy).count(),
                )
                .detail(c"LowDiskUtilTeam", open(|admission| admission.space))
                .detail(c"LowCPUTeam", open(|admission| admission.cpu))
                .detail(c"PivotAvailableSpaceRatio", pivots.space)
                .detail(c"PivotCpuRatio", pivots.cpu),
        );
        roster.admit_teams(admissions);
    }
}

fn pivot_position(count: usize, ratio: f64) -> Option<usize> {
    let last = count.checked_sub(1)?;
    Some(((count as f64 * ratio.min(1.0)) as usize).min(last))
}
