use std::rc::Rc;

use crustacean_core::{
    error::ErrorCode,
    tag::{Locality, Tag},
    version::Version,
};
use crustacean_log_cursor::{
    buffered::{BufferedCursor, Intake, PoppedData, Sources},
    cursor::Shared,
    epochs::{Epoch, EpochCursor},
    network::{Eagerness, Emptiness, Settings, SmallReplies, Transport},
    position::LogVersion,
    replicas::{Arrangement, Fleet, Policy as Judge, ReplicaCursor, Team},
    server::{Manner, ServerCursor, Stretch as Reach},
    transactions::View,
};
use crustacean_log_system::{
    history::{Generation, History, LogFormat, LogSet, Reach as Extent, Status, Uid as LogId},
    peek::{ForWorker, FormerTag, Popped, Retagged, Source as Origin, Tagged, TransactionState},
    placement::{Placement, Realm as Region},
    pops::{Drain, Goal, Kind, Pops},
    program::{Cursor, Gathering, Leg, Pace, Program, Reading, Step, Stretch},
    satellite::SatelliteTeams,
};
use crustacean_runtime::{
    crew::Crew,
    fault::Fault,
    host::{Host, Operation},
};
use crustacean_wire::{
    domain::Flag,
    interface::{
        log::TLogLockResult,
        log_system::{LogSystemConfig, OldTLogConfiguration, TLogSet},
    },
    reply::ReplyPromise,
    uid::Uid,
};
use futures::{FutureExt, future::try_join_all};

use crate::{
    epoch::{attributes, policy},
    insistence::{insist, unless_gone},
};

use super::keeper::{Keeper, Rails, Sheet};

const POP_DELAY: f64 = 1.0;
const PEEKING: Settings = Settings {
    transport: Transport::Requests,
    parallel_requests: 32,
    tracker_expiration: 600.0,
    reset_interval: 300.0,
    longest_latency: 0.5,
    full_reply_bytes: 150_000,
    small_replies: SmallReplies::Ignored,
    stats_interval: 10.0,
    slow_replies: 2.0,
    slow_ratio: 0.5,
    outstanding_messages: 5000,
    gathering_delay: 0.005,
    prefetched_epochs: 10,
};

fn identity(id: Uid) -> LogId {
    LogId([id.first, id.second])
}

struct Quarter {
    locality: Locality,
    extent: Extent,
    start: Version,
    format: LogFormat,
    placement: Option<Rc<Placement>>,
    server_ids: Vec<LogId>,
    router_ids: Vec<LogId>,
    backup_ids: Vec<LogId>,
    servers: Vec<Keeper>,
    routers: Vec<Keeper>,
    replication: usize,
}

struct Bench(Rc<Placement>);

impl Judge for Bench {
    fn is_satisfied_by(&self, servers: &[usize]) -> bool {
        self.0.roster().satisfied_by(servers)
    }
}

impl Quarter {
    fn new(rails: &Rails, set: &TLogSet) -> Result<Self, Fault> {
        let keepers = |logs: &[_]| -> Vec<Keeper> {
            let keepers = logs.iter().map(|log| Keeper::of(&rails.network, log));
            keepers.collect()
        };
        let servers = keepers(&set.logs);
        let teams = set.satellite_tag_locations.iter().map(|team| {
            let places = team.iter().map(|place| *place as usize);
            places.collect::<Vec<usize>>()
        });
        let region = Region::new(
            set.locality,
            SatelliteTeams::from(teams.collect::<Vec<_>>()),
        );
        let placement = match servers.is_empty() {
            true => None,
            false => {
                let policy = policy(&set.policy)
                    .ok_or_else(|| Fault::violated("a set of log servers has a policy"))?;
                let homes: Vec<_> = set.localities.iter().map(attributes).collect();
                Some(Rc::new(Placement::new(region, policy, &homes)))
            }
        };
        let routers = keepers(&set.log_routers);
        let ids = |keepers: &[Keeper]| keepers.iter().map(|log| identity(log.id)).collect();
        Ok(Self {
            locality: set.locality,
            extent: match set.is_local {
                Flag::On => Extent::Local,
                Flag::Off => Extent::Remote,
            },
            start: set.start_version,
            format: LogFormat(set.log_version.format as u32),
            placement,
            server_ids: ids(&servers),
            router_ids: ids(&routers),
            backup_ids: set
                .backup_workers
                .iter()
                .map(|worker| identity(worker.id))
                .collect(),
            servers,
            routers,
            replication: set.replication_factor as usize,
        })
    }

    fn view(&self) -> LogSet<'_> {
        LogSet {
            locality: self.locality,
            reach: self.extent,
            start: self.start,
            format: self.format,
            placement: self.placement.as_deref(),
            servers: &self.server_ids,
            routers: &self.router_ids,
            backups: &self.backup_ids,
        }
    }

    fn team(&self) -> Team<Keeper> {
        let bench = self.placement.clone().map(Bench);
        Team {
            servers: self.servers.clone(),
            read_quorum: self.servers.len() + 1 - self.replication,
            replication: self.replication,
            policy: bench.map(|bench| Rc::new(bench) as Rc<dyn Judge>),
        }
    }
}

struct Period {
    sets: Vec<Quarter>,
    end: Version,
    router_tags: usize,
    state_tags: usize,
}

impl Period {
    fn new(rails: &Rails, old: &OldTLogConfiguration) -> Result<Self, Fault> {
        Ok(Self {
            sets: quarters(rails, &old.log_sets)?,
            end: old.epoch_end,
            router_tags: old.log_router_tags as usize,
            state_tags: old.transaction_state_tags as usize,
        })
    }

    fn view(&self) -> Generation<'_> {
        Generation {
            sets: self.sets.iter().map(Quarter::view).collect(),
            end: self.end,
            router_tags: self.router_tags,
            transaction_state_tags: self.state_tags,
        }
    }
}

fn quarters<'a>(
    rails: &Rails,
    sets: impl IntoIterator<Item = &'a TLogSet>,
) -> Result<Vec<Quarter>, Fault> {
    let quarters = sets.into_iter().map(|set| Quarter::new(rails, set));
    quarters.collect()
}

pub struct Realm {
    rails: Rails,
    sets: Vec<Quarter>,
    old: Vec<Period>,
    state_tags: usize,
    status: Status,
    recover_at: Option<Version>,
    recovered_at: Option<Version>,
    sharing: Vec<Locality>,
    pops: Rc<Pops>,
    drains: Crew,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Scope {
    Current,
    Source,
    LocalOnly,
}

impl Realm {
    pub fn current(rails: Rails, config: &LogSystemConfig, scope: Scope) -> Result<Self, Fault> {
        let wanted = |set: &&TLogSet| scope != Scope::LocalOnly || set.is_local == Flag::On;
        let old = config.old_logs.iter().map(|old| Period::new(&rails, old));
        Ok(Self {
            sets: quarters(&rails, config.log_sets.iter().filter(wanted))?,
            old: old.collect::<Result<_, _>>()?,
            state_tags: config.transaction_state_tags as usize,
            status: match config.stopped {
                Flag::On => Status::Stopped,
                Flag::Off => Status::Running,
            },
            recover_at: None,
            recovered_at: config.recovered_at.filter(|_| scope == Scope::Source),
            sharing: config.pseudo_localities.clone(),
            pops: Rc::default(),
            drains: Crew::default(),
            rails,
        })
    }

    pub fn former(rails: Rails, config: &LogSystemConfig) -> Result<Self, Fault> {
        let mut old = config.old_logs.iter();
        let latest = old.next();
        let older = old.map(|old| Period::new(&rails, old));
        let state_tags = latest.map_or(0, |latest| latest.transaction_state_tags);
        let sets = latest.into_iter().flat_map(|latest| &latest.log_sets);
        Ok(Self {
            sets: quarters(&rails, sets)?,
            old: older.collect::<Result<_, _>>()?,
            state_tags: state_tags as usize,
            status: Status::Stopped,
            recover_at: None,
            recovered_at: None,
            sharing: config.pseudo_localities.clone(),
            pops: Rc::default(),
            drains: Crew::default(),
            rails,
        })
    }

    fn history(&self) -> History<'_> {
        History {
            sets: self.sets.iter().map(Quarter::view).collect(),
            transaction_state_tags: self.state_tags,
            old: self.old.iter().map(Period::view).collect(),
            status: self.status,
            recover_at: self.recover_at,
            recovered_at: self.recovered_at,
        }
    }

    pub fn ended_at(self, recover_at: Version) -> Self {
        Self {
            recover_at: Some(recover_at),
            ..self
        }
    }

    pub fn peek_state(&self, view: View) -> Shared<Sheet> {
        let mut program = Program::default();
        let history = self.history();
        let peek = TransactionState {
            history: &history,
            begin: view.begin,
            region: view.locality,
            region_end: Some(view.local_end).filter(|end| end.0 >= 0),
            popped: match view.popped_data {
                PoppedData::Discarded => Popped::Discardable,
                PoppedData::Kept => Popped::Kept,
            },
        };
        peek.open(&mut program);
        self.run(program)
    }

    fn sets_of(&self, generation: usize) -> &[Quarter] {
        match generation {
            0 => &self.sets,
            generation => &self.old[generation - 1].sets,
        }
    }

    pub fn peek(&self, tags: &[Tag], begin: Version, last: Option<Version>) -> Shared<Sheet> {
        let mut program = Program::default();
        let history = self.history();
        let peek = Tagged {
            history: &history,
            begin,
            last,
            pace: Pace::Parallel,
        };
        peek.open_all(tags, &mut program);
        self.run(program)
    }

    pub fn peek_retagged(
        &self,
        tag: Tag,
        begin: Version,
        former: &[FormerTag],
    ) -> Result<Shared<Sheet>, Fault> {
        let mut program = Program::default();
        let history = self.history();
        let peek = Retagged {
            history: &history,
            tag,
            begin,
            former,
        };
        peek.open(&mut program)
            .map_err(|_| Fault::genuine(ErrorCode::WORKER_REMOVED))?;
        Ok(self.run(program))
    }

    pub fn peek_for_worker(
        &self,
        worker: LogId,
        tag: Tag,
        begin: Version,
        source: Origin,
    ) -> Shared<Sheet> {
        let mut program = Program::default();
        let history = self.history();
        let peek = ForWorker {
            history: &history,
            worker,
            tag,
            begin,
            source,
        };
        peek.open(&mut program);
        self.run(program)
    }

    fn run(&self, program: Program) -> Shared<Sheet> {
        let opened = program.into_steps().into_iter().fold(
            Vec::<Shared<Sheet>>::new(),
            |mut opened, step| {
                match step {
                    Step::Report(event) => self.rails.voice.report(event),
                    Step::Open(cursor) => {
                        let cursor = self.open(cursor, &opened);
                        opened.push(cursor);
                    }
                }
                opened
            },
        );
        opened
            .into_iter()
            .next_back()
            .expect("a peek opens a cursor")
    }

    fn open(&self, cursor: Cursor, opened: &[Shared<Sheet>]) -> Shared<Sheet> {
        let rails = self.rails.clone();
        let settings = Rc::new(PEEKING);
        match cursor {
            Cursor::Nothing(stretch, pace) => {
                let nobody = Keeper::nobody(&rails.network);
                ServerCursor::new(rails, nobody, settings, reach(stretch), manner(pace))
            }
            Cursor::Leg(leg) => self.open_leg(leg),
            Cursor::Chain { links, ends } => {
                let mut links = links.into_iter().map(|slot| opened[slot.0].clone());
                let latest = links.next().expect("a chain has a link");
                let earlier: Vec<_> = links.collect();
                let unpaired = ends.len() - earlier.len();
                let earlier = earlier.into_iter().zip(&ends[unpaired..]);
                let earlier = earlier.map(|(cursor, end)| Epoch {
                    cursor,
                    end: LogVersion::start_of(*end),
                });
                EpochCursor::new(latest, earlier.collect(), PEEKING.prefetched_epochs)
            }
            Cursor::Gather {
                parts,
                begin,
                end,
                gathering,
            } => {
                let parts = parts.into_iter().map(|slot| opened[slot.0].clone());
                let intake = Intake {
                    span: begin..end,
                    sources: match gathering {
                        Gathering::TaggedAcrossUpgrade => Sources::Split,
                        _ => Sources::Overlapping,
                    },
                    popped_data: match gathering {
                        Gathering::DiscardableTransactionState => PoppedData::Discarded,
                        _ => PoppedData::Kept,
                    },
                };
                BufferedCursor::over_cursors(rails, settings, parts.collect(), intake)
            }
        }
    }

    fn open_leg(&self, leg: Leg) -> Shared<Sheet> {
        let rails = self.rails.clone();
        let settings = Rc::new(PEEKING);
        let sets = self.sets_of(leg.generation);
        let first = &sets[leg.sets[0]];
        let (stretch, eagerness) = (reach(leg.stretch), manner(leg.pace).eagerness);
        match leg.reading {
            Reading::Server(server) => {
                let server = first.servers[server].clone();
                ServerCursor::new(rails, server, settings, stretch, manner(leg.pace))
            }
            Reading::Routers => {
                let routers = first.routers.clone();
                BufferedCursor::over_servers(rails, settings, routers, stretch, eagerness)
            }
            Reading::Quorum(server) => {
                let fleet = Fleet {
                    teams: vec![first.team()],
                    home: 0,
                    favourite: Some(server),
                    arrangement: Arrangement::Flat,
                };
                ReplicaCursor::open(rails, &settings, fleet, stretch, eagerness)
            }
            Reading::Sets(server) => {
                let fleet = Fleet {
                    teams: leg.sets.iter().map(|set| sets[*set].team()).collect(),
                    home: leg.best,
                    favourite: Some(server),
                    arrangement: Arrangement::Layered,
                };
                ReplicaCursor::open(rails, &settings, fleet, stretch, eagerness)
            }
        }
    }

    pub fn pop(&self, tag: Tag, goal: Goal, region: Locality) {
        let drains = self.pops.request(&self.history(), tag, goal, region);
        drains.into_iter().for_each(|drain| {
            let Drain {
                generation,
                set,
                worker,
                kind,
            } = drain;
            let set = &self.sets_of(generation)[set];
            let keeper = match kind {
                Kind::Server => set.servers[worker].clone(),
                Kind::Router => set.routers[worker].clone(),
            };
            let voice = self.rails.voice.clone();
            let draining = self.pops.clone().drain(voice, keeper, tag, kind, POP_DELAY);
            self.drains.add(draining);
        });
    }

    pub fn share(&self, tag: Tag, to: Version) -> Option<Version> {
        let is_shared = self.sharing.contains(&tag.locality);
        is_shared.then(|| self.pops.share(tag, to, self.sharing.iter().copied()))
    }

    pub fn lock_every_log(&self) -> Operation<()> {
        let servers = self.sets.iter().flat_map(|set| &set.servers);
        let locks = servers.filter_map(|log| {
            let counter = log.counter?;
            let network = log.network.clone();
            Some(async move {
                let lock = |reply: ReplyPromise<TLogLockResult>| reply;
                unless_gone(insist(network, counter.locks, lock).await)
                    .await
                    .map(drop)
            })
        });
        let locks: Vec<_> = locks.collect();
        async move { try_join_all(locks).await.map(drop) }.boxed_local()
    }
}

fn reach(stretch: Stretch) -> Reach {
    let Stretch { tag, begin, end } = stretch;
    Reach { tag, begin, end }
}

fn manner(pace: Pace) -> Manner {
    Manner {
        emptiness: Emptiness::Awaited,
        eagerness: match pace {
            Pace::Sequential => Eagerness::OnDemand,
            Pace::Parallel => Eagerness::Parallel,
        },
    }
}
