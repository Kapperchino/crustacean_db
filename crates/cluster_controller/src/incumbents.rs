use std::{cmp::Ordering, collections::BTreeSet, ffi::CStr};

use crustacean_runtime::{event::Event, host::Host};

use crate::{
    class::{Fitness, Role},
    configuration::{Extent, Region, RegionPair},
    failover::Failover,
    locality::Label,
    logs::LogOrder,
    policy::Policy,
    rating::{Rating, compare_ratings},
    refusal::Refusal,
    roles::{Frontend, Sharing, Vacancy},
    satellites::{SatelliteChoice, Satellites},
    scene::Scene,
    usage::Usage,
    worker::{Candidacy, Reach, Worker},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Stage {
    Uninitialized,
    ReadingState,
    LockingState,
    Recruiting,
    RecoveryTransaction,
    WritingState,
    AcceptingCommits,
    AllLogsRecruited,
    StorageRecovered,
    FullyRecovered,
}

impl Stage {
    const ALL: [Self; 10] = [
        Self::Uninitialized,
        Self::ReadingState,
        Self::LockingState,
        Self::Recruiting,
        Self::RecoveryTransaction,
        Self::WritingState,
        Self::AcceptingCommits,
        Self::AllLogsRecruited,
        Self::StorageRecovered,
        Self::FullyRecovered,
    ];
}

impl From<i32> for Stage {
    fn from(code: i32) -> Self {
        let index = usize::try_from(code).ok();
        index
            .and_then(|index| Self::ALL.get(index).copied())
            .unwrap_or(Self::Uninitialized)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LogPlace {
    Primary,
    Satellite,
    Remote,
}

#[derive(Clone, Debug)]
pub struct LogSet<'a> {
    pub place: LogPlace,
    pub policy: Option<Policy>,
    pub logs: Vec<Label<'a>>,
    pub routers: Vec<Label<'a>>,
    pub backups: Vec<Label<'a>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MasterStanding {
    Welcome,
    Excluded,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RemoteHealth {
    Healthy,
    Unhealthy,
}

#[derive(Clone, Debug)]
pub struct Incumbents<'a> {
    pub stage: Stage,
    pub master: Label<'a>,
    pub master_standing: MasterStanding,
    pub log_sets: Vec<LogSet<'a>>,
    pub commit_proxies: Vec<Label<'a>>,
    pub grv_proxies: Vec<Label<'a>>,
    pub resolvers: Vec<Label<'a>>,
    pub remote_health: RemoteHealth,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
    Better,
    Worse,
    Equal,
}

enum Stop {
    Unready,
    Better(Box<Event>),
    Worse(Box<Event>),
    Refused(Refusal),
}

impl From<Refusal> for Stop {
    fn from(refusal: Refusal) -> Self {
        Self::Refused(refusal)
    }
}

impl Stop {
    fn better(explain: impl FnOnce(Event) -> Event) -> Self {
        Self::Better(Box::new(explain(Event::info(c"BetterMasterExists"))))
    }

    fn worse(explain: impl FnOnce(Event) -> Event) -> Self {
        Self::Worse(Box::new(explain(Event::info(c"NewRecruitmentIsWorse"))))
    }

    fn unless_equal(
        old_against_new: Ordering,
        explain: impl FnOnce(Event) -> Event,
    ) -> Result<(), Self> {
        match old_against_new {
            Ordering::Greater => Err(Self::better(explain)),
            Ordering::Less => Err(Self::worse(explain)),
            Ordering::Equal => Ok(()),
        }
    }
}

#[derive(Clone, Copy)]
struct Duty {
    missing: &'static str,
    excluded: &'static str,
}

impl Duty {
    const LOG: Self = Self {
        missing: "CannotFindTLog",
        excluded: "TLogExcluded",
    };
    const LOG_ROUTER: Self = Self {
        missing: "CannotFindLogRouter",
        excluded: "LogRouterExcluded",
    };
    const BACKUP: Self = Self {
        missing: "CannotFindBackupWorker",
        excluded: "BackupWorkerExcluded",
    };
    const COMMIT_PROXY: Self = Self {
        missing: "CannotFindCommitProxy",
        excluded: "CommitProxyExcluded",
    };
    const GRV_PROXY: Self = Self {
        missing: "CannotFindGrvProxy",
        excluded: "GrvProxyExcluded",
    };
    const RESOLVER: Self = Self {
        missing: "CannotFindResolver",
        excluded: "ResolverExcluded",
    };
}

struct Comparison {
    old: &'static CStr,
    new: &'static CStr,
}

const COMPARISONS: [Comparison; 8] = [
    Comparison {
        old: c"OldTLogFit",
        new: c"NewTLogFit",
    },
    Comparison {
        old: c"OldSatelliteFit",
        new: c"NewSatelliteFit",
    },
    Comparison {
        old: c"OldCommitProxyFit",
        new: c"NewCommitProxyFit",
    },
    Comparison {
        old: c"OldGrvProxyFit",
        new: c"NewGrvProxyFit",
    },
    Comparison {
        old: c"OldResolverFit",
        new: c"NewResolverFit",
    },
    Comparison {
        old: c"OldBackupWorkerFit",
        new: c"NewBackupWorkerFit",
    },
    Comparison {
        old: c"OldRemoteFit",
        new: c"NewRemoteFit",
    },
    Comparison {
        old: c"OldRouterFit",
        new: c"NewRouterFit",
    },
];

#[derive(Default)]
struct Staff<'s, 'a> {
    logs: Vec<&'s Worker<'a>>,
    satellite_logs: Vec<&'s Worker<'a>>,
    remote_logs: Vec<&'s Worker<'a>>,
    log_routers: Vec<&'s Worker<'a>>,
    backups: Vec<&'s Worker<'a>>,
    frontend: Frontend<'s, 'a>,
}

pub struct Judge<'c, 'a, H> {
    pub scene: &'c Scene<'a, H>,
}

impl<'c, 'a, H: Host> Judge<'c, 'a, H> {
    pub fn judge(
        &self,
        incumbents: &Incumbents<'a>,
        preferred: &[Label],
    ) -> Result<Verdict, Refusal> {
        match self.review(incumbents, preferred) {
            Ok(()) | Err(Stop::Unready) => Ok(Verdict::Equal),
            Err(Stop::Better(event)) => {
                self.scene.host.report(*event);
                Ok(Verdict::Better)
            }
            Err(Stop::Worse(event)) => {
                self.scene.host.report(*event);
                Ok(Verdict::Worse)
            }
            Err(Stop::Refused(refusal)) => Err(refusal),
        }
    }

    fn review(&self, incumbents: &Incumbents<'a>, preferred: &[Label]) -> Result<(), Stop> {
        let home = self.scene.cluster.controller.data_center;
        let controller = self.scene.cluster.controller.process;
        let host = &self.scene.host;
        match incumbents.stage >= Stage::AcceptingCommits {
            true => Ok(()),
            false => Err(Stop::Unready),
        }?;
        match self.scene.cluster.workforce.find(controller) {
            Some(worker) if worker.candidacy == Candidacy::Withdrawn => Err(Stop::worse(|event| {
                event.detail(c"Reason", "ClusterControllerExcluded")
            })),
            _ => Ok(()),
        }?;
        Failover { scene: self.scene }.consider(incumbents.remote_health, preferred)?;
        let master = self
            .scene
            .cluster
            .workforce
            .find(incumbents.master)
            .ok_or_else(|| {
                Stop::worse(|event| {
                    event
                        .detail(c"Reason", "CannotFindMaster")
                        .detail(c"ProcessID", incumbents.master)
                })
            })?;
        let old = self.current_staff(incumbents)?;

        let mut old_usage = Usage::from_iter([controller]);
        let mut usage = old_usage.clone();
        old_usage.add(master.process, 1);
        let vacancy = |role| Vacancy {
            role,
            data_center: home,
            demand: Reach::Steady,
        };
        let candidate = self.scene.roles().recruit_lead(
            vacancy(Role::Master),
            Fitness::Never,
            &mut usage,
            &Sharing::default(),
        )?;
        let old_fitness = match incumbents.master_standing {
            MasterStanding::Welcome => master.fitness(Role::Master),
            MasterStanding::Excluded => master.fitness(Role::Master).max(Fitness::Excluded),
        };
        let fitness = candidate.worker.configured_fitness(Role::Master);
        let with_controller = [master, candidate.worker].map(|worker| worker.process == controller);
        let company = match with_controller {
            [true, false] => Ordering::Greater,
            _ => Ordering::Equal,
        };
        let describe_masters = |event: Event| {
            event
                .detail(c"OldMasterFit", old_fitness as i64)
                .detail(c"NewMasterFit", fitness as i64)
        };
        Stop::unless_equal(old_fitness.cmp(&fitness).then(company), |event| {
            let [old, new] = with_controller.map(i64::from);
            describe_masters(event)
                .detail(c"OldIsCC", old)
                .detail(c"NewIsCC", new)
        })?;

        let RegionPair { primary, remote } = self.scene.configuration.regions_around(home);
        let primary_centers = match self.scene.configuration.regions.is_empty() {
            true => BTreeSet::new(),
            false => BTreeSet::from([home]),
        };
        old_usage.employ(&old.logs);
        let old_logs = Rating::of(Role::Log, &old.logs, &old_usage, host);
        let logs = self
            .scene
            .logs()
            .recruit(&self.scene.steady_logs(primary_centers), &mut usage)?;
        let new_logs = Rating::of(Role::Log, &logs, &usage, host);

        let old_choice = current_satellite_choice(primary, incumbents)?;
        old_usage.employ(&old.satellite_logs);
        let old_satellites = Rating::of(Role::Log, &old.satellite_logs, &old_usage, host);
        let mode = self.scene.configuration.satellite_mode(primary);
        let satellites = primary
            .zip(mode)
            .map(|(region, mode)| {
                self.scene
                    .satellites()
                    .recruit(region, mode, remote, &mut usage, Reach::Steady)
            })
            .transpose()?;
        let new_satellites = satellites.as_ref().map_or(old_satellites, |satellites| {
            Rating::of(Role::Log, &satellites.logs, &usage, host)
        });
        let satellites = satellites.unwrap_or_else(|| Satellites {
            logs: old.satellite_logs.clone(),
            choice: SatelliteChoice::Configured,
        });
        let describe_choices = |event: Event| {
            let [old, new] = [old_choice, satellites.choice]
                .map(|choice| i64::from(choice == SatelliteChoice::Fallback));
            event
                .detail(c"OldSatelliteFallback", old)
                .detail(c"NewSatelliteFallback", new)
        };
        Stop::unless_equal(old_choice.cmp(&satellites.choice), describe_choices)?;
        let old_priority = lowest_satellite_priority(primary, &old.satellite_logs);
        let new_priority = lowest_satellite_priority(primary, &satellites.logs);
        Stop::unless_equal(new_priority.cmp(&old_priority), |event| {
            event
                .detail(c"OldSatelliteRegionFit", i64::from(old_priority))
                .detail(c"NewSatelliteRegionFit", i64::from(new_priority))
        })?;

        old_usage.employ(&old.remote_logs);
        let old_remote = Rating::of(Role::Log, &old.remote_logs, &old_usage, host);
        let is_remote_staffed = matches!(
            incumbents.stage,
            Stage::AllLogsRecruited | Stage::FullyRecovered
        );
        let new_remote = match (self.scene.configuration.extent, is_remote_staffed) {
            (Extent::ManyRegions, true) => {
                let order = LogOrder {
                    replication: &self.scene.configuration.remote_logs,
                    demand: Reach::Steady,
                    data_centers: remote
                        .map(|remote| remote.data_center)
                        .into_iter()
                        .collect(),
                    passed_over: logs
                        .iter()
                        .chain(&satellites.logs)
                        .map(|log| log.id)
                        .collect(),
                };
                let remote_logs = self.scene.logs().recruit(&order, &mut usage)?;
                Rating::of(Role::Log, &remote_logs, &usage, host)
            }
            _ => old_remote,
        };

        old_usage.employ(&old.log_routers);
        let old_routers = Rating::of(Role::LogRouter, &old.log_routers, &old_usage, host);
        let new_routers = match (self.scene.configuration.extent, incumbents.stage) {
            (Extent::ManyRegions, Stage::FullyRecovered) => {
                let vacancy = Vacancy {
                    data_center: remote.and_then(|remote| remote.data_center),
                    ..vacancy(Role::LogRouter)
                };
                let amount = self.routers_for(new_logs) as usize;
                let routers = self.scene.roles().recruit_all(
                    vacancy,
                    amount,
                    &mut usage,
                    &Sharing::default(),
                    None,
                );
                Rating::of(Role::LogRouter, &routers, &usage, host)
            }
            _ => old_routers,
        };

        old.frontend.employ(&mut old_usage);
        let old_frontend = old.frontend.rating(&old_usage, host);
        let new_frontend = self
            .scene
            .roles()
            .recruit_frontend(home, Reach::Steady, &mut usage)?
            .rating(&usage, host);
        old_usage.employ(&old.backups);
        let old_backups = Rating::of(Role::Backup, &old.backups, &old_usage, host);
        let backups = self.scene.roles().recruit_all(
            vacancy(Role::Backup),
            old.backups.len(),
            &mut usage,
            &Sharing::default(),
            None,
        );
        let new_backups = Rating::of(Role::Backup, &backups, &usage, host);

        let old_ratings = [
            old_logs,
            old_satellites,
            old_frontend.commit_proxies,
            old_frontend.grv_proxies,
            old_frontend.resolvers,
            old_backups,
            old_remote,
            old_routers.short_of(self.routers_for(old_logs)),
        ];
        let new_ratings = [
            new_logs,
            new_satellites,
            new_frontend.commit_proxies,
            new_frontend.grv_proxies,
            new_frontend.resolvers,
            new_backups,
            new_remote,
            new_routers.short_of(self.routers_for(new_logs)),
        ];
        Stop::unless_equal(compare_ratings(&old_ratings, &new_ratings), |event| {
            let ratings = old_ratings.iter().zip(&new_ratings);
            describe_choices(COMPARISONS.iter().zip(ratings).fold(
                describe_masters(event),
                |event, (names, (old, new))| {
                    event
                        .detail(names.old, old.to_string())
                        .detail(names.new, new.to_string())
                },
            ))
        })
    }

    fn current_staff(&self, incumbents: &Incumbents<'a>) -> Result<Staff<'c, 'a>, Stop> {
        let mut staff = Staff::default();
        let mut routers = BTreeSet::new();
        let mut backups = BTreeSet::new();
        for set in &incumbents.log_sets {
            let logs = self.holders(Duty::LOG, &set.logs)?;
            match set.place {
                LogPlace::Primary => staff.logs.extend(logs),
                LogPlace::Satellite => staff.satellite_logs.extend(logs),
                LogPlace::Remote => staff.remote_logs.extend(logs),
            }
            let holders = self.holders(Duty::LOG_ROUTER, &set.routers)?.into_iter();
            staff
                .log_routers
                .extend(holders.filter(|worker| routers.insert(worker.contact.primary)));
            let holders = self.holders(Duty::BACKUP, &set.backups)?.into_iter();
            staff
                .backups
                .extend(holders.filter(|worker| backups.insert(worker.contact.primary)));
        }
        staff.frontend = Frontend {
            commit_proxies: self.holders(Duty::COMMIT_PROXY, &incumbents.commit_proxies)?,
            grv_proxies: self.holders(Duty::GRV_PROXY, &incumbents.grv_proxies)?,
            resolvers: self.holders(Duty::RESOLVER, &incumbents.resolvers)?,
        };
        Ok(staff)
    }

    fn holders(&self, duty: Duty, processes: &[Label]) -> Result<Vec<&'c Worker<'a>>, Stop> {
        let holders = processes.iter().map(|process| {
            let explained = |reason: &'static str| {
                move |event: Event| {
                    event
                        .detail(c"Reason", reason)
                        .detail(c"ProcessID", *process)
                }
            };
            let worker = self.scene.cluster.workforce.find(*process);
            match worker.map(|worker| (worker, worker.candidacy)) {
                Some((worker, Candidacy::Eligible)) => Ok(worker),
                Some((_, Candidacy::Withdrawn)) => Err(Stop::better(explained(duty.excluded))),
                None => Err(Stop::worse(explained(duty.missing))),
            }
        });
        holders.collect()
    }

    fn routers_for(&self, logs: Rating) -> i32 {
        let routers = self.scene.configuration.log_routers as i32;
        logs.count * (routers / logs.count.max(1)).max(1)
    }
}

fn current_satellite_choice(
    region: Option<&Region>,
    incumbents: &Incumbents,
) -> Result<SatelliteChoice, Refusal> {
    let mut sets = incumbents.log_sets.iter();
    let satellite = sets.find(|set| set.place == LogPlace::Satellite);
    let modes = region.and_then(|region| region.mode.as_ref().zip(region.fallback.as_ref()));
    match (satellite.and_then(|set| set.policy.as_ref()), modes) {
        (Some(policy), Some((mode, _))) if *policy == mode.policy => {
            Ok(SatelliteChoice::Configured)
        }
        (Some(policy), Some((_, fallback))) if *policy == fallback.policy => {
            Ok(SatelliteChoice::Fallback)
        }
        (Some(_), Some(_)) => Err(Refusal::contradiction(
            "a satellite uses its region's policy or the fallback",
        )),
        _ => Ok(SatelliteChoice::Configured),
    }
}

fn lowest_satellite_priority(region: Option<&Region>, logs: &[&Worker]) -> i32 {
    logs.iter().fold(i32::MAX, |lowest, log| {
        region
            .and_then(|region| region.satellite_priority(log.data_center()))
            .map_or(-1, |priority| lowest.min(priority))
    })
}
