use std::{
    cmp::Ordering,
    collections::{BTreeMap, BTreeSet},
    ffi::CStr,
};

use crustacean_runtime::{
    event::{Event, Reporter, Severity},
    host::{Host, Setting},
};

use crate::{
    class::{Fitness, Role},
    configuration::{Backups, Region, RegionPair},
    locality::Label,
    logs::LogOrder,
    rating::Rating,
    refusal::Refusal,
    roles::{Frontend, FrontendRating, Sharing, Vacancy},
    satellites::{SatelliteChoice, Satellites},
    scene::{Lag, Patience, Scene},
    selection::Candidates,
    usage::Usage,
    worker::{Disk, Reach, Worker, WorkerId},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Storage {
    Existing,
    Missing,
}

#[derive(Clone, Copy, Debug)]
pub struct Request {
    pub storage: Storage,
    pub old_log_routers: usize,
}

#[derive(Clone, Debug)]
pub struct Placement<'s, 'a> {
    pub data_center: Label<'a>,
    pub storage: Vec<&'s Worker<'a>>,
    pub logs: Vec<&'s Worker<'a>>,
    pub satellite_logs: Vec<&'s Worker<'a>>,
    pub satellite_choice: SatelliteChoice,
    pub old_log_routers: Vec<&'s Worker<'a>>,
    pub frontend: Frontend<'s, 'a>,
    pub backups: Vec<&'s Worker<'a>>,
}

#[derive(Clone, Debug)]
pub struct RemoteRequest<'a> {
    pub data_center: Label<'a>,
    pub log_routers: usize,
    pub passed_over: Vec<WorkerId>,
}

#[derive(Clone, Debug)]
pub struct RemotePlacement<'s, 'a> {
    pub logs: Vec<&'s Worker<'a>>,
    pub log_routers: Vec<&'s Worker<'a>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Scrutiny {
    First,
    Repeated,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Quality {
    Expected,
    Poor,
}

struct Draft<'s, 'a> {
    placement: Placement<'s, 'a>,
    quality: Quality,
}

struct FrontendDraft<'s, 'a> {
    frontend: Frontend<'s, 'a>,
    backups: Vec<&'s Worker<'a>>,
}

struct Contest<'s, 'a> {
    data_center: Label<'a>,
    rating: Option<FrontendRating>,
    rivals: i32,
    home: Option<FrontendDraft<'s, 'a>>,
}

impl Quality {
    fn of(wanted: Rating, actual: Rating) -> Self {
        match wanted.is_missed_by(&actual) {
            true => Self::Poor,
            false => Self::Expected,
        }
    }
}

impl<'s, 'a> Draft<'s, 'a> {
    fn accepted_in(self, home: Label) -> Result<Placement<'s, 'a>, Refusal> {
        match self.quality {
            Quality::Poor => Err(Refusal::OperationFailed),
            Quality::Expected if self.placement.data_center == home => Ok(self.placement),
            Quality::Expected => Err(Refusal::NoMoreServers),
        }
    }
}

pub struct Planner<'c, 'a, H> {
    pub scene: &'c Scene<'a, H>,
}

impl<'c, 'a, H: Host> Planner<'c, 'a, H> {
    pub fn place(&self, request: Request) -> Result<Placement<'c, 'a>, Refusal> {
        let placement = self.draft(request, Scrutiny::First)?;
        match (self.scene.host.setting(), self.regions_share_satellite()) {
            (Setting::Simulated, false) => {
                let repeated = self
                    .draft(request, Scrutiny::Repeated)
                    .map_err(|_| Refusal::contradiction("the same request can be placed twice"))?;
                self.compare(&placement, &repeated);
            }
            (Setting::Simulated, true) | (Setting::Real, _) => {}
        }
        Ok(placement)
    }

    pub fn place_remote(
        &self,
        request: &RemoteRequest<'a>,
    ) -> Result<RemotePlacement<'c, 'a>, Refusal> {
        let mut usage = self.scene.known_usage();
        let replication = &self.scene.configuration.remote_logs;
        let order = LogOrder {
            replication,
            demand: Reach::Restarting,
            data_centers: BTreeSet::from([request.data_center]),
            passed_over: request.passed_over.clone(),
        };
        let logs = self.scene.logs().recruit(&order, &mut usage)?;
        let vacancy = Vacancy {
            role: Role::LogRouter,
            data_center: request.data_center,
            demand: Reach::Restarting,
        };
        let log_routers = self.scene.roles().recruit_all(
            vacancy,
            request.log_routers,
            &mut usage,
            &Sharing::default(),
            None,
        );
        let expected_logs = expected(Role::Log, self.scene.expectations.log, replication.wanted);
        let expected_routers = expected(
            Role::LogRouter,
            self.scene.expectations.log_router,
            request.log_routers,
        );
        let poor =
            expected_logs.is_missed_by(&Rating::of(Role::Log, &logs, &usage, &self.scene.host))
                || expected_routers.is_missed_by(&Rating::of(
                    Role::LogRouter,
                    &log_routers,
                    &usage,
                    &self.scene.host,
                ));
        match (self.scene.cluster.remote_patience, poor) {
            (Patience::Waiting, true) => Err(Refusal::OperationFailed),
            _ => Ok(RemotePlacement { logs, log_routers }),
        }
    }

    fn draft(&self, request: Request, scrutiny: Scrutiny) -> Result<Placement<'c, 'a>, Refusal> {
        match self.scene.configuration.regions.as_slice() {
            [] => self.draft_anywhere(request, scrutiny),
            [region] => {
                self.scene.preferences.prefer(&[region.data_center]);
                self.draft_in(region.data_center, request, scrutiny)?
                    .accepted_in(self.scene.cluster.controller.data_center)
            }
            [first, second, ..] => {
                let [first, second] = self.ordered_by_controller(first, second);
                self.report_regions(first, second);
                self.draft_in_either(first, second, request, scrutiny)
            }
        }
    }

    fn report_regions(&self, first: &Region, second: &Region) {
        self.scene.host.report(
            Event::info(c"CCFindWorkersForConfiguration")
                .detail(c"CCDcId", self.scene.cluster.controller.data_center)
                .detail(c"Region0DcId", first.data_center)
                .detail(c"Region1DcId", second.data_center)
                .detail(
                    c"DatacenterVersionDifference",
                    self.scene.cluster.version_difference,
                )
                .detail(
                    c"VersionDifferenceUpdated",
                    i64::from(self.scene.cluster.lag != Lag::Unknown),
                ),
        );
    }

    fn swapped<'r>(
        &self,
        kind: &'static CStr,
        first: &'r Region<'a>,
        second: &'r Region<'a>,
    ) -> [&'r Region<'a>; 2] {
        self.scene.host.report(
            Event::info(kind)
                .detail(c"CCDcId", self.scene.cluster.controller.data_center)
                .detail(c"OldPrimaryDcId", first.data_center)
                .detail(c"NewPrimaryDcId", second.data_center),
        );
        [second, first]
    }

    fn report_misplacement(&self, region: &Region) {
        let home = self.scene.cluster.controller.data_center;
        self.scene.host.report(
            Event::new(Severity::Warning, c"CCRecruitmentFailed")
                .detail(
                    c"Reason",
                    "Recruited Txn system and CC are in different DCs",
                )
                .detail(c"CCDcId", home)
                .detail(c"RecruitedTxnSystemDcId", region.data_center),
        );
    }

    fn draft_in_either(
        &self,
        first: &Region<'a>,
        second: &Region<'a>,
        request: Request,
        scrutiny: Scrutiny,
    ) -> Result<Placement<'c, 'a>, Refusal> {
        let home = self.scene.cluster.controller.data_center;
        let draft = self.draft_in(first.data_center, request, scrutiny);
        let settled = draft.is_ok();
        if settled {
            self.scene
                .preferences
                .prefer(&[first.data_center, second.data_center]);
        }
        draft
            .iter()
            .filter(|draft| draft.quality == Quality::Expected && first.data_center != home)
            .for_each(|_| self.report_misplacement(first));
        let hasty = scrutiny == Scrutiny::First
            && self.scene.cluster.remote_patience == Patience::Waiting
            && second.data_center != home;
        match draft.and_then(|draft| draft.accepted_in(home)) {
            Ok(placement) => Ok(placement),
            Err(_) if hasty => Err(Refusal::OperationFailed),
            Err(Refusal::NoMoreServers) if second.priority >= 0 => {
                self.scene.host.report(
                    Event::new(Severity::Warning, c"AttemptingRecruitmentInRemoteDc")
                        .because(Refusal::NoMoreServers.into())
                        .detail(c"SetPrimaryDesired", i64::from(settled)),
                );
                let draft = self.draft_in(second.data_center, request, scrutiny)?;
                if !settled {
                    self.scene
                        .preferences
                        .prefer(&[second.data_center, first.data_center]);
                }
                draft.accepted_in(home)
            }
            Err(refusal) => Err(refusal),
        }
    }

    fn ordered_by_controller<'r>(
        &self,
        first: &'r Region<'a>,
        second: &'r Region<'a>,
    ) -> [&'r Region<'a>; 2] {
        let home = self.scene.cluster.controller.data_center;
        let [first, second] = match first.priority == second.priority && second.data_center == home
        {
            true => self.swapped(c"CCSwitchPrimaryDc", first, second),
            false => [first, second],
        };
        match (second.data_center == home, self.scene.cluster.lag) {
            (false, _) | (true, Lag::Acceptable) => [first, second],
            (true, Lag::Unknown | Lag::Excessive) if second.priority >= 0 => {
                self.swapped(c"CCSwitchPrimaryDcVersionDifference", first, second)
            }
            (true, Lag::Unknown | Lag::Excessive) => {
                self.scene.host.report(
                    Event::new(Severity::Alarm, c"CCDcPriorityNegative")
                        .by(Reporter::Nobody)
                        .detail(c"DcId", second.data_center)
                        .detail(c"Priority", i64::from(second.priority))
                        .detail(c"FindWorkersInDc", first.data_center)
                        .detail(c"Warning", "Failover did not happen but CC is in remote DC"),
                );
                [first, second]
            }
        }
    }

    fn draft_in(
        &self,
        data_center: Label<'a>,
        request: Request,
        scrutiny: Scrutiny,
    ) -> Result<Draft<'c, 'a>, Refusal> {
        let demand = Reach::Restarting;
        let mut usage = self.scene.known_usage();
        let RegionPair { primary, remote } = self.scene.configuration.regions_around(data_center);
        let storage = self.place_storage(request.storage, Some(data_center))?;
        let order = LogOrder {
            replication: &self.scene.configuration.logs,
            demand,
            data_centers: BTreeSet::from([data_center]),
            passed_over: Vec::new(),
        };
        let logs = self.scene.logs().recruit(&order, &mut usage)?;
        let mode = self.scene.configuration.satellite_mode(primary);
        let satellites = match (primary, mode) {
            (Some(region), Some(mode)) => self
                .scene
                .satellites()
                .recruit(region, mode, remote, &mut usage, demand)?,
            _ => Satellites {
                logs: Vec::new(),
                choice: SatelliteChoice::Configured,
            },
        };
        let frontend = self
            .scene
            .roles()
            .recruit_frontend(data_center, demand, &mut usage)?;
        let wanted = match self.scene.configuration.log_routers {
            0 => logs.len(),
            routers => routers,
        };
        let backups = self.place_backups(data_center, wanted, request, &mut usage);
        let satellite_quality = mode.zip(primary).map(|(_, region)| {
            let actual = Rating::of(Role::Log, &satellites.logs, &usage, &self.scene.host);
            self.log_quality(region.satellite_logs, actual)
        });
        let quality = self
            .log_quality(
                self.scene.configuration.logs.wanted,
                Rating::of(Role::Log, &logs, &usage, &self.scene.host),
            )
            .max(self.frontend_quality(frontend.rating(&usage, &self.scene.host)))
            .max(satellite_quality.unwrap_or(Quality::Expected));
        Ok(Draft {
            placement: Placement {
                data_center,
                storage,
                old_log_routers: self.old_log_routers(&logs, request),
                logs,
                satellite_logs: satellites.logs,
                satellite_choice: satellites.choice,
                frontend,
                backups,
            },
            quality: self.tolerated(scrutiny, quality),
        })
    }

    fn draft_anywhere(
        &self,
        request: Request,
        scrutiny: Scrutiny,
    ) -> Result<Placement<'c, 'a>, Refusal> {
        let home = self.scene.cluster.controller.data_center;
        let mut usage = self.scene.known_usage();
        let order = LogOrder {
            replication: &self.scene.configuration.logs,
            demand: Reach::Restarting,
            data_centers: BTreeSet::new(),
            passed_over: Vec::new(),
        };
        let logs = self.scene.logs().recruit(&order, &mut usage)?;
        let storage = self.place_storage(request.storage, None)?;
        let mut contest = Contest {
            data_center: None,
            rating: None,
            rivals: 1,
            home: None,
        };
        let mut data_centers = self
            .scene
            .cluster
            .workforce
            .data_centers(Reach::Restarting)
            .into_iter();
        while contest.home.is_none()
            && let Some(data_center) = data_centers.next()
        {
            let mut usage = usage.clone();
            let frontend =
                self.scene
                    .roles()
                    .recruit_frontend(data_center, Reach::Restarting, &mut usage);
            contest = match frontend {
                Ok(frontend) if data_center == home => Contest {
                    data_center,
                    rating: Some(frontend.rating(&usage, &self.scene.host)),
                    home: Some(FrontendDraft {
                        frontend,
                        backups: self.place_backups(data_center, logs.len(), request, &mut usage),
                    }),
                    ..contest
                },
                Ok(frontend) => self.contend(
                    contest,
                    data_center,
                    frontend.rating(&usage, &self.scene.host),
                ),
                Err(Refusal::NoMoreServers) => contest,
                Err(refusal) => Err(refusal)?,
            };
        }
        let elsewhere = contest.data_center != home;
        let preferred = [contest.data_center];
        match elsewhere {
            true => {
                let event = Event::info(c"BestDCIsNotClusterDC").by(Reporter::Nobody);
                self.scene.host.report(event);
                self.scene.preferences.prefer(&preferred);
            }
            false => {
                self.scene.preferences.prefer(&[]);
                self.report_staffing(logs.len(), contest.home.as_ref());
            }
        }
        let quality = self
            .log_quality(
                self.scene.configuration.logs.wanted,
                Rating::of(Role::Log, &logs, &usage, &self.scene.host),
            )
            .max(
                contest
                    .rating
                    .map_or(Quality::Poor, |rating| self.frontend_quality(rating)),
            );
        match (elsewhere, self.tolerated(scrutiny, quality)) {
            (true, _) => Err(Refusal::NoMoreServers),
            (false, Quality::Poor) => Err(Refusal::OperationFailed),
            (false, Quality::Expected) => {
                let FrontendDraft { frontend, backups } =
                    contest.home.unwrap_or_else(|| FrontendDraft {
                        frontend: Frontend::default(),
                        backups: Vec::new(),
                    });
                Ok(Placement {
                    data_center: None,
                    storage,
                    old_log_routers: self.old_log_routers(&logs, request),
                    logs,
                    satellite_logs: Vec::new(),
                    satellite_choice: SatelliteChoice::Configured,
                    frontend,
                    backups,
                })
            }
        }
    }

    fn report_staffing(&self, logs: usize, home: Option<&FrontendDraft>) {
        let configuration = &self.scene.configuration;
        let [commit_proxies, grv_proxies, resolvers] = home.map_or([0; 3], |draft| {
            let Frontend {
                commit_proxies,
                grv_proxies,
                resolvers,
            } = &draft.frontend;
            [commit_proxies, grv_proxies, resolvers].map(Vec::len)
        });
        self.scene.host.report(
            Event::info(c"FindWorkersForConfig")
                .by(Reporter::Nobody)
                .detail(c"Replication", configuration.logs.required)
                .detail(c"DesiredLogs", configuration.logs.wanted)
                .detail(c"ActualLogs", logs)
                .detail(c"DesiredCommitProxies", configuration.commit_proxies)
                .detail(c"ActualCommitProxies", commit_proxies)
                .detail(c"DesiredGrvProxies", configuration.grv_proxies)
                .detail(c"ActualGrvProxies", grv_proxies)
                .detail(c"DesiredResolvers", configuration.resolvers)
                .detail(c"ActualResolvers", resolvers),
        );
    }

    fn contend<'s>(
        &self,
        contest: Contest<'s, 'a>,
        data_center: Label<'a>,
        rating: FrontendRating,
    ) -> Contest<'s, 'a> {
        let order = contest
            .rating
            .map_or(Ordering::Less, |best| rating.compare(&best));
        let ties = contest.rating.is_some_and(|best| rating.matches(&best));
        let rivals = contest.rivals + i32::from(ties);
        match (order, ties) {
            (Ordering::Less, _) => Contest {
                data_center,
                rating: Some(rating),
                rivals: 1,
                ..contest
            },
            (_, true) if self.scene.host.uniform() < 1.0 / f64::from(rivals) => Contest {
                data_center,
                rivals,
                ..contest
            },
            _ => Contest { rivals, ..contest },
        }
    }

    fn log_quality(&self, wanted: usize, actual: Rating) -> Quality {
        let wanted = expected(Role::Log, self.scene.expectations.log, wanted);
        Quality::of(wanted, actual)
    }

    fn frontend_quality(&self, actual: FrontendRating) -> Quality {
        let configuration = &self.scene.configuration;
        let expectations = &self.scene.expectations;
        let commit_proxies = expected(
            Role::CommitProxy,
            expectations.commit_proxy,
            configuration.commit_proxies,
        );
        let grv_proxies = expected(
            Role::GrvProxy,
            expectations.grv_proxy,
            configuration.grv_proxies,
        );
        let resolvers = expected(
            Role::Resolver,
            expectations.resolver,
            configuration.resolvers,
        );
        Quality::of(commit_proxies, actual.commit_proxies)
            .max(Quality::of(grv_proxies, actual.grv_proxies))
            .max(Quality::of(resolvers, actual.resolvers))
    }

    fn tolerated(&self, scrutiny: Scrutiny, quality: Quality) -> Quality {
        match (self.scene.cluster.patience, scrutiny) {
            (Patience::Waiting, Scrutiny::First) => quality,
            _ => Quality::Expected,
        }
    }

    fn old_log_routers<'s>(
        &self,
        logs: &[&'s Worker<'a>],
        request: Request,
    ) -> Vec<&'s Worker<'a>> {
        match (request.old_log_routers, logs) {
            (0, _) => Vec::new(),
            (_, [only]) => vec![*only],
            _ => logs
                .iter()
                .copied()
                .filter(|log| log.process != self.scene.cluster.controller.process)
                .collect(),
        }
    }

    fn place_backups(
        &self,
        data_center: Label<'a>,
        wanted: usize,
        request: Request,
        usage: &mut Usage<'a>,
    ) -> Vec<&'c Worker<'a>> {
        match self.scene.configuration.backups {
            Backups::Disabled => Vec::new(),
            Backups::Enabled => {
                let vacancy = Vacancy {
                    role: Role::Backup,
                    data_center,
                    demand: Reach::Restarting,
                };
                let amount = wanted.max(request.old_log_routers);
                self.scene
                    .roles()
                    .recruit_all(vacancy, amount, usage, &Sharing::default(), None)
            }
        }
    }

    fn place_storage(
        &self,
        storage: Storage,
        data_center: Option<Label<'a>>,
    ) -> Result<Vec<&'c Worker<'a>>, Refusal> {
        match storage {
            Storage::Existing => Ok(Vec::new()),
            Storage::Missing => self.recruit_storage(data_center),
        }
    }

    fn recruit_storage(
        &self,
        data_center: Option<Label<'a>>,
    ) -> Result<Vec<&'c Worker<'a>>, Refusal> {
        let graded = self
            .scene
            .cluster
            .workforce
            .iter()
            .filter(|worker| worker.is_reachable(Reach::Restarting) && worker.is_welcome())
            .filter(|worker| worker.disk == Disk::Recovered)
            .filter(|worker| data_center.is_none_or(|wanted| worker.data_center() == wanted))
            .filter(|worker| worker.fitness(Role::Storage) != Fitness::Never)
            .fold(BTreeMap::new(), |mut graded, worker| {
                graded
                    .entry(worker.fitness(Role::Storage))
                    .or_insert_with(Vec::new)
                    .push(worker);
                graded
            });
        let mut candidates = Candidates::default();
        graded
            .into_values()
            .find_map(|workers| {
                workers
                    .iter()
                    .for_each(|worker| candidates.add(*worker, &worker.locality));
                candidates.select(&self.scene.configuration.storage, &self.scene.host)
            })
            .ok_or(Refusal::NoMoreServers)
    }

    fn regions_share_satellite(&self) -> bool {
        match self.scene.configuration.regions.as_slice() {
            [first, _, ..] => {
                let RegionPair { primary, remote } =
                    self.scene.configuration.regions_around(first.data_center);
                primary
                    .zip(remote)
                    .is_some_and(|(primary, remote)| primary.has_satellite_in(remote.data_center))
            }
            _ => false,
        }
    }

    fn compare(&self, first: &Placement<'_, 'a>, second: &Placement<'_, 'a>) {
        let ratings = [first, second]
            .map(|placement| placement.ratings(self.scene.known_usage(), &self.scene.host));
        let [first, second] = ratings;
        first
            .iter()
            .zip(&second)
            .filter(|(first, second)| !first.matches(second))
            .for_each(|(first, second)| {
                self.scene.host.report(
                    Event::error(c"NonDeterministicRecruitment")
                        .by(Reporter::Nobody)
                        .detail(c"FirstFitness", first.to_string())
                        .detail(c"SecondFitness", second.to_string())
                        .detail(c"ClusterRole", first.role as i64),
                );
            });
    }
}

impl<'a> Placement<'_, 'a> {
    fn ratings(&self, mut usage: Usage<'a>, host: &impl Host) -> [Rating; 6] {
        usage.employ(&self.logs);
        let logs = Rating::of(Role::Log, &self.logs, &usage, host);
        usage.employ(&self.satellite_logs);
        let satellite_logs = Rating::of(Role::Log, &self.satellite_logs, &usage, host);
        self.frontend.employ(&mut usage);
        let FrontendRating {
            commit_proxies,
            grv_proxies,
            resolvers,
        } = self.frontend.rating(&usage, host);
        usage.employ(&self.backups);
        let backups = Rating::of(Role::Backup, &self.backups, &usage, host);
        [
            logs,
            satellite_logs,
            commit_proxies,
            grv_proxies,
            resolvers,
            backups,
        ]
    }
}

fn expected(role: Role, fitness: Fitness, count: usize) -> Rating {
    Rating::expected(role, fitness, count as i32)
}
