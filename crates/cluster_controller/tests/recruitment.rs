mod bench;

use std::collections::BTreeSet;

use bench::{Bench, Site3, name, random_worker, scene, single_region, worker};
use crustacean_cluster_controller::{
    class::{Fitness, ProcessClass, Role},
    configuration::{Configuration, Extent, Region, Replication, Satellite, SatelliteMode},
    failover::Failover,
    incumbents::{
        Incumbents, Judge, LogPlace, LogSet, MasterStanding, RemoteHealth, Stage, Verdict,
    },
    locality::Label,
    logs::LogOrder,
    placement::{Planner, RemoteRequest, Request, Storage},
    policy::Policy,
    refusal::Refusal,
    roles::{Sharing, Vacancy},
    satellites::SatelliteChoice,
    scene::{Lag, Patience, Scene},
    storage::{Barrier, Hosts, StorageRequest, Urgency},
    usage::Usage,
    worker::{Candidacy, Disk, Health, Reach, Standing, Worker, Workforce},
};
use crustacean_runtime::host::Setting;

const REQUEST: Request = Request {
    storage: Storage::Missing,
    old_log_routers: 2,
};

fn zones(count: usize) -> Policy {
    Policy::across(count, b"zoneid", Policy::One)
}

fn replication(required: usize, wanted: usize, policy: Policy) -> Replication {
    Replication {
        required,
        wanted,
        policy,
    }
}

fn labels(workers: &[&Worker<'static>]) -> Vec<Label<'static>> {
    workers.iter().map(|worker| worker.process).collect()
}

fn distinct(labels: &[Label]) -> usize {
    labels.iter().collect::<BTreeSet<_>>().len()
}

fn eligible<'s>(
    scene: &'s Scene<'static, Bench>,
    order: &LogOrder<'_, 'static>,
) -> Vec<&'s Worker<'static>> {
    let everyone = scene.cluster.workforce.iter();
    everyone
        .filter(|worker| worker.reach >= order.demand && worker.disk == Disk::Recovered)
        .filter(|worker| worker.standing == Standing::Welcome)
        .filter(|worker| worker.class.fitness(Role::Log) != Fitness::Never)
        .filter(|worker| {
            order.data_centers.is_empty() || order.data_centers.contains(&worker.data_center())
        })
        .collect()
}

fn accepts(policy: &Policy, workers: &[&Worker<'static>]) -> bool {
    let localities: Vec<_> = workers.iter().map(|worker| &worker.locality).collect();
    policy.accepts(&localities)
}

#[test]
fn logs_are_recruited_exactly_when_the_policy_can_be_met() {
    let replications = [
        replication(1, 3, Policy::One),
        replication(2, 4, zones(2)),
        replication(3, 5, zones(3)),
        replication(4, 6, Policy::across(2, b"data_hall", zones(2))),
        replication(4, 4, Policy::across(2, b"dcid", zones(2))),
    ];
    let recruited = (0..900).filter(|seed| {
        let bench = Bench::seeded(*seed, Setting::Simulated);
        let count = 2 + bench.below(25);
        let workers = (0..count).map(|index| random_worker(&bench, index, 2));
        let replication = &replications[*seed as usize % replications.len()];
        let scene = scene(
            &bench,
            workers.collect(),
            single_region(replication.clone()),
        );
        let order = LogOrder {
            replication,
            demand: bench.pick(&[Reach::Restarting, Reach::Steady]),
            data_centers: BTreeSet::new(),
            passed_over: Vec::new(),
        };
        let mut usage = scene.known_usage();
        let pool = eligible(&scene, &order);
        let possible = accepts(&replication.policy, &pool);
        let logs = scene.logs().recruit(&order, &mut usage);
        assert_eq!(
            logs.as_ref().err().copied(),
            (!possible).then_some(Refusal::NoMoreServers),
            "seed {seed}"
        );
        logs.iter().for_each(|logs| {
            assert!(accepts(&replication.policy, logs), "seed {seed}");
            assert!(logs.len() <= replication.desired(), "seed {seed}");
            assert_eq!(distinct(&labels(logs)), logs.len(), "seed {seed}");
            assert!(logs.iter().all(|log| usage.of(log.process) > 0));
            assert!(logs.iter().all(|log| pool.contains(log)));
        });
        assert_eq!(bench.errors(), 0, "seed {seed}");
        possible
    });
    let recruited = recruited.count();
    assert!((300..850).contains(&recruited), "{recruited} were possible");
}

fn elected(scene: Scene<'static, Bench>) -> Option<Scene<'static, Bench>> {
    let vacancy = Vacancy {
        role: Role::Master,
        data_center: scene.cluster.controller.data_center,
        demand: Reach::Steady,
    };
    let mut usage = Usage::from_iter([scene.cluster.controller.process]);
    let sharing = Sharing::default();
    let master = scene
        .roles()
        .recruit_lead(vacancy, Fitness::Never, &mut usage, &sharing)
        .map(|lead| lead.worker.process)
        .ok()?;
    let mut scene = scene;
    scene.cluster.master = master;
    Some(scene)
}

#[test]
fn a_fresh_placement_is_not_worth_replacing() {
    let judged = (0..500).filter(|seed| {
        let bench = Bench::seeded(*seed, Setting::Simulated);
        let count = 4 + bench.below(25);
        let workers = (0..count)
            .map(|index| random_worker(&bench, index, 1))
            .map(|worker| Worker {
                reach: worker.reach.max(Reach::Steady),
                standing: Standing::Welcome,
                class: bench.pick(&[ProcessClass::Log, ProcessClass::Stateless]),
                ..worker
            });
        let logs = replication(2, 3, zones(2));
        let scene = elected(scene(&bench, workers.collect(), single_region(logs)));
        let placed = scene.as_ref().and_then(|scene| {
            let placement = Planner { scene }.place(REQUEST).ok()?;
            Some((scene, placement))
        });
        placed.iter().for_each(|(scene, placement)| {
            let incumbents = Incumbents {
                stage: Stage::FullyRecovered,
                master: scene.cluster.master,
                master_standing: MasterStanding::Welcome,
                log_sets: vec![LogSet {
                    place: LogPlace::Primary,
                    policy: Some(zones(2)),
                    logs: labels(&placement.logs),
                    routers: Vec::new(),
                    backups: labels(&placement.backups),
                }],
                commit_proxies: labels(&placement.frontend.commit_proxies),
                grv_proxies: labels(&placement.frontend.grv_proxies),
                resolvers: labels(&placement.frontend.resolvers),
                remote_health: RemoteHealth::Healthy,
            };
            let verdict = Judge { scene }.judge(&incumbents, &[]);
            assert!(
                matches!(verdict, Ok(Verdict::Equal | Verdict::Worse)),
                "seed {seed}: {verdict:?}"
            );
            let withdrawn = Incumbents {
                stage: Stage::Recruiting,
                ..incumbents
            };
            let early = Judge { scene }.judge(&withdrawn, &[]);
            assert_eq!(early, Ok(Verdict::Equal));
        });
        assert_eq!(bench.errors(), 0, "seed {seed}");
        placed.is_some()
    });
    assert!(judged.count() > 200);
}

fn crew(data_centers: usize) -> Vec<Worker<'static>> {
    let places = (0..data_centers * 6).map(|index| Site3 {
        data_center: index / 6,
        hall: index % 2,
        zone: index % 3,
    });
    let classes = [ProcessClass::Stateless, ProcessClass::Log];
    places
        .enumerate()
        .map(|(index, site)| worker(index, site, classes[index % 2]))
        .collect()
}

fn region(data_center: usize, satellite: usize, priority: i32) -> Region<'static> {
    Region {
        data_center: Some(name("dc", data_center)),
        priority,
        satellite_logs: 2,
        satellites: vec![Satellite {
            data_center: Some(name("dc", satellite)),
            priority: 1,
            logs: None,
        }],
        mode: Some(SatelliteMode {
            replicas: 2,
            data_centers: 1,
            policy: zones(2),
        }),
        fallback: Some(SatelliteMode {
            replicas: 1,
            data_centers: 1,
            policy: Policy::One,
        }),
    }
}

fn two_regions() -> Configuration<'static> {
    Configuration {
        extent: Extent::ManyRegions,
        regions: vec![region(0, 2, 2), region(1, 3, 1)],
        ..single_region(replication(2, 2, zones(2)))
    }
}

#[test]
fn a_region_is_staffed_from_its_own_data_centers() {
    let bench = Bench::seeded(5, Setting::Simulated);
    let scene = scene(&bench, crew(4), two_regions());
    let placement = Planner { scene: &scene }
        .place(REQUEST)
        .expect("there are enough workers");
    let centers = |workers: &[&Worker<'static>]| -> BTreeSet<Label<'static>> {
        workers.iter().map(|worker| worker.data_center()).collect()
    };
    let main = BTreeSet::from([Some(name("dc", 0))]);
    let satellite = BTreeSet::from([Some(name("dc", 2))]);
    assert_eq!(centers(&placement.logs), main);
    assert_eq!(centers(&placement.storage), main);
    assert_eq!(centers(&placement.frontend.commit_proxies), main);
    assert_eq!(centers(&placement.satellite_logs), satellite);
    assert_eq!(placement.satellite_choice, SatelliteChoice::Configured);
    let order = vec![name("dc", 0).to_vec(), name("dc", 1).to_vec()];
    assert_eq!(bench.preferred(), vec![order.clone(), order]);

    let request = RemoteRequest {
        data_center: Some(name("dc", 1)),
        log_routers: 2,
        passed_over: Vec::new(),
    };
    let remote = Planner { scene: &scene }
        .place_remote(&request)
        .expect("the remote region has workers");
    let elsewhere = BTreeSet::from([Some(name("dc", 1))]);
    assert_eq!(centers(&remote.logs), elsewhere);
    assert_eq!(centers(&remote.log_routers), elsewhere);
    assert_eq!(remote.log_routers.len(), 2);
}

#[test]
fn satellites_fall_back_only_after_waiting() {
    let bench = Bench::seeded(9, Setting::Simulated);
    let lonely = crew(4).into_iter().filter(|worker| {
        worker.data_center() != Some(name("dc", 2))
            || worker.locality.label(b"zoneid") == Some(b"zone2-1-1")
    });
    let mut scene = scene(&bench, lonely.collect(), two_regions());
    scene.cluster.patience = Patience::Waiting;
    scene.configuration.regions[1].priority = -1;
    let impatient = Planner { scene: &scene }.place(REQUEST);
    assert_eq!(impatient.err(), Some(Refusal::OperationFailed));
    scene.cluster.patience = Patience::Exhausted;
    let placement = Planner { scene: &scene }
        .place(REQUEST)
        .expect("the fallback needs one zone");
    assert_eq!(placement.satellite_choice, SatelliteChoice::Fallback);
}

#[test]
fn a_controller_elsewhere_gives_up_and_names_the_better_region() {
    let bench = Bench::seeded(11, Setting::Simulated);
    let mut scene = scene(&bench, crew(4), two_regions());
    scene.cluster.controller.data_center = Some(name("dc", 1));
    scene.configuration.regions[1].priority = -1;
    let placement = Planner { scene: &scene }.place(REQUEST);
    assert_eq!(placement.err(), Some(Refusal::NoMoreServers));
    let order = vec![name("dc", 0).to_vec(), name("dc", 1).to_vec()];
    assert_eq!(bench.preferred(), vec![order]);

    scene.cluster.lag = Lag::Excessive;
    scene.configuration.regions[1].priority = 1;
    let placement = Planner { scene: &scene }.place(REQUEST);
    assert_eq!(
        placement.map(|placement| placement.data_center).ok(),
        Some(Some(name("dc", 1)))
    );
}

#[test]
fn a_stalled_recovery_prefers_the_other_region_when_it_can_be_staffed() {
    let bench = Bench::seeded(3, Setting::Simulated);
    let scene = scene(&bench, crew(4), two_regions());
    let failover = Failover { scene: &scene };
    assert_eq!(failover.relieve_stall(Stage::Recruiting, &[]), Ok(()));
    let order = [name("dc", 1), name("dc", 0)];
    let owned = order.map(<[u8]>::to_vec).to_vec();
    assert_eq!(bench.preferred(), vec![owned.clone()]);
    let known = order.map(Some);
    assert_eq!(failover.relieve_stall(Stage::Recruiting, &known), Ok(()));
    assert_eq!(failover.relieve_stall(Stage::FullyRecovered, &[]), Ok(()));
    assert_eq!(bench.preferred(), vec![owned]);
}

#[test]
fn an_excluded_incumbent_is_replaced() {
    let bench = Bench::seeded(21, Setting::Simulated);
    let mut workers = crew(1);
    workers[3].candidacy = Candidacy::Withdrawn;
    let scene = scene(&bench, workers, single_region(replication(1, 2, zones(1))));
    let incumbents = |logs: Vec<Label<'static>>| Incumbents {
        stage: Stage::FullyRecovered,
        master: scene.cluster.master,
        master_standing: MasterStanding::Welcome,
        log_sets: vec![LogSet {
            place: LogPlace::Primary,
            policy: None,
            logs,
            routers: Vec::new(),
            backups: Vec::new(),
        }],
        commit_proxies: Vec::new(),
        grv_proxies: Vec::new(),
        resolvers: Vec::new(),
        remote_health: RemoteHealth::Unhealthy,
    };
    let judge = Judge { scene: &scene };
    let excluded = judge.judge(&incumbents(vec![Some(name("process", 1003))]), &[]);
    assert_eq!(excluded, Ok(Verdict::Better));
    let reason = bench.said(c"BetterMasterExists", c"Reason");
    assert_eq!(reason, ["TLogExcluded"]);
    let missing = judge.judge(&incumbents(vec![Some(name("process", 9999))]), &[]);
    assert_eq!(missing, Ok(Verdict::Worse));
    let reason = bench.said(c"NewRecruitmentIsWorse", c"Reason");
    assert_eq!(reason, ["CannotFindTLog"]);
    let process = bench.said(c"NewRecruitmentIsWorse", c"ProcessID");
    assert_eq!(process, ["process9999"]);
}

#[test]
fn storage_goes_to_the_first_suitable_worker_unless_it_is_critical() {
    let site = |zone| Site3 {
        data_center: 0,
        hall: 0,
        zone,
    };
    let workforce: Workforce = [
        worker(0, site(0), ProcessClass::Log),
        worker(1, site(1), ProcessClass::Storage),
        worker(2, site(2), ProcessClass::Unset),
    ]
    .into_iter()
    .collect();
    let bench = Bench::seeded(5, Setting::Simulated);
    let hosts = Hosts {
        host: bench.clone(),
        workforce: &workforce,
    };
    let request = |excluded: &[&'static [u8]], barriers: [Barrier; 3], urgency| StorageRequest {
        excluded_zones: excluded.iter().map(|zone| Some(*zone)).collect(),
        data_centers: BTreeSet::new(),
        barriers: barriers.to_vec(),
        urgency,
    };
    let index = |request: StorageRequest| hosts.storage_host(&request).map(|worker| worker.index);
    let open = [Barrier::Open; 3];
    let partly = [
        Barrier::Open,
        Barrier::SecondaryAddress,
        Barrier::PrimaryAddress,
    ];
    assert_eq!(index(request(&[], open, Urgency::Ordinary)), Ok(1));
    let visited = bench.said(c"RecruitStorageTry", c"MachineFitnessMatch");
    assert_eq!(visited, ["0", "1"]);
    assert_eq!(
        index(request(&[b"zone0-0-1"], open, Urgency::Ordinary)),
        Ok(2)
    );
    assert_eq!(
        index(request(&[], partly, Urgency::Ordinary)),
        Err(Refusal::NoMoreServers)
    );
    assert_eq!(index(request(&[], partly, Urgency::Critical)), Ok(1));
    assert_eq!(
        hosts.blob_host(Some(name("dc", 0)), &open).err(),
        Some(Refusal::NoMoreServers)
    );
}

#[test]
fn degraded_logs_are_used_only_when_needed() {
    let bench = Bench::seeded(31, Setting::Simulated);
    let workers = crew(1).into_iter().map(|worker| Worker {
        health: match worker.index {
            1 | 4 => Health::Degraded,
            _ => Health::Sound,
        },
        class: ProcessClass::Log,
        ..worker
    });
    let logs = replication(2, 2, zones(2));
    let scene = scene(&bench, workers.collect(), single_region(logs.clone()));
    let degraded = |replication: &Replication| {
        let order = LogOrder {
            replication,
            demand: Reach::Steady,
            data_centers: BTreeSet::new(),
            passed_over: Vec::new(),
        };
        let logs = scene
            .logs()
            .recruit(&order, &mut Usage::default())
            .expect("there are enough workers");
        logs.iter()
            .filter(|log| log.health == Health::Degraded)
            .count()
    };
    assert_eq!(degraded(&logs), 0);
    let reasons = bench.said(c"GetTLogTeamWorkerUnavailable", c"Reason");
    assert!(reasons.is_empty());
    assert_eq!(degraded(&replication(5, 5, zones(5))), 1);
}

#[test]
fn a_zone_policy_must_agree_with_the_number_of_logs_required() {
    let bench = Bench::seeded(31, Setting::Simulated);
    let logs = replication(3, 3, zones(3));
    let scene = scene(&bench, crew(1), single_region(logs));
    let refusal = |required| {
        let order = LogOrder {
            replication: &replication(required, 3, zones(3)),
            demand: Reach::Steady,
            data_centers: BTreeSet::new(),
            passed_over: Vec::new(),
        };
        let recruited = scene.logs().recruit(&order, &mut Usage::default());
        recruited.err()
    };
    let expected = [
        Some(Refusal::Contradiction),
        None,
        Some(Refusal::Contradiction),
    ];
    assert_eq!([2, 3, 4].map(refusal), expected);
}

#[test]
fn an_unusable_log_process_is_explained() {
    let bench = Bench::seeded(31, Setting::Simulated);
    let workers = crew(1).into_iter().map(|worker| Worker {
        standing: match worker.index {
            2 => Standing::Excluded,
            3 => Standing::Quarantined,
            _ => Standing::Welcome,
        },
        reach: match worker.index {
            4 => Reach::Unreachable,
            _ => Reach::Steady,
        },
        class: ProcessClass::Log,
        ..worker
    });
    let logs = replication(1, 1, zones(1));
    let scene = scene(&bench, workers.collect(), single_region(logs.clone()));
    let order = LogOrder {
        replication: &logs,
        demand: Reach::Steady,
        data_centers: BTreeSet::from([Some(name("dc", 0))]),
        passed_over: vec![crew(1)[1].id],
    };
    let recruited = scene.logs().recruit(&order, &mut Usage::default());
    assert!(recruited.is_ok());
    let said = |detail| bench.said(c"GetTLogTeamWorkerUnavailable", detail);
    let reasons = [
        "Worker is excluded",
        "Worker server is excluded from the cluster",
        "Worker server is excluded from the cluster due to degradation",
        "Worker is not available",
    ];
    assert_eq!(said(c"Reason"), [reasons, reasons].concat());
    let addresses = [
        "10.0.0.1:4500",
        "10.0.0.2:4500",
        "10.0.0.3:4500",
        "10.0.0.4:4500",
    ];
    assert_eq!(said(c"Address"), [addresses, addresses].concat());
    let methods = said(c"TLogRecruitMethod");
    assert_eq!(methods, [["simple"; 4], ["deprecated"; 4]].concat());
    assert_eq!(said(c"RecruitmentDcIds"), ["dc0"; 8]);
}
