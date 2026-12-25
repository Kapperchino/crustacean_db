mod bench;

use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use bench::Bench;
use crustacean_cluster_controller::{
    address::{Address, Contact, Ip, Origin, Servers},
    configuration::Extent,
    degradation::{
        Authority, Complainers, Inspection, Limits, Relief, Remedy, RouterWatch, SatelliteHealth,
        SatelliteWatch, Surroundings, TransactionSystem, Warden,
    },
    grievance::{HealthReport, Ledger},
    health_monitor::{Briefing, HealthMonitor, Rounds, Station},
    incumbents::RemoteHealth,
    scene::Patience,
    worker::Candidacy,
};
use crustacean_runtime::{fault::Fault, host::Setting};
use futures::executor::block_on;

const MASTER: Address = address(1);
const LOG: Address = address(2);
const SATELLITE: Address = address(3);
const REMOTE_LOG: Address = address(4);
const LOG_ROUTER: Address = address(5);
const BACKUP: Address = address(6);
const PROXY: Address = address(7);
const SECOND_PROXY: Address = address(8);
const RESOLVER: Address = address(9);

const fn address(number: u32) -> Address {
    Address {
        flags: 0,
        ip: Ip::Four(number),
        port: 1,
        origin: Origin::Literal,
    }
}

fn witness(number: u32) -> Address {
    address(100 + number)
}

fn limits() -> Limits {
    Limits {
        complaint_lifetime: 300.0,
        minimum_age: 120.0,
        complainers: 1..=3,
        satellites: SatelliteWatch::Ignored,
        routers: RouterWatch::Watched,
        exclusions: 2,
        failover: 5..=10,
        recovery_window: 3600.0,
        recoveries: 5,
        excluded: Complainers::Trusted,
        recover: Authority::Act,
        fail_over: Authority::Act,
        up_time: 0.0,
    }
}

fn surroundings() -> Surroundings {
    Surroundings {
        system: TransactionSystem {
            core: Servers::from([MASTER, LOG, PROXY, SECOND_PROXY, RESOLVER]),
            satellite_logs: Servers::from([SATELLITE]),
            remote_routers: Servers::from([LOG_ROUTER]),
        },
        satellites: Servers::from([SATELLITE]),
        remote: Servers::from([REMOTE_LOG, LOG_ROUTER]),
        extent: Extent::OneRegion,
        controller: Candidacy::Eligible,
    }
}

#[derive(Clone, Copy)]
enum Link {
    Slow,
    Lost,
}

fn complaint(worker: Address, link: Link, peers: &[Address]) -> HealthReport {
    let (degraded, disconnected) = match link {
        Link::Slow => (peers.to_vec(), Vec::new()),
        Link::Lost => (Vec::new(), peers.to_vec()),
    };
    HealthReport {
        worker,
        degraded,
        disconnected,
        recovered: Vec::new(),
    }
}

fn host() -> Bench {
    Bench::seeded(1, Setting::Simulated)
}

fn warden(reports: &[HealthReport]) -> Warden {
    let mut warden = Warden::default();
    reports
        .iter()
        .for_each(|report| warden.record(report, -121.0, &host()));
    warden
}

fn accused(link: Link, servers: &[Address]) -> Warden {
    let reports: Vec<HealthReport> = servers
        .iter()
        .zip(0..)
        .map(|(server, number)| complaint(witness(number), link, &[*server]))
        .collect();
    warden(&reports)
}

fn inspect(warden: &mut Warden, surroundings: &Surroundings, limits: &Limits) -> Inspection {
    warden.inspect(surroundings, limits, &host())
}

fn remedy(link: Link, servers: &[Address], surroundings: &Surroundings) -> Remedy {
    inspect(&mut accused(link, servers), surroundings, &limits()).remedy
}

#[test]
fn complaints_keep_their_start_and_are_refreshed() {
    let host = host();
    let mut ledger = Ledger::default();
    let report = |peers: &[Address]| HealthReport {
        worker: MASTER,
        degraded: peers.to_vec(),
        disconnected: peers.to_vec(),
        recovered: Vec::new(),
    };
    ledger.record(&report(&[LOG, PROXY]), 1.0, &host);
    ledger.record(&report(&[LOG, RESOLVER]), 2.0, &host);
    ledger.record(&report(&[]), 3.0, &host);
    let old = ledger.degraded(11.0, 10.0);
    assert!(old.accused().eq(&[LOG, PROXY]));
    let all = ledger.disconnected(12.0, 10.0);
    assert!(all.accused().eq(&[LOG, PROXY, RESOLVER]));

    ledger.expire(6.5, 5.0, &host);
    assert!(ledger.degraded(12.0, 0.0).accused().eq(&[LOG, RESOLVER]));

    ledger.record(
        &HealthReport {
            recovered: vec![LOG],
            ..report(&[])
        },
        4.0,
        &host,
    );
    assert!(ledger.degraded(12.0, 0.0).accused().eq(&[RESOLVER]));
    assert!(ledger.disconnected(12.0, 0.0).accused().eq(&[RESOLVER]));
    ledger.expire(100.0, 5.0, &host);
    assert_eq!(ledger, Ledger::default());
}

#[test]
fn a_recovery_report_of_an_unknown_worker_is_not_kept() {
    let host = host();
    let mut ledger = Ledger::default();
    ledger.record(
        &HealthReport {
            recovered: vec![LOG],
            ..complaint(MASTER, Link::Slow, &[])
        },
        4.0,
        &host,
    );
    assert_eq!(ledger, Ledger::default());
}

#[test]
fn a_link_must_stay_bad_before_it_counts() {
    let mut fresh = Warden::default();
    fresh.record(&complaint(MASTER, Link::Slow, &[LOG]), 0.0, &host());
    fresh.record(&complaint(MASTER, Link::Lost, &[PROXY]), 0.0, &host());
    inspect(&mut fresh, &surroundings(), &limits());
    assert_eq!(fresh.degradation().count(), 0);

    let mut slow = warden(&[complaint(MASTER, Link::Slow, &[LOG])]);
    inspect(&mut slow, &surroundings(), &limits());
    assert_eq!(slow.degradation().degraded, Servers::from([LOG]));
    assert!(slow.degradation().disconnected.is_empty());

    let mut lost = warden(&[complaint(MASTER, Link::Lost, &[LOG])]);
    inspect(&mut lost, &surroundings(), &limits());
    assert_eq!(lost.degradation().disconnected, Servers::from([LOG]));
    assert!(lost.degradation().degraded.is_empty());
}

#[test]
fn one_end_of_a_bad_link_is_blamed() {
    [Link::Slow, Link::Lost].into_iter().for_each(|link| {
        let mut mutual = warden(&[
            complaint(MASTER, link, &[LOG]),
            complaint(LOG, link, &[MASTER]),
        ]);
        inspect(&mut mutual, &surroundings(), &limits());
        assert_eq!(mutual.degradation().count(), 1);

        let mut shared = warden(&[
            complaint(PROXY, link, &[LOG, MASTER]),
            complaint(LOG, link, &[PROXY]),
            complaint(MASTER, link, &[PROXY]),
        ]);
        inspect(&mut shared, &surroundings(), &limits());
        let blamed = match link {
            Link::Slow => &shared.degradation().degraded,
            Link::Lost => &shared.degradation().disconnected,
        };
        assert_eq!(*blamed, Servers::from([PROXY]));
    });
}

#[test]
fn a_server_slow_for_too_many_is_not_blamed_unless_disconnected() {
    let peers = [1, 2, 3, 4].map(witness);
    let crowd = |link| peers.map(|peer| complaint(peer, link, &[MASTER]));
    let mut slow = warden(&crowd(Link::Slow));
    inspect(&mut slow, &surroundings(), &limits());
    assert_eq!(slow.degradation().count(), 0);

    let mut lost = warden(&crowd(Link::Lost));
    inspect(&mut lost, &surroundings(), &limits());
    assert_eq!(lost.degradation().disconnected, Servers::from([MASTER]));

    let mut mutual = warden(&crowd(Link::Slow));
    mutual.record(&complaint(MASTER, Link::Slow, &peers), -121.0, &host());
    inspect(&mut mutual, &surroundings(), &limits());
    assert_eq!(mutual.degradation().count(), 0);
}

#[test]
fn old_recoveries_are_forgotten() {
    let mut warden = Warden::default();
    assert_eq!(warden.recent_recoveries(5000.0, 3600.0), 0);
    warden.note_recovery(1399.0);
    assert_eq!(warden.recent_recoveries(5000.0, 3600.0), 0);
    warden.note_recovery(1401.0);
    assert_eq!(warden.recent_recoveries(5000.0, 3600.0), 1);
    warden.note_recovery(5000.0);
    assert_eq!(warden.recent_recoveries(5000.0, 3600.0), 2);
}

#[test]
fn recovery_excludes_degraded_members_of_the_transaction_system() {
    let around = surroundings();
    let recover = Remedy::Recover { recent: 0 };
    assert_eq!(remedy(Link::Slow, &[], &around), Remedy::Nothing);
    [MASTER, LOG, PROXY, RESOLVER]
        .into_iter()
        .for_each(|server| {
            assert_eq!(remedy(Link::Slow, &[server], &around), recover);
            assert_eq!(remedy(Link::Lost, &[server], &around), recover);
        });
    [SATELLITE, LOG_ROUTER].into_iter().for_each(|server| {
        assert_eq!(remedy(Link::Slow, &[server], &around), Remedy::Nothing);
        assert_eq!(remedy(Link::Lost, &[server], &around), recover);
    });
    [REMOTE_LOG, BACKUP].into_iter().for_each(|server| {
        assert_eq!(remedy(Link::Slow, &[server], &around), Remedy::Nothing);
        assert_eq!(remedy(Link::Lost, &[server], &around), Remedy::Nothing);
    });
    assert_eq!(
        remedy(Link::Slow, &[MASTER, LOG, PROXY], &around),
        Remedy::Nothing
    );
    let withdrawn = Surroundings {
        controller: Candidacy::Withdrawn,
        ..around
    };
    assert_eq!(remedy(Link::Slow, &[MASTER], &withdrawn), Remedy::Nothing);
}

#[test]
fn failover_needs_wide_damage_and_a_healthy_remote_region() {
    let one = surroundings();
    let two = Surroundings {
        extent: Extent::ManyRegions,
        ..surroundings()
    };
    let system = [MASTER, LOG, PROXY, SECOND_PROXY, RESOLVER];
    let with_remote = [MASTER, LOG, PROXY, SECOND_PROXY, RESOLVER, REMOTE_LOG];
    let strangers = [20, 21, 22, 23, 24].map(address);
    [Link::Slow, Link::Lost].into_iter().for_each(|link| {
        assert_eq!(remedy(link, &system[..3], &two), Remedy::Nothing);
        assert_eq!(remedy(link, &system, &two), Remedy::FailOver);
        assert_eq!(remedy(link, &system, &one), Remedy::Nothing);
        assert_eq!(remedy(link, &with_remote, &two), Remedy::Nothing);
        assert_eq!(remedy(link, &strangers, &two), Remedy::Nothing);
    });
}

#[test]
fn a_degraded_satellite_asks_for_failover() {
    let limits = Limits {
        satellites: SatelliteWatch::Watched {
            complainers: 4,
            servers: 1,
        },
        ..limits()
    };
    let around = Surroundings {
        extent: Extent::ManyRegions,
        ..surroundings()
    };
    let crowd = [1, 2, 3, 4].map(|peer| complaint(witness(peer), Link::Slow, &[SATELLITE]));
    let mut alone = warden(&crowd);
    assert_eq!(
        inspect(&mut alone, &around, &limits).remedy,
        Remedy::FailOver
    );
    assert_eq!(alone.degradation().satellite, SatelliteHealth::Degraded);
    let mut both = warden(&crowd);
    both.record(
        &complaint(witness(9), Link::Slow, &[REMOTE_LOG]),
        -121.0,
        &host(),
    );
    assert_eq!(inspect(&mut both, &around, &limits).remedy, Remedy::Nothing);
}

#[test]
fn authority_and_recent_recoveries_limit_the_remedy() {
    let around = surroundings();
    let advise = Limits {
        recover: Authority::Advise,
        ..limits()
    };
    let mut advised = accused(Link::Slow, &[MASTER]);
    let inspection = inspect(&mut advised, &around, &advise);
    assert_eq!(inspection.remedy, Remedy::SuggestRecovery);
    assert!(advised.excluded().is_empty());

    let mut tired = accused(Link::Slow, &[MASTER]);
    (0..5).for_each(|_| tired.note_recovery(0.0));
    let inspection = inspect(&mut tired, &around, &limits());
    assert_eq!(inspection.remedy, Remedy::Hesitate { recent: 5 });
    assert!(tired.excluded().is_empty());
}

#[test]
fn an_exclusion_ends_when_the_server_recovers() {
    let around = surroundings();
    let mut warden = accused(Link::Slow, &[MASTER]);
    let first = inspect(&mut warden, &around, &limits());
    assert_eq!(first.relief, Relief::None);
    assert_eq!(*warden.excluded(), Servers::from([MASTER]));
    let recovered = HealthReport {
        recovered: vec![MASTER],
        ..complaint(witness(0), Link::Slow, &[])
    };
    warden.record(&recovered, 0.0, &host());
    let second = inspect(&mut warden, &around, &limits());
    assert_eq!(
        second,
        Inspection {
            remedy: Remedy::Nothing,
            relief: Relief::ServerRecovered,
        }
    );
    assert!(warden.excluded().is_empty());
}

#[test]
fn complaints_of_an_excluded_server_can_be_dismissed() {
    let workers = [10, 11, 12].map(address);
    let outcome = |excluded| {
        let limits = Limits {
            excluded,
            ..limits()
        };
        let reports = workers.map(|worker| complaint(worker, Link::Slow, &[MASTER]));
        let mut warden = warden(&reports);
        warden.record(&complaint(MASTER, Link::Slow, &workers), -121.0, &host());
        inspect(&mut warden, &surroundings(), &limits);
        assert_eq!(*warden.excluded(), Servers::from([MASTER]));
        workers.into_iter().for_each(|worker| {
            let recovered = HealthReport {
                recovered: vec![MASTER],
                ..complaint(worker, Link::Slow, &[])
            };
            warden.record(&recovered, 0.0, &host());
        });
        inspect(&mut warden, &surroundings(), &limits);
        warden.degradation().degraded.clone()
    };
    assert_eq!(outcome(Complainers::Dismissed), Servers::new());
    assert_eq!(outcome(Complainers::Trusted), Servers::from(workers));
}

#[test]
fn the_remote_region_is_healthy_only_when_it_is_monitored() {
    let around = |extent| Surroundings {
        extent,
        ..surroundings()
    };
    let mut warden = accused(Link::Lost, &[REMOTE_LOG]);
    inspect(&mut warden, &around(Extent::ManyRegions), &limits());
    [Extent::OneRegion, Extent::ManyRegions]
        .into_iter()
        .for_each(|extent| {
            let known = warden.known_remote_health(&around(extent));
            assert_eq!(known, RemoteHealth::Unhealthy);
        });
    warden.start_remote_monitor();
    let known = |extent| warden.known_remote_health(&around(extent));
    assert_eq!(known(Extent::OneRegion), RemoteHealth::Healthy);
    assert_eq!(known(Extent::ManyRegions), RemoteHealth::Unhealthy);
}

#[derive(Clone)]
struct Outpost {
    bench: Bench,
    surroundings: Surroundings,
    patience: Patience,
    mishaps: Rc<Cell<usize>>,
    deeds: Rc<RefCell<Vec<Deed>>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Deed {
    Reconsider,
    ForceRecovery,
    FailOver,
}

impl Outpost {
    fn at(surroundings: Surroundings, naps: usize) -> Self {
        Self {
            bench: Bench::seeded(1, Setting::Simulated).resting(naps),
            surroundings,
            patience: Patience::Exhausted,
            mishaps: Rc::default(),
            deeds: Rc::default(),
        }
    }

    fn monitor(&self, warden: &Rc<RefCell<Warden>>) -> HealthMonitor<Self> {
        HealthMonitor {
            station: self.clone(),
            warden: warden.clone(),
            rounds: Rounds {
                workers: 60.0,
                laps: 2,
                remote_delay: 300.0,
                remote: 60.0,
            },
        }
    }

    fn deeds(&self) -> Vec<Deed> {
        self.deeds.take()
    }
}

impl Station for Outpost {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.bench
    }

    fn patience(&self) -> Patience {
        self.patience
    }

    fn briefing(&self) -> Briefing {
        Briefing {
            surroundings: self.surroundings.clone(),
            limits: limits(),
        }
    }

    fn reconsider(&self) {
        self.deeds.borrow_mut().push(Deed::Reconsider);
    }

    fn force_recovery(&self) {
        self.deeds.borrow_mut().push(Deed::ForceRecovery);
    }

    fn fail_over(&self) -> Result<(), Fault> {
        self.deeds.borrow_mut().push(Deed::FailOver);
        let left = self.mishaps.get().checked_sub(1);
        self.mishaps.set(left.unwrap_or(0));
        left.map_or(Ok(()), |_| Err(Fault::IO))
    }
}

#[test]
fn the_monitor_carries_out_the_remedy_once_recruitment_settled() {
    let warden = Rc::new(RefCell::new(accused(Link::Slow, &[MASTER])));
    let waiting = Outpost {
        patience: Patience::Waiting,
        ..Outpost::at(surroundings(), 7)
    };
    let outcome = block_on(waiting.monitor(&warden).watch_workers());
    assert_eq!(outcome, Err(Fault::CANCELLED));
    assert_eq!(waiting.deeds(), vec![]);

    let settled = Outpost::at(surroundings(), 0);
    let outcome = block_on(settled.monitor(&warden).watch_workers());
    assert_eq!(outcome, Err(Fault::CANCELLED));
    assert_eq!(settled.deeds(), vec![Deed::ForceRecovery]);
    assert_eq!(*warden.borrow().excluded(), Servers::from([MASTER]));
}

#[test]
fn a_failed_round_starts_over_at_once() {
    let around = Surroundings {
        extent: Extent::ManyRegions,
        ..surroundings()
    };
    let system = [MASTER, LOG, PROXY, SECOND_PROXY, RESOLVER];
    let warden = Rc::new(RefCell::new(accused(Link::Slow, &system)));
    let outpost = Outpost {
        mishaps: Rc::new(Cell::new(2)),
        ..Outpost::at(around, 0)
    };
    let outcome = block_on(outpost.monitor(&warden).watch_workers());
    assert_eq!(outcome, Err(Fault::CANCELLED));
    assert_eq!(outpost.deeds(), vec![Deed::FailOver; 3]);
    let reported = outpost.bench.kinds();
    let failures = reported
        .iter()
        .filter(|kind| **kind == c"ClusterControllerHealthMonitorError");
    assert_eq!(failures.count(), 2);
}

#[test]
fn a_recovered_remote_region_is_reconsidered() {
    let around = Surroundings {
        extent: Extent::ManyRegions,
        ..surroundings()
    };
    let warden = Rc::new(RefCell::new(accused(Link::Lost, &[REMOTE_LOG])));
    inspect(&mut warden.borrow_mut(), &around, &limits());
    let outpost = Outpost::at(around.clone(), 2);
    let outcome = block_on(outpost.monitor(&warden).watch_remote());
    assert_eq!(outcome, Err(Fault::CANCELLED));
    assert_eq!(outpost.deeds(), vec![Deed::Reconsider]);
    assert_eq!(
        warden.borrow().known_remote_health(&around),
        RemoteHealth::Unhealthy
    );
}

#[test]
fn every_change_of_a_link_is_reported() {
    let host = host();
    let mut ledger = Ledger::default();
    let report = HealthReport {
        recovered: vec![PROXY],
        ..complaint(MASTER, Link::Slow, &[LOG, PROXY])
    };
    ledger.record(&report, 1.0, &host);
    ledger.record(&report, 2.0, &host);
    ledger.expire(100.0, 5.0, &host);
    assert_eq!(
        host.kinds(),
        [
            c"ClusterControllerUpdateWorkerHealth",
            c"ClusterControllerUpdateWorkerHealth",
            c"ClusterControllerReceivedPeerRecovering",
            c"WorkerPeerHealthRecovered",
            c"WorkerPeerHealthRecovered",
            c"WorkerAllPeerHealthRecovered",
        ]
    );
    let degraded = host.said(c"ClusterControllerUpdateWorkerHealth", c"DegradedPeers");
    assert_eq!(degraded, ["0.0.0.2:1 0.0.0.7:1"; 2]);
}

#[test]
fn an_address_reads_as_upstream_writes_it() {
    let secure = Address {
        flags: 2,
        ip: Ip::Six([0; 16]),
        origin: Origin::Hostname,
        ..MASTER
    };
    assert_eq!(MASTER.to_string(), "0.0.0.1:1");
    assert_eq!(secure.to_string(), "[::]:1:tls(fromHostname)");
    let contact = Contact {
        primary: MASTER,
        secondary: Some(secure),
    };
    assert_eq!(contact.to_string(), "0.0.0.1:1, [::]:1:tls(fromHostname)");
}
