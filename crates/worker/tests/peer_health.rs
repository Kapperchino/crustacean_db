mod bench;

use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use bench::{Bench, Rest};
use crustacean_core::{
    address::{Address, Contact, Ip, Origin},
    tag::Locality,
};
use crustacean_runtime::{
    event::Severity,
    fault::Fault,
    host::{Operation, Setting},
    promise::Promise,
};
use crustacean_worker::{
    neighborhood::{
        Abode, Home, Location, Neighborhood, Quarter, Reach, Resident, Site, anyone_at,
    },
    peer_health::{
        Bearings, ClosedPeers, Controller, Duty, Latencies, Limits, Outlook, Peer, Recovery,
        Report, Round, Scrutiny, Slowness, watched,
    },
};
use futures::FutureExt;

const LOCAL: Locality = Locality(0);

fn address(port: u16) -> Address {
    Address {
        flags: 0,
        ip: Ip::Four(0x1313_1313),
        port,
        origin: Origin::Literal,
    }
}

fn contact(port: u16) -> Contact {
    Contact {
        primary: address(port),
        secondary: None,
    }
}

fn site(home: Home, reach: Reach, locality: Locality) -> Site {
    Site {
        home,
        reach,
        locality,
    }
}

const PRIMARY: Site = Site {
    home: Home::MasterDataCenter,
    reach: Reach::Local,
    locality: LOCAL,
};
const SATELLITE: Site = Site {
    home: Home::Elsewhere,
    reach: Reach::Local,
    locality: Locality::SATELLITE,
};
const REMOTE: Site = Site {
    home: Home::Elsewhere,
    reach: Reach::Remote,
    locality: LOCAL,
};

const MASTER: u16 = 1;
const PROXY: u16 = 2;
const SATELLITE_LOG: u16 = 3;
const REMOTE_LOG: u16 = 4;
const REMOTE_ROUTER: u16 = 5;
const STRANGER: u16 = 9;

struct Door<'a> {
    contact: Contact,
    asked: &'a Cell<usize>,
}

impl Abode for Door<'_> {
    fn contact(&self) -> Contact {
        self.asked.set(self.asked.get() + 1);
        self.contact
    }
}

#[test]
fn addresses_are_asked_for_only_until_one_matches() {
    let asked = Cell::new(0);
    let door = |port| Door {
        contact: contact(port),
        asked: &asked,
    };
    let residents = || {
        [
            Resident::Master(door(1)),
            Resident::Log(door(2), PRIMARY),
            Resident::Log(door(3), REMOTE),
            Resident::Router(door(4), REMOTE),
        ]
    };
    let questions = |quarter, port| {
        asked.set(0);
        let found = anyone_at(&address(port), quarter, residents());
        (found, asked.get())
    };
    assert_eq!(questions(Quarter::Primary, 1), (true, 1));
    assert_eq!(questions(Quarter::Primary, 3), (false, 2));
    assert_eq!(questions(Quarter::Remote, 3), (true, 1));
    assert_eq!(questions(Quarter::Remote, 1), (false, 2));
    assert_eq!(questions(Quarter::Satellite, 1), (false, 0));
    asked.set(0);
    assert!(Neighborhood::from_iter(residents()).holds(Quarter::Remote, &address(4)));
    assert_eq!(asked.get(), 4);
}

fn neighborhood() -> Neighborhood {
    Neighborhood::from_iter([
        Resident::Master(contact(MASTER)),
        Resident::Proxy(contact(PROXY)),
        Resident::Log(contact(SATELLITE_LOG), SATELLITE),
        Resident::Log(contact(REMOTE_LOG), REMOTE),
        Resident::Router(contact(REMOTE_ROUTER), REMOTE),
    ])
}

fn quarters(resident: Resident<Contact>) -> Vec<Quarter> {
    [
        Quarter::Primary,
        Quarter::Satellite,
        Quarter::Remote,
        Quarter::RemoteRouters,
    ]
    .into_iter()
    .filter(|quarter| resident.lives_in(*quarter))
    .collect()
}

#[test]
fn upstream_primary_data_center_cases() {
    let holds = |residents: Vec<Resident<Contact>>, port| {
        Neighborhood::from_iter(residents).holds(Quarter::Primary, &address(port))
    };
    let local = Resident::Log(contact(7), PRIMARY);
    let remote = Resident::Log(
        contact(7),
        site(Home::Elsewhere, Reach::Remote, Locality::INVALID),
    );
    assert!(!holds(Vec::new(), 7));
    assert!(!holds(vec![remote], 7));
    assert!(holds(vec![remote, local], 7));
    assert!(holds(vec![Resident::Master(contact(1))], 1));
    assert!(holds(vec![Resident::Proxy(contact(2))], 2));
}

#[test]
fn upstream_satellite_cases() {
    assert_eq!(
        quarters(Resident::Log(
            contact(1),
            site(Home::MasterDataCenter, Reach::Local, Locality::SATELLITE)
        )),
        [Quarter::Primary, Quarter::Satellite]
    );
    assert_eq!(
        quarters(Resident::Log(contact(1), PRIMARY)),
        [Quarter::Primary]
    );
    assert_eq!(
        quarters(Resident::Log(contact(1), REMOTE)),
        [Quarter::Remote]
    );
}

#[test]
fn upstream_remote_cases() {
    let remote_satellite = site(Home::Elsewhere, Reach::Remote, Locality::SATELLITE);
    assert_eq!(
        quarters(Resident::Log(contact(1), remote_satellite)),
        Vec::new()
    );
    assert_eq!(
        quarters(Resident::Router(contact(1), REMOTE)),
        [Quarter::Remote, Quarter::RemoteRouters]
    );
}

#[test]
fn upstream_remote_router_cases() {
    assert_eq!(quarters(Resident::Router(contact(1), PRIMARY)), Vec::new());
    assert_eq!(
        quarters(Resident::Log(contact(1), REMOTE)),
        [Quarter::Remote]
    );
    let remote_satellite = site(Home::Elsewhere, Reach::Remote, Locality::SATELLITE);
    assert_eq!(
        quarters(Resident::Router(contact(1), remote_satellite)),
        [Quarter::RemoteRouters]
    );
}

#[test]
fn unlike_the_controller_singletons_belong_to_the_primary_data_center() {
    assert_eq!(
        quarters(Resident::Singleton(contact(1))),
        [Quarter::Primary]
    );
}

#[test]
fn unlike_the_controller_a_log_is_primary_by_its_data_center_and_not_by_its_set() {
    let stray = site(Home::Elsewhere, Reach::Local, LOCAL);
    let neighbor = site(Home::MasterDataCenter, Reach::Remote, LOCAL);
    assert_eq!(quarters(Resident::Log(contact(1), stray)), Vec::new());
    assert_eq!(
        quarters(Resident::Log(contact(1), neighbor)),
        [Quarter::Primary, Quarter::Remote]
    );
}

#[test]
fn every_address_of_a_contact_counts() {
    let both = Contact {
        primary: address(1),
        secondary: Some(address(2)),
    };
    let neighborhood = Neighborhood::from_iter([Resident::Master(both)]);
    assert!(
        [1, 2]
            .map(address)
            .iter()
            .all(|address| neighborhood.holds(Quarter::Primary, address))
    );
    let second_only = Contact {
        primary: address(STRANGER),
        secondary: Some(address(2)),
    };
    assert_eq!(neighborhood.location(&second_only), Location::Primary);
}

#[test]
fn a_worker_is_placed_in_the_primary_then_the_remote_then_the_satellite() {
    let crowded = |residents: Vec<Resident<Contact>>| {
        Neighborhood::from_iter(residents).location(&contact(1))
    };
    let (primary, remote, satellite) = (
        Resident::Master(contact(1)),
        Resident::Log(contact(1), REMOTE),
        Resident::Log(contact(1), SATELLITE),
    );
    assert_eq!(crowded(vec![satellite, remote, primary]), Location::Primary);
    assert_eq!(crowded(vec![satellite, remote]), Location::Remote);
    assert_eq!(crowded(vec![satellite]), Location::Satellite);
    assert_eq!(crowded(Vec::new()), Location::Outside);
}

const FINE: Latencies = Latencies {
    samples: 100,
    least: 0.001,
    most: 0.004,
    mean: 0.002,
    median: 0.0025,
    near: 0.003,
    satellite: 0.0035,
};

const LIMITS: Limits = Limits {
    interval: 60.0,
    samples: 30,
    failed_connections: 5,
    timeout_share: 0.1,
    near: Slowness {
        percentile: 0.5,
        latency: 0.05,
    },
    satellite: Slowness {
        percentile: 0.9,
        latency: 0.1,
    },
    closed_peers: ClosedPeers::Reported,
};

const BEARINGS: Bearings = Bearings {
    recovery: Recovery::RemoteLogsRecruited,
    scrutiny: Scrutiny::Usual,
    controller: Controller::Known,
};

fn peer(port: u16) -> Peer {
    Peer {
        address: address(port),
        last_logged: 0.0,
        last_connected: -2.0,
        timeouts: 0,
        failed_connections: 0,
        latencies: FINE,
    }
}

fn slow(port: u16) -> Peer {
    Peer {
        latencies: Latencies {
            near: 0.06,
            satellite: 0.2,
            ..FINE
        },
        ..peer(port)
    }
}

fn unreachable(port: u16) -> Peer {
    Peer {
        failed_connections: 5,
        ..peer(port)
    }
}

fn round(worker: u16, peers: Vec<Peer>) -> Round {
    Round {
        worker: contact(worker),
        bearings: BEARINGS,
        neighborhood: neighborhood(),
        peers,
        closed: Vec::new(),
    }
}

struct Seen {
    report: Report,
    bench: Bench,
}

fn seen(round: Round, last: Report) -> Seen {
    let bench = Bench::new(Setting::Simulated);
    let report = round.check(&last, &LIMITS, &bench);
    Seen { report, bench }
}

fn degraded(ports: &[u16]) -> Report {
    Report {
        degraded: ports.iter().copied().map(address).collect(),
        ..Report::default()
    }
}

fn disconnected(ports: &[u16]) -> Report {
    Report {
        disconnected: ports.iter().copied().map(address).collect(),
        ..Report::default()
    }
}

#[test]
fn every_link_has_its_own_rule() {
    let rows = [
        (MASTER, slow(PROXY), degraded(&[PROXY])),
        (MASTER, unreachable(PROXY), disconnected(&[PROXY])),
        (REMOTE_LOG, slow(REMOTE_ROUTER), degraded(&[REMOTE_ROUTER])),
        (MASTER, slow(SATELLITE_LOG), degraded(&[SATELLITE_LOG])),
        (
            MASTER,
            unreachable(SATELLITE_LOG),
            disconnected(&[SATELLITE_LOG]),
        ),
        (MASTER, slow(REMOTE_ROUTER), Report::default()),
        (
            MASTER,
            unreachable(REMOTE_ROUTER),
            disconnected(&[REMOTE_ROUTER]),
        ),
        (
            SATELLITE_LOG,
            unreachable(REMOTE_ROUTER),
            disconnected(&[REMOTE_ROUTER]),
        ),
        (SATELLITE_LOG, unreachable(MASTER), Report::default()),
        (MASTER, unreachable(REMOTE_LOG), Report::default()),
        (REMOTE_LOG, unreachable(MASTER), Report::default()),
        (MASTER, unreachable(STRANGER), Report::default()),
        (STRANGER, unreachable(MASTER), Report::default()),
    ];
    rows.into_iter().for_each(|(worker, peer, expected)| {
        let context = format!("{worker} {}", peer.address);
        let seen = seen(round(worker, vec![peer]), Report::default());
        assert_eq!(seen.report, expected, "{context}");
    });
}

#[test]
fn each_link_is_measured_at_its_own_percentile() {
    let only_near = Latencies { near: 0.06, ..FINE };
    let latencies = |port, latencies| Peer {
        latencies,
        ..peer(port)
    };
    let peers = vec![
        latencies(PROXY, only_near),
        latencies(SATELLITE_LOG, only_near),
    ];
    let seen = seen(round(MASTER, peers), Report::default());
    assert_eq!(seen.report, degraded(&[PROXY]));
}

#[test]
fn many_timeouts_degrade_a_peer() {
    let timeouts = |timeouts| Peer {
        timeouts,
        ..peer(PROXY)
    };
    let report = |peer| seen(round(MASTER, vec![peer]), Report::default()).report;
    assert_eq!(report(timeouts(10)), Report::default());
    assert_eq!(report(timeouts(11)), degraded(&[PROXY]));
}

#[test]
fn a_peer_without_evidence_is_passed_over() {
    let silent = Peer {
        latencies: Latencies {
            samples: 29,
            ..slow(PROXY).latencies
        },
        ..peer(PROXY)
    };
    let passed = seen(round(MASTER, vec![silent]), degraded(&[PROXY]));
    assert_eq!(passed.report, Report::default());
    assert!(passed.bench.kinds().is_empty());
    let failed_once = Peer {
        failed_connections: 1,
        ..silent
    };
    let checked = seen(round(MASTER, vec![failed_once]), Report::default());
    assert_eq!(checked.report, degraded(&[PROXY]));
}

#[test]
fn a_failed_connection_without_samples_is_no_degradation_by_itself() {
    let unmeasured = Peer {
        failed_connections: 1,
        latencies: Latencies {
            samples: 0,
            near: 0.0,
            ..FINE
        },
        ..peer(PROXY)
    };
    let timed_out = Peer {
        timeouts: 1,
        ..unmeasured
    };
    let report = |peer| seen(round(MASTER, vec![peer]), Report::default()).report;
    assert_eq!(report(unmeasured), Report::default());
    assert_eq!(report(timed_out), degraded(&[PROXY]));
}

#[test]
fn a_sound_peer_recovers_only_after_a_complaint() {
    let recovered = Report {
        recovered: vec![address(PROXY)],
        ..Report::default()
    };
    [degraded(&[PROXY]), disconnected(&[PROXY])]
        .into_iter()
        .for_each(|last| {
            let seen = seen(round(MASTER, vec![peer(PROXY)]), last);
            assert_eq!(seen.report, recovered);
            assert_eq!(
                seen.bench.kinds(),
                ["PeerHealthMonitor", "HealthMonitorDetectRecoveredPeer"]
            );
        });
    let again = seen(round(MASTER, vec![peer(PROXY)]), recovered);
    assert_eq!(again.report, Report::default());
}

#[test]
fn remote_routers_are_watched_only_in_two_recovery_states() {
    let watched = (0..=9)
        .filter(|state| {
            let round = Round {
                bearings: Bearings {
                    recovery: Recovery::from(*state),
                    ..BEARINGS
                },
                ..round(MASTER, vec![unreachable(REMOTE_ROUTER)])
            };
            !seen(round, Report::default()).report.is_empty()
        })
        .collect::<Vec<i32>>();
    assert_eq!(watched, [7, 9]);
}

#[test]
fn an_extensive_check_sees_only_lost_connections() {
    let extensive = |peer| {
        let round = Round {
            bearings: Bearings {
                scrutiny: Scrutiny::Extensive,
                ..BEARINGS
            },
            ..round(STRANGER, vec![peer])
        };
        seen(round, Report::default()).report
    };
    assert_eq!(extensive(slow(MASTER)), Report::default());
    assert_eq!(extensive(unreachable(MASTER)), disconnected(&[MASTER]));
    assert_eq!(
        extensive(unreachable(SATELLITE_LOG)),
        disconnected(&[SATELLITE_LOG])
    );
    assert_eq!(extensive(unreachable(REMOTE_LOG)), Report::default());
}

#[test]
fn closed_peers_are_reported_once_and_not_for_an_extensive_check_alone() {
    let closed = |worker, scrutiny| {
        let round = Round {
            bearings: Bearings {
                scrutiny,
                ..BEARINGS
            },
            closed: [PROXY, SATELLITE_LOG, REMOTE_ROUTER, REMOTE_LOG, STRANGER]
                .map(address)
                .to_vec(),
            ..round(worker, vec![peer(PROXY)])
        };
        seen(round, Report::default())
    };
    let near = closed(MASTER, Scrutiny::Usual);
    assert_eq!(near.report, disconnected(&[SATELLITE_LOG, REMOTE_ROUTER]));
    assert_eq!(
        near.bench.kinds()[1..],
        [
            "HealthMonitorDetectRecentClosedPeer",
            "HealthMonitorDetectRecentClosedPeer"
        ]
    );
    let outside = closed(STRANGER, Scrutiny::Extensive);
    assert_eq!(outside.report, Report::default());
}

#[test]
fn events_carry_upstream_details_in_upstream_order() {
    let named = |port: u16| {
        let name = format!("19.19.19.19:{port}");
        [format!("Peer={name}"), format!("PeerAddress={name}")]
    };
    let summary = [
        "Elapsed=2",
        "Disconnected=1",
        "MinLatency=0.001",
        "MaxLatency=0.004",
        "MeanLatency=0.002",
        "MedianLatency=0.0025",
    ];
    let counts = [
        "PingCount=100",
        "PingTimeoutCount=0",
        "ConnectionFailureCount=5",
    ];
    let expected = |before: &[&str], port, own: &[&str], checked: &[&str]| -> Vec<String> {
        let text = |texts: &[&str]| texts.iter().map(|text| (*text).to_owned()).collect();
        [
            text(before),
            named(port).to_vec(),
            text(own),
            text(&summary),
            text(checked),
            text(&counts),
        ]
        .concat()
    };
    let details = |port, scrutiny| {
        let round = Round {
            bearings: Bearings {
                scrutiny,
                ..BEARINGS
            },
            ..round(
                match scrutiny {
                    Scrutiny::Usual => MASTER,
                    Scrutiny::Extensive => STRANGER,
                },
                vec![unreachable(port)],
            )
        };
        let seen = seen(round, Report::default());
        assert_eq!(
            seen.bench.kinds(),
            ["PeerHealthMonitor", "HealthMonitorDetectDegradedPeer"]
        );
        assert_eq!(seen.bench.severities(), [Severity::Debug, Severity::Info]);
        seen.bench.details(1)
    };
    let near = ["CheckedPercentile=0.5", "CheckedPercentileLatency=0.003"];
    let satellite = ["CheckedPercentile=0.9", "CheckedPercentileLatency=0.0035"];
    assert_eq!(
        details(PROXY, Scrutiny::Usual),
        expected(&[], PROXY, &[], &near)
    );
    assert_eq!(
        details(SATELLITE_LOG, Scrutiny::Usual),
        expected(&[], SATELLITE_LOG, &["Satellite=1"], &satellite)
    );
    assert_eq!(
        details(REMOTE_ROUTER, Scrutiny::Usual),
        expected(
            &["WorkerLocation=1"],
            REMOTE_ROUTER,
            &["RemoteLogRouter=1"],
            &[]
        )
    );
    assert_eq!(
        details(MASTER, Scrutiny::Extensive),
        expected(
            &["WorkerLocation=0"],
            MASTER,
            &["ExtensiveConnectivityCheck=1"],
            &[]
        )
    );
}

#[test]
fn duty_starts_with_commits_or_an_extensive_check() {
    let duty = |controller, scrutiny, state: i32| {
        Bearings {
            recovery: state.into(),
            scrutiny,
            controller,
        }
        .duty()
    };
    use {Controller::*, Scrutiny::*};
    let on_duty = |scrutiny| {
        (0..=9)
            .filter(|state| duty(Known, scrutiny, *state) == Duty::Check)
            .collect::<Vec<i32>>()
    };
    assert_eq!(on_duty(Usual), [6, 7, 8, 9]);
    assert_eq!(on_duty(Extensive).len(), 10);
    assert!((0..=9).all(|state| duty(Unknown, Extensive, state) == Duty::Idle));
}

struct Window {
    bench: Bench,
    bearings: Cell<Bearings>,
    peers: RefCell<Vec<Peer>>,
    sent: RefCell<Vec<Report>>,
    change: RefCell<Promise<()>>,
}

struct Lookout(Rc<Window>);

impl Outlook for Lookout {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.0.bench
    }

    fn bearings(&self) -> Bearings {
        self.0.bearings.get()
    }

    fn round(&self) -> Result<Round, Fault> {
        Ok(Round {
            bearings: self.bearings(),
            ..round(MASTER, self.0.peers.borrow().clone())
        })
    }

    fn send(&self, report: &Report) {
        self.0.sent.borrow_mut().push(report.clone());
    }

    fn changed(&self) -> Operation<()> {
        let change = Promise::default();
        let changed = change.promised().boxed_local();
        self.0.change.replace(change);
        changed
    }
}

#[test]
fn the_monitor_reports_changes_and_forgets_nothing_while_idle() {
    let window = Rc::new(Window {
        bench: Bench {
            rest: Rest::Endless,
            ..Bench::new(Setting::Simulated)
        },
        bearings: Cell::new(Bearings {
            controller: Controller::Unknown,
            ..BEARINGS
        }),
        peers: RefCell::new(vec![slow(PROXY)]),
        sent: RefCell::default(),
        change: RefCell::default(),
    });
    let mut monitor = watched(Lookout(window.clone()), LIMITS).boxed_local();
    let mut step = |bearings, peers| {
        window.bearings.set(bearings);
        window.peers.replace(peers);
        let change = window.change.take();
        change.settle(Ok(()));
        assert!(monitor.as_mut().now_or_never().is_none());
        window.sent.take()
    };
    assert_eq!(step(window.bearings.get(), Vec::new()), []);
    assert!(window.bench.pauses.borrow().is_empty());
    assert_eq!(step(BEARINGS, vec![slow(PROXY)]), [degraded(&[PROXY])]);
    assert_eq!(*window.bench.pauses.borrow(), [LIMITS.interval]);
    let unknown = Bearings {
        controller: Controller::Unknown,
        ..BEARINGS
    };
    assert_eq!(step(unknown, vec![peer(PROXY)]), []);
    let recovered = Report {
        recovered: vec![address(PROXY)],
        ..Report::default()
    };
    assert_eq!(step(BEARINGS, vec![peer(PROXY)]), [recovered]);
    assert_eq!(step(BEARINGS, vec![peer(PROXY)]), []);
}
