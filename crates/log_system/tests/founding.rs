mod bench;

use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use bench::Bench;
use crustacean_core::{error::ErrorCode, tag::Locality, version::Version};
use crustacean_log_system::{
    durability::Durable,
    ending::Recruiter,
    founding::{
        Assignment, BackupWorkers, Blueprint, Bridgehead, Cradle, Depot, Horizon, Locks, Order,
        Outpost, Regions, RemoteLogs, Satellites, Tempo, Workforce, found_epoch, found_remote,
        recover_points, route_old_generations,
    },
};
use crustacean_runtime::{
    eventual::{Eventual, Settler},
    fault::Fault,
    host::Operation,
};
use futures::FutureExt;

fn order(regions: Regions, backups: BackupWorkers, satellites: Satellites) -> Order {
    Order {
        logs: 3,
        desired_routers: 7,
        regions,
        backups,
        satellites,
    }
}

#[test]
fn routers_and_shared_tags_follow_the_regions_and_the_backup() {
    use BackupWorkers::{Disabled, Enabled};
    use Regions::{One, Several};
    let (mapped, backup) = (Locality::LOG_ROUTER_MAPPED, Locality::BACKUP);
    let rows = [
        (One, Disabled, Satellites::None, 0, vec![], 1),
        (One, Enabled, Satellites::None, 6, vec![backup], 1),
        (Several, Disabled, Satellites::None, 6, vec![mapped], 2),
        (
            Several,
            Enabled,
            Satellites::Wanted,
            6,
            vec![mapped, backup],
            3,
        ),
    ];
    rows.into_iter().for_each(
        |(regions, backups, satellites, router_tags, sharing, log_sets)| {
            let expected = Blueprint {
                router_tags,
                sharing,
                log_sets,
            };
            assert_eq!(order(regions, backups, satellites).blueprint(), expected);
        },
    );
}

#[test]
fn each_log_has_at_least_one_router() {
    let few = Order {
        desired_routers: 0,
        ..order(Regions::Several, BackupWorkers::Disabled, Satellites::None)
    };
    assert_eq!(few.blueprint().router_tags, 3);
}

#[test]
fn one_unknown_recovery_point_ends_the_tracking() {
    let points = [Version(9), Version(4)];
    assert_eq!(recover_points(&points), Some(points.to_vec()));
    assert_eq!(recover_points(&[Version(9), Version(0)]), None);
    assert_eq!(recover_points(&[]), Some(Vec::new()));
}

#[derive(Clone)]
struct Site {
    bench: Bench,
    order: Order,
    durable: Rc<Cell<Option<Durable>>>,
    stale: Option<usize>,
    horizon: Horizon,
    points: Vec<Version>,
    remote: RemoteLogs,
    signal: Rc<RefCell<Settler<()>>>,
    deeds: Rc<RefCell<Vec<String>>>,
}

struct Stall(Rc<RefCell<Vec<String>>>);

impl Drop for Stall {
    fn drop(&mut self) {
        self.0.borrow_mut().push("stall over".to_owned());
    }
}

fn done() -> Operation<()> {
    futures::future::ready(Ok(())).boxed_local()
}

impl Site {
    fn with(order: Order) -> Self {
        Self {
            bench: Bench::default(),
            order,
            durable: Rc::default(),
            stale: None,
            horizon: Horizon {
                start: Version(50),
                epoch_end: Version(50),
                locality: Locality(0),
                old_router_tags: 0,
            },
            points: vec![Version(40)],
            remote: RemoteLogs::CopyLater,
            signal: Rc::default(),
            deeds: Rc::default(),
        }
    }

    fn note(&self, deed: impl Into<String>) {
        self.deeds.borrow_mut().push(deed.into());
    }

    fn wait(&self) -> Operation<()> {
        self.signal.borrow().eventual().into_future().boxed_local()
    }

    fn stir(&self) {
        let signal = self.signal.take();
        signal.settle(Ok(()));
    }

    fn found(&self) -> Eventual<()> {
        let site = self.clone();
        Eventual::launch(async move { found_epoch(&site).await })
    }

    fn deeds(&self) -> Vec<String> {
        self.deeds.take()
    }
}

impl Locks for Site {
    fn durable(&self, _lock: usize) -> Option<Durable> {
        self.durable.get()
    }

    fn durable_change(&self, _lock: usize) -> Operation<()> {
        self.wait()
    }

    fn start_after(&self, lock: usize, known_committed: Version) {
        self.note(format!("start after {} of {lock}", known_committed.0));
    }
}

impl Cradle for Site {
    type Host = Bench;
    type Stall = Stall;

    fn host(&self) -> &Bench {
        &self.bench
    }

    fn create(&self) {
        self.note("create");
    }

    fn order(&self) -> Order {
        self.order
    }

    fn lay_out(&self, blueprint: &Blueprint) -> Result<(), Fault> {
        self.note(format!("lay out {}", blueprint.log_sets));
        Ok(())
    }

    fn stale_lock(&self) -> Option<usize> {
        self.stale
    }

    fn expect_stall(&self) -> Stall {
        Stall(self.deeds.clone())
    }

    fn horizon(&self) -> Horizon {
        self.horizon
    }

    fn recruit_old_routers(&self) {
        self.note("old routers");
    }

    fn note_unreachable_region(&self) {
        self.note("unreachable?");
    }

    fn announce_change(&self) {
        self.note("change");
    }

    fn old_recover_points(&self) -> Vec<Version> {
        self.points.clone()
    }

    fn choose_primary_tags(&self) -> Result<(), Fault> {
        self.note("tags");
        Ok(())
    }

    fn recruit_primary(&self, points: &[Version]) {
        self.note(format!("primary {}", points.len()));
    }

    fn recruit_satellites(&self, points: &[Version]) -> Result<(), Fault> {
        self.note(format!("satellites {}", points.len()));
        Ok(())
    }

    fn satellites(&self) -> Operation<()> {
        done()
    }

    fn seat_satellites(&self) -> Result<(), Fault> {
        self.note("seat satellites");
        Ok(())
    }

    fn primary(&self) -> Operation<()> {
        done()
    }

    fn seat_primary(&self) -> Result<(), Fault> {
        self.note("seat primary");
        Ok(())
    }

    fn tempo(&self) -> Tempo {
        Tempo::Usual
    }

    fn track_primary(&self) {
        self.note("track");
    }

    fn found_remote(&self, points: &[Version]) -> RemoteLogs {
        self.note(format!("remote {}", points.len()));
        self.remote
    }

    fn remote_recovery(&self) -> Operation<()> {
        self.wait()
    }

    fn stay_alone(&self) {
        self.note("alone");
    }
}

#[test]
fn a_single_region_needs_neither_satellites_nor_a_remote() {
    let order = order(Regions::One, BackupWorkers::Disabled, Satellites::None);
    let site = Site::with(order);
    assert_eq!(site.found().outcome(), Some(&Ok(())));
    let expected = [
        "create",
        "lay out 1",
        "change",
        "tags",
        "primary 1",
        "seat primary",
        "track",
        "alone",
    ];
    assert_eq!(site.deeds(), expected);
    let kinds = ["NewEpochStartVersion", "PrimaryTLogInitializationComplete"];
    assert_eq!(site.bench.kinds(), kinds);
}

#[test]
fn a_stale_lock_delays_the_founding_until_its_version_is_known() {
    let several = order(Regions::Several, BackupWorkers::Enabled, Satellites::Wanted);
    let site = Site {
        stale: Some(1),
        points: vec![Version(40), Version(-1)],
        horizon: Horizon {
            start: Version(40),
            ..Site::with(several).horizon
        },
        remote: RemoteLogs::CopyFirst,
        ..Site::with(several)
    };
    let founding = site.found();
    assert_eq!(site.deeds(), ["create", "lay out 3"]);
    site.durable.set(Some(Durable {
        end: Version(60),
        known_committed: Version(44),
    }));
    site.stir();
    let expected = [
        "start after 44 of 1",
        "stall over",
        "old routers",
        "unreachable?",
        "tags",
        "primary 0",
        "satellites 0",
        "seat satellites",
        "seat primary",
        "track",
        "remote 0",
    ];
    assert_eq!(site.deeds(), expected);
    assert!(!founding.is_settled());
    site.stir();
    assert_eq!(founding.outcome(), Some(&Ok(())));
    let kinds = [
        "AddPseudoLocality",
        "NewEpochStartVersion",
        "DisableTrackingOldGenerationRecovery",
        "PrimarySatelliteTLogInitializationComplete",
        "PrimaryTLogInitializationComplete",
    ];
    assert_eq!(site.bench.kinds(), kinds);
}

impl Outpost for Site {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.bench
    }

    fn workers(&self) -> Operation<()> {
        self.wait()
    }

    fn workforce(&self) -> Workforce {
        Workforce {
            logs: 2,
            routers: 4,
        }
    }

    fn lay_out(&self) {
        self.note("lay out");
    }

    fn lock(&self) -> Option<usize> {
        self.stale
    }

    fn recruit(&self) -> Result<(), Fault> {
        self.note("recruit");
        Ok(())
    }

    fn bridgehead(&self) -> Bridgehead {
        Bridgehead {
            start: Version(1),
            local_start: Version(2),
            router_tags: 3,
        }
    }

    fn recruits(&self) -> Operation<()> {
        done()
    }

    fn seat(&self) -> Result<(), Fault> {
        self.note("seat");
        Ok(())
    }
}

#[test]
fn a_remote_region_starts_no_later_than_what_it_holds() {
    let several = order(Regions::Several, BackupWorkers::Disabled, Satellites::None);
    let site = Site {
        stale: Some(2),
        ..Site::with(several)
    };
    site.durable.set(Some(Durable {
        end: Version(60),
        known_committed: Version(9),
    }));
    let founding = Eventual::launch(found_remote(site.clone()));
    assert!(site.deeds().is_empty());
    site.stir();
    assert_eq!(founding.outcome(), Some(&Ok(())));
    let expected = ["lay out", "start after 9 of 2", "recruit", "seat"];
    assert_eq!(site.deeds(), expected);
    let kinds = [
        "RemoteLogRecruitment_WaitingForWorkers",
        "RecruitedRemoteLogWorkers",
        "RemoteLogRecruitment_InitializingRemoteLogs",
        "RemoteLogRecruitment_CompletingRecovery",
    ];
    assert_eq!(site.bench.kinds(), kinds);
}

struct Yard {
    recruiter: Recruiter,
    assignment: Assignment,
    lost: Settler<()>,
    deeds: Rc<RefCell<Vec<&'static str>>>,
}

impl Depot for Yard {
    fn recruiter(&self) -> Recruiter {
        self.recruiter
    }

    fn assignment(&self) -> Assignment {
        self.assignment
    }

    fn close(&self) -> Result<(), Fault> {
        self.deeds.borrow_mut().push("closed");
        Ok(())
    }

    fn recruit(&self) {
        self.deeds.borrow_mut().push("recruited");
    }

    fn recruits(&self) -> Operation<()> {
        done()
    }

    fn seat(&self) {
        self.deeds.borrow_mut().push("seated");
    }

    fn announce_change(&self) {
        self.deeds.borrow_mut().push("announced");
    }

    fn loss(&self) -> Operation<()> {
        self.lost.eventual().into_future().boxed_local()
    }
}

#[test]
fn primary_routers_are_watched_and_remote_ones_only_seated() {
    let run = |recruiter, assignment| {
        let (lost, deeds) = (Settler::default(), Rc::default());
        let yard = Yard {
            recruiter,
            assignment,
            lost: lost.clone(),
            deeds: Rc::clone(&deeds),
        };
        let routing = Eventual::launch(route_old_generations(yard));
        let early = routing.outcome().copied();
        lost.settle(Ok(()));
        (early, routing.outcome().copied(), deeds.take())
    };
    let failed = Some(Err(Fault::genuine(ErrorCode(1205))));
    let watched = (None, failed, vec!["recruited", "seated", "announced"]);
    assert_eq!(run(Recruiter::Primary, Assignment::Routing), watched);
    let idle = (Some(Ok(())), Some(Ok(())), vec!["closed"]);
    assert_eq!(run(Recruiter::Primary, Assignment::Nothing), idle);
    let seated = (Some(Ok(())), Some(Ok(())), vec!["recruited", "seated"]);
    assert_eq!(run(Recruiter::Remote, Assignment::Nothing), seated);
}
