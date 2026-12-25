#[path = "bench/mod.rs"]
mod bench;
#[path = "bench/yard.rs"]
mod yard;

use std::{cell::Cell, rc::Rc};

use bench::Bench;
use bytes::Bytes;
use crustacean_cluster_controller::muster::{
    Charter, Crew, DataCenter, Domicile, LogPlan, Muster, Past, Plan, Reach, Region, remote_region,
};
use crustacean_core::{
    tag::{Locality, Tag},
    version::Version,
};
use crustacean_runtime::{fault::Fault, host::Setting};
use futures::FutureExt;
use yard::{Site, Work};

fn site(naps: usize) -> Site {
    Site::on(Bench::seeded(1, Setting::Simulated).resting(naps))
}

fn run(site: &Site) -> (Option<Result<(), Fault>>, Vec<Work>) {
    let muster = Muster {
        yard: site.clone(),
        seeding_delay: 1.0,
    };
    let outcome = muster.run().now_or_never();
    (outcome, site.work.take())
}

fn label(name: &'static [u8]) -> DataCenter {
    Some(Bytes::from_static(name))
}

fn seeded(locality: i8, id: u16) -> Tag {
    Tag {
        locality: Locality(locality),
        id,
    }
}

fn enlisted(crew: Crew) -> [Work; 3] {
    [
        Work::Initialise(crew, 0),
        Work::Initialise(crew, 1),
        Work::Install(crew),
    ]
}

#[test]
fn a_database_without_a_usable_configuration_waits_and_holds_nothing() {
    let cases = [
        (Plan::Absent, Past::Nothing, Charter::NeverCreated),
        (Plan::Absent, Past::Logs, Charter::Missing),
        (Plan::Malformed, Past::Nothing, Charter::Invalid),
        (Plan::Malformed, Past::Logs, Charter::Invalid),
    ];
    cases.into_iter().for_each(|(plan, past, charter)| {
        let site = Site {
            plan,
            past,
            ..site(0)
        };
        let muster = Muster {
            yard: site.clone(),
            seeding_delay: 1.0,
        };
        let mut waiting = muster.run().boxed_local();
        assert_eq!((&mut waiting).now_or_never(), None);
        assert_eq!(site.work.take(), [Work::Announce(charter)]);
        assert_eq!(Rc::strong_count(&site.work), 1);
    });
}

#[test]
fn one_region_is_recruited_role_by_role() {
    let site = Site {
        router_tags: vec![2, 7, 3],
        ..site(0)
    };
    let (outcome, work) = run(&site);
    assert_eq!(outcome, Some(Ok(())));
    let expected = [
        vec![
            Work::Announce(Charter::Granted),
            Work::Place(7),
            Work::Settle(None),
        ],
        enlisted(Crew::CommitProxies).to_vec(),
        enlisted(Crew::GrvProxies).to_vec(),
        enlisted(Crew::Resolvers).to_vec(),
        vec![Work::BeginEpoch, Work::Inform],
    ];
    assert_eq!(work, expected.concat());
}

#[test]
fn unknown_regions_are_given_a_locality_before_the_remote_logs() {
    let site = Site {
        reach: Reach::ManyRegions,
        known: vec![Region::Primary],
        primary: label(b"one"),
        regions: vec![Bytes::from_static(b"one"), Bytes::from_static(b"two")],
        ..site(0)
    };
    let (outcome, work) = run(&site);
    assert_eq!(outcome, Some(Ok(())));
    assert_eq!(work[2], Work::Settle(label(b"two")));
    let expected = [
        Work::Acquaint(Region::Remote),
        Work::RecruitRemote(6),
        Work::BeginEpoch,
        Work::Inform,
    ];
    assert_eq!(work[12..], expected);
}

#[test]
fn an_empty_database_is_seeded_one_server_at_a_time() {
    let site = Site {
        epoch_end: Version(0),
        storage: vec![label(b"b"), None, label(b"b")],
        refusals: Rc::new(Cell::new(1)),
        ..site(1)
    };
    let (outcome, work) = run(&site);
    assert_eq!(outcome, Some(Ok(())));
    let domiciles = vec![
        Domicile {
            data_center: None,
            locality: Locality(1),
        },
        Domicile {
            data_center: label(b"b"),
            locality: Locality(0),
        },
    ];
    let expected = [
        Work::Seed(0, seeded(0, 0)),
        Work::Seed(0, seeded(0, 0)),
        Work::Seed(1, seeded(1, 0)),
        Work::Seed(2, seeded(0, 1)),
        Work::Populate(domiciles),
    ];
    assert_eq!(work[3..8], expected);
}

#[test]
fn a_database_with_data_is_never_seeded() {
    let site = Site {
        storage: vec![None],
        ..site(0)
    };
    let (outcome, work) = run(&site);
    assert_eq!(outcome, Some(Err(Fault::INTERNAL)));
    assert_eq!(work.last(), Some(&Work::Settle(None)));
}

#[test]
fn a_failed_role_ends_the_recruitment() {
    let site = Site {
        failing: Some(Crew::GrvProxies),
        ..site(0)
    };
    let (outcome, work) = run(&site);
    assert_eq!(outcome, Some(Err(Fault::IO)));
    assert!(!work.contains(&Work::Install(Crew::GrvProxies)));
    assert!(!work.contains(&Work::Inform));
}

#[test]
fn routers_divide_evenly_over_the_logs() {
    let routers = |logs, desired_routers| {
        LogPlan {
            logs,
            desired_routers,
        }
        .routers()
    };
    assert_eq!(routers(3, 7), 6);
    assert_eq!(routers(3, -1), 3);
    assert_eq!(routers(0, 5), 0);
}

#[test]
fn the_remote_region_is_the_other_one() {
    let regions = [Bytes::from_static(b"one"), Bytes::from_static(b"two")];
    let remote = |primary: &'static [u8], regions: &[Bytes]| {
        remote_region(&Bytes::from_static(primary), regions)
    };
    assert_eq!(remote(b"one", &regions), label(b"two"));
    assert_eq!(remote(b"two", &regions), label(b"one"));
    assert_eq!(remote(b"elsewhere", &regions), label(b"one"));
    assert_eq!(remote(b"one", &regions[..1]), None);
}
