mod town;

use bytes::Bytes;
use crustacean_management::database_configuration::{
    Assignment, Configuration, Fitness, Locality, Names, Numbers, Policies, PolicyDetail, Proxies,
    Region, Satellite, Spread, Usual,
};
use crustacean_management::region_document::{Placement, Redundancy, RegionPlan};
use town::Town;

const USUAL: Usual = Usual {
    commit_proxies: 3,
    read_version_proxies: 1,
    resolvers: 1,
    logs: 3,
    most_read_version_proxies: 4,
    commit_proxies_for_each_other: 3,
};
const NAMES: Names<'static> = Names {
    log_engine: b"ssd-2",
    storage_engine: b"ssd-2",
    test_engine: b"none",
    wiggle_engine: b"none",
    wiggle_locality: b"0",
    migration: b"disabled",
    tenant_mode: b"disabled",
    encryption_mode: b"disabled",
};

fn numbers() -> Numbers {
    Numbers {
        initialized: 1,
        commit_proxies: -1,
        read_version_proxies: -1,
        resolvers: -1,
        logs: -1,
        usual_commit_proxies: 3,
        usual_read_version_proxies: 1,
        usual_resolvers: 1,
        usual_logs: 3,
        log_replicas: 2,
        log_version: 6,
        log_engine: 2,
        log_spill: 2,
        storage_replicas: 2,
        storage_engine: 2,
        test_engine: 8,
        log_routers: -1,
        remote_logs: -1,
        usable_regions: 1,
        wiggle_engine: 8,
        migration: 1,
        ..Numbers::default()
    }
}

fn configuration() -> Configuration {
    Configuration {
        numbers: numbers(),
        policies: Policies {
            storage: Some("zoneid^2 x 1".into()),
            log: Some("zoneid^2 x 1".into()),
            remote_log: None,
        },
        regions: Vec::new(),
    }
}

fn region(datacenter: &'static str, satellite: &'static str) -> Region {
    Region {
        datacenter: Bytes::from_static(datacenter.as_bytes()),
        priority: 1,
        satellite_logs: -1,
        spread: Spread {
            replicas: 1,
            usable_datacenters: 1,
            anti_quorum: 0,
        },
        fallback: Spread {
            replicas: 0,
            usable_datacenters: 0,
            anti_quorum: 0,
        },
        policy: Some("1".into()),
        fallback_policy: None,
        satellites: vec![Satellite {
            datacenter: Bytes::from_static(satellite.as_bytes()),
            priority: 1,
            logs: -1,
        }],
    }
}

fn fitness(configuration: &Configuration) -> Fitness {
    configuration.fitness(Locality::Readable)
}

fn document(configuration: &Configuration, detail: PolicyDetail, overridden: &str) -> String {
    let document = configuration.document(&NAMES, &USUAL, detail, |name| name == overridden);
    String::from_utf8(document.to_bytes()).unwrap()
}

#[test]
fn settings_are_assigned_and_kept_in_range() {
    let mut numbers = numbers();
    assert_eq!(numbers.assign(b"log_replicas", b"3"), Assignment::Done);
    assert_eq!(numbers.assign(b"log_anti_quorum", b"2"), Assignment::Done);
    assert_eq!((numbers.log_replicas, numbers.log_anti_quorum), (3, 1));
    numbers.assign(b"log_replicas", b"1");
    assert_eq!(numbers.log_anti_quorum, 0);
    numbers.assign(b"log_version", b"2");
    assert_eq!(numbers.log_version, 6);
    numbers.assign(b"log_engine", b"1");
    assert_eq!(numbers.log_engine, 2);
    numbers.assign(b"backup_worker_enabled", b"7");
    assert_eq!(numbers.backup_workers, 1);
}

#[test]
fn settings_beyond_numbers_are_told_apart() {
    let mut numbers = numbers();
    let mut assign = |name: &[u8], value: &[u8]| numbers.assign(name, value);
    assert_eq!(assign(b"commit_proxies", b"4"), Assignment::Done);
    assert_eq!(assign(b"commit_proxies", b"-1"), Assignment::SplitProxies);
    assert_eq!(assign(b"proxies", b"9"), Assignment::SplitProxies);
    assert_eq!(assign(b"regions", b""), Assignment::Regions);
    assert_eq!(assign(b"excluded/1.1.1.1", b""), Assignment::Done);
    assert_eq!(assign(b"unheard_of", b"1"), Assignment::Refused);
}

#[test]
fn a_usual_configuration_is_valid() {
    assert_eq!(fitness(&configuration()), Fitness::Valid);
    let unreadable = configuration().fitness(Locality::Unreadable);
    assert_eq!(unreadable, Fitness::Invalid);
    let changes: [fn(&mut Numbers); 6] = [
        |numbers| numbers.initialized = 0,
        |numbers| numbers.log_anti_quorum = 2,
        |numbers| numbers.logs = 0,
        |numbers| numbers.storage_engine = 8,
        |numbers| numbers.usable_regions = 2,
        |numbers| numbers.tenant_mode = 3,
    ];
    for change in changes {
        let mut changed = configuration();
        change(&mut changed.numbers);
        assert_eq!(fitness(&changed), Fitness::Invalid);
    }
}

#[test]
fn regions_name_every_datacenter_once() {
    let with = |regions: Vec<Region>| Configuration {
        regions,
        ..configuration()
    };
    let two = with(vec![region("a", "b"), region("b", "a")]);
    assert_eq!(fitness(&two), Fitness::Valid);
    let twice = with(vec![region("a", "b"), region("a", "c")]);
    assert_eq!(fitness(&twice), Fitness::Invalid);
    let own = with(vec![region("a", "a")]);
    assert_eq!(fitness(&own), Fitness::Invalid);
    let bare = Region {
        satellites: Vec::new(),
        ..region("a", "b")
    };
    assert_eq!(fitness(&with(vec![bare])), Fitness::Invalid);
}

#[test]
fn a_document_tells_what_is_unusual() {
    let plain = document(&configuration(), PolicyDetail::Shown, "");
    assert!(plain.starts_with(r#"{"redundancy_mode":"double""#));
    assert!(plain.contains(r#""commit_proxies":3,"grv_proxies":1,"proxies":4"#));
    assert!(!plain.contains("auto_logs") && !plain.contains("log_version"));
    let overridden = document(&configuration(), PolicyDetail::Shown, "auto_logs");
    assert!(overridden.contains(r#""auto_logs":3"#));
    let empty = Configuration {
        numbers: Numbers::default(),
        ..configuration()
    };
    assert_eq!(document(&empty, PolicyDetail::Shown, ""), "{}");
}

#[test]
fn policies_are_shown_for_a_custom_redundancy() {
    let mut custom = configuration();
    custom.numbers.storage_replicas = 5;
    custom.numbers.remote_log_replicas = 4;
    custom.policies.remote_log = Some("zoneid^4 x 1".into());
    let shown = document(&custom, PolicyDetail::Shown, "");
    assert!(shown.contains(r#""storage_replication_policy":"zoneid^2 x 1""#));
    assert!(shown.contains(r#""remote_log_replicas":4"#) && !shown.contains("remote_log_policy"));
    let hidden = document(&custom, PolicyDetail::Hidden, "");
    assert!(!hidden.contains("storage_replication_policy"));
    assert!(hidden.contains(r#""remote_log_policy":"zoneid^4 x 1""#));
}

#[test]
fn a_region_is_described_by_its_mode_or_its_numbers() {
    let mut regional = configuration();
    regional.regions = vec![region("a", "b")];
    let named = document(&regional, PolicyDetail::Shown, "");
    assert!(named.contains(r#""satellite_redundancy_mode":"one_satellite_single""#));
    assert!(named.contains(r#"[{"id":"a","priority":1},{"id":"b","priority":1,"satellite":1}]"#));
    regional.regions[0].spread.replicas = 7;
    let counted = document(&regional, PolicyDetail::Shown, "");
    assert!(counted.contains(r#""satellite_log_replicas":7"#));
    assert!(counted.contains(r#""satellite_log_policy":"1""#));
    let regions = String::from_utf8(regional.regions().to_bytes()).unwrap();
    assert!(counted.contains(&format!(r#""regions":{regions}"#)));
    assert_eq!(configuration().regions().to_bytes(), b"[]");
}

#[test]
fn a_common_count_of_proxies_is_split() {
    let split = |commit, read_version, both| {
        let mut numbers = Numbers {
            commit_proxies: commit,
            read_version_proxies: read_version,
            ..numbers()
        };
        let stored = Proxies {
            commit,
            read_version,
            both,
        };
        numbers.split_proxies(&Town::with(&[]), stored, &USUAL);
        (numbers.commit_proxies, numbers.read_version_proxies)
    };
    assert_eq!(split(-1, -1, 8), (6, 2));
    assert_eq!(split(-1, -1, 100), (96, 4));
    assert_eq!(split(-1, -1, 2), (1, 1));
    assert_eq!(split(5, -1, 7), (5, 2));
    assert_eq!(split(5, -1, 4), (3, 1));
    assert_eq!(split(-1, 3, 7), (4, 3));
    assert_eq!(split(-1, 9, 7), (1, 6));
    assert_eq!(split(-1, -1, 1), (-1, -1));
    assert_eq!(split(2, 2, 9), (2, 2));
}

fn placed(datacenters: i32, zones: i32) -> Placement {
    Placement { datacenters, zones }
}

#[test]
fn a_region_document_is_read_with_its_mode_and_its_numbers() {
    let document = br#"{"regions":[
        {"datacenters":[{"id":"b","priority":0}]},
        {"datacenters":[
            {"id":"y","priority":1,"satellite":1},
            {"id":"a","priority":2},
            {"id":"z","priority":3,"satellite":1,"satellite_logs":4}],
         "satellite_redundancy_mode":"two_satellite_fast","satellite_logs":5,
         "satellite_anti_quorum":1}]}"#;
    let regions = RegionPlan::all(document).unwrap();
    let [first, second] = &regions[..] else {
        panic!("both regions are read");
    };
    assert_eq!(
        (&first.datacenter[..], first.satellite_logs),
        (&b"a"[..], 5)
    );
    let names: Vec<_> = first
        .satellites
        .iter()
        .map(|one| (&one.datacenter[..], one.logs))
        .collect();
    assert_eq!(names, [(&b"z"[..], 4), (&b"y"[..], -1)]);
    let Redundancy {
        spread,
        placement,
        fallback,
        fallback_placement,
    } = first.redundancy;
    assert_eq!(
        (
            spread.replicas,
            spread.usable_datacenters,
            spread.anti_quorum
        ),
        (4, 2, 1)
    );
    assert_eq!((fallback.replicas, fallback.usable_datacenters), (2, 1));
    assert_eq!(
        (placement, fallback_placement),
        (placed(2, 2), placed(0, 2))
    );
    assert_eq!(
        (&second.datacenter[..], second.redundancy),
        (&b"b"[..], Redundancy::default())
    );
}

#[test]
fn an_unreadable_region_document_is_refused() {
    let refused: [&[u8]; 4] = [
        br#"{"regions":[{"datacenters":[]}]}"#,
        br#"{"regions":[{"datacenters":[{"id":"a"},{"id":"b"}]}]}"#,
        br#"{"regions":[{"datacenters":[{"id":"a"}],"satellite_redundancy_mode":"seven"}]}"#,
        b"{",
    ];
    assert!(
        refused
            .iter()
            .all(|document| RegionPlan::all(document).is_err())
    );
    assert_eq!(RegionPlan::all(br#"{"regions":7}"#).unwrap(), []);
}

#[test]
fn a_written_region_is_read_back() {
    let mut regional = configuration();
    regional.regions = vec![region("a", "b")];
    let written = regional.document(&NAMES, &USUAL, PolicyDetail::Shown, |_| false);
    let [read] = &RegionPlan::all(&written.to_bytes()).unwrap()[..] else {
        panic!("one region is read");
    };
    let region = &regional.regions[0];
    assert_eq!(
        (&read.datacenter, &read.satellites),
        (&region.datacenter, &region.satellites)
    );
    assert_eq!(
        (read.redundancy.spread, read.redundancy.placement),
        (region.spread, placed(0, 1))
    );
}
