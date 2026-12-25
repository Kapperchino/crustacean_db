use crustacean_core::error::ErrorCode;
use crustacean_status::{
    data::{DataState, Reports, Urgencies},
    limit::Pace,
    logs::{Generation, Log, LogSet, Logs, Reach, Role, Seat, Span},
    reading::{Field, Fields},
    tolerance::{Address, Allowance, Circumstances, Maintenance, Placement},
    zones::{Candidate, Redundancy, Region},
};

const URGENCIES: Urgencies = Urgencies {
    no_copies_left: 809,
    one_copy_left: 800,
    two_copies_left: 709,
    unhealthy: 700,
    populating_region: 600,
    merging_shards: 340,
    redundant_team: 200,
    undesired_server: 150,
    healthy: 140,
    wiggling: 141,
    recovered_move: 110,
};

fn fields(pairs: &[(&'static str, &str)]) -> Fields {
    pairs
        .iter()
        .map(|(name, value)| Field {
            name: (*name).into(),
            value: (*value).to_owned().into(),
        })
        .collect()
}

fn text(document: Vec<u8>) -> String {
    String::from_utf8(document).expect("the document is text")
}

fn moving(urgency: &str, in_flight: &str) -> Fields {
    fields(&[
        ("InQueue", "2"),
        ("AverageShardSize", "100"),
        ("InFlight", in_flight),
        ("HighestPriority", urgency),
        ("BytesWritten", "7000"),
    ])
}

fn team(primary: &str, urgency: &str) -> Fields {
    fields(&[
        ("Primary", primary),
        ("HighestPriority", urgency),
        ("TotalBytes", "11"),
        ("UnhealthyServers", "0"),
    ])
}

fn reports(moving: Fields, in_flight: Vec<Fields>) -> Reports {
    Reports {
        starting: fields(&[("State", "Active")]),
        shards: fields(&[
            ("TotalSizeBytes", "5"),
            ("SystemSizeBytes", "6"),
            ("Shards", "7"),
        ]),
        moving,
        in_flight,
    }
}

fn state_of(urgency: i32) -> DataState {
    let teams = vec![team("1", &urgency.to_string())];
    DataState::of(&reports(moving("1000", "0"), teams), 3, &URGENCIES, -1)
}

#[test]
fn each_urgency_has_its_name_and_copies() {
    let cases = [
        (950, "missing_data", 0),
        (809, "missing_data", 0),
        (805, "healing", 1),
        (709, "healing", 2),
        (700, "healing", 3),
        (600, "healthy_populating_region", 3),
        (340, "healthy_repartitioning", 3),
        (200, "optimizing_team_collections", 3),
        (150, "healthy_removing_server", 3),
        (141, "healthy_perpetual_wiggle", 3),
        (140, "healthy\"", 3),
        (124, "healthy_rebalancing", 3),
        (0, "healthy\"", 3),
    ];
    cases.into_iter().for_each(|(urgency, name, copies)| {
        let state = state_of(urgency);
        let document = text(state.document.to_text());
        assert!(
            document.contains(&format!("\"name\":\"{name}")),
            "{urgency}"
        );
        assert_eq!(state.copies_remaining, copies, "{urgency}");
        assert!(state.notices.is_empty());
    });
    let unknown = text(state_of(-1).document.to_text());
    assert!(unknown.contains("\"state\":{\"min_replicas_remaining\":3}"));
}

#[test]
fn the_document_of_a_region_that_repartitions() {
    let state = DataState::of(
        &reports(moving("950", "3"), vec![team("1", "0"), team("0", "150")]),
        3,
        &URGENCIES,
        -1,
    );
    let state_text = "{\"healthy\":true,\"name\":\"healthy_repartitioning\",\"description\":\"Repartitioning\",\"min_replicas_remaining\":3}";
    assert_eq!(
        text(state.document.to_text()),
        format!(
            "{{\"moving_data\":{{\"in_queue_bytes\":200,\"in_flight_bytes\":300,\"total_written_bytes\":7000,\"highest_priority\":950}},\"average_partition_size_bytes\":100,\"total_kv_size_bytes\":5,\"system_kv_size_bytes\":6,\"partitions_count\":7,\"state\":{state_text},\"team_trackers\":[{{\"primary\":true,\"in_flight_bytes\":11,\"unhealthy_servers\":0,\"state\":{state_text}}},{{\"primary\":false,\"in_flight_bytes\":11,\"unhealthy_servers\":0,\"state\":{state_text}}}]}}"
        )
    );
    assert_eq!(state.copies_remaining, 4);
}

#[test]
fn an_unreadable_team_leaves_what_was_already_said() {
    let teams = vec![team("1", "140"), fields(&[("Primary", "0")])];
    let state = DataState::of(&reports(Fields::default(), teams), 2, &URGENCIES, -1);
    let document = text(state.document.to_text());
    assert!(document.contains("\"state\":{\"healthy\":true"));
    assert!(!document.contains("team_trackers"));
    assert_eq!(state.copies_remaining, 2);
    assert_eq!(state.notices.len(), 1);
}

#[test]
fn data_distribution_that_starts_says_only_that() {
    let reports = Reports {
        starting: fields(&[("State", "Loading")]),
        ..reports(moving("0", "0"), Vec::new())
    };
    let state = DataState::of(&reports, 3, &URGENCIES, -1);
    assert_eq!(
        text(state.document.to_text()),
        "{\"state\":{\"name\":\"initializing\",\"description\":\"(Re)initializing automatic data distribution\"}}"
    );
    assert_eq!(state.copies_remaining, -1);
}

fn log(id: u64, reach: Option<Reach>) -> Log {
    Log {
        id,
        seat: reach.map(|reach| Seat {
            address: format!("1.1.1.{id}:1").into(),
            reach,
        }),
    }
}

fn set(role: Role, copies: i32, logs: Vec<Log>) -> LogSet {
    LogSet {
        logs,
        role,
        copies,
        anti_quorum: 0,
    }
}

fn healthy(count: u64) -> Vec<Log> {
    (1..=count)
        .map(|id| log(id, Some(Reach::Reachable)))
        .collect()
}

#[test]
fn log_generations_report_their_worst_tolerance() {
    let current = Generation {
        epoch: 5,
        span: Span::Current { begin: Some(90) },
        sets: vec![set(Role::Main, 3, healthy(3))],
    };
    let past = Generation {
        epoch: 4,
        span: Span::Past { begin: 10, end: 90 },
        sets: vec![
            set(Role::Main, 1, Vec::new()),
            set(
                Role::Main,
                2,
                vec![log(1, None), log(2, Some(Reach::Unreachable))],
            ),
        ],
    };
    let logs = Logs::of(&[current, past]);
    assert_eq!(logs.tolerance, Some(-1));
    assert_eq!(
        text(logs.document.to_text()),
        "[{\"log_interfaces\":[{\"id\":\"0000000000000001\",\"healthy\":true,\"address\":\"1.1.1.1:1\"},{\"id\":\"0000000000000002\",\"healthy\":true,\"address\":\"1.1.1.2:1\"},{\"id\":\"0000000000000003\",\"healthy\":true,\"address\":\"1.1.1.3:1\"}],\"possibly_losing_data\":false,\"log_replication_factor\":3,\"log_write_anti_quorum\":0,\"log_fault_tolerance\":2,\"epoch\":5,\"current\":true,\"begin_version\":90},{\"log_interfaces\":[{\"id\":\"0000000000000001\",\"healthy\":false},{\"id\":\"0000000000000002\",\"healthy\":false,\"address\":\"1.1.1.2:1\"}],\"possibly_losing_data\":true,\"log_replication_factor\":2,\"log_write_anti_quorum\":0,\"log_fault_tolerance\":-1,\"epoch\":4,\"current\":false,\"begin_version\":10,\"end_version\":90}]"
    );
}

#[test]
fn satellites_count_one_more_and_two_safe_sets_one_more_again() {
    let tolerance = |sets| {
        Logs::of(&[Generation {
            epoch: 1,
            span: Span::Current { begin: None },
            sets,
        }])
        .tolerance
    };
    assert_eq!(tolerance(Vec::new()), Some(0));
    assert_eq!(tolerance(vec![set(Role::Remote, 1, healthy(1))]), Some(0));
    assert_eq!(
        tolerance(vec![set(Role::Satellite, 2, healthy(2))]),
        Some(2)
    );
    assert_eq!(
        tolerance(vec![
            set(Role::Main, 3, healthy(3)),
            set(Role::Satellite, 2, healthy(2))
        ]),
        Some(3)
    );
}

fn circumstances() -> Circumstances {
    let place = |address: &'static str, zone: &'static str| Placement {
        address: Address(address.into()),
        zone: zone.into(),
    };
    Circumstances {
        configured: Allowance {
            data: 2,
            availability: 2,
        },
        maintenance: Maintenance::Finished,
        coordinators: 5,
        reachable_coordinators: ["a", "b", "c", "d", "e"]
            .map(|address| Address(address.into()))
            .to_vec(),
        workers: vec![
            place("a", "1"),
            place("b", "2"),
            place("c", "3"),
            place("d", "4"),
            place("e", "5"),
        ],
        spare_log_zones: 9,
        replicas_remaining: -1,
        log_tolerance: 100,
    }
}

fn tolerated(circumstances: &Circumstances) -> String {
    let document = text(circumstances.describe().to_text());
    document
        .replace("\"max_zone_failures_without_losing_", "")
        .replace("\":", "=")
}

#[test]
fn the_weakest_part_limits_the_tolerated_failures() {
    let base = circumstances();
    assert_eq!(tolerated(&base), "{data=2,availability=2}");
    let maintained = Circumstances {
        maintenance: Maintenance::Underway,
        ..base.clone()
    };
    assert_eq!(tolerated(&maintained), "{data=1,availability=1}");
    let crowded = Circumstances {
        workers: base
            .workers
            .iter()
            .cloned()
            .map(|worker| Placement {
                zone: "1".into(),
                ..worker
            })
            .collect(),
        ..base.clone()
    };
    assert_eq!(tolerated(&crowded), "{data=0,availability=0}");
    let healing = Circumstances {
        replicas_remaining: 0,
        ..base.clone()
    };
    assert_eq!(tolerated(&healing), "{data=-1,availability=-1}");
    let short_of_logs = Circumstances {
        spare_log_zones: 0,
        ..base.clone()
    };
    assert_eq!(tolerated(&short_of_logs), "{data=2,availability=0}");
    let losing_logs = Circumstances {
        log_tolerance: -5,
        ..base
    };
    assert_eq!(tolerated(&losing_logs), "{data=-1,availability=-1}");
}

#[test]
fn spare_log_zones_follow_the_regions() {
    let candidate = |zone: &str, datacenter: &'static str| Candidate {
        zone: zone.to_owned().into(),
        datacenter: Some(datacenter.into()),
    };
    let candidates: Vec<Candidate> = ["a", "b", "s"]
        .into_iter()
        .flat_map(|dc| (0..4).map(move |zone| candidate(&format!("{dc}{zone}"), dc)))
        .collect();
    let plain = Redundancy {
        storage_copies: 3,
        log_copies: 2,
        remote_log_copies: 0,
        usable_regions: 1,
        regions: Vec::new(),
    };
    assert_eq!(plain.spare_log_zones(&candidates), 9);
    let region = |datacenter: &'static str, priority| Region {
        datacenter: datacenter.into(),
        priority,
        satellite_copies: 4,
        satellites: vec!["s".into()],
    };
    let one = Redundancy {
        regions: vec![region("a", 1), region("b", -1)],
        ..plain.clone()
    };
    assert_eq!(one.spare_log_zones(&candidates), 1);
    let two = Redundancy {
        usable_regions: 2,
        regions: vec![region("a", 1), region("b", 0)],
        ..plain
    };
    assert_eq!(two.spare_log_zones(&candidates), 1);
    assert_eq!(two.spare_log_zones(&[]), 0);
}

#[test]
fn the_performance_limit_names_its_reason() {
    let ratekeeper =
        |reason: &str, server: &str| fields(&[("Reason", reason), ("ReasonServerID", server)]);
    let limited = |released: f64, fields: &Fields| {
        let pace = Pace {
            released,
            limit: 100.0,
        };
        pace.limited_by(fields)
            .map(|object| text(object.to_text()))
            .map_err(|failure| failure.code())
    };
    assert_eq!(
        limited(80.0, &ratekeeper("2", "ab")).as_deref(),
        Ok(
            "{\"name\":\"workload\",\"description\":\"The database is not being saturated by the workload.\",\"reason_id\":2}"
        )
    );
    assert_eq!(
        limited(81.0, &ratekeeper("2", "ab")).as_deref(),
        Ok(
            "{\"name\":\"storage_server_write_bandwidth_mvcc\",\"description\":\"Storage server MVCC memory.\",\"reason_server_id\":\"ab\",\"reason_id\":2}"
        )
    );
    assert_eq!(
        limited(81.0, &ratekeeper("0", "")).as_deref(),
        Ok(
            "{\"name\":\"workload\",\"description\":\"Workload or read performance.\",\"reason_id\":0}"
        )
    );
    assert_eq!(limited(81.0, &ratekeeper("14", "ab")).as_deref(), Ok("{}"));
    assert_eq!(
        limited(81.0, &fields(&[("Reason", "1")])),
        Err(ErrorCode::ATTRIBUTE_NOT_FOUND)
    );
}
