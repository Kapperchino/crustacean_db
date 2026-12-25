mod bench;

use bench::Bench;
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    event::{Reporter, Severity},
    fault::Fault,
    host::Setting,
};
use crustacean_wire::uid::Uid;
use crustacean_worker::role::{Beginning, Departure, Ending, Role, Roster, Trait};

const FIRST: Uid = Uid {
    first: 0xa,
    second: 1,
};
const SECOND: Uid = Uid {
    first: 0xb,
    second: 2,
};

fn beginning(role: Role, id: Uid) -> Beginning {
    Beginning {
        role,
        id,
        worker: SECOND,
        origination: "Recruited".to_owned(),
        traits: vec![Trait {
            name: c"StorageEngine".to_owned(),
            value: "memory".into(),
        }],
    }
}

fn ending(departure: Departure, fault: Option<Fault>) -> Ending {
    Ending {
        role: Role::SharedTransactionLog,
        id: FIRST,
        reason: "Error".to_owned(),
        departure,
        fault,
    }
}

#[test]
fn a_role_is_announced_with_its_traits() {
    let bench = Bench::new(Setting::Simulated);
    Roster::default().begin(&bench, beginning(Role::StorageServer, FIRST));
    assert_eq!(bench.kinds(), ["Role"]);
    assert_eq!(
        bench.details(0),
        [
            "As=StorageServer",
            "Transition=Begin",
            "Origination=Recruited",
            "OnWorker=000000000000000b",
            "StorageEngine=memory",
        ]
    );
    let reports = bench.reports.borrow();
    assert_eq!(reports[0].reporter, Reporter::Entity([0xa, 1]));
    assert_eq!(reports[0].topic.as_deref(), Some("000000000000000a.Role"));
}

#[test]
fn the_roster_is_sorted_by_name_and_id_and_holds_each_role_once() {
    let bench = Bench::new(Setting::Simulated);
    let mut roster = Roster::default();
    [
        (Role::Worker, FIRST),
        (Role::SharedTransactionLog, SECOND),
        (Role::SharedTransactionLog, FIRST),
        (Role::SharedTransactionLog, FIRST),
    ]
    .into_iter()
    .for_each(|(role, id)| roster.begin(&bench, beginning(role, id)));
    assert_eq!(roster.names(), "SharedTLog,SharedTLog,Worker");
    assert_eq!(
        roster.names_with_ids(),
        "SharedTLog:000000000000000a,SharedTLog:000000000000000b,Worker:000000000000000a"
    );
    roster.end(&bench, ending(Departure::Expected, None));
    assert_eq!(roster.names(), "SharedTLog,Worker");
}

#[test]
fn an_unexpected_end_is_an_error_named_after_the_role() {
    let bench = Bench::new(Setting::Simulated);
    let fault = Some(Fault::genuine(ErrorCode::IO_ERROR));
    Roster::default().end(&bench, ending(Departure::Unexpected, fault));
    assert_eq!(bench.kinds(), ["Role", "SharedTLogFailed"]);
    assert_eq!(bench.severities(), [Severity::Info, Severity::Error]);
    assert_eq!(
        bench.details(0),
        ["Transition=End", "As=SharedTLog", "Reason=Error"]
    );
    assert_eq!(bench.details(1), ["Reason=Error"]);
    assert!(
        bench
            .reports
            .borrow()
            .iter()
            .all(|event| event.fault == fault)
    );
}

#[test]
fn an_expected_end_is_no_error() {
    let bench = Bench::new(Setting::Simulated);
    Roster::default().end(&bench, ending(Departure::Expected, None));
    assert_eq!(bench.kinds(), ["Role"]);
}

#[test]
fn roles_are_known_by_their_names() {
    Role::ALL
        .into_iter()
        .for_each(|role| assert_eq!(Role::called(role.name()), Ok(role)));
    assert!(Role::called("Unheard").is_err());
}
