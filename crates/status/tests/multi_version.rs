use bytes::Bytes;
use crustacean_status::{
    layers::{Tree, Value},
    multi_version::{Client, Report},
};

fn report(phase: i32, database: Value) -> Tree {
    Tree::from(Report {
        phase,
        failure: 2104,
        record: Bytes::from_static(b"fdb.cluster"),
        protocols: vec![0x0fdb_00b0_7300_0000],
        clients: vec![Client {
            protocol: 0x0fdb_00b0_7300_0000,
            release: Bytes::from_static(b"7.3.63"),
            thread: 0,
        }],
        database,
        database_failure: 1031,
    })
}

fn database(healthy: bool) -> Value {
    Value::Tree(Tree::from([(
        Bytes::from_static(b"Healthy"),
        Value::Flag(healthy),
    )]))
}

fn names(report: &Tree) -> Vec<&str> {
    report
        .keys()
        .map(|name| std::str::from_utf8(name).unwrap())
        .collect()
}

#[test]
fn only_a_created_and_healthy_database_is_healthy() {
    let healthy = |phase, state| {
        report(phase, database(state)).remove(b"Healthy".as_slice()) == Some(Value::Flag(true))
    };
    assert!(healthy(2, true));
    assert!(!healthy(2, false));
    assert!(!healthy(3, true));
}

#[test]
fn a_report_names_what_went_wrong() {
    let failed = report(1, database(true));
    let unread = report(2, Value::Null);
    assert_eq!(
        names(&failed),
        [
            "AvailableClients",
            "ConnectionRecord",
            "Healthy",
            "InitializationError",
            "InitializationState",
            "ProtocolVersion"
        ]
    );
    assert_eq!(
        unread[b"ErrorRetrievingDatabaseStatus".as_slice()],
        Value::Whole(1031)
    );
    assert_eq!(
        unread[b"ProtocolVersion".as_slice()],
        Value::Text(Bytes::from_static(b"fdb00b073000000"))
    );
}
