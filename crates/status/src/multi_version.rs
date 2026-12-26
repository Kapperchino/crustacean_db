use bytes::Bytes;
use crustacean_runtime::coded;

use crate::layers::{Tree, Value};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Phase {
    Initializing,
    Failed,
    Created,
    Incompatible,
    Closed,
}

impl From<i32> for Phase {
    fn from(code: i32) -> Self {
        match code {
            0 => Self::Initializing,
            1 => Self::Failed,
            2 => Self::Created,
            3 => Self::Incompatible,
            _ => Self::Closed,
        }
    }
}

impl Phase {
    fn name(self) -> &'static str {
        match self {
            Self::Initializing => "initializing",
            Self::Failed => "initialization_failed",
            Self::Created => "created",
            Self::Incompatible => "incompatible",
            Self::Closed => "closed",
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Client {
    pub protocol: u64,
    pub release: Bytes,
    pub thread: i32,
}

coded!(Client {
    protocol,
    release,
    thread
});

#[derive(Clone, Debug, PartialEq)]
pub struct Report {
    pub phase: i32,
    pub failure: i32,
    pub record: Bytes,
    pub protocols: Vec<u64>,
    pub clients: Vec<Client>,
    pub database: Value,
    pub database_failure: i32,
}

coded!(Report {
    phase,
    failure,
    record,
    protocols,
    clients,
    database,
    database_failure
});

fn name(text: &'static str) -> Bytes {
    Bytes::from_static(text.as_bytes())
}

fn hexadecimal(protocol: u64) -> Value {
    Value::Text(format!("{protocol:x}").into())
}

impl From<Client> for Value {
    fn from(client: Client) -> Self {
        Self::Tree(Tree::from([
            (name("ProtocolVersion"), hexadecimal(client.protocol)),
            (name("ReleaseVersion"), Self::Text(client.release)),
            (name("ThreadIndex"), Self::Whole(client.thread.into())),
        ]))
    }
}

fn is_healthy(database: &Value) -> bool {
    match database {
        Value::Tree(database) => database.get(b"Healthy".as_slice()) == Some(&Value::Flag(true)),
        _ => false,
    }
}

impl From<Report> for Tree {
    fn from(report: Report) -> Self {
        let phase = Phase::from(report.phase);
        let healthy = phase == Phase::Created && is_healthy(&report.database);
        let clients = report.clients.into_iter().map(Value::from).collect();
        let connection = match (phase, report.database) {
            (Phase::Failed, _) => (
                name("InitializationError"),
                Value::Whole(report.failure.into()),
            ),
            (_, Value::Null) => (
                name("ErrorRetrievingDatabaseStatus"),
                Value::Whole(report.database_failure.into()),
            ),
            (_, database) => (name("DatabaseStatus"), database),
        };
        let protocol = report
            .protocols
            .first()
            .map(|protocol| (name("ProtocolVersion"), hexadecimal(*protocol)));
        Self::from([
            (name("InitializationState"), Value::Text(name(phase.name()))),
            (name("AvailableClients"), Value::List(clients)),
            (name("ConnectionRecord"), Value::Text(report.record)),
            (name("Healthy"), Value::Flag(healthy)),
            connection,
        ])
        .into_iter()
        .chain(protocol)
        .collect()
    }
}
