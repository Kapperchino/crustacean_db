use bytes::Bytes;
use crustacean_core::{error::ErrorCode, key::KeyRange, protocol::Row, store::Snapshot};

use crate::{
    options::SpecialScope,
    tenant::{self, Space, TenantEdit},
    write::Write,
};

const PREFIX: &[u8] = b"\xff\xff";
const CEILING: &[u8] = b"\xff\xff\xff";
const TRANSACTION_ID: &[u8] = b"\xff\xff/tracing/transaction_id";
const TOKEN: &[u8] = b"\xff\xff/tracing/token";
const READ_CONFLICTS: &[u8] = b"\xff\xff/transaction/read_conflict_range/";
const WRITE_CONFLICTS: &[u8] = b"\xff\xff/transaction/write_conflict_range/";
const CONFLICTING_KEYS: &[u8] = b"\xff\xff/transaction/conflicting_keys/";
const WORKER_INTERFACES: &[u8] = b"\xff\xff/worker_interfaces/";
pub const CLASSIC_WORKER_INTERFACES: &[u8] = b"\xff\xff/worker_interfaces";
pub const STATUS: &[u8] = b"\xff\xff/status/json";
pub const CLUSTER_FILE_PATH: &[u8] = b"\xff\xff/cluster_file_path";
pub const CONNECTION_STRING: &[u8] = b"\xff\xff/connection_string";

pub fn is_special(key: &[u8]) -> bool {
    key.starts_with(PREFIX) && key < CEILING
}

pub fn is_prefix(key: &[u8]) -> bool {
    key == PREFIX
}

pub fn is_special_range(begin: &[u8], end: &[u8]) -> bool {
    is_special(begin) && (PREFIX..=CEILING).contains(&end)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Module {
    ActorLineage,
    ActorProfilerConf,
    ClusterFilePath,
    ClusterId,
    Configuration,
    ConnectionString,
    ErrorMessage,
    GlobalConfig,
    Management,
    Metrics,
    Status,
    Tracing,
    Transaction,
    WorkerInterfaces,
}

impl Module {
    const ALL: [Self; 14] = [
        Self::ActorLineage,
        Self::ActorProfilerConf,
        Self::ClusterFilePath,
        Self::ClusterId,
        Self::Configuration,
        Self::ConnectionString,
        Self::ErrorMessage,
        Self::GlobalConfig,
        Self::Management,
        Self::Metrics,
        Self::Status,
        Self::Tracing,
        Self::Transaction,
        Self::WorkerInterfaces,
    ];

    pub fn boundary(self) -> KeyRange {
        let branch = |prefix| KeyRange::starting_with(Bytes::from_static(prefix));
        let leaf = |key| KeyRange::single(Bytes::from_static(key));
        match self {
            Self::ActorLineage => branch(b"\xff\xff/actor_lineage/"),
            Self::ActorProfilerConf => branch(b"\xff\xff/actor_profiler_conf/"),
            Self::ClusterFilePath => leaf(CLUSTER_FILE_PATH),
            Self::ClusterId => leaf(b"\xff\xff/cluster_id"),
            Self::Configuration => branch(b"\xff\xff/configuration/"),
            Self::ConnectionString => leaf(CONNECTION_STRING),
            Self::ErrorMessage => leaf(b"\xff\xff/error_message"),
            Self::GlobalConfig => branch(b"\xff\xff/global_config/"),
            Self::Management => branch(b"\xff\xff/management/"),
            Self::Metrics => branch(b"\xff\xff/metrics/"),
            Self::Status => leaf(STATUS),
            Self::Tracing => branch(b"\xff\xff/tracing/"),
            Self::Transaction => branch(b"\xff\xff/transaction/"),
            Self::WorkerInterfaces => branch(WORKER_INTERFACES),
        }
    }

    pub fn containing(key: &Bytes) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|module| module.boundary().contains(key))
    }

    pub fn between(
        begin: &Bytes,
        end: &Bytes,
        scope: SpecialScope,
    ) -> Result<Vec<Self>, ErrorCode> {
        let home = Self::containing(begin);
        let (start, limit) = match home {
            Some(module) => (
                module.boundary().begin().clone(),
                module.boundary().end().clone(),
            ),
            None => Self::gap_around(begin),
        };
        match (scope, home) {
            (SpecialScope::Everything, _) => Ok(Self::ALL
                .into_iter()
                .filter(|module| module.boundary().begin() < end && begin < module.boundary().end())
                .collect()),
            (SpecialScope::OneModule, _) if *end > limit || *end < start => {
                Err(ErrorCode::SPECIAL_KEYS_CROSS_MODULE_READ)
            }
            (SpecialScope::OneModule, None) => Err(ErrorCode::SPECIAL_KEYS_NO_MODULE_FOUND),
            (SpecialScope::OneModule, Some(module)) => Ok(vec![module]),
        }
    }

    fn gap_around(key: &Bytes) -> (Bytes, Bytes) {
        let start = Self::ALL
            .into_iter()
            .map(|module| module.boundary().end().clone())
            .rfind(|end| end <= key)
            .unwrap_or(Bytes::from_static(PREFIX));
        let limit = Self::ALL
            .into_iter()
            .map(|module| module.boundary().begin().clone())
            .find(|begin| begin > key)
            .unwrap_or(Bytes::from_static(CEILING));
        (start, limit)
    }

    pub fn accessible_from(self, space: &Space) -> Result<Self, ErrorCode> {
        match (space, self) {
            (Space::Database, _)
            | (
                Space::Tenant(_),
                Self::ClusterFilePath
                | Self::ConnectionString
                | Self::ErrorMessage
                | Self::Status
                | Self::Transaction,
            ) => Ok(self),
            _ => Err(ErrorCode::ILLEGAL_TENANT_ACCESS),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SpecialWrite {
    Tenant(TenantEdit),
    TransactionId(Bytes),
    TracingToken(Bytes),
    Ignored,
}

impl SpecialWrite {
    pub fn is_requested_by(write: &Write) -> bool {
        match write {
            Write::Set { key, .. } | Write::Clear(key) => is_special(key),
            Write::ClearRange(range) => is_special_range(range.begin(), range.end()),
            Write::Atomic { .. } | Write::StampedKey { .. } | Write::StampedValue { .. } => false,
        }
    }
}

impl TryFrom<Write> for SpecialWrite {
    type Error = ErrorCode;

    fn try_from(write: Write) -> Result<Self, ErrorCode> {
        match write {
            Write::Set { key, value } => match (key.as_ref(), Module::containing(&key)) {
                (TRANSACTION_ID, _) => Ok(Self::TransactionId(value)),
                (TOKEN, _) => Ok(Self::TracingToken(value)),
                (_, Some(Module::Tracing)) => Ok(Self::Ignored),
                _ => TenantEdit::creating(&key).map(Self::Tenant),
            },
            Write::Clear(key) => Self::clearing(KeyRange::single(key)),
            Write::ClearRange(range) => Self::clearing(range),
            Write::Atomic { .. } | Write::StampedKey { .. } | Write::StampedValue { .. } => {
                Err(ErrorCode::CLIENT_INVALID_OPERATION)
            }
        }
    }
}

impl SpecialWrite {
    fn clearing(range: KeyRange) -> Result<Self, ErrorCode> {
        let home = Module::containing(range.begin());
        let crossing = home.is_some_and(|module| range.end() > module.boundary().end());
        match (home, crossing) {
            (_, true) => Err(ErrorCode::SPECIAL_KEYS_CROSS_MODULE_CLEAR),
            (Some(Module::Tracing), false) => Err(ErrorCode::SPECIAL_KEYS_API_FAILURE),
            (_, false) => TenantEdit::deleting(&range).map(Self::Tenant),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Trace {
    id: u128,
    token: u64,
}

impl Trace {
    pub fn random() -> Self {
        Self {
            id: fastrand::u128(..),
            token: fastrand::u64(..),
        }
    }

    pub fn identified_by(self, text: &Bytes) -> Result<Self, ErrorCode> {
        std::str::from_utf8(text)
            .ok()
            .filter(|text| text.len() == 32)
            .and_then(|text| u128::from_str_radix(text, 16).ok())
            .map(|id| Self { id, ..self })
            .ok_or(ErrorCode::INTERNAL_ERROR)
    }

    pub fn tracked_by(self, text: &Bytes) -> Result<Self, ErrorCode> {
        match text.as_ref() {
            b"false" => Ok(Self { token: 0, ..self }),
            b"true" => Ok(Self {
                token: fastrand::u64(1..),
                ..self
            }),
            _ => Err(ErrorCode::SPECIAL_KEYS_API_FAILURE),
        }
    }

    pub fn rows(self) -> Vec<Row> {
        vec![
            row(TOKEN, self.token.to_string()),
            row(TRANSACTION_ID, format!("{:032x}", self.id)),
        ]
    }
}

pub struct Conflicts {
    pub reads: Vec<KeyRange>,
    pub writes: Vec<KeyRange>,
    pub conflicting: Vec<KeyRange>,
}

impl Conflicts {
    pub fn rows(&self) -> Vec<Row> {
        [
            (CONFLICTING_KEYS, &self.conflicting),
            (READ_CONFLICTS, &self.reads),
            (WRITE_CONFLICTS, &self.writes),
        ]
        .into_iter()
        .flat_map(|(prefix, ranges)| {
            ranges.iter().flat_map(move |range| {
                [(range.begin(), "1"), (range.end(), "0")].map(|(boundary, covered)| {
                    row(&[prefix, boundary].concat(), covered.to_owned())
                })
            })
        })
        .collect()
    }
}

pub fn row(key: &[u8], value: String) -> Row {
    Row {
        key: Bytes::copy_from_slice(key),
        value: Bytes::from(value),
    }
}

pub fn collect(rows: impl IntoIterator<Item = Row>) -> Snapshot {
    rows.into_iter().fold(Snapshot::default(), |rows, row| {
        rows.insert(row.key, row.value)
    })
}

pub fn worker_interface(address: &str) -> Row {
    row(
        &[WORKER_INTERFACES, address.as_bytes()].concat(),
        address.to_owned(),
    )
}

pub fn status(generation: Option<&Bytes>, address: &str) -> Row {
    let generation = generation
        .and_then(|value| value.as_ref().try_into().ok())
        .map_or(0, u64::from_le_bytes);
    row(
        STATUS,
        format!(
            r#"{{"client":{{"database_status":{{"available":true,"healthy":true}}}},"cluster":{{"generation":{generation},"processes":{{"{address}":{{"address":"{address}"}}}}}}}}"#
        ),
    )
}

pub fn tenants_within(window: &KeyRange) -> Option<KeyRange> {
    let map = tenant::special_records();
    let begin = window.begin().max(map.begin()).clone();
    let end = window.end().min(map.end()).clone();
    KeyRange::new(begin, end)
        .ok()
        .filter(|range| !range.is_empty())
}
