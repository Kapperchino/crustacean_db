use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use crustacean_core::{
    error::ErrorCode,
    key::{KeyRange, prefixed},
    mutation::{Mutation, Operation},
    protocol::{Direction, Query, Response, Row},
    system::METADATA_VERSION,
    version::Version,
};
use std::sync::Arc;
use tokio::sync::OnceCell;

use crate::{
    database::{Database, failure},
    scan::{Limits, View},
    write::Write,
};

const MODULE: &[u8] = b"\xff\xff/management/tenant/map";
const STORE: &[u8] = b"\xff/tenant/map";
const LAST_ID: &[u8] = b"\xff/tenant/lastId";

const ANY_ROW: Limits = Limits {
    rows: 1,
    bytes: usize::MAX,
};
const EVERY_ROW: Limits = Limits {
    rows: usize::MAX,
    bytes: usize::MAX,
};

#[derive(Debug)]
pub struct Tenant {
    name: Bytes,
    id: OnceCell<Result<TenantId, ErrorCode>>,
}

impl Tenant {
    pub fn new(name: Bytes) -> Self {
        Self {
            name,
            id: OnceCell::new(),
        }
    }

    pub fn record(&self) -> Bytes {
        [STORE, b"/", &self.name].concat().into()
    }

    pub async fn id(&self, database: &Database) -> Result<TenantId, ErrorCode> {
        *self
            .id
            .get_or_try_init(|| async {
                let version = database.read_version().await?;
                self.id_at(database, version).await
            })
            .await?
    }

    pub async fn confirmed_id(
        &self,
        database: &Database,
        version: Version,
    ) -> Result<TenantId, ErrorCode> {
        let id = self.id(database).await?;
        self.id_at(database, version)
            .await??
            .eq(&id)
            .then_some(id)
            .ok_or(ErrorCode::TENANT_NOT_FOUND)
    }

    async fn id_at(
        &self,
        database: &Database,
        version: Version,
    ) -> Result<Result<TenantId, ErrorCode>, ErrorCode> {
        match database.read(version, Query::Get(self.record())).await? {
            Response::Value(record) => Ok(record
                .as_ref()
                .map_or(Err(ErrorCode::TENANT_NOT_FOUND), TenantId::try_from)),
            other => Err(failure(other)),
        }
    }
}

#[derive(Clone, Debug)]
pub enum Space {
    Database,
    Tenant(Arc<Tenant>),
}

impl Space {
    pub fn record(&self) -> Option<Bytes> {
        match self {
            Self::Database => None,
            Self::Tenant(tenant) => Some(tenant.record()),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TenantId(pub i64);

impl TryFrom<&Bytes> for TenantId {
    type Error = ErrorCode;

    fn try_from(record: &Bytes) -> Result<Self, ErrorCode> {
        record
            .as_ref()
            .try_into()
            .map(|id| Self(i64::from_be_bytes(id)))
            .map_err(|_| ErrorCode::INTERNAL_ERROR)
    }
}

impl TenantId {
    fn prefix(self) -> Bytes {
        Bytes::copy_from_slice(&self.0.to_be_bytes())
    }

    fn contents(self) -> Result<KeyRange, ErrorCode> {
        KeyRange::new(self.prefix(), Self(self.0 + 1).prefix())
    }

    fn describe(self, name: &[u8]) -> Bytes {
        Bytes::from(format!(
            r#"{{"id":{},"lock_state":"unlocked","name":{},"prefix":{}}}"#,
            self.0,
            describe_bytes(name),
            describe_bytes(&self.prefix()),
        ))
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Prefix(Bytes);

impl From<TenantId> for Prefix {
    fn from(id: TenantId) -> Self {
        Self(id.prefix())
    }
}

impl Prefix {
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn key(&self, key: &Bytes) -> Bytes {
        match key.as_ref() {
            METADATA_VERSION => key.clone(),
            _ => prefixed(&self.0, key),
        }
    }

    pub fn range(&self, range: &KeyRange) -> KeyRange {
        match range.begin().as_ref() {
            METADATA_VERSION => range.clone(),
            _ => range.prefixed(&self.0),
        }
    }

    pub fn operation(&self, operation: &Operation) -> Operation {
        match operation {
            Operation::StampedValue { key, .. } if key == METADATA_VERSION => operation.clone(),
            _ => operation.prefixed(&self.0),
        }
    }

    pub fn strip(&self, key: &Bytes) -> Bytes {
        key.slice(self.0.len()..)
    }
}

fn describe_bytes(bytes: &[u8]) -> String {
    let printable: String = bytes
        .iter()
        .map(|byte| match byte {
            b'\\' => r"\\\\".to_owned(),
            b'"' => r#"\""#.to_owned(),
            b' '..=b'~' => char::from(*byte).to_string(),
            _ => format!(r"\\x{byte:02x}"),
        })
        .collect();
    format!(
        r#"{{"base64":"{}","printable":"{printable}"}}"#,
        STANDARD.encode(bytes)
    )
}

pub fn special_records() -> KeyRange {
    KeyRange::starting_with([MODULE, b"/"].concat().into())
}

pub fn stored_records(special: &KeyRange) -> Result<KeyRange, ErrorCode> {
    let relocate = |key: &Bytes| {
        key.strip_prefix(MODULE)
            .map(|suffix| Bytes::from([STORE, suffix].concat()))
            .ok_or(ErrorCode::SPECIAL_KEYS_NO_WRITE_MODULE_FOUND)
    };
    KeyRange::new(relocate(special.begin())?, relocate(special.end())?)
}

pub fn present(row: Row) -> Result<Row, ErrorCode> {
    let suffix = row
        .key
        .strip_prefix(STORE)
        .ok_or(ErrorCode::INTERNAL_ERROR)?;
    Ok(Row {
        key: [MODULE, suffix].concat().into(),
        value: TenantId::try_from(&row.value)?
            .describe(suffix.strip_prefix(b"/").unwrap_or(suffix)),
    })
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TenantEdit {
    Create(Bytes),
    Delete(KeyRange),
}

impl TenantEdit {
    pub fn creating(special: &Bytes) -> Result<Self, ErrorCode> {
        let name = special
            .strip_prefix(MODULE)
            .and_then(|suffix| suffix.strip_prefix(b"/"))
            .ok_or(ErrorCode::SPECIAL_KEYS_NO_WRITE_MODULE_FOUND)?;
        (!name.starts_with(b"\xff"))
            .then(|| Self::Create([STORE, b"/", name].concat().into()))
            .ok_or(ErrorCode::INVALID_TENANT_NAME)
    }

    pub fn deleting(special: &KeyRange) -> Result<Self, ErrorCode> {
        stored_records(special).map(Self::Delete)
    }
}

pub struct TenantPlan {
    view: View,
    pub operations: Vec<Operation>,
    pub reads: Vec<KeyRange>,
    pub writes: Vec<KeyRange>,
}

impl TenantPlan {
    pub fn new(view: View) -> Self {
        Self {
            view,
            operations: Vec::new(),
            reads: Vec::new(),
            writes: Vec::new(),
        }
    }

    pub async fn with(self, edit: &TenantEdit) -> Result<Self, ErrorCode> {
        match edit {
            TenantEdit::Create(record) => self.create(record).await,
            TenantEdit::Delete(records) => self.delete(records).await,
        }
    }

    async fn create(mut self, record: &Bytes) -> Result<Self, ErrorCode> {
        self.reads.push(KeyRange::single(record.clone()));
        match self.view.get(record).await? {
            Some(_) => Ok(self),
            None => {
                let counter = Bytes::from_static(LAST_ID);
                let last = self.view.get(&counter).await?;
                let last = last.as_ref().map(TenantId::try_from).transpose()?;
                let id = TenantId(last.map_or(1, |id| id.0 + 1));
                self.require_empty(id, ErrorCode::TENANT_PREFIX_ALLOCATOR_CONFLICT)
                    .await?;
                self.reads.push(KeyRange::single(counter.clone()));
                self.put(record.clone(), id.prefix())?
                    .put(counter, id.prefix())
            }
        }
    }

    async fn delete(mut self, records: &KeyRange) -> Result<Self, ErrorCode> {
        let page = self
            .view
            .scan(records.clone(), Direction::Forward, EVERY_ROW)
            .await?;
        self.reads.push(records.clone());
        for row in &page.rows {
            let id = TenantId::try_from(&row.value)?;
            self.require_empty(id, ErrorCode::TENANT_NOT_EMPTY).await?;
            self.reads.push(id.contents()?);
        }
        match page.rows.is_empty() {
            true => Ok(self),
            false => self.apply(
                Write::ClearRange(records.clone()),
                records.clone(),
                Mutation::ClearRange(records.clone()),
            ),
        }
    }

    async fn require_empty(&self, id: TenantId, otherwise: ErrorCode) -> Result<(), ErrorCode> {
        self.view
            .scan(id.contents()?, Direction::Forward, ANY_ROW)
            .await?
            .rows
            .is_empty()
            .then_some(())
            .ok_or(otherwise)
    }

    fn put(self, key: Bytes, value: Bytes) -> Result<Self, ErrorCode> {
        let write = Write::Set {
            key: key.clone(),
            value: value.clone(),
        };
        self.apply(
            write,
            KeyRange::single(key.clone()),
            Mutation::Set { key, value },
        )
    }

    fn apply(
        mut self,
        write: Write,
        touched: KeyRange,
        mutation: Mutation,
    ) -> Result<Self, ErrorCode> {
        self.view.overlay = self.view.overlay.write(&write, Version::default())?;
        self.writes.push(touched);
        self.operations.push(Operation::Plain(mutation));
        Ok(self)
    }
}
