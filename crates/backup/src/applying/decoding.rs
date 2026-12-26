use std::cell::RefCell;

use bytes::Bytes;
use crustacean_core::{error::ErrorCode, key::KeyRange, system::TENANT_MAP, version::Version};
use crustacean_runtime::{event::Severity, fault::Fault, host::Host};

use crate::{
    applying::{
        station::{Reign, Standing, Station},
        versions::{NEVER, Versions},
    },
    change::{Change, Kind, NORMAL_END},
    file::depot::{Configuration, Encryption, Tenancy},
    trace::{blame, unsigned},
    wire::Reader,
};

const OLDEST_PROTOCOL: u64 = 0x0FDB_00A2_0009_0001;
const EVERYTHING_END: &[u8] = b"\xff\xff";
const NO_TENANT: i64 = -1;
const RESERVED_DOMAINS: [i64; 3] = [-2, -3, -4];
const KEY_NOT_FOUND: ErrorCode = ErrorCode(2702);
const CORRUPTED: ErrorCode = ErrorCode(2362);
pub const MISSING: ErrorCode = ErrorCode(2363);

pub struct Prefixes {
    pub added: Bytes,
    pub removed: Bytes,
}

impl Prefixes {
    fn swap(&self, key: &Bytes) -> Bytes {
        let rest = key.slice(self.removed.len()..);
        match self.added.is_empty() {
            true => rest,
            false => [self.added.as_ref(), &rest].concat().into(),
        }
    }

    fn swap_end(&self, end: &Bytes) -> Bytes {
        match *end == end_of(&self.removed) {
            true => end_of(&self.added),
            false => self.swap(end),
        }
    }
}

fn end_of(prefix: &Bytes) -> Bytes {
    match prefix.is_empty() {
        true => Bytes::from_static(EVERYTHING_END),
        false => KeyRange::starting_with(prefix.clone()).end().clone(),
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum TenantMap {
    #[default]
    Kept,
    Changed,
}

#[derive(Default)]
pub struct Replay {
    pub changes: Vec<Change>,
    pub sealed: Vec<Option<Change>>,
    pub bytes: i64,
    pub tenant_map: TenantMap,
}

impl Replay {
    fn add(&mut self, change: Change, original: &Original) {
        let sealed = original.sealed.clone();
        self.sealed
            .push(sealed.filter(|_| change == original.change));
        if changes_tenants(&change) {
            self.tenant_map = TenantMap::Changed;
        }
        self.bytes += (change.first.len() + change.second.len()) as i64;
        self.changes.push(change);
    }

    pub fn absorb(&mut self, other: Self) {
        self.changes.extend(other.changes);
        self.sealed.extend(other.sealed);
        self.bytes += other.bytes;
    }
}

fn changes_tenants(change: &Change) -> bool {
    let tenants = KeyRange::starting_with(Bytes::from_static(TENANT_MAP));
    match change.kind {
        Kind::CLEAR_RANGE => change.first < *tenants.end() && *tenants.begin() < change.second,
        kind => kind.is_single_key() && change.first.starts_with(TENANT_MAP),
    }
}

struct Original {
    change: Change,
    sealed: Option<Change>,
}

pub struct Decoding<'a, S: Station> {
    pub station: &'a S,
    pub prefixes: &'a Prefixes,
    pub version: Version,
}

fn next_change(reader: &mut Reader<'_>, value: &Bytes) -> Result<Change, Fault> {
    let [kind, first, second] = [(); 3].map(|()| reader.array().map(u32::from_le_bytes));
    let (kind, first, second) = (kind?, first? as usize, second? as usize);
    let kind = u8::try_from(kind).map(Kind).ok();
    let kind = kind.filter(|kind| kind.is_known());
    Ok(Change {
        kind: kind.ok_or_else(|| Fault::violated("a logged mutation has a known kind"))?,
        first: value.slice_ref(reader.bytes(first)?),
        second: value.slice_ref(reader.bytes(second)?),
    })
}

impl<S: Station> Decoding<'_, S> {
    pub async fn replay(
        &self,
        value: &Bytes,
        versions: &RefCell<Versions>,
    ) -> Result<Replay, Fault> {
        let replayed = self.replay_changes(value, versions).await;
        replayed.inspect_err(|fault| {
            let severity = match fault.code {
                MISSING => Severity::Warning,
                _ => Severity::Error,
            };
            let event = unsigned(severity, c"BA_DecodeBackupLogValue")
                .detail(c"ValueSize", value.len() as i64)
                .detail(c"Value", value.clone());
            blame(self.station.host(), event, *fault);
        })
    }

    async fn replay_changes(
        &self,
        value: &Bytes,
        versions: &RefCell<Versions>,
    ) -> Result<Replay, Fault> {
        let mut reader = Reader::new(value);
        self.check_protocol(value, reader.u64()?)?;
        let total = u32::from_le_bytes(reader.array()?) as usize;
        let changes = reader.bytes(total).map_err(|_| Fault::genuine(MISSING))?;
        let configuration = self.station.configuration().await?;
        let mut replay = Replay::default();
        let mut entries = Reader::new(changes);
        while !entries.rest().is_empty() {
            let change = next_change(&mut entries, value)?;
            if let Some(original) = self.admit(change, &configuration).await? {
                self.rewrite(&original, &versions.borrow(), &mut replay)?;
            }
        }
        match reader.rest() {
            [] => Ok(replay),
            extra => {
                self.station.host().report(
                    unsigned(Severity::Error, c"BA_DecodeBackupLogValue")
                        .detail(c"UnexpectedExtraDataSize", value.len() as i64)
                        .detail(c"Offset", (value.len() - extra.len()) as i64)
                        .detail(c"TotalBytes", total as i64)
                        .detail(c"Consumed", total as i64),
                );
                Err(Fault::genuine(CORRUPTED))
            }
        }
    }

    fn check_protocol(&self, value: &Bytes, protocol: u64) -> Result<(), Fault> {
        match protocol > OLDEST_PROTOCOL {
            true => Ok(()),
            false => {
                self.station.host().report(
                    unsigned(Severity::Error, c"DecodeBackupLogValue")
                        .detail(c"IncompatibleProtocolVersion", protocol as i64)
                        .detail(c"ValueSize", value.len() as i64)
                        .detail(c"Value", value.clone()),
                );
                Err(Fault::genuine(ErrorCode::INCOMPATIBLE_PROTOCOL_VERSION))
            }
        }
    }

    async fn admit(
        &self,
        change: Change,
        configuration: &Configuration,
    ) -> Result<Option<Original>, Fault> {
        let is_sealed = change.kind == Kind::SEALED;
        match configuration.encryption == Encryption::Off || is_sealed {
            true => Ok(()),
            false => Err(Fault::violated(
                "an encrypted cluster logs encrypted mutations",
            )),
        }?;
        let checked = |sealing| {
            configuration.tenancy == Tenancy::Required
                && (configuration.encryption == Encryption::ClusterAware) == sealing
        };
        let before = match checked(false) {
            true => self.check_tenant(&change)?,
            false => Standing::Known,
        };
        let original = match (before, is_sealed) {
            (Standing::Unknown, _) => None,
            (Standing::Known, false) => Some(Original {
                change,
                sealed: None,
            }),
            (Standing::Known, true) => self.unseal(change).await?,
        };
        let after = match (&original, checked(true)) {
            (Some(original), true) => self.check_tenant(&original.change)?,
            _ => Standing::Known,
        };
        Ok(original.filter(|_| after == Standing::Known))
    }

    async fn unseal(&self, sealed: Change) -> Result<Option<Original>, Fault> {
        let domain = self.station.domain(&sealed)?;
        match self.station.unseal(&sealed).await {
            Ok(change) => Ok(Some(Original {
                change,
                sealed: Some(sealed),
            })),
            Err(fault) => {
                self.station.host().report(
                    unsigned(Severity::Alarm, c"MutationLogRestoreEncryptKeyFetchFailed")
                        .detail(c"Version", self.version.0)
                        .detail(c"TenantId", domain),
                );
                match fault.code {
                    ErrorCode::ENCRYPT_KEYS_FETCH_FAILED | KEY_NOT_FOUND => Ok(None),
                    _ => Err(fault),
                }
            }
        }
    }

    fn check_tenant(&self, change: &Change) -> Result<Standing, Fault> {
        let (is_system, is_sealed) = (
            change.first.as_ref() >= NORMAL_END,
            change.kind == Kind::SEALED,
        );
        let tenant = match (is_system, is_sealed) {
            (true, _) => None,
            (_, true) => {
                let domain = self.station.domain(change)?;
                Some(domain).filter(|domain| !RESERVED_DOMAINS.contains(domain))
            }
            _ => Some(change.tenant().unwrap_or(NO_TENANT)),
        };
        let standing = tenant.map_or(Standing::Known, |tenant| self.station.tenant(tenant));
        if let (Standing::Unknown, Some(tenant)) = (standing, tenant) {
            match self.station.reign() == Reign::Settled {
                true => Ok(()),
                false => Err(Fault::violated("a provisional proxy knows every tenant")),
            }?;
            self.station.host().report(
                unsigned(Severity::Alarm, c"MutationLogRestoreTenantNotFound")
                    .detail(c"Version", self.version.0)
                    .detail(c"TenantId", tenant),
            );
        }
        Ok(standing)
    }

    fn rewrite(
        &self,
        original: &Original,
        versions: &Versions,
        replay: &mut Replay,
    ) -> Result<(), Fault> {
        let is_newer = |version| self.version > version && version != NEVER;
        let Change {
            kind,
            first,
            second,
        } = &original.change;
        match *kind {
            Kind::CLEAR_RANGE => {
                let range = KeyRange::new(first.clone(), second.clone()).map_err(Fault::genuine)?;
                versions
                    .meeting(&range)
                    .filter(|stretch| is_newer(stretch.version))
                    .map(|stretch| Change {
                        kind: Kind::CLEAR_RANGE,
                        first: self.prefixes.swap((&stretch.begin).max(first)),
                        second: self.prefixes.swap_end((&stretch.end).min(second)),
                    })
                    .for_each(|change| replay.add(change, original));
            }
            kind if is_newer(versions.version_at(first)) => {
                let change = Change {
                    kind,
                    first: self.prefixes.swap(first),
                    second: second.clone(),
                };
                replay.add(change, original);
            }
            _ => {}
        }
        Ok(())
    }
}
