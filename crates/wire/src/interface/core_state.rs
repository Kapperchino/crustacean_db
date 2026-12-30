use anyhow::{Context, Result};
use bytes::{Bytes, BytesMut};
use crustacean_core::{tag::Locality, version::Version};

use crate::{
    domain::Flag,
    greeting::ProtocolVersion,
    interface::{
        common::LocalityData,
        log_system::LogSystemKind,
        replication::ReplicationPolicy,
        settings::{EncryptionKind, LogVersion},
    },
    streaming::Streamed,
    table,
    uid::Uid,
};

const WITH_ENCRYPTION: ProtocolVersion = ProtocolVersion(0x0FDB_00B0_7200_0000);
const WITH_RECOVERY_POINTS: ProtocolVersion = ProtocolVersion(0x0FDB_00B0_7300_0000);

table!(streamed CoreLogSet => {
    logs: Vec<Uid>,
    write_anti_quorum: i32,
    replication_factor: i32,
    policy: ReplicationPolicy,
    localities: Vec<LocalityData>,
    is_local: Flag,
    locality: Locality,
    start_version: Version,
    satellite_tag_locations: Vec<Vec<i32>>,
    log_version: LogVersion,
});

table!(streamed OldCoreLogs => {
    log_sets: Vec<CoreLogSet>,
    log_router_tags: i32,
    epoch_end: Version,
    pseudo_localities: Vec<Locality>,
    transaction_state_tags: i32,
    epoch: u64,
    epoch_begin: Version,
});

#[derive(Clone, Debug, PartialEq)]
pub struct FormerLogs {
    pub logs: OldCoreLogs,
    pub recover_at: Version,
}

#[derive(Clone, Debug, PartialEq)]
pub struct CoreState {
    pub log_sets: Vec<CoreLogSet>,
    pub log_router_tags: i32,
    pub former: Vec<FormerLogs>,
    pub recovery_count: u64,
    pub kind: LogSystemKind,
    pub pseudo_localities: Vec<Locality>,
    pub transaction_state_tags: i32,
    pub newest_protocol: u64,
    pub lowest_protocol: u64,
    pub encryption: EncryptionKind,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Edition {
    Encrypted,
    WithRecoveryPoints,
}

impl Edition {
    fn of(protocol: u64) -> Option<Self> {
        let version = ProtocolVersion(protocol).version();
        match (
            version >= WITH_RECOVERY_POINTS.0,
            version >= WITH_ENCRYPTION.0,
        ) {
            (true, _) => Some(Self::WithRecoveryPoints),
            (false, true) => Some(Self::Encrypted),
            (false, false) => None,
        }
    }

    fn former(self, input: &mut Bytes) -> Result<FormerLogs> {
        let logs = OldCoreLogs::read(input)?;
        let recover_at = match self {
            Self::Encrypted => Version(0),
            Self::WithRecoveryPoints => Version::read(input)?,
        };
        Ok(FormerLogs { logs, recover_at })
    }
}

impl CoreState {
    pub const NO_PROTOCOL: u64 = 0x0FDB_00A1_0000_0000;

    pub fn unwritten() -> Self {
        Self {
            log_sets: Vec::new(),
            log_router_tags: 0,
            former: Vec::new(),
            recovery_count: 0,
            kind: LogSystemKind::Empty,
            pseudo_localities: Vec::new(),
            transaction_state_tags: 0,
            newest_protocol: Self::NO_PROTOCOL,
            lowest_protocol: Self::NO_PROTOCOL,
            encryption: EncryptionKind::Disabled,
        }
    }

    pub fn stored(document: &Bytes) -> Result<Self> {
        match document.is_empty() {
            true => Ok(Self::unwritten()),
            false => Self::opened(document.clone()),
        }
    }

    fn opened(mut input: Bytes) -> Result<Self> {
        let protocol = u64::read(&mut input)?;
        let edition = Edition::of(protocol).with_context(|| {
            format!("a coordinated state of the protocol {protocol:#018x} is too old")
        })?;
        let log_sets = Streamed::read(&mut input)?;
        let log_router_tags = i32::read(&mut input)?;
        let count = u32::read(&mut input)?;
        let former: Result<Vec<FormerLogs>> =
            (0..count).map(|_| edition.former(&mut input)).collect();
        let state = Self {
            log_sets,
            log_router_tags,
            former: former?,
            recovery_count: u64::read(&mut input)?,
            kind: Streamed::read(&mut input)?,
            pseudo_localities: Streamed::read(&mut input)?,
            transaction_state_tags: i32::read(&mut input)?,
            newest_protocol: u64::read(&mut input)?,
            lowest_protocol: u64::read(&mut input)?,
            encryption: Streamed::read(&mut input)?,
        };
        Some(state)
            .filter(|_| input.is_empty())
            .with_context(|| format!("{} bytes follow the coordinated state", input.len()))
    }

    pub fn document(&self) -> Bytes {
        let mut output = BytesMut::new();
        WITH_ENCRYPTION.0.write(&mut output);
        self.log_sets.write(&mut output);
        self.log_router_tags.write(&mut output);
        (self.former.len() as u32).write(&mut output);
        self.former
            .iter()
            .for_each(|former| former.logs.write(&mut output));
        self.recovery_count.write(&mut output);
        self.kind.write(&mut output);
        self.pseudo_localities.write(&mut output);
        self.transaction_state_tags.write(&mut output);
        self.newest_protocol.write(&mut output);
        self.lowest_protocol.write(&mut output);
        self.encryption.write(&mut output);
        output.freeze()
    }

    pub fn is_equivalent(&self, other: &Self) -> bool {
        let compared = |state: &Self| {
            let former = state.former.iter().map(|former| former.logs.clone());
            Self {
                former: former
                    .map(|logs| FormerLogs {
                        logs,
                        recover_at: Version(0),
                    })
                    .collect(),
                newest_protocol: 0,
                lowest_protocol: 0,
                ..state.clone()
            }
        };
        compared(self) == compared(other)
    }
}
