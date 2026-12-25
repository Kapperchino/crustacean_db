use std::{mem::discriminant, time::Duration};

use bytes::Bytes;
use crustacean_core::{error::ErrorCode, system::METADATA_VERSION};

use crate::{
    attempt::Isolation,
    dialect::{AddressFormat, ConflictBounds},
};

const MAX_TRANSACTION_SIZE: usize = 10_000_000;
const MIN_TRANSACTION_SIZE: usize = 32;
const UNLIMITED_RETRIES: i64 = -1;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RetryLimit {
    Unlimited,
    AtMost(u32),
}

impl TryFrom<i64> for RetryLimit {
    type Error = ErrorCode;

    fn try_from(limit: i64) -> Result<Self, ErrorCode> {
        match i32::try_from(limit).map(u32::try_from) {
            Ok(Ok(limit)) => Ok(Self::AtMost(limit)),
            _ if limit == UNLIMITED_RETRIES => Ok(Self::Unlimited),
            _ => Err(ErrorCode::INVALID_OPTION_VALUE),
        }
    }
}

impl RetryLimit {
    pub fn permits(self, retries: u32) -> bool {
        match self {
            Self::Unlimited => true,
            Self::AtMost(limit) => retries < limit,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SizeLimit(usize);

impl TryFrom<i64> for SizeLimit {
    type Error = ErrorCode;

    fn try_from(limit: i64) -> Result<Self, ErrorCode> {
        usize::try_from(limit)
            .ok()
            .filter(|limit| (MIN_TRANSACTION_SIZE..=MAX_TRANSACTION_SIZE).contains(limit))
            .map(Self)
            .ok_or(ErrorCode::INVALID_OPTION_VALUE)
    }
}

impl SizeLimit {
    pub fn check(self, size: usize) -> Result<(), ErrorCode> {
        (size <= self.0)
            .then_some(())
            .ok_or(ErrorCode::TRANSACTION_TOO_LARGE)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SystemKeys {
    Hidden,
    Readable,
    Writable,
}

impl SystemKeys {
    fn widest(self, other: Self) -> Self {
        match (self, other) {
            (Self::Writable, _) | (_, Self::Writable) => Self::Writable,
            (Self::Readable, _) | (_, Self::Readable) => Self::Readable,
            (Self::Hidden, Self::Hidden) => Self::Hidden,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Addressing {
    Plain,
    Raw,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SpecialWrites {
    Disabled,
    Enabled,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SpecialScope {
    OneModule,
    Everything,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OwnWrites {
    Visible,
    Hidden,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CommitProtection {
    Enabled,
    Disabled,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UnreadableKeys {
    Rejected,
    Bypassed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConflictReports {
    Omitted,
    Kept,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WriteTracking {
    Conflicting,
    NextWriteExempt,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Adjustment {
    Raise,
    Lower,
}

impl Adjustment {
    pub fn apply(self, level: i32) -> i32 {
        match self {
            Self::Raise => level.saturating_add(1),
            Self::Lower => level.saturating_sub(1),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Lifetime {
    Attempt,
    Transaction,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Setting {
    Timeout(Option<Duration>),
    RetryLimit(RetryLimit),
    MaxRetryDelay(Duration),
    SizeLimit(SizeLimit),
    SnapshotVisibility(Adjustment),
    OwnWritesHidden,
    SystemKeys(SystemKeys),
    RawAccess,
    ProvisionalProxies,
    SpecialWritesEnabled,
    SpecialScopeRelaxed,
    NextWriteExempt,
    CommitProtectionDisabled,
    UnreadableKeysBypassed,
    ConflictReportsKept,
    AddressesWithPort,
    Tag(Bytes),
    LogIdentifier(Bytes),
    LogTransaction,
    AuthorizationToken,
    WithoutEffect,
}

impl Setting {
    pub fn lifetime(&self) -> Lifetime {
        match self {
            Self::Timeout(_)
            | Self::RetryLimit(_)
            | Self::MaxRetryDelay(_)
            | Self::AuthorizationToken => Lifetime::Transaction,
            _ => Lifetime::Attempt,
        }
    }

    pub fn supersede(self, settings: &mut Vec<Self>) {
        settings.retain(|existing| discriminant(existing) != discriminant(&self));
        settings.push(self);
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Options {
    pub timeout: Option<Duration>,
    pub retry_limit: RetryLimit,
    pub max_retry_delay: Duration,
    pub size_limit: SizeLimit,
    pub system_keys: SystemKeys,
    pub addressing: Addressing,
    pub reads: OwnWrites,
    pub snapshot_visibility: i32,
    pub special_writes: SpecialWrites,
    pub special_scope: SpecialScope,
    pub tracking: WriteTracking,
    pub commit_protection: CommitProtection,
    pub unreadable: UnreadableKeys,
    pub conflict_reports: ConflictReports,
    pub address_format: AddressFormat,
}

impl Options {
    pub fn new(snapshot_visibility: i32, address_format: AddressFormat) -> Self {
        Self {
            timeout: None,
            retry_limit: RetryLimit::Unlimited,
            max_retry_delay: Duration::from_secs(1),
            size_limit: SizeLimit(MAX_TRANSACTION_SIZE),
            system_keys: SystemKeys::Hidden,
            addressing: Addressing::Plain,
            reads: OwnWrites::Visible,
            snapshot_visibility,
            special_writes: SpecialWrites::Disabled,
            special_scope: SpecialScope::OneModule,
            tracking: WriteTracking::Conflicting,
            commit_protection: CommitProtection::Enabled,
            unreadable: UnreadableKeys::Rejected,
            conflict_reports: ConflictReports::Omitted,
            address_format,
        }
    }

    pub fn with(self, setting: &Setting) -> Self {
        match *setting {
            Setting::Timeout(timeout) => Self { timeout, ..self },
            Setting::RetryLimit(retry_limit) => Self {
                retry_limit,
                ..self
            },
            Setting::MaxRetryDelay(max_retry_delay) => Self {
                max_retry_delay,
                ..self
            },
            Setting::SizeLimit(size_limit) => Self { size_limit, ..self },
            Setting::SnapshotVisibility(adjustment) => Self {
                snapshot_visibility: adjustment.apply(self.snapshot_visibility),
                ..self
            },
            Setting::OwnWritesHidden => Self {
                reads: OwnWrites::Hidden,
                ..self
            },
            Setting::SystemKeys(granted) => Self {
                system_keys: self.system_keys.widest(granted),
                addressing: Addressing::Raw,
                ..self
            },
            Setting::RawAccess => Self {
                addressing: Addressing::Raw,
                ..self
            },
            Setting::SpecialWritesEnabled => Self {
                special_writes: SpecialWrites::Enabled,
                ..self
            },
            Setting::SpecialScopeRelaxed => Self {
                special_scope: SpecialScope::Everything,
                ..self
            },
            Setting::NextWriteExempt => Self {
                tracking: WriteTracking::NextWriteExempt,
                ..self
            },
            Setting::CommitProtectionDisabled => Self {
                commit_protection: CommitProtection::Disabled,
                ..self
            },
            Setting::UnreadableKeysBypassed => Self {
                unreadable: UnreadableKeys::Bypassed,
                ..self
            },
            Setting::ConflictReportsKept => Self {
                conflict_reports: ConflictReports::Kept,
                ..self
            },
            Setting::AddressesWithPort => Self {
                address_format: AddressFormat::HostAndPort,
                ..self
            },
            Setting::ProvisionalProxies
            | Setting::Tag(_)
            | Setting::LogIdentifier(_)
            | Setting::LogTransaction
            | Setting::AuthorizationToken
            | Setting::WithoutEffect => self,
        }
    }

    pub fn visible_writes(&self, isolation: Isolation) -> OwnWrites {
        match (self.reads, isolation, self.snapshot_visibility) {
            (OwnWrites::Hidden, _, _) | (_, Isolation::Snapshot, ..=0) => OwnWrites::Hidden,
            _ => OwnWrites::Visible,
        }
    }

    pub fn read_ceiling(&self) -> &'static [u8] {
        match self.system_keys {
            SystemKeys::Hidden => b"\xff",
            SystemKeys::Readable | SystemKeys::Writable => b"\xff\xff",
        }
    }

    pub fn write_ceiling(&self) -> &'static [u8] {
        match self.system_keys {
            SystemKeys::Hidden | SystemKeys::Readable => b"\xff",
            SystemKeys::Writable => b"\xff\xff",
        }
    }

    pub fn may_read(&self, key: &[u8]) -> Result<(), ErrorCode> {
        match key {
            METADATA_VERSION => Ok(()),
            _ => below(key, self.read_ceiling()),
        }
    }

    pub fn may_watch(&self, key: &[u8], bounds: ConflictBounds) -> Result<(), ErrorCode> {
        match bounds {
            ConflictBounds::Checked => self.may_read(key),
            ConflictBounds::Unchecked => below(key, b"\xff\xff"),
        }
    }

    pub fn may_read_up_to(&self, key: &[u8]) -> Result<(), ErrorCode> {
        at_most(key, self.read_ceiling())
    }

    pub fn may_write(&self, key: &[u8]) -> Result<(), ErrorCode> {
        below(key, self.write_ceiling())
    }

    pub fn may_write_up_to(&self, key: &[u8]) -> Result<(), ErrorCode> {
        at_most(key, self.write_ceiling())
    }
}

fn below(key: &[u8], ceiling: &[u8]) -> Result<(), ErrorCode> {
    (key < ceiling)
        .then_some(())
        .ok_or(ErrorCode::KEY_OUTSIDE_LEGAL_RANGE)
}

fn at_most(key: &[u8], ceiling: &[u8]) -> Result<(), ErrorCode> {
    (key <= ceiling)
        .then_some(())
        .ok_or(ErrorCode::KEY_OUTSIDE_LEGAL_RANGE)
}
