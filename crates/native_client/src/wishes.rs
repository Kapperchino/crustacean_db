use std::ops::RangeInclusive;

use crustacean_core::error::ErrorCode;

const LONGEST_NAME_OF_A_LOG: usize = 100;
const SERIALIZED_SPAN: usize = 33;
const SMALLEST_SIZE_LIMIT: i64 = 32;
const LARGEST_NUMBER: i64 = i32::MAX as i64;
const SHORTEST_IDEMPOTENCY_ID: usize = 16;
const LONGEST_IDEMPOTENCY_ID: usize = 255;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Wish {
    Unchecked(Right),
    WithoutValue(Right),
    WithValue(Right),
    InitializeDatabase,
    AccessRawKeys,
    NameLog,
    Log,
    LimitLoggedFields,
    LimitRetryDelay,
    LimitSize,
    IdentifyCommit,
    IdentifyCommitAutomatically,
    ReadWhenLocked,
    UseProvisionalProxies,
    AdoptSpanParent,
    UseVersionCache,
    Authorize,
}

impl From<i32> for Wish {
    fn from(option: i32) -> Self {
        match option {
            10 => Self::WithoutValue(Right::RiskCausalWrites),
            20 => Self::WithoutValue(Right::RiskCausalReads),
            23 => Self::WithoutValue(Right::IncludePort),
            40 => Self::WithoutValue(Right::CommitOnFirstProxy),
            50 => Self::WithoutValue(Right::CheckWrites),
            200 => Self::WithoutValue(Right::ActImmediately),
            201 => Self::WithoutValue(Right::ActInBatch),
            300 => Self::InitializeDatabase,
            301..=303 => Self::AccessRawKeys,
            304 => Self::Unchecked(Right::BypassStorageQuota),
            400 => Self::WithoutValue(Right::DumpMutations),
            402 => Self::Unchecked(Right::NameAndStartLog),
            403 => Self::NameLog,
            404 => Self::Log,
            405 => Self::LimitLoggedFields,
            406 => Self::WithoutValue(Right::TraceRequests),
            502 => Self::LimitRetryDelay,
            503 => Self::LimitSize,
            504 => Self::IdentifyCommit,
            505 => Self::IdentifyCommitAutomatically,
            507 => Self::Unchecked(Right::CacheReads),
            508 => Self::Unchecked(Right::LeaveReadsUncached),
            509 => Self::Unchecked(Right::ReadNormally),
            510 => Self::Unchecked(Right::ReadPatiently),
            511 => Self::Unchecked(Right::ReadUrgently),
            700 => Self::WithoutValue(Right::WriteWhenLocked),
            702 => Self::ReadWhenLocked,
            710 => Self::WithoutValue(Right::GoFirstInBatch),
            711 => Self::UseProvisionalProxies,
            712 => Self::WithoutValue(Right::ReportConflictingKeys),
            800 => Self::WithValue(Right::Tag),
            801 => Self::WithValue(Right::TagWithThrottling),
            900 => Self::AdoptSpanParent,
            1000 => Self::WithoutValue(Right::EstimateClearsExpensively),
            1101 => Self::UseVersionCache,
            1102 => Self::WithoutValue(Right::SkipVersionCache),
            2000 => Self::Authorize,
            _ => Self::Unchecked(Right::Nothing),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Question {
    HasReadVersion,
    HasTenant,
    HasResolvedTenant,
    HasLog,
    HasNamedLog,
    HasLogOfOtherName,
    IsLockAware,
    LacksSharedVersions,
    HasFailed,
    HasIdempotencyId,
}

pub trait Standing {
    fn holds(&self, question: Question) -> bool;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Right {
    Nothing,
    StartAtZero,
    RiskCausalReads,
    RiskCausalWrites,
    IncludePort,
    CommitOnFirstProxy,
    CheckWrites,
    CacheReads,
    LeaveReadsUncached,
    ReadNormally,
    ReadPatiently,
    ReadUrgently,
    ActImmediately,
    ActInBatch,
    AccessRawKeys,
    BypassStorageQuota,
    DumpMutations,
    NameAndStartLog,
    OpenLog,
    NameLog,
    KeepLog,
    StartLog,
    LimitLoggedFields,
    TraceRequests,
    LimitRetryDelay,
    LimitSize,
    IdentifyCommit,
    GenerateIdentity,
    KeepIdentity,
    WriteWhenLocked,
    ReadWhenLocked,
    KeepLock,
    GoFirstInBatch,
    UseProvisionalProxies,
    ReportConflictingKeys,
    Tag,
    TagWithThrottling,
    AdoptSpanParent,
    EstimateClearsExpensively,
    UseVersionCache,
    SkipVersionCache,
    AdoptToken,
    DropToken,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct Grant {
    pub right: Right,
    pub amount: i64,
}

impl From<Right> for Grant {
    fn from(right: Right) -> Self {
        Self { right, amount: 0 }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Refusal {
    BadValue,
    ReadVersionKnown,
    LogNamedOtherwise,
    LogUnnamed,
    ProvisionalForTenant,
    RawForTenant,
    NoSharedVersions,
    BadIdempotencyId,
}

impl From<Refusal> for ErrorCode {
    fn from(refusal: Refusal) -> Self {
        match refusal {
            Refusal::BadValue => Self::INVALID_OPTION_VALUE,
            Refusal::ReadVersionKnown => Self::READ_VERSION_ALREADY_SET,
            Refusal::LogNamedOtherwise | Refusal::LogUnnamed => Self::CLIENT_INVALID_OPERATION,
            Refusal::ProvisionalForTenant
            | Refusal::RawForTenant
            | Refusal::NoSharedVersions
            | Refusal::BadIdempotencyId => Self::INVALID_OPTION,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Parameter<'a>(pub Option<&'a [u8]>);

impl<'a> Parameter<'a> {
    pub fn absent(self) -> Result<(), Refusal> {
        self.0
            .is_none_or(<[u8]>::is_empty)
            .then_some(())
            .ok_or(Refusal::BadValue)
    }

    pub fn filled(self) -> Result<(), Refusal> {
        self.0
            .is_some_and(|value| !value.is_empty())
            .then_some(())
            .ok_or(Refusal::BadValue)
    }

    pub fn present(self) -> Result<&'a [u8], Refusal> {
        self.0.ok_or(Refusal::BadValue)
    }

    pub fn number(self, range: RangeInclusive<i64>) -> Result<i64, Refusal> {
        self.0
            .and_then(|value| value.try_into().ok())
            .map(i64::from_le_bytes)
            .filter(|number| range.contains(number))
            .ok_or(Refusal::BadValue)
    }
}

fn name_of_log(standing: &impl Standing) -> Result<Right, Refusal> {
    let has_log = standing.holds(Question::HasLog);
    match (has_log, standing.holds(Question::HasNamedLog)) {
        (false, _) => Ok(Right::OpenLog),
        (true, false) => Ok(Right::NameLog),
        (true, true) => match standing.holds(Question::HasLogOfOtherName) {
            true => Err(Refusal::LogNamedOtherwise),
            false => Ok(Right::KeepLog),
        },
    }
}

impl Wish {
    pub fn granted(
        self,
        parameter: Parameter<'_>,
        standing: &impl Standing,
        largest_size: i64,
    ) -> Result<Grant, Refusal> {
        let limited = |right, range| {
            parameter
                .number(range)
                .map(|amount| Grant { right, amount })
        };
        match self {
            Self::LimitRetryDelay => limited(Right::LimitRetryDelay, 0..=LARGEST_NUMBER),
            Self::LimitSize => limited(Right::LimitSize, SMALLEST_SIZE_LIMIT..=largest_size),
            Self::LimitLoggedFields => limited(Right::LimitLoggedFields, -1..=LARGEST_NUMBER)
                .and_then(|grant| {
                    (grant.amount != 0)
                        .then_some(())
                        .ok_or(Refusal::BadValue)
                        .map(|()| grant)
                }),
            Self::Unchecked(right) => Ok(right.into()),
            Self::WithoutValue(right) => parameter.absent().map(|()| right.into()),
            Self::WithValue(right) => parameter.present().map(|_| right.into()),
            Self::InitializeDatabase => {
                parameter.absent()?;
                let is_fresh = !standing.holds(Question::HasReadVersion);
                is_fresh
                    .then_some(())
                    .ok_or(Refusal::ReadVersionKnown)
                    .map(|()| Right::StartAtZero.into())
            }
            Self::AccessRawKeys => {
                parameter.absent()?;
                let is_free = !standing.holds(Question::HasTenant);
                is_free
                    .then_some(())
                    .ok_or(Refusal::RawForTenant)
                    .map(|()| Right::AccessRawKeys.into())
            }
            Self::NameLog => {
                let name = parameter.present()?;
                let is_name = (1..=LONGEST_NAME_OF_A_LOG).contains(&name.len());
                is_name.then_some(()).ok_or(Refusal::BadValue)?;
                name_of_log(standing).map(Grant::from)
            }
            Self::Log => {
                parameter.absent()?;
                let is_named = standing.holds(Question::HasNamedLog);
                is_named
                    .then_some(())
                    .ok_or(Refusal::LogUnnamed)
                    .map(|()| Right::StartLog.into())
            }
            Self::IdentifyCommit => {
                let len = parameter.present()?.len();
                let is_id = (SHORTEST_IDEMPOTENCY_ID..=LONGEST_IDEMPOTENCY_ID).contains(&len);
                is_id
                    .then_some(())
                    .ok_or(Refusal::BadIdempotencyId)
                    .map(|()| Right::IdentifyCommit.into())
            }
            Self::IdentifyCommitAutomatically => {
                parameter.absent()?;
                Ok(Grant::from(
                    match standing.holds(Question::HasIdempotencyId) {
                        true => Right::KeepIdentity,
                        false => Right::GenerateIdentity,
                    },
                ))
            }
            Self::ReadWhenLocked => {
                parameter.absent()?;
                Ok(Grant::from(match standing.holds(Question::IsLockAware) {
                    true => Right::KeepLock,
                    false => Right::ReadWhenLocked,
                }))
            }
            Self::UseProvisionalProxies => {
                parameter.absent()?;
                let is_free = !standing.holds(Question::HasResolvedTenant);
                is_free
                    .then_some(())
                    .ok_or(Refusal::ProvisionalForTenant)
                    .map(|()| Right::UseProvisionalProxies.into())
            }
            Self::AdoptSpanParent => {
                let is_span = parameter.present()?.len() == SERIALIZED_SPAN;
                is_span
                    .then_some(())
                    .ok_or(Refusal::BadValue)
                    .map(|()| Right::AdoptSpanParent.into())
            }
            Self::UseVersionCache => {
                parameter.absent()?;
                let is_shared = !standing.holds(Question::LacksSharedVersions);
                is_shared.then_some(()).ok_or(Refusal::NoSharedVersions)?;
                Ok(Grant::from(match standing.holds(Question::HasFailed) {
                    true => Right::Nothing,
                    false => Right::UseVersionCache,
                }))
            }
            Self::Authorize => Ok(Grant::from(match parameter.0 {
                Some(_) => Right::AdoptToken,
                None => Right::DropToken,
            })),
        }
    }
}
