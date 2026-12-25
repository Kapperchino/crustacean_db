#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ApiVersion(pub i32);

impl ApiVersion {
    pub const LATEST: Self = Self(730);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AfterCommit {
    Restart,
    Refuse,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AfterFailedRetry {
    Restart,
    Cancel,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReadPointAfterCommit {
    Renewed,
    Kept,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CancelledReadVersion {
    Served,
    Refused,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConflictBounds {
    Unchecked,
    Checked,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SizeAccounting {
    Mutations,
    MutationsAndConflicts,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SpecialKeySupport {
    Classic,
    Readable,
    Writable,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AddressFormat {
    Host,
    HostAndPort,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Dialect {
    pub after_commit: AfterCommit,
    pub after_failed_retry: AfterFailedRetry,
    pub read_point_after_commit: ReadPointAfterCommit,
    pub cancelled_read_version: CancelledReadVersion,
    pub conflict_bounds: ConflictBounds,
    pub size_accounting: SizeAccounting,
    pub special_keys: SpecialKeySupport,
    pub address_format: AddressFormat,
    pub snapshot_visibility: i32,
}

impl From<ApiVersion> for Dialect {
    fn from(ApiVersion(version): ApiVersion) -> Self {
        Self {
            after_commit: match version {
                ..410 => AfterCommit::Restart,
                _ => AfterCommit::Refuse,
            },
            after_failed_retry: match version {
                ..610 => AfterFailedRetry::Restart,
                _ => AfterFailedRetry::Cancel,
            },
            read_point_after_commit: match version {
                ..700 => ReadPointAfterCommit::Renewed,
                _ => ReadPointAfterCommit::Kept,
            },
            cancelled_read_version: match version {
                ..101 => CancelledReadVersion::Served,
                _ => CancelledReadVersion::Refused,
            },
            conflict_bounds: match version {
                ..300 => ConflictBounds::Unchecked,
                _ => ConflictBounds::Checked,
            },
            size_accounting: match version {
                ..300 => SizeAccounting::Mutations,
                _ => SizeAccounting::MutationsAndConflicts,
            },
            special_keys: match version {
                ..630 => SpecialKeySupport::Classic,
                630..700 => SpecialKeySupport::Readable,
                _ => SpecialKeySupport::Writable,
            },
            address_format: match version {
                ..630 => AddressFormat::Host,
                _ => AddressFormat::HostAndPort,
            },
            snapshot_visibility: match version {
                ..300 => 0,
                _ => 1,
            },
        }
    }
}
