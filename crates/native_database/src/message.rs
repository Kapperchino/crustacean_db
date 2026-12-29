use crustacean_core::version::Version;
use crustacean_wire::{
    interface::common::{NO_TENANT, SpanContext, TenantInfo, VersionVector},
    uid::Uid,
};

pub const LATEST: Version = Version(-2);

pub const NO_SPAN: SpanContext = SpanContext {
    trace: Uid {
        first: 0,
        second: 0,
    },
    span: 0,
    flags: 0,
};

pub fn fresh_span() -> SpanContext {
    SpanContext {
        trace: Uid::random(),
        span: fresh_token(),
        flags: 0,
    }
}

pub fn fresh_token() -> u64 {
    Uid::random().first
}

pub const NOBODY: TenantInfo = TenantInfo {
    id: NO_TENANT,
    token: None,
};

pub const NO_COMMITS: VersionVector = VersionVector::at(Version::NONE);
