use bytes::Bytes;
use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_runtime::{event::Severity, fault::Fault, host::Host};

use crate::{
    container::shelf::{Shelf, complain, read_whole},
    trace::unsigned,
};

const INVALID: ErrorCode = ErrorCode(2315);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Property(&'static str);

impl Property {
    pub const LOG_BEGIN: Self = Self("properties/log_begin_version");
    pub const LOG_END: Self = Self("properties/log_end_version");
    pub const EXPIRED_END: Self = Self("properties/expired_end_version");
    pub const UNRELIABLE_END: Self = Self("properties/unreliable_end_version");
    pub const LOG_KIND: Self = Self("properties/mutation_log_type");

    pub async fn read<S: Shelf>(self, shelf: &S) -> Result<Option<Version>, Fault> {
        let Self(path) = self;
        match self.stored(shelf).await {
            Ok(version) => Ok(Some(version)),
            Err(fault) if fault.code == ErrorCode::FILE_NOT_FOUND => Ok(None),
            Err(fault) => {
                complain(shelf, fault, c"BackupContainerReadPropertyFailed", path);
                Err(fault)
            }
        }
    }

    async fn stored<S: Shelf>(self, shelf: &S) -> Result<Version, Fault> {
        let Self(path) = self;
        let contents = read_whole(shelf, path).await?;
        let text = std::str::from_utf8(&contents).ok();
        let version = text.and_then(|text| text.parse().ok());
        version.map(Version).ok_or_else(|| {
            shelf.host().report(
                unsigned(Severity::Warning, c"BackupContainerInvalidProperty")
                    .detail(c"URL", shelf.url())
                    .detail(c"Path", path),
            );
            Fault::genuine(INVALID)
        })
    }

    pub async fn write<S: Shelf>(self, shelf: &S, version: Version) -> Result<(), Fault> {
        let Self(path) = self;
        let written = shelf.store(path, Bytes::from(version.0.to_string())).await;
        written.inspect_err(|fault| {
            complain(shelf, *fault, c"BackupContainerWritePropertyFailed", path);
        })
    }
}
