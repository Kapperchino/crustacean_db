use crustacean_core::error::ErrorCode;
use crustacean_runtime::{event::Severity, fault::Fault, host::Host, host::Operation};

use crate::{
    container::shelf::Contents,
    trace::{blame, unsigned},
};

const INVALID: Fault = Fault::genuine(ErrorCode(2383));

pub trait Safe: 'static {
    type Host: Host;
    type File: Contents;

    fn host(&self) -> &Self::Host;
    fn open(&self, path: &str) -> Operation<Self::File>;
    fn key_bytes(&self) -> usize;
    fn keep(&self, key: &[u8]);
}

pub async fn read_key<S: Safe>(safe: S, path: String) -> Result<(), Fault> {
    let expected = safe.key_bytes();
    let file = safe.open(&path).await.inspect_err(|fault| {
        let event = unsigned(Severity::Alarm, c"FailedToOpenEncryptionKeyFile");
        blame(safe.host(), event.detail(c"FileName", path), *fault);
    })?;
    let key = file.read(0, expected as i64).await?;
    safe.keep(&key);
    match key.len() == expected {
        true => Ok(()),
        false => {
            safe.host().report(
                unsigned(Severity::Alarm, c"InvalidEncryptionKeyFileSize")
                    .detail(c"ExpectedSize", expected)
                    .detail(c"ActualSize", key.len()),
            );
            Err(INVALID)
        }
    }
}
