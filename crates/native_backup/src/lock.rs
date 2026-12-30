use std::{fs::File, io::Read};

use crustacean_cipher::{digest::Secret, file::FileCipher};
use crustacean_core::error::ErrorCode;
use crustacean_reactor::offload::Offload;
use crustacean_runtime::{
    event::{Event, Reporter, Severity},
    eventual::Eventual,
    fault::Fault,
    host::Host,
    priority::Priority,
};

use crate::shelf::file_fault;

const INVALID: Fault = Fault::genuine(ErrorCode(2383));
const UNOPENED: &std::ffi::CStr = c"FailedToOpenEncryptionKeyFile";

fn warning(kind: &'static std::ffi::CStr) -> Event {
    Event::new(Severity::Alarm, kind).by(Reporter::Nobody)
}

async fn secret(host: impl Host, hands: Offload, path: String) -> Result<Secret, Fault> {
    let wanted = path.clone();
    let read = move || {
        let file = File::open(wanted).map_err(file_fault)?;
        let mut text = Vec::new();
        let limit = size_of::<Secret>() as u64;
        file.take(limit)
            .read_to_end(&mut text)
            .map_err(file_fault)?;
        Ok(text)
    };
    let done = hands.run(Priority::DISK_IO_COMPLETE, read).await;
    let text = done.and_then(|text| text).inspect_err(|fault| {
        let event = warning(UNOPENED).because(*fault);
        host.report(event.detail(c"FileName", path.clone()));
    })?;
    Secret::try_from(text.as_slice()).map_err(|_| {
        let event = warning(c"InvalidEncryptionKeyFileSize");
        let event = event.detail(c"ExpectedSize", size_of::<Secret>());
        host.report(event.detail(c"ActualSize", text.len()));
        INVALID
    })
}

#[derive(Clone)]
pub enum Lock {
    Open,
    Keyed(Eventual<Secret>),
}

impl Lock {
    pub fn keyed(host: &(impl Host + Clone), hands: &Offload, path: &str) -> Self {
        let secret = secret(host.clone(), hands.clone(), path.to_owned());
        Self::Keyed(Eventual::launch(secret))
    }

    pub async fn ready(self) -> Result<(), Fault> {
        match self {
            Self::Open => Ok(()),
            Self::Keyed(secret) => secret.await.map(drop),
        }
    }

    pub async fn cover(self, path: String) -> Result<Cover, Fault> {
        match self {
            Self::Open => Ok(Cover::Plain),
            Self::Keyed(secret) => {
                let cipher = FileCipher::new(secret.await?, &path);
                Ok(Cover::Sealed(Box::new(cipher)))
            }
        }
    }
}

#[derive(Clone)]
pub enum Cover {
    Plain,
    Sealed(Box<FileCipher>),
}

impl Cover {
    pub fn turned(&self, offset: i64, text: bytes::Bytes) -> bytes::Bytes {
        match self {
            Self::Plain => text,
            Self::Sealed(cipher) => {
                let mut text = Vec::from(text);
                cipher.apply(offset as u64, &mut text);
                text.into()
            }
        }
    }
}
