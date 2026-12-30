use std::{fs, path::PathBuf, rc::Rc};

use bytes::Bytes;
use crustacean_cipher::digest::check_value;
use crustacean_core::error::ErrorCode;
use crustacean_encryption::{
    inquiry::{KmsRequest, UniqueId},
    key::CheckValue,
    rest::{
        connector::{Outside, Policy, Presence, TextFile, Verbosity},
        reading::Response,
    },
};
use crustacean_native_web::network::{NativeWeb, WIRE_KNOBS};
use crustacean_reactor::offload::Offload;
use crustacean_runtime::{fault::Fault, host::Operation, priority::Priority};
use crustacean_web::{
    message::Headers,
    rest::client::{Posting, RestClient},
};
use crustacean_wire::uid::Uid;
use futures::{FutureExt, TryFutureExt, future::ready};

use crate::{
    key_proxy::{errands::Errands, settings::KeySettings},
    voice::Voice,
};

const JSON: &str = "application/json";

pub struct KeyFile {
    path: PathBuf,
    clerk: Offload,
}

fn file_fault(error: &std::io::Error) -> Fault {
    match error.kind() {
        std::io::ErrorKind::NotFound => Fault::MISSING,
        _ => Fault::IO,
    }
}

impl KeyFile {
    fn run<T: Clone + Send + 'static>(
        &self,
        work: impl FnOnce(PathBuf) -> std::io::Result<T> + Send + 'static,
    ) -> Operation<T> {
        let path = self.path.clone();
        let work = move || work(path).map_err(|error| file_fault(&error));
        let done = self.clerk.run(Priority::DISK_IO_COMPLETE, work);
        async move { done.await? }.boxed_local()
    }
}

impl TextFile for KeyFile {
    fn size(&self) -> Operation<i64> {
        self.run(|path| Ok(fs::metadata(path)?.len() as i64))
    }

    fn read(&self, bytes: i64) -> Operation<Vec<u8>> {
        self.run(move |path| {
            let mut contents = fs::read(path)?;
            contents.truncate(bytes as usize);
            Ok(contents)
        })
    }
}

pub struct RemoteKms {
    errands: Errands,
    clerk: Offload,
    policy: Policy,
    verbosity: Verbosity,
    client: Rc<RestClient<NativeWeb>>,
}

impl RemoteKms {
    pub fn open(voice: &Voice, errands: Errands, settings: &KeySettings) -> Result<Self, Fault> {
        let web = NativeWeb {
            host: voice.host.clone(),
            knobs: Rc::new(WIRE_KNOBS.clone()),
        };
        Ok(Self {
            clerk: voice.host.clerk()?,
            policy: settings.policy.clone(),
            verbosity: Verbosity::from(settings.rest.detail),
            client: Rc::new(RestClient::new(web, settings.rest)),
            errands,
        })
    }
}

fn place(path: &[u8]) -> PathBuf {
    String::from_utf8_lossy(path).into_owned().into()
}

impl Outside for RemoteKms {
    type File = KeyFile;

    fn next_request(&self) -> Operation<KmsRequest> {
        self.errands.next()
    }

    fn policy(&self) -> Policy {
        self.policy.clone()
    }

    fn verbosity(&self) -> Verbosity {
        self.verbosity
    }

    fn presence(&self, path: &[u8]) -> Presence {
        match place(path).is_file() {
            true => Presence::Present,
            false => Presence::Absent,
        }
    }

    fn open(&self, path: &[u8]) -> Operation<KeyFile> {
        let file = KeyFile {
            path: place(path),
            clerk: self.clerk.clone(),
        };
        let found = file.path.is_file().then_some(file);
        let missing = Fault::genuine(ErrorCode::FILE_NOT_FOUND);
        ready(found.ok_or(missing)).boxed_local()
    }

    fn post(&self, url: &[u8], body: &[u8]) -> Operation<Response> {
        let mut headers = Headers::default();
        headers.set("Content-type", JSON);
        headers.set("Accept", JSON);
        let posting = Posting {
            url: String::from_utf8_lossy(url).into_owned(),
            headers,
            body: Bytes::copy_from_slice(body),
        };
        let answered = self.client.clone().post(posting);
        answered
            .map_ok(|answer| Response {
                status: answer.status.into(),
                content: answer.content.to_vec(),
            })
            .boxed_local()
    }

    fn check_value(&self, secret: &[u8]) -> Result<CheckValue, Fault> {
        Ok(check_value(secret))
    }

    fn unique_id(&self) -> UniqueId {
        let id = Uid::random();
        UniqueId([id.first, id.second])
    }
}
