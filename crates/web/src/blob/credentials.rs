use bytes::Bytes;
use crustacean_encryption::json::{Json, Kind, Spelling};
use crustacean_runtime::{
    actor::Actor,
    event::{Event, Repetition, Severity},
    fault::Fault,
    host::{Host, Operation},
    witness::witnessed,
};

use crate::{
    blob::address::Credentials,
    faults::{CREDENTIALS_MISSING, CREDENTIALS_UNREADABLE},
};

pub trait Files: Clone + 'static {
    type Host: Host;

    fn host(&self) -> &Self::Host;
    fn paths(&self) -> Vec<String>;
    fn read(&self, path: &str) -> Operation<Bytes>;
}

fn doubted(kind: &'static std::ffi::CStr) -> Event {
    Event::new(Severity::Warning, kind)
        .unnamed()
        .repeated(Repetition::OncePerMinute)
}

async fn read_accounts<F: Files>(files: F, path: String) -> Result<Option<Json>, Fault> {
    let host = files.host();
    let complain = |fault: Fault| {
        if fault != Fault::CANCELLED {
            let event = doubted(c"BlobCredentialFileError").because(fault);
            host.report(event.detail(c"File", path.clone()));
        }
    };
    let contents = witnessed(complain, files.read(&path)).await;
    let document = contents
        .ok()
        .map(|contents| Json::read(&contents, Spelling::Bytes).unwrap_or(Json::Null));
    let accounts = document
        .as_ref()
        .filter(|document| document.kind() == Kind::Object);
    if document.is_some() && accounts.is_none() {
        host.report(doubted(c"BlobCredentialFileNotJSONObject").detail(c"File", path));
    }
    Ok(accounts.cloned())
}

fn told(account: &Json, name: &str) -> Option<String> {
    let text = account.member(name)?.as_text()?;
    Some(String::from_utf8_lossy(text).into_owned())
}

fn completed(given: &Credentials, account: &Json) -> Option<Credentials> {
    let or_told = |given: &str, name| match given {
        "" => told(account, name),
        given => Some(given.to_owned()),
    };
    Some(Credentials {
        key: or_told(&given.key, "api_key")?,
        secret: or_told(&given.secret, "secret")?,
        token: told(account, "token").unwrap_or_else(|| given.token.clone()),
    })
}

pub async fn look_up<F: Files>(
    files: &F,
    given: &Credentials,
    host: &str,
) -> Result<Credentials, Fault> {
    let readings: Vec<Actor<Option<Json>>> = files
        .paths()
        .into_iter()
        .map(|path| Actor::launch(read_accounts(files.clone(), path)))
        .collect();
    let mut documents = Vec::new();
    for reading in readings {
        documents.push(reading.await?);
    }
    let account = format!("{}@{host}", given.key);
    let found = documents.iter().flatten().find_map(|document| {
        let account = document.member("accounts")?.member(&account)?;
        (account.kind() == Kind::Object)
            .then(|| completed(given, account))
            .flatten()
    });
    found.ok_or(match documents.iter().any(Option::is_none) {
        true => CREDENTIALS_UNREADABLE,
        false => CREDENTIALS_MISSING,
    })
}
