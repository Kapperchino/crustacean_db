use std::collections::BTreeMap;

use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    event::{Event, Repetition, Severity},
    fault::Fault,
    host::{Host, Setting},
};
use crustacean_web::{
    blob::address::{Address, FORMAT, Located, Reading},
    faults::INVALID_ADDRESS,
};

use crate::trace::unsigned;

const FOLDER: &str = "file://";
const STORE: &str = "blobstore://";
const DEFAULT_BUCKET: &str = "FDB_BACKUPS_V2";
const IO: Fault = Fault::genuine(ErrorCode(1510));
const LISTING: &str = "Invalid backup container URL prefix.  See help.";
const OPENING: &str = "Invalid container specification.  See help.";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum RelativePaths {
    Refused,
    Allowed,
}

pub trait Threshold {
    type Host: Host;

    fn host(&self) -> &Self::Host;
    fn relative_paths(&self) -> RelativePaths;
    fn absolute(&self, path: &str) -> Result<String, Fault>;
    fn folders(&self, path: &str) -> Vec<String>;
    fn agent_proxy(&self) -> Option<String>;
    fn reading<'a>(&self, proxy: Option<&'a str>) -> Reading<'a>;
    fn refusal(&self) -> String;
    fn refuse(&self, explanation: &str);
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Shelfmark {
    pub address: Address,
    pub bucket: String,
    pub name: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Place {
    Folder(String),
    Store(Box<Shelfmark>),
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Purpose {
    Opening,
    Listing,
}

pub fn read_address(host: &impl Host, url: &str, reading: Reading<'_>) -> Result<Located, String> {
    Address::parse(url, reading).inspect_err(|explanation| {
        host.report(
            unsigned(Severity::Alarm, c"S3BlobStoreEndpointBadURL")
                .repeated(Repetition::OncePerMinute)
                .detail(c"Description", explanation.clone())
                .detail(c"Format", FORMAT)
                .detail(c"URL", url.to_owned()),
        );
    })
}

pub fn joined(folder: &str, name: &str) -> String {
    let is_slash = |letter| letter == '/' || letter == '\\';
    let (folder, name) = (
        folder.trim_end_matches(is_slash),
        name.trim_start_matches(is_slash),
    );
    format!("{folder}/{name}")
}

fn doubted(url: &str, description: &'static str) -> Event {
    unsigned(Severity::Warning, c"BackupContainerLocalDirectory")
        .detail(c"Description", description)
        .detail(c"URL", url.to_owned())
}

fn folder_of(
    threshold: &impl Threshold,
    url: &str,
    path: &str,
    purpose: Purpose,
) -> Result<String, Fault> {
    let path = path.trim_end_matches(['/', '\\']);
    let absolute = threshold.absolute(path)?;
    let is_settled = threshold.host().setting() == Setting::Simulated || path == absolute;
    match (is_settled, threshold.relative_paths()) {
        (true, _) => Ok(path.to_owned()),
        (false, RelativePaths::Allowed) => Ok(absolute),
        (false, RelativePaths::Refused) => {
            let description = "Backup path must be absolute (e.g. file:///some/path)";
            threshold.host().report(
                doubted(url, description)
                    .detail(c"Path", path.to_owned())
                    .detail(c"AbsolutePath", absolute.clone()),
            );
            match purpose {
                Purpose::Listing => Err(IO),
                Purpose::Opening => {
                    threshold.refuse(&format!(
                        "Backup path '{path}' must be the absolute path '{absolute}'"
                    ));
                    Err(INVALID_ADDRESS)
                }
            }
        }
    }
}

fn bucket_of(
    threshold: &impl Threshold,
    parameters: &BTreeMap<String, String>,
) -> Result<String, Fault> {
    let unknown = parameters.iter().find(|(name, _)| *name != "bucket");
    match unknown {
        Some((name, value)) => {
            threshold.host().report(
                unsigned(
                    Severity::Warning,
                    c"BackupContainerS3BlobStoreInvalidParameter",
                )
                .detail(c"Name", name.clone())
                .detail(c"Value", value.clone()),
            );
            threshold.refuse(&format!("Unknown URL parameter: '{name}'"));
            Err(INVALID_ADDRESS)
        }
        None => Ok(parameters
            .get("bucket")
            .map_or(DEFAULT_BUCKET, String::as_str)
            .to_owned()),
    }
}

fn is_name(resource: &str) -> bool {
    let is_known = |letter: u8| letter.is_ascii_alphanumeric() || b"_-./".contains(&letter);
    !resource.is_empty() && resource.bytes().all(is_known)
}

fn store_of(
    threshold: &impl Threshold,
    url: &str,
    proxy: Option<&str>,
    purpose: Purpose,
) -> Result<Shelfmark, Fault> {
    let agent_proxy = match purpose {
        Purpose::Opening => threshold.agent_proxy(),
        Purpose::Listing => None,
    };
    let reading = threshold.reading(proxy.or(agent_proxy.as_deref()));
    let located = read_address(threshold.host(), url, reading).map_err(|explanation| {
        threshold.refuse(&explanation);
        INVALID_ADDRESS
    })?;
    let is_fitting = match purpose {
        Purpose::Opening => is_name(&located.resource),
        Purpose::Listing => located.resource.is_empty(),
    };
    if !is_fitting && purpose == Purpose::Listing {
        let description = "Invalid backup container base URL, resource aka path should be blank.";
        threshold.host().report(
            unsigned(Severity::Warning, c"BackupContainer")
                .detail(c"Description", description)
                .detail(c"URL", url.to_owned()),
        );
    }
    is_fitting.then_some(()).ok_or(INVALID_ADDRESS)?;
    Ok(Shelfmark {
        bucket: bucket_of(threshold, &located.parameters)?,
        address: located.address,
        name: located.resource,
    })
}

fn place_of(
    threshold: &impl Threshold,
    url: &str,
    proxy: Option<&str>,
    purpose: Purpose,
) -> Result<Place, Fault> {
    match (url.strip_prefix(FOLDER), url.starts_with(STORE)) {
        (Some(path), _) => folder_of(threshold, url, path, purpose).map(Place::Folder),
        (None, true) => {
            let shelfmark = store_of(threshold, url, proxy, purpose)?;
            Ok(Place::Store(Box::new(shelfmark)))
        }
        (None, false) => {
            threshold.refuse("invalid URL prefix");
            Err(INVALID_ADDRESS)
        }
    }
}

fn lament(threshold: &impl Threshold, url: &str, description: &'static str, fault: Fault) {
    let event = unsigned(Severity::Warning, c"BackupContainer")
        .because(fault)
        .detail(c"Description", description)
        .detail(c"URL", url.to_owned());
    if fault != Fault::CANCELLED {
        threshold.host().report(match fault == INVALID_ADDRESS {
            true => event.detail(c"LastOpenError", threshold.refusal()),
            false => event,
        });
    }
}

pub fn locate(threshold: &impl Threshold, url: &str, proxy: Option<&str>) -> Result<Place, Fault> {
    place_of(threshold, url, proxy, Purpose::Opening)
        .inspect_err(|fault| lament(threshold, url, OPENING, *fault))
}

pub async fn list_places<T: Threshold>(
    threshold: &T,
    url: &str,
    proxy: Option<&str>,
    list_store: impl AsyncFnOnce(Shelfmark) -> Result<Vec<String>, Fault>,
) -> Result<Vec<String>, Fault> {
    let listed = match place_of(threshold, url, proxy, Purpose::Listing) {
        Err(fault) => Err(fault),
        Ok(Place::Store(shelfmark)) => list_store(*shelfmark).await,
        Ok(Place::Folder(path)) => Ok(threshold
            .folders(&path)
            .iter()
            .filter(|folder| *folder != "." && *folder != "..")
            .map(|folder| format!("{FOLDER}{}", joined(&path, folder)))
            .collect()),
    };
    listed.inspect_err(|fault| lament(threshold, url, LISTING, *fault))
}
