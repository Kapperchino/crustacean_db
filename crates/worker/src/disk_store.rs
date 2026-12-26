use crustacean_runtime::{
    event::{Event, Reporter, Severity},
    fault::Fault,
    host::Host,
};
use crustacean_wire::uid::Uid;

use crate::{
    engine::{Engine, Footprint},
    log_options::{LogLabel, LogOptions, RETIRED},
};

const STORAGE: &str = "storage-";
pub(crate) const TESTING_STORAGE: &str = "testingstorage-";
const VERSIONED_LOG: &str = "log2-";
const LOG_QUEUE: &str = "logqueue-";
const BLOB_WORKER: &str = "bw-";

pub trait Folder {
    fn files(&self, suffix: &str) -> Vec<String>;
    fn directories(&self) -> Vec<String>;
    fn holds(&self, name: &str) -> bool;
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Component {
    Storage,
    TestingStorage,
    Log(LogOptions),
    BlobWorker,
}

impl Component {
    pub fn prefix(self) -> String {
        match self {
            Self::Storage => STORAGE.to_owned(),
            Self::TestingStorage => TESTING_STORAGE.to_owned(),
            Self::BlobWorker => BLOB_WORKER.to_owned(),
            Self::Log(options) => format!("{VERSIONED_LOG}{}", options.prefix()),
        }
    }

    pub fn file(self, engine: Engine, id: Uid) -> String {
        format!("{}{id}{}", self.prefix(), engine.ending())
    }

    fn named<'a>(host: &impl Host, name: &'a str) -> Result<Option<Prefixed<'a>>, Fault> {
        let labelled = |event: Event| {
            event
                .by(Reporter::Nobody)
                .detail(c"Filename", name.to_owned())
        };
        let marked = |prefix: &'static str, component| {
            name.strip_prefix(prefix).map(|rest| Prefixed {
                component,
                rest,
                prefix: prefix.to_owned(),
            })
        };
        let retired = || {
            host.report(labelled(Event::error(c"DiskStoreRetired")));
            Err(RETIRED)
        };
        let malformed = || {
            let event = Event::new(Severity::Warning, c"DiskStoreMalformedFilename");
            host.report(labelled(event));
            Ok(None)
        };
        match LogNaming::of(name) {
            LogNaming::Other => Ok(marked(STORAGE, Self::Storage)
                .or_else(|| marked(TESTING_STORAGE, Self::TestingStorage))
                .or_else(|| marked(BLOB_WORKER, Self::BlobWorker))),
            LogNaming::Unversioned => {
                host.report(labelled(Event::info(c"DiskStoreUnversioned")));
                retired()
            }
            LogNaming::Versioned { label, rest } => {
                host.report(labelled(Event::info(c"DiskStoreVersioned")));
                match (LogLabel::from(label), rest) {
                    (LogLabel::Readable(options), Some(rest)) => {
                        host.report(labelled(Event::info(c"DiskStoreVersionedSuccess")));
                        Ok(Some(Prefixed {
                            component: Self::Log(options),
                            rest,
                            prefix: format!("{VERSIONED_LOG}{label}-"),
                        }))
                    }
                    (LogLabel::Retired, Some(_)) => retired(),
                    _ => malformed(),
                }
            }
        }
    }
}

enum LogNaming<'a> {
    Unversioned,
    Versioned {
        label: &'a str,
        rest: Option<&'a str>,
    },
    Other,
}

impl<'a> LogNaming<'a> {
    fn of(name: &'a str) -> Self {
        match name.split_once('-') {
            Some(("log", _)) => Self::Unversioned,
            Some(("log2", rest)) => match rest.split_once('-') {
                Some((label, rest)) => Self::Versioned {
                    label,
                    rest: Some(rest),
                },
                None => Self::Versioned {
                    label: rest,
                    rest: None,
                },
            },
            _ => Self::Other,
        }
    }
}

struct Prefixed<'a> {
    component: Component,
    rest: &'a str,
    prefix: String,
}

#[derive(Clone, Debug, PartialEq)]
pub struct DiskStore {
    pub component: Component,
    pub engine: Engine,
    pub id: Uid,
    pub file: String,
    prefix: String,
}

impl DiskStore {
    pub fn discovered(host: &impl Host, folder: &impl Folder) -> Result<Vec<Self>, Fault> {
        Engine::DISCOVERED
            .into_iter()
            .flat_map(|engine| {
                listed(folder, engine)
                    .into_iter()
                    .filter_map(move |name| Self::named(host, engine, &name).transpose())
            })
            .collect()
    }

    fn named(host: &impl Host, engine: Engine, name: &str) -> Result<Option<Self>, Fault> {
        Component::named(host, name)?
            .map(|found| {
                Ok(Self {
                    component: found.component,
                    engine,
                    id: Uid::named(found.rest)
                        .ok_or_else(|| Fault::violated("a stored file is named by its id"))?,
                    file: format!(
                        "{}{}",
                        name.strip_suffix(engine.suffix()).unwrap_or(name),
                        engine.ending()
                    ),
                    prefix: found.prefix,
                })
            })
            .transpose()
    }

    pub fn log_queue(&self) -> String {
        let label = self.prefix.split_once('-').map_or("", |(_, label)| label);
        format!("{LOG_QUEUE}{label}{}-", self.id)
    }

    pub fn is_complete(&self, folder: &impl Folder) -> bool {
        match self.component {
            Component::Log(_) => false,
            Component::Storage | Component::TestingStorage | Component::BlobWorker => self
                .engine
                .companions()
                .iter()
                .all(|companion| folder.holds(&format!("{}{companion}", self.file))),
        }
    }
}

pub fn log_queue(options: LogOptions, id: Uid) -> String {
    format!("{LOG_QUEUE}{}{id}-", options.prefix())
}

fn listed(folder: &impl Folder, engine: Engine) -> Vec<String> {
    let mut names = match engine.footprint() {
        Footprint::File => folder.files(engine.suffix()),
        Footprint::Directory => folder.directories(),
    };
    names.retain(|name| name.ends_with(engine.suffix()));
    names
}
