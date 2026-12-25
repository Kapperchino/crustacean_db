use crustacean_runtime::{
    event::{Event, Reporter, Severity},
    fault::Fault,
    host::Host,
};
use crustacean_wire::uid::Uid;

use crate::{
    engine::{Engine, Footprint},
    log_options::LogOptions,
};

const STORAGE: &str = "storage-";
pub(crate) const TESTING_STORAGE: &str = "testingstorage-";
const UNVERSIONED_LOG: &str = "log-";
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
            Self::Log(options) => match options.prefix() {
                nothing if nothing.is_empty() => UNVERSIONED_LOG.to_owned(),
                label => format!("{VERSIONED_LOG}{label}"),
            },
        }
    }

    pub fn file(self, engine: Engine, id: Uid) -> String {
        format!("{}{id}{}", self.prefix(), engine.ending())
    }

    fn named<'a>(host: &impl Host, name: &'a str) -> Option<Prefixed<'a>> {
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
        let versioned = || {
            let (label, rest) = name.strip_prefix(VERSIONED_LOG)?.split_once('-')?;
            Some(Prefixed {
                component: Self::Log(LogOptions::parse(label)?),
                rest,
                prefix: format!("{VERSIONED_LOG}{label}-"),
            })
        };
        match LogNaming::of(name) {
            LogNaming::Other => marked(STORAGE, Self::Storage)
                .or_else(|| marked(TESTING_STORAGE, Self::TestingStorage))
                .or_else(|| marked(BLOB_WORKER, Self::BlobWorker)),
            LogNaming::Unversioned => {
                host.report(labelled(Event::info(c"DiskStoreUnversioned")));
                marked(UNVERSIONED_LOG, Self::Log(LogOptions::UNVERSIONED))
            }
            LogNaming::Versioned => {
                host.report(labelled(Event::info(c"DiskStoreVersioned")));
                let found = versioned();
                host.report(labelled(match found {
                    Some(_) => Event::info(c"DiskStoreVersionedSuccess"),
                    None => Event::new(Severity::Warning, c"DiskStoreMalformedFilename"),
                }));
                found
            }
        }
    }
}

enum LogNaming {
    Unversioned,
    Versioned,
    Other,
}

impl LogNaming {
    fn of(name: &str) -> Self {
        match name.split_once('-') {
            Some(("log", _)) => Self::Unversioned,
            Some(("log2", _)) => Self::Versioned,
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
        Component::named(host, name)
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
