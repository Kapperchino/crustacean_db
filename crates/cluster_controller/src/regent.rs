use bytes::Bytes;
use crustacean_core::{key::KeyRange, version::Version};
use crustacean_runtime::{fault::Fault, host::Operation};
use futures::future::{Either, select};

use crate::refusal::Refusal;

pub const LAST_EPOCH_END: &[u8] = b"\xff/globals/lastEpochEnd";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reading {
    Tentative,
    Strict,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Audience {
    Granted,
    Withheld,
}

impl Audience {
    pub fn new(reading: Reading, epoch_end: Version) -> Self {
        match (reading, epoch_end) {
            (Reading::Strict, _) | (_, Version(0)) => Self::Withheld,
            (Reading::Tentative, _) => Self::Granted,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Petition {
    pub mutations: usize,
}

impl Petition {
    pub fn new(
        mutations: usize,
        snapshot: Version,
        epoch_end: Version,
        reads: &[KeyRange],
    ) -> Option<Self> {
        let end = Bytes::from_static(LAST_EPOCH_END);
        let disturbed = reads.iter().any(|read| read.contains(&end));
        (snapshot == epoch_end && !disturbed).then_some(Self { mutations })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Subject {
    Configuration,
    Other,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Whereabouts {
    Shards,
    Granules,
}

pub trait Throne {
    fn activation(&self) -> Operation<()>;
    fn ascend(&self) -> Result<(), Fault>;
    fn version_request(&self) -> Operation<Reading>;
    fn epoch_end(&self) -> Version;
    fn answer_version(&self, audience: Audience);
    fn commit_request(&self) -> Operation<()>;
    fn petition(&self) -> Option<Petition>;
    fn subject(&self, mutation: usize) -> Subject;
    fn declare(&self);
    fn location_request(&self, whereabouts: Whereabouts) -> Operation<()>;
    fn ignore_location(&self, whereabouts: Whereabouts);
    fn failure(&self) -> Operation<()>;
}

enum Matter {
    Version(Reading),
    Commit,
    Location(Whereabouts),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Reign {
    Serving,
    Declared,
}

struct Court {
    versions: Operation<Reading>,
    commits: Operation<()>,
    shards: Operation<()>,
    granules: Operation<()>,
    failure: Operation<()>,
}

impl Court {
    fn around(throne: &impl Throne) -> Self {
        Self {
            versions: throne.version_request(),
            commits: throne.commit_request(),
            shards: throne.location_request(Whereabouts::Shards),
            granules: throne.location_request(Whereabouts::Granules),
            failure: throne.failure(),
        }
    }

    fn locations(&mut self, whereabouts: Whereabouts) -> &mut Operation<()> {
        match whereabouts {
            Whereabouts::Shards => &mut self.shards,
            Whereabouts::Granules => &mut self.granules,
        }
    }

    async fn matter(&mut self) -> Result<Matter, Fault> {
        let clients = select(&mut self.versions, &mut self.commits);
        let locations = select(&mut self.shards, &mut self.granules);
        match select(select(clients, locations), &mut self.failure).await {
            Either::Right((failure, _)) => failure.and(Err(Refusal::Displaced.into())),
            Either::Left((Either::Left((client, _)), _)) => match client {
                Either::Left((reading, _)) => reading.map(Matter::Version),
                Either::Right((commit, _)) => commit.map(|()| Matter::Commit),
            },
            Either::Left((Either::Right((location, _)), _)) => match location {
                Either::Left((shards, _)) => shards.map(|()| Matter::Location(Whereabouts::Shards)),
                Either::Right((granules, _)) => {
                    granules.map(|()| Matter::Location(Whereabouts::Granules))
                }
            },
        }
    }
}

pub async fn reign(throne: impl Throne) -> Result<(), Fault> {
    throne.activation().await?;
    throne.ascend()?;
    let mut court = Court::around(&throne);
    let mut reign = Reign::Serving;
    while reign == Reign::Serving {
        reign = match court.matter().await? {
            Matter::Version(reading) => {
                throne.answer_version(Audience::new(reading, throne.epoch_end()));
                court.versions = throne.version_request();
                Reign::Serving
            }
            Matter::Location(whereabouts) => {
                throne.ignore_location(whereabouts);
                *court.locations(whereabouts) = throne.location_request(whereabouts);
                Reign::Serving
            }
            Matter::Commit => match consider(&throne) {
                Reign::Serving => {
                    court.commits = throne.commit_request();
                    Reign::Serving
                }
                Reign::Declared => Reign::Declared,
            },
        };
    }
    Ok(())
}

fn consider(throne: &impl Throne) -> Reign {
    let mutations = throne.petition().map_or(0, |petition| petition.mutations);
    match (0..mutations).any(|mutation| throne.subject(mutation) == Subject::Configuration) {
        true => {
            throne.declare();
            Reign::Declared
        }
        false => Reign::Serving,
    }
}
