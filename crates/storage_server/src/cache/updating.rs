use std::mem::take;

use bytes::Bytes;
use crustacean_core::{key::KeyRange, version::Version};
use crustacean_runtime::fault::Fault;

use crate::feed_copy::Custody;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Turn {
    Same,
    New,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Order {
    pub range: KeyRange,
    pub custody: Custody,
    pub version: Version,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
enum Reading {
    #[default]
    Nothing,
    Opened {
        begin: Bytes,
        custody: Custody,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Notice {
    Cached { key: Bytes, custody: Custody },
    Other,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Epochs {
    pub from: Version,
    pub to: Version,
}

pub struct Updater {
    epochs: Epochs,
    reading: Reading,
}

impl Updater {
    pub fn new(from: Version) -> Self {
        Self {
            epochs: Epochs {
                from,
                to: Version::NONE,
            },
            reading: Reading::Nothing,
        }
    }

    pub fn epochs(&self) -> Epochs {
        self.epochs
    }

    pub fn enter(&mut self, version: Version) -> Turn {
        match self.epochs.to == version {
            true => Turn::Same,
            false => {
                self.epochs = Epochs {
                    from: self.epochs.to,
                    to: version,
                };
                Turn::New
            }
        }
    }

    pub fn heed(&mut self, notice: Notice) -> Result<Option<Order>, Fault> {
        match (take(&mut self.reading), notice) {
            (Reading::Nothing, Notice::Other) => Ok(None),
            (Reading::Nothing, Notice::Cached { key, custody }) => {
                self.reading = Reading::Opened {
                    begin: key,
                    custody,
                };
                Ok(None)
            }
            (Reading::Opened { begin, custody }, Notice::Cached { key, .. }) => {
                KeyRange::new(begin, key)
                    .map(|range| {
                        Some(Order {
                            range,
                            custody,
                            version: Version(self.epochs.to.0 - 1),
                        })
                    })
                    .map_err(Fault::genuine)
            }
            (Reading::Opened { .. }, Notice::Other) => {
                Err(Fault::violated("an opened range is closed at once"))
            }
        }
    }
}
