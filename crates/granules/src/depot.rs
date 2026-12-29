use std::cell::RefCell;

use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use crustacean_encryption::metadata::Metadata;
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
};

const SCHEME: &[u8] = b"://";

pub trait Draft: 'static {
    fn append(&self, contents: Bytes) -> Operation<()>;
    fn finish(&self) -> Operation<()>;
}

pub trait Store: Clone + 'static {
    type Draft: Draft;

    fn write_whole(&self, name: &str, contents: &Bytes) -> Operation<()>;
    fn create(&self, name: &str) -> Operation<Self::Draft>;
    fn read(&self, name: &str, offset: i64, length: i64) -> Operation<Bytes>;
    fn delete(&self, name: &str) -> Result<Operation<()>, Fault>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Layout {
    Backup,
    Plain,
}

pub trait Opener: Clone + 'static {
    type Store: Store;

    fn open(&self, url: &[u8], layout: Layout) -> Result<Self::Store, Fault>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Upload {
    Whole,
    InParts,
}

pub struct Placement<S> {
    pub store: S,
    pub name: String,
}

impl<S: Store> Placement<S> {
    pub async fn write(&self, contents: Bytes, upload: Upload) -> Result<(), Fault> {
        let whole = match upload {
            Upload::Whole => self.store.write_whole(&self.name, &contents).await,
            Upload::InParts => Err(Fault::genuine(ErrorCode::FILE_TOO_LARGE)),
        };
        match whole {
            Err(fault) if fault.code == ErrorCode::FILE_TOO_LARGE => {
                let draft = self.store.create(&self.name).await?;
                draft.append(contents).await?;
                draft.finish().await
            }
            settled => settled,
        }
    }
}

#[derive(Clone)]
struct Terms<S> {
    partitions: Vec<Bytes>,
    refresh_at: f64,
    expire_at: f64,
    stores: Vec<S>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum News {
    Stale,
    Fresh,
}

impl<S> Terms<S> {
    fn news(&self, metadata: &Metadata) -> News {
        match metadata.expire_at <= self.expire_at {
            true => News::Stale,
            false => News::Fresh,
        }
    }
}

#[derive(Clone)]
enum Division<S> {
    Single(S),
    Suffixed(RefCell<Terms<S>>),
    Located(RefCell<Terms<S>>),
}

fn is_location(partition: &Bytes) -> bool {
    partition
        .windows(SCHEME.len())
        .any(|window| window == SCHEME)
}

#[derive(Clone)]
pub struct Connection<O: Opener> {
    opener: O,
    division: Division<O::Store>,
}

impl<O: Opener> Connection<O> {
    pub fn at(opener: O, url: &[u8]) -> Result<Self, Fault> {
        let store = opener.open(url, Layout::Backup)?;
        Ok(Self {
            opener,
            division: Division::Single(store),
        })
    }

    pub fn described(opener: O, metadata: &Metadata) -> Result<Self, Fault> {
        let division = match (&metadata.base, &metadata.partitions[..]) {
            (Some(base), []) => Division::Single(opener.open(base, Layout::Plain)?),
            (None, []) | (_, [_]) => {
                Err(Fault::violated("blob metadata names a place or several"))?
            }
            (Some(_), _) => Division::Suffixed(RefCell::new(suffixed(&opener, metadata)?)),
            (None, _) => Division::Located(RefCell::new(located(&opener, metadata)?)),
        };
        Ok(Self { opener, division })
    }

    pub fn place(&self, host: &impl Host, name: String) -> Placement<O::Store> {
        match &self.division {
            Division::Single(store) => Placement {
                store: store.clone(),
                name,
            },
            Division::Suffixed(terms) => {
                let terms = terms.borrow();
                let partition = host.between(0..terms.partitions.len() as i64) as usize;
                let partition = String::from_utf8_lossy(&terms.partitions[partition]);
                Placement {
                    store: terms.stores[0].clone(),
                    name: format!("{partition}{name}"),
                }
            }
            Division::Located(terms) => {
                let terms = terms.borrow();
                let partition = host.between(0..terms.stores.len() as i64) as usize;
                Placement {
                    store: terms.stores[partition].clone(),
                    name: format!("{partition}/{name}"),
                }
            }
        }
    }

    pub fn store_of(&self, name: &str) -> Result<O::Store, Fault> {
        match &self.division {
            Division::Single(store) => Ok(store.clone()),
            Division::Suffixed(terms) => Ok(terms.borrow().stores[0].clone()),
            Division::Located(terms) => {
                let partition = name
                    .split_once('/')
                    .and_then(|(partition, _)| partition.parse::<usize>().ok());
                partition
                    .and_then(|partition| terms.borrow().stores.get(partition).cloned())
                    .ok_or_else(|| Fault::violated("a file name starts with its partition"))
            }
        }
    }

    pub fn needs_refresh(&self, now: f64) -> bool {
        self.terms()
            .is_some_and(|(refresh_at, _)| now >= refresh_at)
    }

    pub fn is_expired(&self, now: f64) -> bool {
        self.terms().is_some_and(|(_, expire_at)| now >= expire_at)
    }

    fn terms(&self) -> Option<(f64, f64)> {
        match &self.division {
            Division::Single(_) => None,
            Division::Suffixed(terms) | Division::Located(terms) => {
                let terms = terms.borrow();
                Some((terms.refresh_at, terms.expire_at))
            }
        }
    }

    pub fn update(&self, metadata: &Metadata) -> Result<(), Fault> {
        match &self.division {
            Division::Single(_) => Err(Fault::violated("a single location never changes")),
            Division::Suffixed(terms) => {
                let news = terms.borrow().news(metadata);
                let shaped = metadata.base.is_some() && metadata.partitions.len() >= 2;
                let moved = metadata.partitions != terms.borrow().partitions;
                match (shaped, news, moved) {
                    (false, _, _) => Err(Fault::violated("suffixed locations stay suffixed")),
                    (true, News::Stale, _) => Ok(()),
                    (true, News::Fresh, true) => {
                        Err(Fault::violated("partitions stay where they are"))
                    }
                    (true, News::Fresh, false) => {
                        terms.replace(suffixed(&self.opener, metadata)?);
                        Ok(())
                    }
                }
            }
            Division::Located(terms) => {
                let news = terms.borrow().news(metadata);
                let known = terms.borrow().stores.len();
                let shaped = metadata.base.is_none() && metadata.partitions.len() == known;
                match (shaped, news) {
                    (false, _) => Err(Fault::violated("partitions stay where they are")),
                    (true, News::Stale) => Ok(()),
                    (true, News::Fresh) => {
                        terms.replace(located(&self.opener, metadata)?);
                        Ok(())
                    }
                }
            }
        }
    }
}

fn suffixed<O: Opener>(opener: &O, metadata: &Metadata) -> Result<Terms<O::Store>, Fault> {
    let base = metadata
        .base
        .as_ref()
        .filter(|_| !metadata.partitions.iter().any(is_location))
        .ok_or_else(|| Fault::violated("partitions are suffixes of one location"))?;
    Ok(Terms {
        partitions: metadata.partitions.clone(),
        refresh_at: metadata.refresh_at,
        expire_at: metadata.expire_at,
        stores: vec![opener.open(base, Layout::Plain)?],
    })
}

fn located<O: Opener>(opener: &O, metadata: &Metadata) -> Result<Terms<O::Store>, Fault> {
    let stores = metadata
        .partitions
        .iter()
        .map(|partition| match is_location(partition) {
            true => opener.open(partition, Layout::Plain),
            false => Err(Fault::violated("every partition is a location")),
        })
        .collect::<Result<_, _>>()?;
    Ok(Terms {
        partitions: metadata.partitions.clone(),
        refresh_at: metadata.refresh_at,
        expire_at: metadata.expire_at,
        stores,
    })
}
