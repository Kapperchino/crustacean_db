use std::{
    cell::RefCell,
    collections::{BTreeMap, HashMap},
    rc::Rc,
};

use bytes::Bytes;
use crustacean_backup::database::{Privilege, Transaction, persevere};
use crustacean_core::version::Version;
use crustacean_runtime::{
    eventual::{Eventual, Settler},
    fault::Fault,
    host::Operation,
};

use crate::watch::{Audience, Meeting, Outcome, Watched};

const NO_TENANT: i64 = -1;

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Place {
    pub tenant: i64,
    pub key: Bytes,
}

pub trait Watcher: Clone + 'static {
    type Transaction: Transaction;

    fn listen(&self) -> Operation<i64>;
    fn compare(&self) -> Self::Transaction;
    fn tenant_of(&self, transaction: &Self::Transaction) -> i64;
}

#[derive(Clone)]
pub struct Request<W> {
    pub place: Place,
    pub watched: Watched,
    pub watcher: W,
}

struct Entry<W> {
    request: RefCell<Request<W>>,
    changed: Settler<Version>,
    listening: RefCell<Option<Eventual<()>>>,
}

impl<W: Watcher> Entry<W> {
    fn audience(&self) -> Audience {
        match self.changed.is_awaited() {
            true => Audience::Watched,
            false => Audience::Abandoned,
        }
    }

    fn stop(&self) {
        let listening = self.listening.borrow().clone();
        listening.iter().for_each(Eventual::cancel);
    }
}

impl<W> Drop for Entry<W> {
    fn drop(&mut self) {
        self.changed.settle(Err(Fault::ABANDONED));
    }
}

type Readers = BTreeMap<i64, usize>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Pace {
    Continued,
    Ended,
}

struct Pages<W> {
    entries: RefCell<HashMap<Place, Rc<Entry<W>>>>,
    readers: RefCell<HashMap<Place, Readers>>,
}

pub struct WatchBook<W>(Rc<Pages<W>>);

impl<W> Clone for WatchBook<W> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<W> Default for WatchBook<W> {
    fn default() -> Self {
        Self(Rc::new(Pages {
            entries: RefCell::default(),
            readers: RefCell::default(),
        }))
    }
}

struct Reader<W: Watcher> {
    book: WatchBook<W>,
    place: Place,
    version: i64,
}

impl<W: Watcher> Drop for Reader<W> {
    fn drop(&mut self) {
        self.book.leave(&self.place, self.version);
    }
}

impl<W: Watcher> WatchBook<W> {
    pub fn len(&self) -> usize {
        self.0.entries.borrow().len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn forget(&self, place: &Place) {
        self.erase(place);
        self.0.readers.borrow_mut().remove(place);
    }

    fn entry(&self, place: &Place) -> Option<Rc<Entry<W>>> {
        self.0.entries.borrow().get(place).cloned()
    }

    fn erase(&self, place: &Place) {
        let erased = self.0.entries.borrow_mut().remove(place);
        drop(erased);
    }

    fn join(&self, place: &Place, version: i64) -> Reader<W> {
        let mut readers = self.0.readers.borrow_mut();
        let versions = readers.entry(place.clone()).or_default();
        *versions.entry(version).or_default() += 1;
        Reader {
            book: self.clone(),
            place: place.clone(),
            version,
        }
    }

    fn is_last(&self, place: &Place, version: i64) -> bool {
        let mut readers = self.0.readers.borrow_mut();
        readers.get_mut(place).is_some_and(|versions| {
            let left = versions.get_mut(&version).map(|count| {
                *count -= 1;
                *count
            });
            if left == Some(0) {
                versions.remove(&version);
            }
            left.is_some() && versions.is_empty()
        })
    }

    fn leave(&self, place: &Place, version: i64) {
        if self.is_last(place, version)
            && let Some(entry) = self.entry(place)
        {
            entry.stop();
            self.erase(place);
        }
    }

    fn start(&self, request: Request<W>) -> Rc<Entry<W>> {
        let (place, listener) = (request.place.clone(), request.watcher.clone());
        let entry = Rc::new(Entry {
            request: RefCell::new(request),
            changed: Settler::default(),
            listening: RefCell::default(),
        });
        let mut entries = self.0.entries.borrow_mut();
        let replaced = entries.insert(place.clone(), entry.clone());
        drop(entries);
        drop(replaced);
        let listening = Eventual::launch(self.clone().listen(place, listener));
        entry.listening.replace(Some(listening));
        entry
    }

    async fn listen(self, place: Place, _listener: W) -> Result<(), Fault> {
        let mut entry = self.entry(&place);
        while let Some(held) = entry {
            let watcher = held.request.borrow().watcher.clone();
            let replied = watcher.listen().await;
            let next = match (self.entry(&place), replied) {
                (_, Err(Fault::CANCELLED)) => Err(Fault::CANCELLED)?,
                (Some(current), Ok(version)) => {
                    self.hear(&place, &current, version);
                    Pace::Continued
                }
                (Some(current), Err(fault)) => self.give_up(&place, &current, fault)?,
                (None, _) => Pace::Ended,
            };
            entry = match next {
                Pace::Continued => self.entry(&place),
                Pace::Ended => None,
            };
        }
        Ok(())
    }

    fn hear(&self, place: &Place, held: &Entry<W>, version: i64) {
        let known = held.request.borrow().watched.version;
        match Outcome::of_reply(version, known, held.audience()) {
            Outcome::AskAgain => {}
            Outcome::Discard => self.erase(place),
            Outcome::Deliver => {
                self.erase(place);
                held.changed.settle(Ok(Version(version)));
            }
        }
    }

    fn give_up(&self, place: &Place, held: &Entry<W>, fault: Fault) -> Result<Pace, Fault> {
        match Outcome::of_error(fault.code, held.audience()) {
            Outcome::AskAgain => Ok(Pace::Continued),
            Outcome::Discard => {
                self.erase(place);
                Ok(Pace::Ended)
            }
            Outcome::Deliver => {
                self.erase(place);
                held.changed.settle(Err(fault));
                Err(fault)
            }
        }
    }

    pub async fn watch(self, request: Request<W>) -> Result<(), Fault> {
        let _database = request.watcher.clone();
        let _reader = self.join(&request.place, request.watched.version);
        self.meet(request).await
    }

    async fn meet(&self, request: Request<W>) -> Result<(), Fault> {
        let held = self.entry(&request.place);
        let known = held
            .as_ref()
            .map(|held| held.request.borrow().watched.clone());
        match (request.watched.meet(known.as_ref()), held) {
            (Meeting::Join, Some(held)) => self.await_change(held).await,
            (Meeting::JoinAsNewest, Some(held)) => {
                drop(held.request.replace(request));
                self.await_change(held).await
            }
            (Meeting::Replace, Some(held)) => {
                self.supersede(&held, request.watched.version);
                drop(held);
                self.await_change(self.start(request)).await
            }
            (Meeting::Compare, _) => self.compare(request).await,
            (Meeting::AlreadyChanged, _) => Ok(()),
            (_, None) | (Meeting::Start, _) => self.await_change(self.start(request)).await,
        }
    }

    fn supersede(&self, held: &Entry<W>, version: i64) {
        self.erase(&held.request.borrow().place.clone());
        held.changed.settle(Ok(Version(version)));
        held.stop();
    }

    async fn await_change(&self, entry: Rc<Entry<W>>) -> Result<(), Fault> {
        let changed = entry.changed.eventual();
        drop(entry);
        changed.await.map(drop)
    }

    async fn compare(&self, request: Request<W>) -> Result<(), Fault> {
        let transaction = request.watcher.compare();
        let privileges: &[Privilege] = match request.place.tenant {
            NO_TENANT => &[Privilege::ReadSystemKeys],
            _ => &[],
        };
        persevere(&transaction, privileges, async |transaction| {
            let place = &request.place;
            let stored = transaction.get(&place.key).await?;
            let held = self.entry(place);
            let differs = |held: &&Rc<Entry<W>>| held.request.borrow().watched.value != stored;
            if let Some(held) = held.as_ref().filter(differs) {
                self.supersede(held, request.watched.version);
            }
            let is_same_tenant = request.watcher.tenant_of(transaction) == place.tenant;
            let is_current = stored == request.watched.value;
            let entry = match is_current && is_same_tenant {
                true => Some(self.start(request.clone())),
                false => held,
            };
            match (is_current, entry) {
                (false, _) => Ok(()),
                (true, Some(entry)) => self.await_change(entry).await,
                (true, None) => Err(Fault::violated("a compared watch is held")),
            }
        })
        .await
    }
}
