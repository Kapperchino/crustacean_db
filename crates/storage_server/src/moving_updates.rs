use std::{cell::RefCell, collections::VecDeque, ops::Range, rc::Rc};

use crustacean_core::{error::ErrorCode, key::KeyRange, version::Version};
use crustacean_runtime::{
    event::{Event, Severity},
    eventual::Eventual,
    fault::Fault,
    host::{Host, Operation},
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Page<C> {
    pub version: Version,
    pub payload: usize,
    pub mutations: usize,
    pub contents: C,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Keeping {
    InMemory,
    Spilled,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Loading {
    Idle,
    Running,
    Settled,
    Failed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Standing {
    Receiving,
    Abandoned,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Batch {
    Partial,
    Last,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Loaded<C> {
    pub pages: Vec<Page<C>>,
    pub batch: Batch,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Horizon {
    pub latest: Version,
    pub durable: Version,
}

#[derive(Debug)]
pub struct Updates<C> {
    delivered: Version,
    recent: VecDeque<Page<C>>,
    restored: Vec<Page<C>>,
    size: usize,
    keeping: Keeping,
    loading: Loading,
    standing: Standing,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Delivery<C> {
    pub pages: Vec<Page<C>>,
    pub missing: Option<Range<Version>>,
}

impl<C: Clone> Updates<C> {
    pub fn since(delivered: Version, keeping: Keeping) -> Self {
        Self {
            delivered,
            recent: VecDeque::new(),
            restored: Vec::new(),
            size: 0,
            keeping,
            loading: Loading::Idle,
            standing: Standing::Receiving,
        }
    }

    pub fn abandon(&mut self) {
        self.standing = Standing::Abandoned;
    }

    pub fn recent(&self) -> impl Iterator<Item = &C> {
        self.recent.iter().map(|page| &page.contents)
    }

    pub fn has_next(&self) -> bool {
        self.keeping == Keeping::Spilled
            || self
                .recent
                .back()
                .is_some_and(|page| page.version > self.delivered)
    }

    pub fn admit(&mut self, version: Version, open: impl FnOnce() -> C) -> Option<&C> {
        let is_awaited = version > self.delivered && self.standing == Standing::Receiving;
        is_awaited.then(|| {
            let is_new = self.recent.back().is_none_or(|page| version > page.version);
            is_new.then(|| {
                self.recent.push_back(Page {
                    version,
                    payload: 0,
                    mutations: 0,
                    contents: open(),
                })
            });
            &self.recent[self.recent.len() - 1].contents
        })
    }

    pub fn grow(&mut self, payload: usize) {
        self.size += payload;
        self.recent
            .iter_mut()
            .next_back()
            .into_iter()
            .for_each(|page| {
                page.payload += payload;
                page.mutations += 1;
            });
    }

    pub fn spill(&mut self, limit: usize, durable: Version) -> Option<Event> {
        let is_over = self.size > limit;
        self.recent
            .pop_front_if(|page| is_over && page.version <= durable)
            .map(|page| {
                let event = Event::info(c"MoveInUpdatesSpill")
                    .detail(c"CurrentSize", self.size)
                    .detail(c"SpillSize", page.payload)
                    .detail(c"SpillVersion", page.version.0)
                    .detail(c"MutationCount", page.mutations);
                self.size = self.size.wrapping_sub(page.payload);
                self.keeping = Keeping::Spilled;
                event
            })
    }

    pub fn next(&mut self, limit: usize, horizon: Horizon) -> Result<Delivery<C>, Fault> {
        match (self.standing, self.keeping) {
            (Standing::Abandoned, _) => Ok(Delivery {
                pages: Vec::new(),
                missing: None,
            }),
            (Standing::Receiving, Keeping::Spilled) => self.next_restored(horizon.latest),
            (Standing::Receiving, Keeping::InMemory) => Ok(Delivery {
                pages: self.next_recent(limit, horizon.durable),
                missing: None,
            }),
        }
    }

    fn next_restored(&mut self, latest: Version) -> Result<Delivery<C>, Fault> {
        let restored = std::mem::take(&mut self.restored);
        self.delivered = restored.last().map_or(self.delivered, |page| page.version);
        let missing = match self.loading {
            Loading::Idle => Some(self.missing(latest)).transpose(),
            Loading::Running | Loading::Settled => Ok(None),
            Loading::Failed => Err(Fault::genuine(ErrorCode::OPERATION_CANCELLED)),
        }?;
        Ok(Delivery {
            pages: restored,
            missing,
        })
    }

    fn missing(&self, latest: Version) -> Result<Range<Version>, Fault> {
        let end = latest.next();
        let kept = self
            .recent
            .front()
            .map(|page| page.version)
            .filter(|first| *first < end);
        match kept {
            Some(first) if first <= self.delivered => Err(Fault::violated(
                "the updates kept in memory are newer than the delivered ones",
            )),
            first => Ok(self.delivered.next()..first.unwrap_or(end)),
        }
    }

    fn next_recent(&mut self, limit: usize, durable: Version) -> Vec<Page<C>> {
        let delivered = self.delivered;
        let taken = self
            .recent
            .iter()
            .scan(0, |size, page| {
                let is_within = *size <= limit;
                *size += match page.version > delivered {
                    true => page.payload,
                    false => 0,
                };
                is_within.then_some(page)
            })
            .count();
        let fresh = |page: &&Page<C>| page.version > delivered;
        let next = || self.recent.iter().take(taken).filter(fresh);
        let last = next().last().map_or(delivered, |page| page.version);
        let pages = next().cloned().collect();
        let durable_pages = self
            .recent
            .iter()
            .take(taken)
            .take_while(|page| page.version <= durable)
            .count();
        self.recent.drain(..durable_pages);
        self.delivered = last;
        pages
    }

    fn started(&mut self) {
        self.loading = Loading::Running;
    }

    fn returned(&mut self) {
        self.loading = match self.loading {
            Loading::Idle => Loading::Settled,
            loading => loading,
        };
    }

    fn skipped(&mut self) {
        self.keeping = Keeping::InMemory;
        self.loading = Loading::Settled;
    }

    fn failed(&mut self) {
        self.loading = Loading::Failed;
    }

    fn learn(&mut self, loaded: Loaded<C>) -> Result<(), Fault> {
        match (loaded.batch, self.restored.is_empty()) {
            (Batch::Last, _) => {
                loaded
                    .pages
                    .into_iter()
                    .rev()
                    .for_each(|page| self.recall(page));
                self.keeping = Keeping::InMemory;
                Ok(())
            }
            (Batch::Partial, true) => {
                self.restored = loaded.pages;
                Ok(())
            }
            (Batch::Partial, false) => Err(Fault::violated("restored updates are delivered first")),
        }?;
        self.loading = Loading::Idle;
        Ok(())
    }

    fn recall(&mut self, page: Page<C>) {
        let is_older = self
            .recent
            .front()
            .is_none_or(|first| page.version < first.version);
        is_older.then(|| self.recent.push_front(page));
    }
}

pub trait UpdateStore {
    type Host: Host;
    type Contents: Clone;
    fn host(&self) -> &Self::Host;
    fn updates(&self) -> &RefCell<Updates<Self::Contents>>;
    fn severity(&self) -> Severity;
    fn keys(&self, versions: &Range<Version>) -> KeyRange;
    fn read(&self, keys: &KeyRange) -> Operation<Loaded<Self::Contents>>;
}

pub struct Backlog<S> {
    loading: RefCell<Option<Eventual<()>>>,
    store: Rc<S>,
}

impl<S: UpdateStore + 'static> Backlog<S> {
    pub fn new(store: S) -> Self {
        Self {
            loading: RefCell::default(),
            store: Rc::new(store),
        }
    }

    pub fn updates(&self) -> &RefCell<Updates<S::Contents>> {
        self.store.updates()
    }

    pub fn load(&self, versions: Range<Version>) {
        let store = self.store.clone();
        self.updates().borrow_mut().started();
        let loading = Eventual::launch(async move { load(&*store, versions).await });
        let earlier = self.loading.replace(Some(loading));
        drop(earlier);
        self.updates().borrow_mut().returned();
    }

    pub fn spill(&self, limit: usize, durable: Version) {
        let spilled = || self.updates().borrow_mut().spill(limit, durable);
        std::iter::from_fn(spilled).for_each(|event| self.store.host().report(event));
    }

    pub fn deliver(&self, limit: usize, horizon: Horizon) -> Result<Vec<Page<S::Contents>>, Fault> {
        let delivery = self.updates().borrow_mut().next(limit, horizon)?;
        delivery
            .missing
            .into_iter()
            .for_each(|versions| self.load(versions));
        Ok(delivery.pages)
    }
}

pub async fn load(store: &impl UpdateStore, versions: Range<Version>) -> Result<(), Fault> {
    match versions.is_empty() {
        true => {
            store.updates().borrow_mut().skipped();
            Ok(())
        }
        false => load_pages(store, versions)
            .await
            .inspect_err(|_| store.updates().borrow_mut().failed()),
    }
}

async fn load_pages(store: &impl UpdateStore, versions: Range<Version>) -> Result<(), Fault> {
    let host = store.host();
    let event = |kind| Event::new(store.severity(), kind);
    let keys = store.keys(&versions);
    host.report(
        event(c"MoveInUpdatesLoadBegin")
            .detail(c"BeginVersion", versions.start.0)
            .detail(c"EndVersion", versions.end.0)
            .detail(c"BeginKey", keys.begin())
            .detail(c"EndKey", keys.end()),
    );
    let loaded = store.read(&keys).await?;
    loaded.pages.iter().for_each(|page| {
        host.report(
            event(c"MoveInUpdatesLoadedMutations")
                .detail(c"Version", page.version.0)
                .detail(c"Mutations", page.mutations),
        );
    });
    let ended = loaded.ended(event(c"MoveInUpdatesLoadEnd"));
    store.updates().borrow_mut().learn(loaded)?;
    host.report(ended);
    Ok(())
}

impl<C> Loaded<C> {
    fn ended(&self, event: Event) -> Event {
        let (pages, is_last) = match self.batch {
            Batch::Last => (self.pages.as_slice(), 1_i64),
            Batch::Partial => (&[][..], 0),
        };
        let version = |page: Option<&Page<C>>| page.map_or(Version::NONE, |page| page.version).0;
        event
            .detail(c"MinVersion", version(pages.first()))
            .detail(c"MaxVersion", version(pages.last()))
            .detail(c"VersionCount", pages.len())
            .detail(c"LastBatch", is_last)
    }
}
