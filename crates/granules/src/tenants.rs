use std::{
    cell::RefCell,
    collections::{BTreeMap, HashMap},
    ops::Bound,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_backup::database::Transaction;
use crustacean_core::{chained::ChainedSet, key::KeyRange};
use crustacean_encryption::{key::DomainId, metadata::Metadata};
use crustacean_runtime::{
    crew::Crew,
    event::{Event, Repetition, Severity},
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
    promise::{Promise, Promised},
};
use crustacean_tenancy::{entry::TenantEntry, stored::stored};
use futures::future::{Either, select};

use crate::depot::{Connection, Opener};

const STORED: &[u8] = b"\xff/tenant/map/";
const FIRST_REST: f64 = 0.1;
const LONGEST_REST: f64 = 10.0;
const REST_GROWTH: f64 = 1.5;
const LAST_USER_KEY: u8 = 0xff;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Source {
    Shared,
    Tenant,
}

pub trait Directory: Host {
    type Opener: Opener;

    fn opener(&self) -> Self::Opener;
    fn metadata(&self, domains: &[DomainId]) -> Operation<Vec<Metadata>>;
    fn cluster_changed(&self) -> Operation<()>;
    fn time_metadata(&self, seconds: f64);
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Listing {
    pub id: i64,
    pub prefix: Bytes,
}

pub async fn stored_listings(
    transaction: &impl Transaction,
    most: usize,
) -> Result<Vec<Listing>, Fault> {
    let everything = KeyRange::starting_with(Bytes::from_static(STORED));
    let rows = transaction.properties(&everything, most + 1).await?;
    let listings = rows
        .complete()?
        .iter()
        .map(|row| {
            let entry: TenantEntry = stored(&row.value)?;
            Ok(Listing {
                id: entry.id,
                prefix: entry.prefix(),
            })
        })
        .collect::<Result<Vec<_>, Fault>>()?;
    match listings.len() <= most {
        true => Ok(listings),
        false => Err(Fault::violated(
            "a cluster holds a bounded count of tenants",
        )),
    }
}

pub struct Tenant<O: Opener> {
    pub listing: Listing,
    connection: RefCell<Option<Rc<Connection<O>>>>,
    loaded: Promise<()>,
}

impl<O: Opener> Tenant<O> {
    pub fn connection(&self) -> Option<Rc<Connection<O>>> {
        self.connection.borrow().clone()
    }

    pub fn loaded(&self) -> Promised<()> {
        self.loaded.promised()
    }

    fn holds(&self, key: &[u8]) -> bool {
        key.strip_prefix(self.listing.prefix.as_ref())
            .is_some_and(|rest| rest.first() != Some(&LAST_USER_KEY))
    }

    fn learn(&self, opener: O, metadata: &Metadata) -> Result<(), Fault> {
        match (self.loaded.is_settled(), self.connection()) {
            (false, _) => {
                let connection = Connection::described(opener, metadata)?;
                self.connection.replace(Some(Rc::new(connection)));
                self.loaded.settle(Ok(()));
                Ok(())
            }
            (true, Some(connection)) => connection.update(metadata),
            (true, None) => Err(Fault::violated("a loaded tenant has a location")),
        }
    }
}

struct Book<D: Directory> {
    directory: D,
    source: Source,
    by_id: RefCell<HashMap<i64, Rc<Tenant<D::Opener>>>>,
    by_prefix: RefCell<BTreeMap<Bytes, Rc<Tenant<D::Opener>>>>,
}

pub struct Tenants<D: Directory> {
    book: Rc<Book<D>>,
    crew: Rc<Crew>,
}

impl<D: Directory> Clone for Tenants<D> {
    fn clone(&self) -> Self {
        Self {
            book: self.book.clone(),
            crew: self.crew.clone(),
        }
    }
}

type Found<D> = Option<Rc<Tenant<<D as Directory>::Opener>>>;

impl<D: Directory> Book<D> {
    fn tenant_of(&self, range: &KeyRange) -> Result<Found<D>, Fault> {
        let by_prefix = self.by_prefix.borrow();
        let begin: &[u8] = range.begin();
        let before = by_prefix
            .range::<[u8], _>((Bound::Unbounded, Bound::Included(begin)))
            .next_back()
            .map(|(_, tenant)| tenant)
            .filter(|tenant| tenant.holds(begin));
        let enclosed = match before {
            Some(tenant) => {
                let prefix = &tenant.listing.prefix;
                let end = [prefix.as_ref(), &[LAST_USER_KEY]].concat();
                range.end().as_ref() <= end.as_slice()
            }
            None => by_prefix
                .range::<[u8], _>((Bound::Excluded(begin), Bound::Unbounded))
                .next()
                .is_none_or(|(prefix, _)| range.end() <= prefix),
        };
        match enclosed {
            true => Ok(before.cloned()),
            false => Err(Fault::violated("a granule lies within one tenant")),
        }
    }

    fn learn(&self, metadata: &Metadata) -> Result<(), Fault> {
        let tenant = self.by_id.borrow().get(&metadata.domain.0).cloned();
        tenant.map_or(Ok(()), |tenant| {
            tenant.learn(self.directory.opener(), metadata)
        })
    }

    async fn load(self: Rc<Self>, wanted: Vec<DomainId>) -> Result<(), Fault> {
        let host = &self.directory;
        match (self.source, wanted.is_empty()) {
            (Source::Tenant, false) => Ok(()),
            _ => Err(Fault::violated("tenants bring their own locations")),
        }?;
        let started = host.now();
        let mut wanted = wanted;
        let mut rest = FIRST_REST;
        while !wanted.is_empty() {
            let asked = self.directory.metadata(&wanted);
            let changed = self.directory.cluster_changed();
            let answered = match select(asked, changed).await {
                Either::Left((answered, _)) => answered.map(Some),
                Either::Right((changed, _)) => changed.map(|()| None),
            };
            let progress = answered.and_then(|answered| match answered {
                Some(metadata) => self.accept(&wanted, &metadata, started).map(Some),
                None => Ok(None),
            });
            match progress {
                Ok(Some(missing)) => wanted = missing,
                Ok(None) => rest = FIRST_REST,
                Err(Fault::CANCELLED) => Err(Fault::CANCELLED)?,
                Err(fault) => host.report(
                    Event::new(Severity::Warning, c"BlobMetadataFetchError")
                        .unnamed()
                        .because(fault)
                        .repeated(Repetition::OncePerThirtySeconds),
                ),
            }
            if !wanted.is_empty() {
                host.pause(rest, Priority::DEFAULT_DELAY).await?;
                rest = LONGEST_REST.min(rest * REST_GROWTH);
            }
        }
        Ok(())
    }

    fn accept(
        &self,
        wanted: &[DomainId],
        metadata: &[Metadata],
        started: f64,
    ) -> Result<Vec<DomainId>, Fault> {
        match metadata.len() <= wanted.len() {
            true => Ok(()),
            false => Err(Fault::violated("only the wanted tenants are described")),
        }?;
        metadata
            .iter()
            .try_for_each(|metadata| self.learn(metadata))?;
        let host = &self.directory;
        self.directory.time_metadata(host.now() - started);
        match metadata.len() == wanted.len() {
            true => Ok(Vec::new()),
            false => {
                let mut missing = ChainedSet::default();
                wanted.iter().for_each(|domain| {
                    missing.insert(*domain, ());
                });
                metadata.iter().for_each(|metadata| {
                    missing.remove(&metadata.domain);
                });
                let missing: Vec<DomainId> = missing.keys().copied().collect();
                match missing.is_empty() {
                    true => Err(Fault::violated("a tenant is missing from the answer")),
                    false => {
                        host.report(
                            Event::new(Severity::Warning, c"BlobMetadataFetchMissingTenants")
                                .unnamed()
                                .repeated(Repetition::OncePerThirtySeconds)
                                .detail(c"Count", missing.len()),
                        );
                        Ok(missing)
                    }
                }
            }
        }
    }
}

impl<D: Directory> Tenants<D> {
    pub fn new(directory: D, source: Source) -> Self {
        Self {
            book: Rc::new(Book {
                directory,
                source,
                by_id: RefCell::default(),
                by_prefix: RefCell::default(),
            }),
            crew: Rc::default(),
        }
    }

    pub fn source(&self) -> Source {
        self.book.source
    }

    pub fn add(&self, listings: Vec<Listing>) {
        let book = &self.book;
        let mut wanted = Vec::new();
        for listing in listings {
            if !book.by_id.borrow().contains_key(&listing.id) {
                let tenant = Rc::new(Tenant {
                    listing,
                    connection: RefCell::default(),
                    loaded: Promise::default(),
                });
                let Listing { id, prefix } = tenant.listing.clone();
                book.by_id.borrow_mut().insert(id, tenant.clone());
                book.by_prefix.borrow_mut().insert(prefix, tenant.clone());
                match book.source {
                    Source::Shared => tenant.loaded.settle(Ok(())),
                    Source::Tenant => wanted.push(DomainId(id)),
                }
            }
        }
        if !wanted.is_empty() {
            self.crew.rely_on(book.clone().load(wanted));
        }
    }

    pub fn by_id(&self, id: i64) -> Option<Listing> {
        let by_id = self.book.by_id.borrow();
        by_id.get(&id).map(|tenant| tenant.listing.clone())
    }

    pub async fn of(&self, range: &KeyRange) -> Result<Found<D>, Fault> {
        let host = self.book.directory.clone();
        let mut rounds: i64 = 0;
        let mut found = self.book.tenant_of(range)?;
        while let Some((id, connection)) = located(&found)
            && connection.is_expired(host.now())
        {
            rounds += 1;
            self.book.clone().load(vec![DomainId(id)]).await?;
            if rounds > 1 {
                host.report(
                    Event::new(Severity::Warning, c"BlobMetadataStillExpired")
                        .unnamed()
                        .repeated(Repetition::OncePerFiveSeconds)
                        .detail(c"LoopCount", rounds),
                );
                host.pause(0.001, Priority::DEFAULT_DELAY).await?;
            }
            found = self.book.tenant_of(range)?;
        }
        if let Some((id, connection)) = located(&found)
            && connection.needs_refresh(host.now())
        {
            self.crew
                .rely_on(self.book.clone().load(vec![DomainId(id)]));
        }
        Ok(found)
    }
}

fn located<O: Opener>(found: &Option<Rc<Tenant<O>>>) -> Option<(i64, Rc<Connection<O>>)> {
    found.as_ref().and_then(|tenant| {
        tenant
            .connection()
            .map(|connection| (tenant.listing.id, connection))
    })
}
