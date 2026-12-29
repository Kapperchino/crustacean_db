use std::marker::PhantomData;

use bytes::Bytes;
use crustacean_backup::database::{Privilege, Row, Rows, Selection};
use crustacean_core::{
    error::ErrorCode,
    key::{KeyRange, successor},
    protocol::Direction,
    tuple,
};
use crustacean_runtime::{fault::Fault, host::Operation, last_first::every};
use crustacean_wire::{identity::Identified, value::Member};
use futures::{FutureExt, TryFutureExt, future::ready};

use crate::{
    deed::Deed,
    entry::{Cleanup, GroupEntry, Tenant, TenantEntry},
    stored::{amount, elements, integer, storable, stored, text},
};

const UNSTAMPED: [u8; 14] = [
    0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0, 0, 0,
];

pub trait Realm: Clone + 'static {
    type Tenant: Tenant;
    type Group: Identified + Member + 'static;

    const SPACE: &'static [u8];
}

#[derive(Clone)]
pub struct Local;

impl Realm for Local {
    type Tenant = TenantEntry;
    type Group = GroupEntry;

    const SPACE: &'static [u8] = b"\xff/tenant/";
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Handle {
    Id(i64),
    Name(Bytes),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Listed {
    pub name: Bytes,
    pub id: i64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Named<T> {
    pub name: Bytes,
    pub entry: T,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Span {
    pub begin: Bytes,
    pub end: Bytes,
    pub rows: usize,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Stretch<T> {
    pub tenants: Vec<T>,
    pub next: Option<i64>,
}

fn failed<T: 'static>(fault: Fault) -> Operation<T> {
    ready(Err(fault)).boxed_local()
}

#[derive(Clone)]
pub struct Book<X: Deed, R: Realm> {
    transaction: X,
    realm: PhantomData<R>,
}

impl<X: Deed, R: Realm> Book<X, R> {
    pub fn of(transaction: &X) -> Self {
        Self {
            transaction: transaction.clone(),
            realm: PhantomData,
        }
    }

    pub fn transaction(&self) -> &X {
        &self.transaction
    }

    fn key(place: &[u8], rest: &[u8]) -> Bytes {
        [R::SPACE, place, rest].concat().into()
    }

    fn entry_key(id: i64) -> Bytes {
        Self::key(b"map/", &id.to_be_bytes())
    }

    fn name_key(name: &[u8]) -> Bytes {
        Self::key(b"nameIndex/", &tuple::bytes(name))
    }

    fn member_key(group: &[u8], id: i64) -> Bytes {
        let member = [tuple::bytes(group), tuple::of_integer(id)].concat();
        Self::key(b"tenantGroup/tenantIndex/", &member)
    }

    fn group_key(name: &[u8]) -> Bytes {
        Self::key(b"tenantGroup/map/", name)
    }

    fn tombstone_key(id: i64) -> Bytes {
        Self::key(b"tombstones/", &tuple::of_integer(id))
    }

    fn read<T: 'static>(
        &self,
        key: &[u8],
        parse: impl FnOnce(Bytes) -> Result<T, Fault> + 'static,
    ) -> Operation<Option<T>> {
        self.transaction
            .property(key)
            .map(|value| value?.map(parse).transpose())
            .boxed_local()
    }

    pub fn tenant(&self, id: i64) -> Operation<Option<R::Tenant>> {
        self.read(&Self::entry_key(id), |value| stored(&value))
    }

    pub fn id_of(&self, name: &[u8]) -> Operation<Option<i64>> {
        self.read(&Self::name_key(name), |value| integer(&value))
    }

    pub fn perhaps(&self, handle: Handle) -> Operation<Option<R::Tenant>> {
        self.claimed(|| match handle {
            Handle::Id(id) => self.tenant(id),
            Handle::Name(name) => {
                let id = self.id_of(&name);
                let book = self.clone();
                async move {
                    match id.await? {
                        Some(id) => book.tenant(id).await,
                        None => Ok(None),
                    }
                }
                .boxed_local()
            }
        })
    }

    pub fn certain(&self, handle: Handle) -> Operation<R::Tenant> {
        self.perhaps(handle)
            .map(|found| found?.ok_or(Fault::genuine(ErrorCode::TENANT_NOT_FOUND)))
            .boxed_local()
    }

    pub fn write(&self, tenant: &R::Tenant) -> Result<(), Fault> {
        self.transaction
            .set(&Self::entry_key(tenant.id()), &storable(tenant))
    }

    pub fn erase(&self, id: i64) -> Result<(), Fault> {
        self.transaction.erase(&Self::entry_key(id))
    }

    pub fn name(&self, name: &[u8], id: i64) -> Result<(), Fault> {
        self.transaction
            .set(&Self::name_key(name), &tuple::of_integer(id))
    }

    pub fn forget_name(&self, name: &[u8]) -> Result<(), Fault> {
        self.transaction.erase(&Self::name_key(name))
    }

    pub fn touch(&self) -> Result<(), Fault> {
        self.transaction
            .stamp(&Self::key(b"lastModification", b""), &UNSTAMPED)
    }

    pub fn last_id(&self) -> Operation<Option<i64>> {
        self.read(&Self::key(b"lastId", b""), |value| integer(&value))
    }

    pub fn write_last_id(&self, id: i64) -> Result<(), Fault> {
        self.transaction
            .set(&Self::key(b"lastId", b""), &tuple::of_integer(id))
    }

    pub fn count(&self) -> Operation<i64> {
        self.read(&Self::key(b"count", b""), |value| amount(&value))
            .map_ok(Option::unwrap_or_default)
            .boxed_local()
    }

    pub fn add_to_count(&self, change: i64) -> Result<(), Fault> {
        self.transaction.add(&Self::key(b"count", b""), change)
    }

    pub fn group(&self, name: &[u8]) -> Operation<Option<R::Group>> {
        self.read(&Self::group_key(name), |value| stored(&value))
    }

    pub fn write_group(&self, name: &[u8], group: &R::Group) -> Result<(), Fault> {
        self.transaction
            .set(&Self::group_key(name), &storable(group))
    }

    pub fn erase_group(&self, name: &[u8]) -> Result<(), Fault> {
        self.transaction.erase(&Self::group_key(name))
    }

    pub fn join(&self, group: &[u8], id: i64) -> Result<(), Fault> {
        self.transaction.set(&Self::member_key(group, id), b"")
    }

    pub fn part(&self, group: &[u8], id: i64) -> Result<(), Fault> {
        self.transaction.erase(&Self::member_key(group, id))
    }

    fn membership(group: &[u8]) -> [Bytes; 2] {
        [group, &successor(group)]
            .map(|name| Self::key(b"tenantGroup/tenantIndex/", &tuple::bytes(name)))
    }

    pub fn forget_members(&self, group: &[u8]) -> Result<(), Fault> {
        let [begin, end] = Self::membership(group);
        self.transaction
            .clear(&KeyRange::new(begin, end).map_err(Fault::genuine)?)
    }

    pub fn members(&self, group: &[u8], rows: usize) -> Operation<Vec<i64>> {
        let [begin, end] = Self::membership(group);
        self.listed(&Span { begin, end, rows }, |key, _| {
            let place = Self::key(b"tenantGroup/tenantIndex/", b"").len();
            let member = elements(key.slice(place..))?;
            let id = member.last().ok_or(Fault::INTERNAL)?;
            integer(id)
        })
    }

    fn listed<T: 'static>(
        &self,
        span: &Span,
        parse: impl Fn(Bytes, Bytes) -> Result<T, Fault> + 'static,
    ) -> Operation<Vec<T>> {
        match self.transaction.span(span.begin.clone(), span.end.clone()) {
            Ok(range) => self
                .transaction
                .properties(&range, span.rows)
                .map(move |rows| {
                    let rows = rows?.every().into_iter();
                    rows.map(|row| parse(row.key, row.value)).collect()
                })
                .boxed_local(),
            Err(fault) => failed(fault),
        }
    }

    pub fn entries(&self, rows: usize) -> Operation<Vec<R::Tenant>> {
        let entries = KeyRange::starting_with(Self::key(b"map/", b""));
        let span = Span {
            begin: entries.begin().clone(),
            end: entries.end().clone(),
            rows,
        };
        self.listed(&span, |_, value| stored(&value))
    }

    pub fn stretch(&self, first: i64, rows: usize) -> Operation<Stretch<R::Tenant>> {
        let entries = KeyRange::starting_with(Self::key(b"map/", b""));
        let first = Self::entry_key(first);
        match self.transaction.span(first, entries.end().clone()) {
            Ok(range) => self
                .transaction
                .properties(&range, rows)
                .map(|rows| {
                    let parsed = |rows: Vec<Row>| -> Result<Vec<R::Tenant>, Fault> {
                        rows.iter().map(|row| stored(&row.value)).collect()
                    };
                    match rows? {
                        Rows::Complete(rows) => Ok(Stretch {
                            tenants: parsed(rows)?,
                            next: None,
                        }),
                        Rows::Limited(rows) => {
                            let tenants = parsed(rows)?;
                            let next = tenants.last().map(|tenant| tenant.id() + 1);
                            Ok(Stretch { tenants, next })
                        }
                    }
                })
                .boxed_local(),
            Err(fault) => failed(fault),
        }
    }

    pub fn names(&self, span: &Span) -> Operation<Vec<Listed>> {
        let place = Self::key(b"nameIndex/", b"").len();
        self.claimed(|| {
            let span = Span {
                begin: Self::name_key(&span.begin),
                end: Self::name_key(&span.end),
                rows: span.rows,
            };
            self.listed(&span, move |key, value| {
                Ok(Listed {
                    name: text(&key.slice(place..))?,
                    id: integer(&value)?,
                })
            })
        })
    }

    pub fn groups(&self, span: &Span) -> Operation<Vec<Named<R::Group>>> {
        let place = Self::group_key(b"").len();
        self.claimed(|| {
            let span = Span {
                begin: Self::group_key(&span.begin),
                end: Self::group_key(&span.end),
                rows: span.rows,
            };
            self.listed(&span, move |key, value| {
                Ok(Named {
                    name: key.slice(place..),
                    entry: stored(&value)?,
                })
            })
        })
    }

    pub fn known_group(&self, name: &[u8]) -> Operation<Option<R::Group>> {
        self.claimed(|| self.group(name))
    }

    fn claimed<T: 'static>(&self, read: impl FnOnce() -> Operation<T>) -> Operation<T> {
        match self.transaction.claim(Privilege::RawAccess) {
            Ok(()) => read(),
            Err(fault) => failed(fault),
        }
    }

    pub async fn tenants(self, span: Span) -> Result<Vec<R::Tenant>, Fault> {
        let listed = self.names(&span).await?;
        let found = listed
            .into_iter()
            .map(|tenant| self.certain(Handle::Id(tenant.id)));
        every(found).await
    }

    pub fn cleanup(&self) -> Operation<Option<Cleanup>> {
        self.read(&Self::key(b"tombstoneCleanup", b""), |value| stored(&value))
    }

    pub fn write_cleanup(&self, cleanup: &Cleanup) -> Result<(), Fault> {
        self.transaction
            .set(&Self::key(b"tombstoneCleanup", b""), &storable(cleanup))
    }

    pub fn tombstone(&self, id: i64) -> Operation<Option<Bytes>> {
        self.transaction.property(&Self::tombstone_key(id))
    }

    pub fn bury(&self, id: i64) -> Result<(), Fault> {
        self.transaction.set(&Self::tombstone_key(id), b"")
    }

    pub fn latest_tombstone(&self) -> Operation<Option<i64>> {
        let place = Self::key(b"tombstones/", b"");
        let selection = Selection {
            rows: Some(1),
            direction: Direction::Reverse,
            ..Selection::from(&KeyRange::starting_with(place.clone()))
        };
        self.transaction
            .select_properties(&selection)
            .map(move |rows| {
                let latest = rows?.every().into_iter().next();
                latest
                    .map(|row| integer(&row.key[place.len()..]))
                    .transpose()
            })
            .boxed_local()
    }

    pub fn forget_burials(&self) -> Result<(), Fault> {
        let tombstones = KeyRange::starting_with(Self::key(b"tombstones/", b""));
        self.transaction.clear(&tombstones)?;
        self.transaction.erase(&Self::key(b"tombstoneCleanup", b""))
    }

    pub fn forget_last_id(&self) -> Result<(), Fault> {
        self.transaction.erase(&Self::key(b"lastId", b""))
    }

    pub fn forget_history(&self) -> Result<(), Fault> {
        self.transaction.erase(&Self::key(b"count", b""))?;
        self.forget_last_id()?;
        self.forget_burials()?;
        self.transaction.erase(&Self::key(b"lastModification", b""))
    }

    pub fn clear_tombstones_through(&self, id: i64) -> Result<(), Fault> {
        let range = KeyRange::new(Self::tombstone_key(0), Self::tombstone_key(id + 1));
        self.transaction.clear(&range.map_err(Fault::genuine)?)
    }
}
