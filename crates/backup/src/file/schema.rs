use std::marker::PhantomData;

use bytes::Bytes;
use crustacean_core::{error::ErrorCode, key::KeyRange, version::Version};
use crustacean_runtime::fault::Fault;

use crate::{
    config::{packed_number, unpacked_number},
    database::{Isolation, Row, Rows, Selection, Transaction},
    packed::{Element, Packed},
    task_bucket::task::Task,
    wire::Reader,
};

pub const MISSING: Fault = Fault::genuine(ErrorCode(2400));

pub trait Stored: Sized + 'static {
    fn packed(&self) -> Bytes;
    fn unpacked(value: &Bytes) -> Result<Self, Fault>;
}

impl Stored for i64 {
    fn packed(&self) -> Bytes {
        packed_number(*self)
    }

    fn unpacked(value: &Bytes) -> Result<Self, Fault> {
        unpacked_number(value)
    }
}

impl Stored for Version {
    fn packed(&self) -> Bytes {
        self.0.packed()
    }

    fn unpacked(value: &Bytes) -> Result<Self, Fault> {
        i64::unpacked(value).map(Self)
    }
}

impl Stored for bool {
    fn packed(&self) -> Bytes {
        i64::from(*self).packed()
    }

    fn unpacked(value: &Bytes) -> Result<Self, Fault> {
        i64::unpacked(value).map(|number| number == 1)
    }
}

impl Stored for Bytes {
    fn packed(&self) -> Bytes {
        Self::from(&Packed(vec![Element::Text(self.clone())]))
    }

    fn unpacked(value: &Bytes) -> Result<Self, Fault> {
        Packed::try_from(value)?.element(0)?.text().cloned()
    }
}

impl Stored for KeyRange {
    fn packed(&self) -> Bytes {
        [self.begin().packed(), self.end().packed()].concat().into()
    }

    fn unpacked(value: &Bytes) -> Result<Self, Fault> {
        let range = Packed::try_from(value)?;
        let [begin, end] = [range.element(0)?.text()?, range.element(1)?.text()?];
        Self::new(begin.clone(), end.clone()).map_err(Fault::genuine)
    }
}

pub struct Property<T> {
    pub key: Bytes,
    kind: PhantomData<T>,
}

impl<T: Stored> Property<T> {
    pub fn at(key: Bytes) -> Self {
        Self {
            key,
            kind: PhantomData,
        }
    }

    pub async fn get(self, transaction: &impl Transaction) -> Result<Option<T>, Fault> {
        let value = transaction.property(&self.key).await?;
        value.as_ref().map(T::unpacked).transpose()
    }

    pub async fn demand(self, transaction: &impl Transaction) -> Result<T, Fault> {
        self.get(transaction).await?.ok_or(MISSING)
    }

    pub async fn glance(self, transaction: &impl Transaction) -> Result<T, Fault> {
        let value = transaction.glance(&self.key).await?.ok_or(MISSING)?;
        T::unpacked(&value)
    }

    pub fn set(&self, transaction: &impl Transaction, value: &T) -> Result<(), Fault> {
        transaction.set(&self.key, &value.packed())
    }

    pub fn clear(&self, transaction: &impl Transaction) -> Result<(), Fault> {
        transaction.clear(&KeyRange::single(self.key.clone()))
    }
}

pub struct Tally(Bytes);

fn count_in(value: Option<Bytes>) -> Result<Option<i64>, Fault> {
    value
        .map(|value| Reader::new(&value).array().map(i64::from_le_bytes))
        .transpose()
}

impl Tally {
    pub fn at(key: Bytes) -> Self {
        Self(key)
    }

    pub async fn get(self, transaction: &impl Transaction) -> Result<Option<i64>, Fault> {
        let value = transaction.property(&self.0).await?;
        count_in(value)
    }

    pub async fn glance(self, transaction: &impl Transaction) -> Result<i64, Fault> {
        let value = transaction.glance(&self.0).await?;
        count_in(value).map(Option::unwrap_or_default)
    }

    pub fn set(&self, transaction: &impl Transaction, count: i64) -> Result<(), Fault> {
        transaction.set(&self.0, &count.to_le_bytes())
    }

    pub fn clear(&self, transaction: &impl Transaction) -> Result<(), Fault> {
        transaction.clear(&KeyRange::single(self.0.clone()))
    }

    pub fn add(&self, transaction: &impl Transaction, amount: i64) -> Result<(), Fault> {
        transaction.add(&self.0, amount)
    }
}

pub struct Entry<K, V> {
    pub key: K,
    pub value: V,
}

pub enum Page<K, V> {
    Last(Vec<Entry<K, V>>),
    Partial(Vec<Entry<K, V>>),
}

impl<K, V> Page<K, V> {
    pub fn into_entries(self) -> Vec<Entry<K, V>> {
        match self {
            Self::Last(entries) | Self::Partial(entries) => entries,
        }
    }
}

pub struct Directory<K, V> {
    prefix: Bytes,
    kind: PhantomData<(K, V)>,
}

impl<K: Stored, V: Stored> Directory<K, V> {
    pub fn at(prefix: Bytes) -> Self {
        Self {
            prefix,
            kind: PhantomData,
        }
    }

    pub fn key(&self, name: &K) -> Bytes {
        [self.prefix.as_ref(), &name.packed()].concat().into()
    }

    pub fn entry(&self, name: &K) -> Property<V> {
        Property::at(self.key(name))
    }

    pub fn range(&self) -> KeyRange {
        KeyRange::starting_with(self.prefix.clone())
    }

    pub async fn page(
        &self,
        transaction: &impl Transaction,
        range: &KeyRange,
        rows: usize,
    ) -> Result<Page<K, V>, Fault> {
        match transaction.properties(range, rows).await? {
            Rows::Complete(rows) => self.entries(&rows).map(Page::Last),
            Rows::Limited(rows) => self.entries(&rows).map(Page::Partial),
        }
    }

    pub async fn all(
        &self,
        transaction: &impl Transaction,
        rows: i32,
        isolation: Isolation,
    ) -> Result<Vec<Entry<K, V>>, Fault> {
        let selection = Selection {
            rows: Some(rows),
            isolation,
            ..Selection::from(&self.range())
        };
        self.entries(&Vec::from(transaction.select(&selection).await?))
    }

    pub fn clear(&self, transaction: &impl Transaction) -> Result<(), Fault> {
        transaction.clear(&self.range())
    }

    fn entries(&self, rows: &[Row]) -> Result<Vec<Entry<K, V>>, Fault> {
        rows.iter()
            .map(|row| {
                Ok(Entry {
                    key: K::unpacked(&row.key.slice(self.prefix.len()..))?,
                    value: V::unpacked(&row.value)?,
                })
            })
            .collect()
    }
}

pub struct Listing<T> {
    pub items: Vec<T>,
    pub extent: Extent,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Extent {
    Whole,
    Part,
}

pub struct Collection<T> {
    prefix: Bytes,
    kind: PhantomData<T>,
}

impl<T: Stored> Collection<T> {
    pub fn at(prefix: Bytes) -> Self {
        Self {
            prefix,
            kind: PhantomData,
        }
    }

    pub fn insert(&self, transaction: &impl Transaction, item: &T) -> Result<usize, Fault> {
        let key = self.key(item);
        transaction.set(&key, b"").map(|()| key.len())
    }

    pub fn clear(&self, transaction: &impl Transaction) -> Result<(), Fault> {
        transaction.clear(&KeyRange::starting_with(self.prefix.clone()))
    }

    pub async fn list(
        &self,
        transaction: &impl Transaction,
        from: Option<&T>,
        rows: usize,
    ) -> Result<Listing<T>, Fault> {
        let whole = KeyRange::starting_with(self.prefix.clone());
        let begin = from.map_or(self.prefix.clone(), |item| self.key(item));
        let range = KeyRange::new(begin, whole.end().clone()).map_err(Fault::genuine)?;
        let (rows, extent) = match transaction.properties(&range, rows).await? {
            Rows::Complete(rows) => (rows, Extent::Whole),
            Rows::Limited(rows) => (rows, Extent::Part),
        };
        let items = rows
            .iter()
            .map(|row| T::unpacked(&row.key.slice(self.prefix.len()..)));
        Ok(Listing {
            items: items.collect::<Result<_, Fault>>()?,
            extent,
        })
    }

    fn key(&self, item: &T) -> Bytes {
        [self.prefix.as_ref(), &item.packed()].concat().into()
    }
}

pub struct Parameter<T> {
    name: &'static str,
    kind: PhantomData<T>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Setting {
    pub name: &'static str,
    pub value: Bytes,
}

impl<T: Stored> Parameter<T> {
    pub const fn named(name: &'static str) -> Self {
        Self {
            name,
            kind: PhantomData,
        }
    }

    pub fn find(&self, task: &impl Task) -> Result<Option<T>, Fault> {
        task.find(self.name.as_bytes())
            .as_ref()
            .map(T::unpacked)
            .transpose()
    }

    pub fn demand(&self, task: &impl Task) -> Result<T, Fault> {
        T::unpacked(&task.demand(self.name.as_bytes()))
    }

    pub fn set(&self, task: &impl Task, value: &T) {
        task.set(self.name.as_bytes(), &value.packed());
    }

    pub fn to(&self, value: &T) -> Setting {
        Setting {
            name: self.name,
            value: value.packed(),
        }
    }
}
