use std::collections::BTreeSet;

use bytes::Bytes;
use crustacean_core::key::KeyRange;
use crustacean_runtime::{
    assertion::asserting,
    fault::Fault,
    host::{Host, Hosted, Operation},
    priority::Priority,
    promise::Promise,
};
use futures::future::{Either, select};

use crate::{
    database::{Database, Dialect, Isolation, Privilege, Transaction, persist},
    identity::Id,
    jobs::Job,
    keyspace::{CACHE_SERVERS, all_under, owned_by, owner_in},
    mover::everything,
};

const PERIOD: f64 = 5.0;

pub trait CacheKeeper: Hosted {
    type Database: Database;
    type Cache: 'static;

    fn database(&self) -> &Self::Database;
    fn cache(&self, listing: &Bytes) -> Result<Self::Cache, Fault>;
    fn loss(&self, cache: &Self::Cache) -> Operation<()>;
}

async fn strike<K: CacheKeeper>(keeper: K, id: Id, cache: K::Cache) -> Result<(), Fault> {
    let transaction = keeper.database().begin(Dialect::Native);
    keeper.loss(&cache).await?;
    persist(&transaction, async |transaction| {
        transaction.claim(Privilege::ChangeSystemKeys);
        transaction.guard_reads(&all_under(CACHE_SERVERS));
        transaction.clear(&KeyRange::single(owned_by(CACHE_SERVERS, id)));
        transaction.commit().await
    })
    .await
}

struct Roll<K: CacheKeeper> {
    keeper: K,
    known: BTreeSet<Id>,
    vigils: Vec<Job>,
    trouble: Promise<()>,
}

impl<K: CacheKeeper> Roll<K> {
    fn watch(&mut self, id: Id, listing: &Bytes) -> Result<(), Fault> {
        let cache = self.keeper.cache(listing)?;
        let (keeper, trouble) = (self.keeper.clone(), self.trouble.clone());
        self.vigils.push(Job::start(async move {
            let outcome = asserting(strike(keeper, id, cache)).await;
            if outcome.is_err() {
                trouble.settle(outcome);
            }
            outcome
        }));
        Ok(())
    }

    async fn call(&mut self, transaction: &impl Transaction) -> Result<(), Fault> {
        transaction.claim(Privilege::ChangeSystemKeys);
        let listed = transaction
            .select(&everything(CACHE_SERVERS, Isolation::Serializable))
            .await?;
        let rows = listed.complete().iter();
        let present = rows
            .map(|row| {
                let id = owner_in(CACHE_SERVERS, &row.key);
                if !self.known.contains(&id) {
                    self.watch(id, &row.value)?;
                }
                Ok(id)
            })
            .collect::<Result<_, _>>()?;
        self.known = present;
        self.vigils.retain(Job::is_running);
        transaction.reset();
        let period = self.keeper.pause(PERIOD, Priority::DEFAULT_DELAY);
        match select(period, self.trouble.promised()).await {
            Either::Left((waited, _)) => waited,
            Either::Right((trouble, _)) => trouble,
        }
    }
}

pub async fn watch_caches<K: CacheKeeper>(keeper: K) -> Result<(), Fault> {
    let transaction = keeper.database().begin(Dialect::Native);
    let mut roll = Roll {
        keeper,
        known: BTreeSet::new(),
        vigils: Vec::new(),
        trouble: Promise::default(),
    };
    loop {
        let called = roll.call(&transaction).await;
        if let Err(fault) = called {
            transaction.recover(fault).await?;
        }
    }
}
