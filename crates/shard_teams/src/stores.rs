use std::future::pending;

use crustacean_backup::database::{Database, Dialect, Privilege, Transaction, persevere};
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};

use crate::{
    fitness::Calling, roster::ServerId, tracker::Answer, vitals::TransactionOf, wiggle::Migration,
};

const METADATA_CHANGE: &[u8] = b"\xff\x02/serverMetadataChanges";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Entries {
    pub listing: Vec<u8>,
    pub metadata: Vec<u8>,
}

pub trait Clerk: 'static {
    type Host: Host;
    type Database: Database;

    fn host(&self) -> &Self::Host;
    fn database(&self) -> Self::Database;
    fn server(&self) -> ServerId;
    fn calling(&self) -> Calling;
    fn identify(&self) -> Operation<()>;
    fn is_unsupported(&self) -> Answer;
    fn draft(&self);
    fn entries(&self) -> Entries;
    fn keep_age(&self, stored: &[u8]) -> Result<(), Fault>;
    fn drafted(&self) -> Vec<u8>;
    fn token(&self) -> String;
    fn is_wanted(&self) -> Answer;
    fn is_retiring(&self) -> Answer;
    fn retire(&self);
    fn enqueue(&self);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Filing {
    Unlisted,
    Filed,
}

async fn file<C: Clerk>(
    clerk: &C,
    transaction: &TransactionOf<C::Database>,
) -> Result<Filing, Fault> {
    let entries = clerk.entries();
    match transaction.get(&entries.listing).await? {
        None => Ok(Filing::Unlisted),
        Some(_) => {
            let stored = transaction.property(&entries.metadata).await?;
            stored.map(|stored| clerk.keep_age(&stored)).transpose()?;
            transaction.set(&entries.metadata, &clerk.drafted())?;
            transaction.set(METADATA_CHANGE, clerk.token().as_bytes())?;
            transaction.commit().await?;
            Ok(Filing::Filed)
        }
    }
}

fn welcome(clerk: &impl Clerk) {
    let twin = (clerk.calling() == Calling::Twin) as i64;
    clerk.host().report(
        Event::info(c"UpdateStorageMetadata")
            .detail(c"Server", clerk.server().short())
            .detail(c"IsTss", twin),
    );
    if clerk.calling() == Calling::Storage {
        if (clerk.is_wanted(), clerk.is_retiring()) == (Answer::No, Answer::No) {
            clerk.retire();
        }
        clerk.enqueue();
    }
}

async fn record(clerk: impl Clerk) -> Result<(), Fault> {
    let transaction = clerk.database().begin(Dialect::ReadsItsWrites);
    clerk.identify().await?;
    match clerk.is_unsupported() {
        Answer::Yes => {
            clerk.host().report(
                Event::error(c"PhysicalShardNotEnabledForShardedRocks")
                    .detail(c"StorageServer", clerk.server().short()),
            );
            Err(Fault::INTERNAL)?
        }
        Answer::No => clerk.draft(),
    }
    let filing = persevere(
        &transaction,
        &[Privilege::SystemKeys],
        async |transaction| file(&clerk, transaction).await,
    )
    .await?;
    match filing {
        Filing::Filed => welcome(&clerk),
        Filing::Unlisted => clerk.host().report(
            Event::info(c"UpdateStorageMetadataNoOp")
                .detail(c"Server", clerk.server().short())
                .detail(c"Reason", "Absent server list item"),
        ),
    }
    Ok(())
}

pub async fn keep_record(clerk: impl Clerk) -> Result<(), Fault> {
    record(clerk).await?;
    pending().await
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Outdated {
    pub server: ServerId,
    pub store: String,
}

pub trait Depot: 'static {
    type Host: Host;

    fn host(&self) -> &Self::Host;
    fn first_delay(&self) -> f64;
    fn servers(&self) -> usize;
    fn calm(&self) -> Operation<()>;
    fn migration(&self) -> Migration;
    fn configured(&self) -> String;
    fn outdated(&self) -> Vec<Outdated>;
    fn condemn(&self, server: ServerId);
}

fn clear(depot: &impl Depot, outdated: &Outdated) {
    let aggressive = depot.migration() == Migration::Aggressive;
    if aggressive {
        depot.condemn(outdated.server);
    }
    depot.host().report(
        Event::info(c"WrongStoreTypeRemover")
            .detail(c"Server", outdated.server.short())
            .detail(c"StoreType", outdated.store.clone())
            .detail(c"ConfiguredStoreType", depot.configured())
            .detail(c"RemovingNow", aggressive as i64),
    );
}

pub async fn clear_outdated(depot: impl Depot) -> Result<(), Fault> {
    let host = depot.host();
    host.pause(depot.first_delay(), Priority::DEFAULT_DELAY)
        .await?;
    host.report(
        Event::info(c"WrongStoreTypeRemoverStart").detail(c"Servers", depot.servers() as i64),
    );
    let mut remaining = Answer::Yes;
    while remaining == Answer::Yes {
        depot.calm().await?;
        let outdated = depot.outdated();
        outdated.iter().for_each(|outdated| clear(&depot, outdated));
        remaining = match (outdated.is_empty(), depot.migration()) {
            (false, Migration::Aggressive) => Answer::Yes,
            _ => Answer::No,
        };
    }
    Ok(())
}
