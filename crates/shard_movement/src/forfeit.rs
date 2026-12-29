use std::{
    cell::RefCell,
    future::{Future, poll_fn},
    pin::pin,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_core::{key::KeyRange, version::Version};
use crustacean_runtime::{
    assertion::asserting,
    event::{Event, Severity},
    fault::Fault,
    host::Host,
    last_first::settled,
};
use futures::future::try_join_all;

use crate::{
    database::{Blank, Database, Dialect, Transaction},
    identity::{Id, describe},
    keyspace::{DATA_MOVES, owned_by},
    lease::{Intent, Lease},
    mover::{Mover, listings, report_failure, start_attempt, tag_book},
    placement::{Holding, Placement, TagBook},
    queue::whole,
    records::{MoveRecord, Phase},
    region_map::{Region, RegionMap, covered},
    transfer::{holding, serving},
};

#[derive(Clone)]
pub struct Forfeit {
    pub server: Id,
    pub heirs: Rc<[Id]>,
    pub lease: Lease,
}

struct Trustee<M: Mover> {
    mover: M,
    order: Forfeit,
    lingering: RefCell<Vec<Event>>,
}

async fn holders<M: Mover>(
    mover: &M,
    transaction: &impl Transaction,
    candidates: &[Id],
    keys: &KeyRange,
) -> Result<Vec<Id>, Fault> {
    let servers: Vec<M::Server> = listings(transaction, candidates.iter().copied())
        .await?
        .iter()
        .map(|listing| mover.server(listing.as_ref().expect("placed servers are listed")))
        .collect::<Result<_, _>>()?;
    let checks = servers
        .iter()
        .map(|server| serving(mover, server, keys, Version(0)));
    let checks: Vec<_> = checks.collect();
    let ids: Vec<Id> = servers
        .iter()
        .map(|server| mover.server_id(server))
        .collect();
    drop(servers);
    let checks = settled(checks).await;
    Ok(ids
        .into_iter()
        .zip(checks)
        .filter(|(_, serving)| *serving)
        .map(|(id, _)| id)
        .collect())
}

impl<M: Mover> Trustee<M> {
    async fn settle(
        &self,
        transaction: &impl Transaction,
        book: &TagBook,
        region: &Region,
    ) -> Result<(), Fault> {
        let mut placement = book.decode(&region.value)?;
        let server = self.order.server;
        let is_other = |id: &Id| *id != server;
        let servers = placement.sources.iter().chain(&placement.destinations);
        match servers.copied().all(|id| is_other(&id)) {
            true => Ok(()),
            false => {
                placement.sources.retain(is_other);
                placement.destinations.retain(is_other);
                if placement.sources.is_empty() && !placement.destinations.is_empty() {
                    self.promote(transaction, &region.keys, &mut placement)
                        .await?;
                }
                match placement.sources.is_empty() {
                    true => self.bequeath(transaction, book, region, &placement).await,
                    false => self.keep(transaction, book, region, placement),
                }
            }
        }
    }

    async fn promote(
        &self,
        transaction: &impl Transaction,
        keys: &KeyRange,
        placement: &mut Placement,
    ) -> Result<(), Fault> {
        let candidates = placement.destinations.clone();
        let found = holders(&self.mover, transaction, &candidates, keys).await?;
        found.into_iter().for_each(|holder| {
            let kind = c"FailedServerAdditionalSourceServer";
            self.mover.report(
                Event::new(Severity::Warning, kind)
                    .about(self.order.server)
                    .detail(c"Range", keys)
                    .detail(c"NewSourceServerFromDest", holder),
            );
            if placement.destination_move == Id::ANONYMOUS_MOVE {
                placement.destinations.retain(|id| *id != holder);
            }
            placement.sources.push(holder);
            placement.source_move = Id::ANONYMOUS_MOVE;
        });
        Ok(())
    }

    fn keep(
        &self,
        transaction: &impl Transaction,
        book: &TagBook,
        region: &Region,
        placement: Placement,
    ) -> Result<(), Fault> {
        self.mover.report(
            Event::new(Severity::Debug, c"FailedServerSetKey")
                .about(self.order.server)
                .detail(c"Key", region.keys.begin())
                .detail(c"ValueSrc", describe(&placement.sources))
                .detail(c"ValueDest", describe(&placement.destinations)),
        );
        let destination_move = match placement.destinations.is_empty() {
            true => Id::NONE,
            false => placement.destination_move,
        };
        let value = match placement.source_move {
            Id::ANONYMOUS_MOVE => book.encode(&placement.sources, &placement.destinations)?,
            _ => Placement {
                destination_move,
                ..placement
            }
            .encode_located(),
        };
        self.place(transaction, region, &value);
        Ok(())
    }

    fn place(&self, transaction: &impl Transaction, region: &Region, value: &Bytes) {
        let key = RegionMap::key_servers().place(region.keys.begin());
        transaction.set(&key, value);
    }

    async fn abandon_move(
        &self,
        transaction: &impl Transaction,
        keys: &KeyRange,
        id: Id,
    ) -> Result<(), Fault> {
        let mover = &self.mover;
        let key = owned_by(DATA_MOVES, id);
        let stored = transaction.get(&key).await?;
        let record = stored.map(|value| mover.decode_move(&value)).transpose()?;
        record.iter().for_each(|record| {
            let kind = c"RemoveRangeFoundDataMove";
            let event = Event::new(Severity::Verbose, kind).about(self.order.server);
            mover.mention(event, |event| {
                event.detail(c"DataMoveMetaData", record.to_string())
            });
        });
        match record {
            Some(record) if record.range() == keys => transaction.clear(&KeyRange::single(key)),
            Some(record) => {
                let abandoned = MoveRecord {
                    phase: Phase::Deleting,
                    ..record
                };
                transaction.set(&key, &mover.encode_move(&abandoned));
            }
            None => mover.report(
                Event::new(Severity::Alarm, c"DataMoveMissing")
                    .about(self.order.server)
                    .detail(c"DataMoveID", id)
                    .detail(c"Range", keys),
            ),
        }
        Ok(())
    }

    async fn bequeath(
        &self,
        transaction: &impl Transaction,
        book: &TagBook,
        region: &Region,
        placement: &Placement,
    ) -> Result<(), Fault> {
        let (mover, heirs) = (&self.mover, &self.order.heirs);
        let keys = &region.keys;
        if heirs.is_empty() {
            mover.report(
                Event::new(Severity::Error, c"ShardLossAllReplicasNoDestinationTeam")
                    .about(self.order.server)
                    .detail(c"Begin", keys.begin())
                    .detail(c"End", keys.end()),
            );
            Err(Fault::violated("a lost shard has a new team"))?;
        }
        match placement.destination_move {
            Id::NONE | Id::ANONYMOUS_MOVE => {}
            id => self.abandon_move(transaction, keys, id).await?,
        }
        let renewed = Id::emptied(mover.random_bits());
        let (value, held) = match mover.rules().encoded_locations.is_on() {
            true => (
                Placement::settled(heirs.to_vec(), renewed).encode_located(),
                Holding::Located(renewed),
            ),
            false => (book.encode(heirs, &[])?, Holding::Empty),
        };
        self.place(transaction, region, &value);
        let lost = placement
            .destinations
            .iter()
            .map(|server| holding(transaction, *server, keys, Holding::Nothing));
        let gained = heirs
            .iter()
            .map(|server| holding(transaction, *server, keys, held));
        try_join_all(lost.chain(gained)).await?;
        let dropped = placement.destinations.as_slice();
        let event = Event::new(Severity::Alarm, c"ShardLossAllReplicasDropShard")
            .about(self.order.server)
            .detail(c"Begin", keys.begin())
            .detail(c"End", keys.end());
        let event = match dropped {
            [] => event,
            _ => event.detail(c"DropedDest", describe(dropped)),
        };
        let event = event.detail(c"NewTeamForDroppedShard", describe(heirs));
        self.lingering.borrow_mut().push(event);
        Ok(())
    }

    async fn batch(&self, transaction: &impl Transaction, begin: &Bytes) -> Result<Bytes, Fault> {
        let (mover, server) = (&self.mover, self.order.server);
        start_attempt(transaction);
        let lease = self.order.lease;
        lease.hold(mover, transaction, Intent::Change).await?;
        let version = transaction.read_version().await?;
        mover.report(
            Event::info(c"RemoveKeysFromFailedServerLocked")
                .unnamed()
                .detail(c"ServerID", server)
                .detail(c"Version", version.0)
                .detail(c"Begin", begin),
        );
        let book = tag_book(mover, transaction).await?;
        let rest = whole().since(begin);
        let regions = RegionMap::key_servers()
            .read(transaction, &rest, mover.rules().portion())
            .await?;
        for region in &regions {
            self.settle(transaction, &book, region).await?;
        }
        let keys = covered(&regions);
        let event = |kind| {
            Event::new(Severity::Debug, kind)
                .about(server)
                .detail(c"Begin", keys.begin())
                .detail(c"End", keys.end())
        };
        mover.report(event(c"FailedServerSetRange"));
        holding(transaction, server, &keys, Holding::Nothing).await?;
        transaction.commit().await?;
        let committed = event(c"FailedServerCommitSuccess");
        mover.report(committed.detail(c"CommitVersion", transaction.committed_version().0));
        Ok(keys.end().clone())
    }

    async fn persevere(&self, begin: &Bytes) -> Result<Bytes, Fault> {
        let mover = &self.mover;
        let transaction = mover.database().begin_untraced(Dialect::Native);
        let mut outcome = asserting(self.batch(&transaction, begin)).await;
        while let Err(fault) = outcome {
            let failed = Event::info(c"FailedServerError").about(self.order.server);
            report_failure(mover, failed, fault);
            transaction.recover(fault).await?;
            outcome = asserting(self.batch(&transaction, begin)).await;
        }
        outcome
    }

    async fn settle_all(&self) -> Result<(), Fault> {
        let mut begin = whole().begin().clone();
        while begin < *whole().end() {
            begin = self.persevere(&begin).await?;
        }
        Ok(())
    }

    fn report_lingering(&self) {
        let events = self.lingering.take().into_iter().rev();
        events.for_each(|event| self.mover.report(event));
    }
}

pub async fn forfeit<M: Mover>(mover: M, order: Forfeit) -> Result<(), Fault> {
    mover.database().spend(Blank::Transaction);
    let trustee = Trustee {
        mover,
        order,
        lingering: RefCell::default(),
    };
    let mut settling = pin!(trustee.settle_all());
    poll_fn(|context| {
        let settled = settling.as_mut().poll(context);
        trustee.report_lingering();
        settled
    })
    .await
}
