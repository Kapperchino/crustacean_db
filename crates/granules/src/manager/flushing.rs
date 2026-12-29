use std::cell::RefCell;

use crustacean_backup::{
    database::{Database, Dialect, Transaction, persevere},
    uid::Uid,
};
use crustacean_blob::lineage::GranuleId;
use crustacean_core::{error::ErrorCode, key::KeyRange, version::Version};
use crustacean_runtime::fault::Fault;

use crate::{
    manager::{
        desk::{Desk, SYSTEM_WRITER},
        halting::{Halted, unless_moot},
        world::{Peer, Work, World},
    },
    records::{MAPPING, decoded_owner, worker_key},
    regions::{Portion, Regions, Remainder},
    shelves::{Purging, purging},
    worker::world::{After, FlushRequest},
};

const UNMAPPED: Fault = Fault::genuine(ErrorCode::BLOB_GRANULE_TRANSACTION_TOO_OLD);
const UNANSWERED: Fault = Fault::genuine(ErrorCode::BLOB_GRANULE_REQUEST_FAILED);
const PORTION: Portion = Portion {
    rows: 64,
    bytes: None,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Flush {
    Finished,
    Purged,
}

fn may_ask_again(fault: Fault) -> bool {
    [
        ErrorCode::WRONG_SHARD_SERVER,
        ErrorCode::REQUEST_MAYBE_DELIVERED,
        ErrorCode::BROKEN_PROMISE,
        ErrorCode::CONNECTION_FAILED,
    ]
    .contains(&fault.code)
}

impl<W: World> Desk<W> {
    async fn peer_named(&self, transaction: &Work<W>, worker: Uid) -> Result<W::Peer, Fault> {
        match self.world.known_peer(worker) {
            Some(peer) => Ok(peer),
            None => {
                let stored = transaction.get(&worker_key(worker)).await?;
                let peer = self.world.peer(&stored.ok_or(UNANSWERED)?)?;
                self.world.remember_peer(&peer);
                Ok(peer)
            }
        }
    }

    async fn flush_portion(
        &self,
        transaction: &Work<W>,
        remaining: &RefCell<KeyRange>,
        request: &FlushRequest,
    ) -> Result<(), Fault> {
        let wanted = remaining.borrow().clone();
        let mapped = Regions::read(transaction, MAPPING, &wanted, PORTION).await?;
        let mut responses = Vec::with_capacity(mapped.boundaries.len());
        for ends in mapped.boundaries.windows(2) {
            let owner = match ends[0].value.is_empty() {
                true => Uid::default(),
                false => decoded_owner(&ends[0].value)?,
            };
            let owner = owner.is_valid().then_some(owner).ok_or(UNMAPPED)?;
            let peer = self.peer_named(transaction, owner).await?;
            let range =
                KeyRange::new(ends[0].key.clone(), ends[1].key.clone()).map_err(Fault::genuine)?;
            let request = FlushRequest {
                range: range.clone(),
                ..request.clone()
            };
            responses.push((range, peer.flush(&request)));
        }
        for (range, response) in responses {
            match response.await {
                Err(fault) if may_ask_again(fault) => {
                    remaining.replace(wanted.since(range.begin()));
                    Err(UNANSWERED)
                }
                settled => settled,
            }?;
        }
        let reached = match (mapped.remainder, mapped.boundaries.last()) {
            (Remainder::More, Some(last)) => last.key.clone(),
            (Remainder::Nothing, _) | (Remainder::More, None) => wanted.end().clone(),
        };
        remaining.replace(wanted.since(&reached));
        Ok(())
    }

    async fn leave_purged(
        &self,
        transaction: &Work<W>,
        granule: GranuleId,
        range: &KeyRange,
    ) -> Result<(), Halted> {
        match purging(transaction, range).await? {
            Purging::Untouched => Ok(()),
            Purging::Partial | Purging::Complete => {
                self.world.report(
                    self.event(c"GranuleFlushCancelledForcePurge")
                        .detail(c"KeyRange", range),
                );
                self.destroy_feed(transaction, granule, range).await?;
                transaction.commit().await?;
                Err(Halted::Moot)
            }
        }
    }

    pub async fn flush_for_merge(
        &self,
        granule: GranuleId,
        range: &KeyRange,
        version: Version,
    ) -> Result<Flush, Fault> {
        let transaction = self.world.database().begin(Dialect::Native);
        let request = FlushRequest {
            epoch: self.epoch.get(),
            range: range.clone(),
            version,
            after: After::Nothing,
        };
        let remaining = RefCell::new(range.clone());
        let mut flush = Some(());
        while flush.is_some() && !remaining.borrow().is_empty() {
            flush = persevere(&transaction, SYSTEM_WRITER, async |transaction| {
                unless_moot(
                    async {
                        self.leave_purged(transaction, granule, range).await?;
                        self.flush_portion(transaction, &remaining, &request)
                            .await?;
                        Ok(())
                    }
                    .await,
                )
            })
            .await?;
        }
        Ok(match flush {
            Some(()) => Flush::Finished,
            None => Flush::Purged,
        })
    }

    pub async fn flush_everything(&self, range: &KeyRange, version: Version) -> Result<(), Fault> {
        let transaction = self.world.database().begin(Dialect::Native);
        let request = FlushRequest {
            epoch: self.epoch.get(),
            range: range.clone(),
            version,
            after: After::Nothing,
        };
        let remaining = RefCell::new(range.clone());
        while !remaining.borrow().is_empty() {
            persevere(&transaction, SYSTEM_WRITER, async |transaction| {
                self.flush_portion(transaction, &remaining, &request).await
            })
            .await?;
        }
        Ok(())
    }
}
