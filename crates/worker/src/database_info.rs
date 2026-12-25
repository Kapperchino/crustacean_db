use std::cmp::Ordering;

use crustacean_runtime::event::{Event, Reporter};
use crustacean_wire::uid::Uid;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Edition {
    pub generation: i64,
    pub controller: Uid,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Receipt {
    Outdated,
    FromAnotherController,
    New,
    Known,
}

impl Edition {
    pub fn received(self, held: Self, controller: Option<Uid>) -> Receipt {
        let current = |edition: Self| controller == Some(edition.controller);
        match self.generation.cmp(&held.generation) {
            Ordering::Less if self.controller == held.controller => Receipt::Outdated,
            _ if !current(self) => Receipt::FromAnotherController,
            Ordering::Greater => Receipt::New,
            _ if !current(held) => Receipt::New,
            _ => Receipt::Known,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Roll {
    pub change: Uid,
    pub generation: i64,
    pub master: Uid,
    pub ratekeeper: Uid,
    pub data_distributor: Uid,
    pub blob_manager: Uid,
    pub blob_migrator: Uid,
    pub encrypt_key_proxy: Uid,
}

impl Roll {
    pub fn announced(&self) -> Event {
        [
            (c"MasterID", self.master),
            (c"RatekeeperID", self.ratekeeper),
            (c"DataDistributorID", self.data_distributor),
            (c"BlobManagerID", self.blob_manager),
            (c"BlobMigratorID", self.blob_migrator),
            (c"EncryptKeyProxyID", self.encrypt_key_proxy),
        ]
        .into_iter()
        .fold(
            Event::info(c"GotServerDBInfoChange")
                .by(Reporter::Nobody)
                .detail(c"ChangeID", self.change.abbreviated())
                .detail(c"InfoGeneration", self.generation),
            |event, (name, id)| event.detail(name, id.abbreviated()),
        )
    }
}
