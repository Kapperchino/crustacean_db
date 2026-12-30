use std::rc::Rc;

use bytes::Bytes;
use crustacean_management::maintenance::{Manner, Scope, end};
use crustacean_native_database::{
    database::NativeDatabase, office::NativeOffice, transaction::NativeTransaction,
};
use crustacean_native_network::{service::Place, station::NativeNetwork};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
    shared::Shared,
};
use crustacean_shard_movement::membership;
use crustacean_shard_teams::{
    fitness::Calling,
    roster::ServerId,
    tracker::Answer,
    vitals::{Change, Health, Recorded, Vacancy, Vitals},
};
use crustacean_transport::{failure::Endurance, station::Availability};
use crustacean_wire::{interface::common::Void, reply::ReplyPromise};
use futures::{FutureExt, future::select};

use super::{
    collection::Collection,
    database::MoveTransaction,
    resident::{Resident, moved_id},
    store::Store,
};
use crate::{insistence::insist_unless_failed, voice::Voice};

const ZONE: &[u8] = b"zoneid";
const AT_ONCE: Endurance = Endurance {
    seconds: 0.0,
    slope: 0.0,
};

async fn first_loss(network: &NativeNetwork, place: Place, breath: f64) -> Result<(), Fault> {
    let host = network.station();
    let mut held = Ok(Void {});
    while held.is_ok() {
        let asked = host.now();
        let hold = |reply| reply;
        held =
            insist_unless_failed::<ReplyPromise<Void>>(network.clone(), place, AT_ONCE, hold).await;
        let rest = asked + breath - host.now();
        if held.is_ok() && rest > 0.0 {
            host.pause(rest, Priority::DATA_DISTRIBUTION).await?;
        }
    }
    Ok(())
}

pub async fn lasting_loss(
    network: NativeNetwork,
    place: Place,
    breath: f64,
    patience: f64,
) -> Result<(), Fault> {
    let failures = network.failures().clone();
    let mut standing = Availability::Available;
    while standing == Availability::Available {
        first_loss(&network, place, breath).await?;
        let host = network.station();
        let expired = host.pause(patience, Priority::DATA_DISTRIBUTION);
        let revived = failures
            .clone()
            .until(place.endpoint(), Availability::Available);
        select(expired, Box::pin(revived)).await.factor_first().0?;
        standing = failures.of_endpoint(place.endpoint());
    }
    Ok(())
}

#[derive(Clone)]
pub struct Pulse {
    collection: Rc<Collection>,
    resident: Rc<Resident>,
    database: NativeDatabase,
    store: Store,
}

impl Pulse {
    pub fn new(
        collection: &Rc<Collection>,
        resident: &Rc<Resident>,
        database: &NativeDatabase,
    ) -> Self {
        Self {
            collection: collection.clone(),
            resident: resident.clone(),
            database: database.clone(),
            store: resident.store(),
        }
    }

    fn place(&self) -> Place {
        self.store.place(&self.store.interface.wait_failure())
    }
}

impl Vitals for Pulse {
    type Host = Voice;
    type Database = NativeDatabase;

    fn host(&self) -> &Voice {
        &self.collection.voice
    }

    fn database(&self) -> NativeDatabase {
        self.database.clone()
    }

    fn server(&self) -> ServerId {
        self.resident.id
    }

    fn calling(&self) -> Calling {
        self.resident.calling()
    }

    fn address(&self) -> String {
        self.place().contact.primary.to_string()
    }

    fn zone(&self) -> Option<Bytes> {
        self.store.attribute(ZONE)
    }

    fn sheltered_zone(&self) -> Option<Bytes> {
        self.collection.shelter.get()
    }

    fn shelter_changed(&self) -> Operation<()> {
        self.collection.shelter.next_change().boxed_local()
    }

    fn is_shelter_settled(&self) -> Answer {
        let ending = self.collection.ending_shelter.borrow();
        let ending = ending.as_ref();
        Answer::from(ending.is_none_or(|ending| ending.promised().outcome().is_some()))
    }

    fn end_shelter(&self) {
        let (office, database) = (NativeOffice::new(&self.database), self.database.clone());
        let ending = Shared::launch(async move {
            end(office, database, Manner::Silent, Scope::Zones)
                .await
                .map(drop)
        });
        self.collection.ending_shelter.replace(Some(ending));
    }

    fn forget_shelter(&self) {
        self.collection.shelter.set(None);
    }

    fn recorded(&self) -> Recorded {
        match self.resident.health.get().map(Health::is_unhealthy) {
            None => Recorded::Nothing,
            Some(Answer::No) => Recorded::Healthy,
            Some(Answer::Yes) => Recorded::Unhealthy,
        }
    }

    fn record(&self, health: Health) {
        self.collection.assess(&self.resident, health);
    }

    fn count_unhealthy(&self, change: Change) {
        let unhealthy = &self.collection.unhealthy;
        unhealthy.set(unhealthy.get() + change as i64);
    }

    fn recruit_again(&self) {
        self.collection.recruiting.fire();
    }

    fn want_teams(&self) {
        self.collection.want_teams();
    }

    fn revived(&self) -> Operation<()> {
        let failures = self.store.network().failures().clone();
        failures
            .until(self.place().endpoint(), Availability::Available)
            .boxed_local()
    }

    fn lost(&self) -> Operation<()> {
        let patience = self.collection.patience;
        let breath = self.collection.settings.delays.heartbeat;
        let network = self.store.network().clone();
        lasting_loss(network, self.place(), breath, patience).boxed_local()
    }

    fn is_available(&self) -> Answer {
        let failures = self.store.network().failures();
        let availability = failures.of_endpoint(self.place().endpoint());
        Answer::from(availability == Availability::Available)
    }

    fn vacancy(&self) -> Vacancy {
        self.collection.settings.vacancy
    }

    fn is_vacant(&self, transaction: &NativeTransaction) -> Operation<Answer> {
        let (voice, transaction) = (self.host().clone(), MoveTransaction(transaction.clone()));
        let server = moved_id(self.resident.id);
        async move {
            let vacancy = membership::vacancy(&voice, &transaction, server).await?;
            Ok(Answer::from(vacancy == membership::Vacancy::Vacant))
        }
        .boxed_local()
    }

    fn shards(&self) -> i32 {
        let ownership = self.collection.ownership.borrow();
        ownership.burden(moved_id(self.resident.id)) as i32
    }
}
