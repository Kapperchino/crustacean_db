use std::{cell::RefCell, rc::Rc};

use bytes::Bytes;
use crustacean_core::version::Version;
use crustacean_native_database::database::NativeDatabase;
use crustacean_native_network::service::Place;
use crustacean_runtime::{
    eventual::Eventual,
    fault::Fault,
    host::{Host, Operation},
    promise::Promised,
};
use crustacean_shard_movement::{
    keyspace::{SERVER_LIST, owned_by},
    membership::{Dismissal, dismiss},
    mover::Mover,
};
use crustacean_shard_teams::{
    fitness::Calling,
    guarding::{Aptitude, Arrival, Listing, Neighbour, Prospects, Stores, Ward, guard},
    metering::{Standing as Punctuality, keep_measuring},
    roster::ServerId,
    stores::{Clerk, Entries},
    tracker::Answer,
    wiggle_queue::{Candidate, Setup},
};
use crustacean_wire::{
    interface::{
        management::StorageMetadata,
        settings::{StoreKind, StoreType},
    },
    reply::ReplyPromise,
    uid::Uid,
};
use futures::{
    FutureExt, TryFutureExt,
    future::{pending, select_all},
};

use super::{
    collection::{Collection, Origin},
    gauge::Beat,
    mover::{recorded, versioned},
    pulse::Pulse,
    resident::{OPTIMAL_FITNESS, Resident, engine_name, moved_id, server_id},
    stock::Tenant,
};
use crate::{
    insistence::{insist, unless_gone},
    voice::Voice,
};

const ZONE: &[u8] = b"zoneid";

struct Guard {
    collection: Rc<Collection>,
    resident: Rc<Resident>,
    changes: RefCell<Vec<Operation<()>>>,
    arrival: RefCell<Promised<Tenant>>,
}

pub fn post(collection: &Rc<Collection>, resident: &Rc<Resident>, added: Version) {
    let post = Guard {
        collection: collection.clone(),
        resident: resident.clone(),
        changes: RefCell::default(),
        arrival: RefCell::new(resident.next_arrival()),
    };
    resident.follow(Eventual::launch(guard(post, added)));
}

fn token(tenant: &Tenant) -> ServerId {
    server_id(tenant.store.interface.wait_failure().endpoint.token)
}

impl Guard {
    fn database(&self) -> NativeDatabase {
        self.collection.mover.database().0.clone()
    }

    fn arrived(&self) -> Tenant {
        let arrival = self.arrival.borrow().outcome();
        let arrived = arrival.and_then(Result::ok);
        arrived.expect("the interface has arrived")
    }

    fn expect(&self, change: Promised<()>) {
        self.changes.borrow_mut().push(change.boxed_local());
    }
}

impl Ward for Guard {
    type Host = Voice;
    type Vitals = Pulse;
    type Clerk = Register;

    fn host(&self) -> &Voice {
        &self.collection.voice
    }

    fn vitals(&self) -> Pulse {
        Pulse::new(&self.collection, &self.resident, &self.database())
    }

    fn clerk(&self) -> Register {
        Register {
            collection: self.collection.clone(),
            resident: self.resident.clone(),
            database: self.database(),
            draft: RefCell::new(StorageMetadata {
                created: 0.0,
                store: StoreType {
                    kind: StoreKind::Undecided,
                },
            }),
        }
    }

    fn server(&self) -> ServerId {
        self.resident.id
    }

    fn calling(&self) -> Calling {
        self.resident.calling()
    }

    fn primary(&self) -> Answer {
        self.collection.primary()
    }

    fn measured(&self) -> Operation<()> {
        let measuring = Eventual::launch(keep_measuring(Beat {
            collection: self.collection.clone(),
            resident: self.resident.clone(),
            database: self.database(),
        }));
        async move { measuring.clone().into_future().await }.boxed_local()
    }

    fn desired_teams(&self) -> usize {
        self.collection.charter.goals().teams_per_server()
    }

    fn is_lagging(&self) -> Answer {
        let is_behind = self.resident.lag.get() == Punctuality::Lagging;
        match self.collection.spares_laggards.get() {
            Answer::Yes => Answer::No,
            Answer::No => Answer::from(is_behind),
        }
    }

    fn is_local(&self) -> Answer {
        Answer::from(self.collection.is_local(&self.resident))
    }

    fn is_well_placed(&self) -> Answer {
        let locality = self.resident.locality();
        Answer::from(self.collection.charter.places(&locality))
    }

    fn is_store_due(&self) -> Answer {
        self.resident.store_due.get()
    }

    fn address(&self) -> String {
        self.resident.address().to_string()
    }

    fn process(&self) -> String {
        self.resident.process()
    }

    fn shards(&self) -> usize {
        let ownership = self.collection.ownership.borrow();
        ownership.burden(moved_id(self.resident.id))
    }

    fn neighbours(&self) -> Vec<Neighbour> {
        let everyone = self.collection.everyone();
        let ownership = self.collection.ownership.borrow();
        let address = self.resident.address();
        let others = everyone.iter();
        let others = others.filter(|other| other.id != self.resident.id);
        let near = others.filter(|other| other.address() == address);
        near.map(|other| {
            let health = other.health.get();
            Neighbour {
                server: other.id,
                shards: ownership.burden(moved_id(other.id)),
                failed: health.map_or(Answer::Yes, |health| health.failed),
                undesired: health.map_or(Answer::No, |health| health.undesired),
            }
        })
        .collect()
    }

    fn rouse(&self, servers: &[ServerId]) {
        let roused = servers.iter().filter_map(|id| self.collection.find(*id));
        let roused: Vec<Rc<Resident>> = roused.collect();
        roused.iter().for_each(|resident| resident.rouse());
    }

    fn aptitude(&self) -> Aptitude {
        let fitness = self.resident.fitness();
        Aptitude {
            fitness,
            optimal_teams: self.collection.optimal_teams.get() as i32,
            unfit: Answer::from(fitness > OPTIMAL_FITNESS),
        }
    }

    fn listings(&self) -> Vec<Listing> {
        let covering = self.resident.exclusions().into_iter();
        covering
            .map(|address| Listing {
                ban: self.collection.ban_of(address).get(),
                address: address.to_string(),
            })
            .collect()
    }

    fn wiggling(&self) -> Option<ServerId> {
        self.collection.wiggling.get()
    }

    fn expect_nothing(&self) {
        self.changes.take();
    }

    fn expect_neighbour(&self, server: ServerId) {
        let neighbour = self.collection.find(server);
        neighbour
            .into_iter()
            .for_each(|neighbour| self.expect(neighbour.health.next_change()));
    }

    fn expect_optimal_teams(&self) {
        self.expect(self.collection.none_optimal.next_change());
    }

    fn expect_listings(&self) {
        let covering = self.resident.exclusions().into_iter();
        covering.for_each(|address| {
            self.expect(self.collection.ban_of(address).next_change());
        });
    }

    fn expected(&self) -> Operation<()> {
        let changes = self.changes.borrow_mut().drain(..).collect::<Vec<_>>();
        match changes.is_empty() {
            true => pending().boxed_local(),
            false => async move { select_all(changes).await.0 }.boxed_local(),
        }
    }

    fn is_enabled(&self) -> Answer {
        Answer::from(self.collection.mover.is_enabled())
    }

    fn expel(&self) {
        self.collection.expelled.settle(Ok(self.resident.id));
    }

    fn recruit_again(&self) {
        self.collection.recruiting.fire();
    }

    fn want_teams(&self) {
        self.collection.want_teams();
    }

    fn build_again(&self) {
        self.collection.build_again();
    }

    fn prospects(&self) -> Prospects {
        let roster = self.collection.roster.borrow();
        Prospects {
            teams: roster.teams_of(self.resident.id).len(),
            last_build_failed: self.collection.has_failed_build(),
        }
    }

    fn released(&self) -> Operation<()> {
        let released = [
            self.resident.pair_removed(),
            self.resident.killed.promised(),
        ];
        async move { select_all(released).await.0 }.boxed_local()
    }

    fn finish_update(&self) {
        self.resident.measured.settle(Ok(()));
    }

    fn remove(&self) -> Operation<()> {
        let mover = self.collection.mover.clone();
        let dismissal = Dismissal {
            server: moved_id(self.resident.id),
            pair: self.resident.pair.map(moved_id),
            lease: self.collection.lease,
        };
        dismiss(mover, dismissal).boxed_local()
    }

    fn depart(&self) {
        self.resident.removed.settle(Ok(()));
        let removed = match self.resident.pair {
            None => &self.collection.removed,
            Some(_) => &self.collection.removed_twins,
        };
        removed.put(self.resident.id);
    }

    fn moved(&self) -> Operation<()> {
        self.arrival.borrow().clone().map_ok(drop).boxed_local()
    }

    fn arrival(&self) -> Arrival {
        let (arrived, last) = (self.arrived(), self.resident.tenant());
        let [new, old] = [&arrived, &last].map(|tenant| {
            tenant
                .store
                .place(&tenant.store.interface.wait_failure())
                .contact
                .primary
        });
        let localities =
            [&arrived, &last].map(|tenant| tenant.store.interface.locality.entries.clone());
        let zones = [&arrived, &last].map(|tenant| tenant.store.attribute(ZONE));
        Arrival {
            token: token(&arrived),
            last_token: token(&last),
            address_changed: Answer::from(new != old),
            locality_changed: Answer::from(localities[0] != localities[1]),
            zone_changed: Answer::from(zones[0] != zones[1]),
        }
    }

    fn adopt(&self) {
        self.resident.adopt(self.arrived());
        let locality = self.resident.locality();
        let mut roster = self.collection.roster.borrow_mut();
        roster.relocate(self.resident.id, locality);
    }

    fn residents(&self) -> usize {
        self.collection.neighbours_on_machine(self.resident.id)
    }

    fn raze_machine(&self) {
        self.collection.remove_machine(self.resident.id);
    }

    fn leave_machine(&self) {
        self.collection.roster.borrow_mut().leave(self.resident.id);
    }

    fn find_machine(&self) {
        self.collection.roster.borrow_mut().house(self.resident.id);
    }

    fn rehouse(&self, zone_changed: Answer) -> Answer {
        let collection = &self.collection;
        let squads = collection.squads_of(self.resident.id);
        let (sound, bad): (Vec<_>, Vec<_>) = squads
            .into_iter()
            .partition(|squad| collection.satisfies(&squad.servers) == Answer::Yes);
        if zone_changed == Answer::Yes {
            sound
                .iter()
                .for_each(|squad| collection.settle_team(squad, Origin::Recorded));
        }
        collection.roster.borrow_mut().redraw();
        bad.iter().for_each(|squad| {
            collection.remove_team(squad);
            collection.add_team(&squad.servers, Origin::Recorded);
        });
        Answer::from(!bad.is_empty())
    }

    fn is_discarding(&self) -> Answer {
        Answer::from(!self.collection.discarding.borrow().is_settled())
    }

    fn discard(&self) {
        self.collection.clear_misfits();
    }

    fn follow_moves(&self) {
        self.arrival.replace(self.resident.next_arrival());
    }

    fn store_condemned(&self) -> Operation<()> {
        self.resident.store_due.next_change().boxed_local()
    }

    fn stores(&self) -> Stores {
        Stores {
            held: engine_name(self.resident.store_kind.get()).to_owned(),
            configured: engine_name(self.collection.charter.engine).to_owned(),
        }
    }

    fn roused(&self) -> Operation<()> {
        self.resident.roused().boxed_local()
    }

    fn rest(&self) {
        self.resident.rest();
    }

    fn lag_changed(&self) -> Operation<()> {
        self.resident.lag.next_change().boxed_local()
    }

    fn lag_policy_changed(&self) -> Operation<()> {
        self.collection.spares_laggards.next_change().boxed_local()
    }

    fn queue_changed(&self) -> Operation<()> {
        self.resident.long_queue.next_change().boxed_local()
    }

    fn queue(&self) -> i64 {
        self.resident.long_queue.get()
    }

    fn queue_threshold(&self) -> i64 {
        i64::MAX
    }

    fn rebalance(&self) {}

    fn trace_teams(&self) {
        self.collection.report_teams();
    }

    fn hears_faults(&self) -> Answer {
        Answer::from(!self.collection.tracking.is_settled())
    }

    fn complain(&self, fault: Fault) {
        self.collection.tracking.settle(Err(fault));
    }
}

struct Register {
    collection: Rc<Collection>,
    resident: Rc<Resident>,
    database: NativeDatabase,
    draft: RefCell<StorageMetadata>,
}

impl Clerk for Register {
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

    fn identify(&self) -> Operation<()> {
        let (resident, store) = (self.resident.clone(), self.resident.store());
        let place: Place = store.place(&store.interface.get_store_type());
        let network = store.network().clone();
        async move {
            let asked = insist::<ReplyPromise<StoreType>>(network, place, |reply| reply);
            let held = unless_gone(asked.await).await?;
            resident.store_kind.set(held.kind);
            Ok(())
        }
        .boxed_local()
    }

    fn is_unsupported(&self) -> Answer {
        Answer::from(self.resident.store_kind.get() == StoreKind::SsdShardedRocksDb)
    }

    fn draft(&self) {
        self.draft.replace(StorageMetadata {
            created: self.host().timer(),
            store: StoreType {
                kind: self.resident.store_kind.get(),
            },
        });
    }

    fn entries(&self) -> Entries {
        let server = moved_id(self.resident.id);
        Entries {
            listing: owned_by(SERVER_LIST, server).to_vec(),
            metadata: self.collection.mover.metadata_key(server).to_vec(),
        }
    }

    fn keep_age(&self, stored: &[u8]) -> Result<(), Fault> {
        let stored: StorageMetadata = recorded(&Bytes::copy_from_slice(stored))?;
        self.draft.borrow_mut().created = stored.created;
        Ok(())
    }

    fn drafted(&self) -> Vec<u8> {
        versioned(&*self.draft.borrow()).to_vec()
    }

    fn token(&self) -> String {
        server_id(Uid::random()).to_string()
    }

    fn is_wanted(&self) -> Answer {
        let held = self.resident.store_kind.get();
        Answer::from(self.collection.charter.wants_store(held))
    }

    fn is_retiring(&self) -> Answer {
        Answer::from(!self.collection.retiring.borrow().is_settled())
    }

    fn retire(&self) {
        self.collection.clear_wrong_stores();
    }

    fn enqueue(&self) {
        let held = self.resident.store_kind.get();
        let candidate = Candidate {
            created: self.draft.borrow().created,
            setup: match held == self.collection.charter.newest_engine() {
                true => Setup::Current,
                false => Setup::Outdated,
            },
        };
        self.collection.line.enqueue(self.resident.id, candidate);
    }
}
