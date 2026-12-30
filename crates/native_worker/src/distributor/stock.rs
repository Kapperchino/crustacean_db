use std::{cell::RefCell, collections::BTreeMap, rc::Rc};

use bytes::Bytes;
use crustacean_backup::database::{Database, Dialect};
use crustacean_management::{
    ranges::{Boundary, every},
    staff::{Class, Worker, workers},
};
use crustacean_native_database::{database::NativeDatabase, office::NativeOffice};
use crustacean_native_network::station::NativeNetwork;
use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_shard_movement::{
    database::{Isolation, Transaction},
    enquiries::Roster,
    inventory::{Duty, Listing, Stock},
    keyspace::SERVER_LIST,
    mover::everything,
};
use futures::{FutureExt, TryFutureExt};

use super::{database::MoveTransaction, store::Store};

const PROCESS: &[u8] = b"processid";

#[derive(Clone)]
pub struct Tenant {
    pub store: Store,
    pub class: Class,
}

#[derive(Default)]
pub struct Shelves {
    pub ranges: Vec<Boundary>,
    pub tenants: Vec<Tenant>,
    pub twins: Vec<Tenant>,
    classes: BTreeMap<Option<Bytes>, Class>,
}

#[derive(Clone)]
pub struct NativeStock {
    network: NativeNetwork,
    database: NativeDatabase,
    shelves: Rc<RefCell<Shelves>>,
}

impl Shelves {
    pub fn everyone(&self) -> Vec<Tenant> {
        self.tenants.iter().chain(&self.twins).cloned().collect()
    }
}

impl NativeStock {
    pub fn new(network: &NativeNetwork, database: &NativeDatabase) -> Self {
        Self {
            network: network.clone(),
            database: database.clone(),
            shelves: Rc::default(),
        }
    }

    pub fn shelves(&self) -> Shelves {
        self.shelves.take()
    }
}

impl Stock<MoveTransaction> for NativeStock {
    fn load_ranges(&self) -> Operation<()> {
        let (database, shelves) = (self.database.clone(), self.shelves.clone());
        async move {
            let transaction = database.begin(Dialect::ReadsItsWrites);
            let ranges = every(&NativeOffice::new(&database), &transaction).await?;
            shelves.borrow_mut().ranges = ranges;
            Ok(())
        }
        .boxed_local()
    }

    fn load_workers(&self, MoveTransaction(transaction): &MoveTransaction) -> Operation<()> {
        let (office, transaction) = (NativeOffice::new(&self.database), transaction.clone());
        let shelves = self.shelves.clone();
        async move { workers(&office, &transaction).await }
            .map_ok(move |workers| {
                let classes = workers
                    .iter()
                    .map(|worker| (worker.process(), worker.class()));
                shelves.replace_with(|shelves| Shelves {
                    ranges: std::mem::take(&mut shelves.ranges),
                    classes: classes.collect(),
                    ..Shelves::default()
                });
            })
            .boxed_local()
    }

    fn admit(&self, listing: &Bytes) -> Result<Listing, Fault> {
        let store = Store::listed(&self.network, listing)?;
        let mut shelves = self.shelves.borrow_mut();
        let class = shelves.classes.get(&store.attribute(PROCESS));
        let tenant = Tenant {
            class: class.copied().unwrap_or(Class::FREE),
            store: store.clone(),
        };
        let duty = match store.interface.testing_pair {
            None => Duty::Storage,
            Some(_) => Duty::Twin,
        };
        let shelf = match duty {
            Duty::Storage => &mut shelves.tenants,
            Duty::Twin => &mut shelves.twins,
        };
        shelf.push(tenant);
        Ok(Listing {
            id: store.id(),
            datacenter: store.datacenter(),
            duty,
        })
    }
}

impl Roster<MoveTransaction> for NativeStock {
    fn load(&self, transaction: &MoveTransaction) -> Operation<()> {
        let (stock, transaction) = (self.clone(), transaction.clone());
        async move {
            stock.load_workers(&transaction).await?;
            let listed = everything(SERVER_LIST, Isolation::Serializable);
            let listed = transaction.select(&listed).await?;
            let mut listed = listed.complete().iter();
            listed.try_for_each(|row| stock.admit(&row.value).map(drop))
        }
        .boxed_local()
    }
}
