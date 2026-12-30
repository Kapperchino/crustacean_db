use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use bytes::Bytes;
use crustacean_backup::database::{Database, Dialect, Privilege, Transaction};
use crustacean_core::{key::KeyRange, version::Version};
use crustacean_native_database::transaction::NativeTransaction;
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Operation},
};
use crustacean_storage_server::registration::{TenantLoader, Transactor};
use crustacean_tenancy::{entry::TenantEntry, stored::stored};
use futures::FutureExt;

use super::life::Home;

const TENANTS: &[u8] = b"\xff/tenant/map/";
const MOST_TENANTS: usize = 1_000_000;

pub struct Census {
    home: Rc<Home>,
    transaction: NativeTransaction,
    version: Rc<Cell<Version>>,
    entries: Rc<RefCell<Vec<Bytes>>>,
}

impl Census {
    pub fn new(home: &Rc<Home>) -> Self {
        Self {
            transaction: home.database.begin(Dialect::ReadsItsWrites),
            home: home.clone(),
            version: Rc::default(),
            entries: Rc::default(),
        }
    }
}

impl Transactor for Census {
    fn recover(&self, fault: Fault) -> Operation<()> {
        self.transaction.recover(fault)
    }
}

impl TenantLoader for Census {
    fn read_version(&self) -> Operation<()> {
        let (transaction, version) = (self.transaction.clone(), self.version.clone());
        async move {
            transaction.claim(Privilege::SystemKeys)?;
            transaction.claim(Privilege::FirstInLine)?;
            transaction.claim(Privilege::LockAware)?;
            version.set(transaction.read_version().await?);
            Ok(())
        }
        .boxed_local()
    }

    fn read_tenants(&self) -> Operation<()> {
        let (transaction, entries) = (self.transaction.clone(), self.entries.clone());
        async move {
            let map = KeyRange::starting_with(Bytes::from_static(TENANTS));
            let rows = transaction.scan(&map, MOST_TENANTS).await?.complete()?;
            entries.replace(rows.into_iter().map(|row| row.value).collect());
            Ok(())
        }
        .boxed_local()
    }

    fn adopt(&self) -> Result<(), Fault> {
        let state = &self.home.server.state;
        let (version, entries) = (self.version.get(), self.entries.take());
        state.host.report(
            Event::info(c"InitTenantMap")
                .detail(c"Version", version.0)
                .detail(c"NumTenants", entries.len()),
        );
        entries.iter().try_for_each(|entry| {
            let entry: TenantEntry = stored(entry)?;
            state.tenants.insert(version, entry.id, entry.latch);
            Ok(())
        })
    }
}
