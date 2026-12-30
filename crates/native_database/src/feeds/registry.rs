use std::{cell::RefCell, ffi::CStr, rc::Rc};

use bytes::Bytes;
use crustacean_backup::database::{Dialect, Privilege, Transaction};
use crustacean_core::{key::KeyRange, version::Version};
use crustacean_management::feed::{Registration, place};
use crustacean_native_client::feed::registration::{
    Entry, Record, Registry, find_range, pop_by_transaction,
};
use crustacean_native_network::station::Native;
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Hosted, Operation},
};
use futures::{FutureExt, TryFutureExt};

use crate::{database::NativeDatabase, transaction::NativeTransaction};

#[derive(Clone)]
struct Clerk {
    id: Bytes,
    transaction: NativeTransaction,
    stored: Rc<RefCell<Option<Bytes>>>,
}

impl Clerk {
    fn new(database: &NativeDatabase, id: &Bytes) -> Self {
        Self {
            id: id.clone(),
            transaction: NativeTransaction::begin(database, Dialect::Native),
            stored: Rc::default(),
        }
    }

    fn claim(&self, access: Privilege) -> Result<(), Fault> {
        [access, Privilege::FirstInLine, Privilege::LockAware]
            .into_iter()
            .try_for_each(|privilege| self.transaction.claim(privilege))
    }

    fn look_up(&self) -> Operation<()> {
        let stored = self.stored.clone();
        let read = self.transaction.get(&place(&self.id));
        read.map_ok(move |found| drop(stored.replace(found)))
            .boxed_local()
    }

    fn standing(&self) -> Entry {
        match self.stored.borrow().is_some() {
            true => Entry::Known,
            false => Entry::Missing,
        }
    }

    fn registration(&self) -> Result<Registration, Fault> {
        let stored = self.stored.borrow();
        let stored = stored.as_deref().ok_or(Fault::INTERNAL)?;
        Registration::read(stored)
    }

    fn report_missing(&self, kind: &'static CStr) {
        let missing = Event::new(Severity::Debug, kind).unnamed();
        self.report(missing.detail(c"FeedID", String::from_utf8_lossy(&self.id).into_owned()));
    }
}

impl Hosted for Clerk {
    type Host = Native;

    fn host(&self) -> &Native {
        self.transaction.database().host()
    }
}

impl Registry for Clerk {
    fn is_cached(&self) -> bool {
        let feeds = self.transaction.database().feeds();
        feeds.range(&self.id).is_some()
    }

    fn prepare(&self) -> Result<(), Fault> {
        self.claim(Privilege::ReadSystemKeys)
    }

    fn read_version(&self) -> Operation<i64> {
        let version = self.transaction.read_version();
        version.map_ok(|version| version.0).boxed_local()
    }

    fn reset(&self) {
        self.transaction.reset().unwrap_or_default();
    }

    fn read(&self) -> Operation<()> {
        self.look_up()
    }

    fn entry(&self) -> Entry {
        self.standing()
    }

    fn complain(&self) {
        self.report_missing(c"ChangeFeedNotRegisteredGet");
    }

    fn keep(&self) -> Result<(), Fault> {
        let range = self.registration()?.range;
        self.transaction.database().feeds().keep(&self.id, range);
        Ok(())
    }

    fn recover(&self, fault: Fault) -> Operation<()> {
        self.transaction.recover(fault)
    }
}

pub async fn range_of(
    database: &NativeDatabase,
    id: &Bytes,
    begin: Version,
) -> Result<KeyRange, Fault> {
    let rest = database.tuning().retry_delay;
    find_range(Clerk::new(database, id), begin, rest).await?;
    database.feeds().range(id).ok_or(Fault::INTERNAL)
}

#[derive(Clone)]
struct Notary {
    clerk: Clerk,
    version: Version,
}

impl Hosted for Notary {
    type Host = Native;

    fn host(&self) -> &Native {
        self.clerk.host()
    }
}

impl Record for Notary {
    fn prepare(&self) -> Result<(), Fault> {
        self.clerk.claim(Privilege::SystemKeys)
    }

    fn read(&self) -> Operation<()> {
        self.clerk.look_up()
    }

    fn entry(&self) -> Entry {
        self.clerk.standing()
    }

    fn popped(&self) -> Result<Version, Fault> {
        let registration = self.clerk.registration();
        registration.map(|registration| registration.popped)
    }

    fn complain(&self) {
        self.clerk.report_missing(c"ChangeFeedNotRegisteredPop");
    }

    fn write(&self) {
        let registration = self.clerk.registration().map(|registration| Registration {
            popped: self.version,
            ..registration
        });
        let written = registration.and_then(|registration| {
            let place = place(&self.clerk.id);
            self.clerk.transaction.set(&place, &registration.encoded())
        });
        written.unwrap_or_default();
    }

    fn commit(&self) -> Operation<()> {
        self.clerk.transaction.commit()
    }

    fn recover(&self, fault: Fault) -> Operation<()> {
        self.clerk.transaction.recover(fault)
    }
}

pub async fn note_popped(
    database: &NativeDatabase,
    id: &Bytes,
    version: Version,
) -> Result<(), Fault> {
    let clerk = Clerk::new(database, id);
    pop_by_transaction(Notary { clerk, version }, version).await
}
