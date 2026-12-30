use std::{cell::RefCell, collections::BTreeSet, rc::Rc};

use crustacean_backup::database::{Database, Dialect, Privilege, Transaction};
use crustacean_management::{
    exclusion::{Exclusion, Verdict, at, localities, servers},
    staff::workers,
};
use crustacean_native_database::{
    database::NativeDatabase, office::NativeOffice, transaction::NativeTransaction,
};
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
    trigger::Trigger,
};
use futures::{
    FutureExt,
    future::{Either, select, select_all},
    try_join,
};

const CHANGES: [&[u8]; 4] = [
    b"\xff/conf/excluded",
    b"\xff/conf/failed",
    b"\xff/conf/excluded_locality",
    b"\xff/conf/failed_locality",
];
const LOCALITY_CHECK: f64 = 10.0;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Listed {
    excluded: BTreeSet<Exclusion>,
    failed: BTreeSet<Exclusion>,
}

struct Reading {
    listed: Listed,
    follows_places: bool,
    changes: Vec<Operation<()>>,
}

#[derive(Default)]
pub struct Exclusions {
    listed: RefCell<Listed>,
    changed: Trigger,
}

async fn listed(
    office: &NativeOffice,
    transaction: &NativeTransaction,
    verdict: Verdict,
) -> Result<(BTreeSet<Exclusion>, usize), Fault> {
    let servers = servers(office, transaction, verdict);
    let places = localities(office, transaction, verdict);
    let staff = workers(office, transaction);
    let (servers, places, staff) = try_join!(servers, places, staff)?;
    let missing = match verdict {
        Verdict::Excluded => c"ExclusionTrackerLocalityNotFound",
        Verdict::Failed => c"ExclusionTrackerFailedLocalityNotFound",
    };
    let placed = places.iter().flat_map(|place| {
        let placed: Vec<Exclusion> = at(&staff, place).collect();
        if placed.is_empty() {
            let event = Event::new(Severity::Warning, missing).unnamed();
            office.report(event.detail(c"Locality", place));
        }
        placed
    });
    let count = places.len();
    Ok((servers.into_iter().chain(placed).collect(), count))
}

impl Exclusions {
    pub fn all(&self) -> Vec<Exclusion> {
        let listed = self.listed.borrow();
        listed
            .excluded
            .iter()
            .chain(&listed.failed)
            .copied()
            .collect()
    }

    pub fn changed(&self) -> Operation<()> {
        self.changed.next().boxed_local()
    }

    async fn read(
        office: &NativeOffice,
        transaction: &NativeTransaction,
    ) -> Result<Reading, Fault> {
        [
            Privilege::SystemKeys,
            Privilege::FirstInLine,
            Privilege::LockAware,
        ]
        .iter()
        .try_for_each(|privilege| transaction.claim(*privilege))?;
        let [excluded, failed] = Verdict::EVERY.map(|verdict| listed(office, transaction, verdict));
        let ((excluded, places), (failed, failed_places)) = try_join!(excluded, failed)?;
        let changes = CHANGES.map(|key| transaction.watch(key));
        transaction.commit().await?;
        Ok(Reading {
            listed: Listed { excluded, failed },
            follows_places: places + failed_places > 0,
            changes: changes.into(),
        })
    }

    async fn round(
        &self,
        office: &NativeOffice,
        transaction: &NativeTransaction,
    ) -> Result<(), Fault> {
        let reading = Self::read(office, transaction).await?;
        let former = self.listed.replace(reading.listed);
        if former != *self.listed.borrow() {
            self.changed.fire();
        }
        self.rest(office, reading.changes, reading.follows_places)
            .await?;
        transaction.reset()
    }

    pub async fn follow(self: Rc<Self>, database: NativeDatabase) -> Result<(), Fault> {
        let office = NativeOffice::new(&database);
        let transaction = database.begin(Dialect::ReadsItsWrites);
        loop {
            if let Err(fault) = self.round(&office, &transaction).await {
                let event = Event::info(c"ExclusionTrackerError").unnamed();
                office.report(event.because(fault));
                transaction.recover(fault).await?;
            }
        }
    }

    async fn rest(
        &self,
        office: &NativeOffice,
        changes: Vec<Operation<()>>,
        follows_places: bool,
    ) -> Result<(), Fault> {
        let changed = select_all(changes);
        match follows_places {
            false => changed.await.0,
            true => {
                let checked = office.pause(LOCALITY_CHECK, Priority::DEFAULT_DELAY);
                match select(changed, checked).await {
                    Either::Left(((changed, ..), _)) => changed,
                    Either::Right((checked, _)) => checked,
                }
            }
        }
    }
}
