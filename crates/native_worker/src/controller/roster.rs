use std::{cell::RefCell, collections::BTreeMap, rc::Rc};

use bytes::Bytes;
use crustacean_backup::{
    database::{Database, Dialect, Privilege, Transaction, persevere},
    wire::Writer,
};
use crustacean_core::key::KeyRange;
use crustacean_runtime::{event::Event, fault::Fault, host::Host, trigger::Trigger};
use crustacean_wire::interface::{
    common::{LocalityData, LocalityEntry},
    worker::{ProcessClass, WorkerInterface},
};

use super::court::{Court, Process};
use crate::fast_restore::stored::with_address;

const LISTINGS: &[u8] = b"\xff/worker/";
const FORMAT: u64 = 0x0FDB_00B0_6201_0001;
const PRIVILEGES: &[Privilege] = &[Privilege::SystemKeys, Privilege::LockAware];
const ABSENT: &[u8] = &[0];
const PRESENT: &[u8] = &[1];
const ENCRYPTED: u16 = 2;

type Changes = BTreeMap<Bytes, Option<Bytes>>;

#[derive(Default)]
pub struct Roster {
    changes: RefCell<Changes>,
    changed: Trigger,
}

fn key(process: &[u8]) -> Bytes {
    Writer::starting_with(LISTINGS).text(process).finish()
}

fn with_locality(writer: Writer, locality: &LocalityData) -> Writer {
    let mut entries: Vec<&LocalityEntry> = locality.entries.iter().collect();
    entries.sort_by(|left, right| left.key.cmp(&right.key));
    let writer = writer.u64(entries.len() as u64);
    entries.into_iter().fold(writer, |writer, entry| {
        let writer = writer.text(&entry.key);
        match &entry.value {
            Some(value) => writer.bytes(PRESENT).text(value),
            None => writer.bytes(ABSENT),
        }
    })
}

fn listing(worker: &WorkerInterface, class: &ProcessClass) -> Bytes {
    let addresses = &worker.log.endpoint.addresses;
    let primary = &addresses.primary;
    let steady = match primary.flags & ENCRYPTED {
        0 => addresses.secondary.as_ref().unwrap_or(primary),
        _ => primary,
    };
    let writer = with_locality(Writer::default().u64(FORMAT), &worker.locality)
        .bytes(&class.class.to_le_bytes())
        .bytes(&class.source.to_le_bytes());
    with_address(writer, steady).finish()
}

impl Roster {
    fn note(&self, process: &Process, listing: Option<Bytes>) {
        let process = process.iter();
        process.for_each(|process| {
            let mut changes = self.changes.borrow_mut();
            changes.insert(key(process), listing.clone());
        });
        self.changed.fire();
    }

    pub fn list(&self, process: &Process, worker: &WorkerInterface, class: &ProcessClass) {
        self.note(process, Some(listing(worker, class)));
    }

    pub fn strike(&self, process: &Process) {
        self.note(process, None);
    }

    async fn next(&self) -> Result<Changes, Fault> {
        while self.changes.borrow().is_empty() {
            self.changed.next().await?;
        }
        Ok(self.changes.take())
    }
}

pub async fn keep_roster(court: Rc<Court>) -> Result<(), Fault> {
    let everyone = KeyRange::starting_with(Bytes::from_static(LISTINGS));
    let begin = || court.database.begin(Dialect::ReadsItsWrites);
    persevere(&begin(), PRIVILEGES, async |transaction| {
        transaction.clear(&everyone)?;
        transaction.commit().await
    })
    .await?;
    loop {
        let changes = court.roster.next().await?;
        let updated = Event::info(c"UpdateWorkerList").unnamed();
        court
            .host()
            .report(updated.detail(c"DeltaCount", changes.len()));
        persevere(&begin(), PRIVILEGES, async |transaction| {
            changes
                .iter()
                .try_for_each(|(key, listing)| match listing {
                    Some(listing) => transaction.set(key, listing),
                    None => transaction.clear(&KeyRange::single(key.clone())),
                })?;
            transaction.commit().await
        })
        .await?;
    }
}
