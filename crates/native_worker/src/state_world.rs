use std::rc::Rc;

use bytes::Bytes;
use crustacean_commit_proxy::{
    metadata::Occasion,
    tenants::{TenantEntry, TenantLock},
    uid::Uid as Id,
    world::{Checkpoint, Contact, Delivery, Formats, Occurrence, Row, StateStore, World},
};
use crustacean_core::{error::ErrorCode, interval::Interval, key::KeyRange};
use crustacean_native_database::listing::server;
use crustacean_runtime::{event::Event, host::Host};
use crustacean_storage::{
    batch::Journaling,
    journal::Journal,
    memory::{LogEnding, MemoryStore, Settings},
    snapshot::{Compression, Replacement},
    table::{Change as Alteration, Limits, Order},
    vault::Vault,
};
use crustacean_tenancy::entry::{Latch, TenantEntry as Tenant};
use crustacean_wire::{
    interface::{
        checkpoint::CheckpointMetadata, configuration::Document, proxy::MutationRecord,
        storage::StorageServerInterface,
    },
    packet::decode,
    table,
    uid::Uid,
};

use crate::{log_adapter::StateLog, voice::Voice};

const VERSION: usize = 8;
const UNREADABLE: ErrorCode = ErrorCode::SERIALIZATION_FAILED;
const SETTINGS: Settings = Settings {
    memory_limit: 2_000_000_000,
    replacement_bytes: 100_000,
    refresh_interval: 60.0,
    journaling: Journaling::Off,
    replacement: Replacement::Underway,
    ending: LogEnding::Exact,
    compression: Compression::Deltas,
};

table!(StoredTenant = 11267001 => { id: i64, latch: Latch, name: Bytes });

impl Document for StoredTenant {}

pub type Store = MemoryStore<Voice>;

pub fn open_store(voice: &Voice, log: &Rc<StateLog>, vault: Option<Rc<dyn Vault>>) -> Rc<Store> {
    let journal = Journal::new(log.clone(), vault);
    MemoryStore::open(voice.clone(), journal, SETTINGS)
}

pub fn open_master_store(
    voice: &Voice,
    log: &Rc<StateLog>,
    vault: Option<Rc<dyn Vault>>,
) -> Rc<Store> {
    let journal = Journal::new(log.clone(), vault);
    let settings = Settings {
        journaling: Journaling::On,
        replacement: Replacement::Settled,
        ..SETTINGS
    };
    MemoryStore::open(voice.clone(), journal, settings)
}

pub fn proxy_id(id: Uid) -> Id {
    Id::new(id.first, id.second)
}

pub fn wire_id(id: Id) -> Uid {
    let [first, second] = id.into();
    Uid { first, second }
}

#[derive(Clone, Default)]
pub struct Listed(Option<Rc<StorageServerInterface>>);

impl Listed {
    pub fn interface(&self) -> Option<&StorageServerInterface> {
        self.0.as_deref()
    }
}

impl Contact for Listed {
    fn id(&self) -> Id {
        let id = self.interface().map(|interface| interface.id);
        proxy_id(id.unwrap_or_default())
    }

    fn original(&self) -> Option<Id> {
        let interface = self.interface()?;
        interface.testing_pair.map(proxy_id)
    }
}

pub fn spelled(text: &[u8]) -> String {
    text.iter()
        .map(|byte| match byte {
            b'\\' => "\\\\".to_owned(),
            b' '..=b'~' => char::from(*byte).to_string(),
            _ => format!("\\x{byte:02x}"),
        })
        .collect()
}

pub fn described(mutation: &MutationRecord) -> String {
    let kind = match mutation.kind {
        0 => "SetValue".to_owned(),
        1 => "ClearRange".to_owned(),
        kind => kind.to_string(),
    };
    let [first, second] = [&mutation.first, &mutation.second].map(|text| spelled(text));
    format!("code: {kind} param1: {first} param2: {second}")
}

#[derive(Clone)]
pub struct StateWorld {
    pub store: Rc<Store>,
    voice: Voice,
    mutations: Rc<Vec<MutationRecord>>,
}

impl StateWorld {
    pub fn new(store: Rc<Store>, voice: Voice) -> Self {
        Self {
            store,
            voice,
            mutations: Rc::default(),
        }
    }

    pub fn applying(&self, mutations: Vec<MutationRecord>) -> Self {
        Self {
            mutations: Rc::new(mutations),
            ..self.clone()
        }
    }

    pub fn set_all(&self, rows: impl Iterator<Item = Row>) {
        rows.for_each(|Row { key, value }| self.store.change(Alteration::Set { key, value }));
    }

    pub fn scan_some(&self, keys: &KeyRange, limits: Limits) -> Vec<Row> {
        let found = self.store.scan(keys, limits, Order::Ascending).rows;
        let rows = found.into_iter().map(|row| Row {
            key: row.key,
            value: row.value,
        });
        rows.collect()
    }

    fn restart(&self, position: usize) -> Event {
        let mutation = self.mutations.get(position).map(described);
        Event::info(c"MutationRequiresRestart").detail(c"M", mutation.unwrap_or_default())
    }
}

pub fn range_of(interval: Interval) -> KeyRange {
    let [begin, end] = [interval.begin(), interval.end()].map(Bytes::copy_from_slice);
    KeyRange::new(begin, end).expect("an interval is ordered")
}

impl StateStore for StateWorld {
    fn get(&self, key: &[u8]) -> Option<Bytes> {
        self.store.get(key)
    }

    fn scan(&self, interval: Interval) -> Vec<Row> {
        let everything = Limits {
            rows: usize::MAX,
            bytes: i64::MAX,
        };
        self.scan_some(&range_of(interval), everything)
    }

    fn set(&self, key: &[u8], value: &[u8]) {
        let [key, value] = [key, value].map(Bytes::copy_from_slice);
        self.store.change(Alteration::Set { key, value });
    }

    fn clear(&self, interval: Interval) {
        self.store.change(Alteration::Clear(range_of(interval)));
    }
}

fn lock(latch: Latch) -> TenantLock {
    match latch {
        Latch::Unlocked => TenantLock::Open,
        Latch::ReadOnly | Latch::Locked => TenantLock::Restricted,
    }
}

impl Formats for StateWorld {
    type Contact = Listed;

    fn blank_contact(&self) -> Listed {
        Listed::default()
    }

    fn contact(&self, listing: &[u8]) -> Result<Listed, ErrorCode> {
        let interface = server(listing).map_err(|fault| fault.code)?;
        Ok(Listed(Some(Rc::new(interface))))
    }

    fn tenant(&self, entry: &[u8]) -> Result<TenantEntry, ErrorCode> {
        let body = entry.get(VERSION..).ok_or(UNREADABLE)?;
        let tenant: Tenant = decode(Bytes::copy_from_slice(body)).map_err(|_| UNREADABLE)?;
        let stored = StoredTenant {
            id: tenant.id,
            latch: tenant.latch,
            name: tenant.name.clone(),
        };
        Ok(TenantEntry {
            id: tenant.id,
            name: tenant.name,
            lock: lock(tenant.latch),
            stored: stored.document(),
        })
    }

    fn stored_tenant(&self, entry: &[u8]) -> Result<TenantEntry, ErrorCode> {
        let stored = Bytes::copy_from_slice(entry);
        let tenant = StoredTenant::read(&stored).map_err(|_| UNREADABLE)?;
        Ok(TenantEntry {
            id: tenant.id,
            name: tenant.name,
            lock: lock(tenant.latch),
            stored,
        })
    }

    fn checkpoint(&self, checkpoint: &[u8]) -> Result<Checkpoint, ErrorCode> {
        let body = checkpoint.get(VERSION..).ok_or(UNREADABLE)?;
        let checkpoint: CheckpointMetadata =
            decode(Bytes::copy_from_slice(body)).map_err(|_| UNREADABLE)?;
        let description = format!(
            "Checkpoint MetaData: [Version]: {} [ID]: {}",
            checkpoint.version.0, checkpoint.id
        );
        Ok(Checkpoint {
            servers: checkpoint.sources.iter().copied().map(proxy_id).collect(),
            description: description.into(),
        })
    }
}

impl World for StateWorld {
    fn report(&self, event: Event) {
        self.voice.report(event);
    }

    fn report_change(&self, position: usize, occurrence: Occurrence) -> Result<(), ErrorCode> {
        let event = match occurrence {
            Occurrence::ClientInfo => None,
            Occurrence::Registration => Some(Event::info(c"SetMetaclusterRegistration")),
            Occurrence::Restart => Some(self.restart(position)),
            Occurrence::Overwrite {
                previous,
                delivery,
                occasion,
            } => Some(
                self.restart(position)
                    .detail(c"PrevValue", previous.map_or("(none)".to_owned(), spelled))
                    .detail(c"ToCommit", i64::from(delivery == Delivery::Sent))
                    .detail(c"InitialCommit", i64::from(occasion == Occasion::Recovery)),
            ),
        };
        event.into_iter().for_each(|event| self.report(event));
        Ok(())
    }

    fn validates(&self) -> bool {
        false
    }
}
