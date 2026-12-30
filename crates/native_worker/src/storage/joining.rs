use bytes::Bytes;
use crustacean_backup::database::{self as client, Database as _, Transaction as _};
use crustacean_core::{
    address::Address, key::KeyRange, protocol::Direction as Way, tuple, version::Version,
};
use crustacean_native_database::{
    database::NativeDatabase,
    listing::{listing, server_contact},
    transaction::NativeTransaction,
};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Hosted, Operation},
    priority::Priority,
};
use crustacean_shard_movement::{
    database::{Blank, Database, Dialect, Direction, Isolation, Privilege, Selection, Transaction},
    identity::Id,
    membership::{Enrolled, Recruit, enroll},
    mover::{MoveRules, Mover, Readiness, Stage},
    placement::Naming,
    records::{Checkpoint, MoveRecord, Retired},
    region_map::{Boundary, Rows},
    tuning::Switch,
};
use crustacean_tenancy::stored::storable;
use crustacean_wire::{
    interface::{
        settings::{StoreKind, StoreType},
        storage::StorageServerInterface,
    },
    table,
    uid::Uid,
};
use futures::{FutureExt, future::ready};

use crate::voice::Voice;

use super::registering::locality_name;

const BANS: [&[u8]; 2] = [b"\xff/conf/excluded/", b"\xff/conf/failed/"];
const BANNED_PLACES: &[u8] = b"\xff/conf/excluded_locality/locality_";
const MANY: Option<i32> = Some(1_000_000);
const SERVER_METADATA: &[u8] = b"\xff/serverMetadata/";
const RULES: MoveRules = MoveRules {
    naming: Naming::Servers,
    range_rows: 0,
    range_bytes: 0,
    shard_rows: 0,
    shard_bytes: 0,
    audit_rows: 0,
    audit_bytes: 0,
    audit_retries: 0,
    audits_before: Switch::Off,
    audits_after: Switch::Off,
    encoded_locations: Switch::Off,
    added_sources: 0.0,
    ready_pause: 0.0,
    ready_timeout: 0.0,
    twin_patience: 0.0,
    removal_pause: 0.0,
    tag_skips: 1,
    mirrored_twins: Switch::Off,
    source_rows: 0,
    enabled_pause: 0.0,
    lease_pause: 0.0,
    move_severity: 5,
};

table!(ServerMetadata = 732123 => {
    created: f64,
    store_type: StoreType,
});

#[derive(Clone)]
pub struct Registry(NativeDatabase);

#[derive(Clone)]
pub struct Ledgered(NativeTransaction);

impl Database for Registry {
    type Transaction = Ledgered;

    fn begin(&self, dialect: Dialect) -> Ledgered {
        Ledgered(self.0.begin(match dialect {
            Dialect::Native => client::Dialect::Native,
            Dialect::ReadsItsWrites => client::Dialect::ReadsItsWrites,
        }))
    }

    fn spend(&self, _: Blank) {}
}

impl Transaction for Ledgered {
    fn direct(&self) -> Self {
        self.clone()
    }

    fn claim(&self, privilege: Privilege) {
        self.0
            .claim(match privilege {
                Privilege::FirstInLine => client::Privilege::FirstInLine,
                Privilege::ChangeSystemKeys => client::Privilege::SystemKeys,
                Privilege::ReadSystemKeys => client::Privilege::ReadSystemKeys,
                Privilege::ChangeLockedDatabase => client::Privilege::LockAware,
                Privilege::ReadLockedDatabase => client::Privilege::ReadLockAware,
            })
            .unwrap_or_default();
    }

    fn hurry(&self, _: Priority) {}

    fn trace(&self, _: Id) {}

    fn get(&self, key: &Bytes) -> Operation<Option<Bytes>> {
        self.0.get(key)
    }

    fn select(&self, selection: &Selection) -> Operation<Rows> {
        let rows = self.0.select(&client::Selection {
            begin: selection.begin.clone(),
            end: selection.end.clone(),
            rows: selection
                .rows
                .or(MANY.filter(|_| selection.bytes.is_none())),
            bytes: selection.bytes,
            least_rows: 1,
            isolation: match selection.isolation {
                Isolation::Serializable => client::Isolation::Serializable,
                Isolation::Snapshot => client::Isolation::Snapshot,
            },
            direction: match selection.direction {
                Direction::Forward => Way::Forward,
                Direction::Backward => Way::Reverse,
            },
        });
        async move {
            Ok(match rows.await? {
                client::Rows::Complete(rows) => Rows::Complete(boundaries(rows)),
                client::Rows::Limited(rows) => Rows::Limited(boundaries(rows)),
            })
        }
        .boxed_local()
    }

    fn read_version(&self) -> Operation<Version> {
        self.0.read_version()
    }

    fn set(&self, key: &Bytes, value: &Bytes) {
        self.0.set(key, value).unwrap_or_default();
    }

    fn clear(&self, range: &KeyRange) {
        self.0.clear(range).unwrap_or_default();
    }

    fn guard_reads(&self, range: &KeyRange) {
        self.0.guard_reads(range).unwrap_or_default();
    }

    fn guard_writes(&self, range: &KeyRange) {
        self.0.guard_writes(range).unwrap_or_default();
    }

    fn conflict_with_itself(&self) {}

    fn commit(&self) -> Operation<()> {
        self.0.commit()
    }

    fn committed_version(&self) -> Version {
        self.0.committed_version()
    }

    fn recover(&self, fault: Fault) -> Operation<()> {
        self.0.recover(fault)
    }

    fn reset(&self) {
        self.0.reset().unwrap_or_default();
    }

    fn watch(&self, key: &Bytes) -> Operation<()> {
        self.0.watch(key)
    }
}

fn boundaries(rows: Vec<client::Row>) -> Vec<Boundary> {
    let rows = rows
        .into_iter()
        .map(|client::Row { key, value }| Boundary { key, value });
    rows.collect()
}

#[derive(Clone)]
pub struct Applicant {
    voice: Voice,
    registry: Registry,
}

impl Hosted for Applicant {
    type Host = Voice;

    fn host(&self) -> &Voice {
        &self.voice
    }
}

fn unneeded<T: 'static>() -> Operation<T> {
    ready(Err(missing())).boxed_local()
}

fn missing() -> Fault {
    Fault::violated("a storage server only joins")
}

impl Mover for Applicant {
    type Database = Registry;
    type Server = Uid;
    type Permit = ();

    fn database(&self) -> &Registry {
        &self.registry
    }

    fn rules(&self) -> &MoveRules {
        &RULES
    }

    fn trace(&self) -> Id {
        Id([self.voice.id.first, self.voice.id.second])
    }

    fn is_enabled(&self) -> bool {
        true
    }

    fn random_id(&self) -> Id {
        let Uid { first, second } = Uid::random();
        Id([first, second])
    }

    fn interval_id(&self) -> Id {
        self.random_id()
    }

    fn random_bits(&self) -> u64 {
        Uid::random().first
    }

    fn permit(&self, _: Stage) -> Operation<()> {
        ready(Ok(())).boxed_local()
    }

    fn server(&self, _: &Bytes) -> Result<Uid, Fault> {
        Err(missing())
    }

    fn server_id(&self, Uid { first, second }: &Uid) -> Id {
        Id([*first, *second])
    }

    fn adopt_twin(&self, _: Id, _: &Bytes) -> Result<(), Fault> {
        Ok(())
    }

    fn twin(&self, _: Id) -> Option<Uid> {
        None
    }

    fn shard_version(&self, _: &Uid, _: &KeyRange, _: Readiness) -> Operation<Version> {
        unneeded()
    }

    fn probe(&self, _: &Uid, _: &KeyRange) -> Operation<Option<Version>> {
        unneeded()
    }

    fn announce(&self) {}

    fn encode_move(&self, _: &MoveRecord) -> Bytes {
        Bytes::new()
    }

    fn decode_move(&self, _: &Bytes) -> Result<MoveRecord, Fault> {
        Err(missing())
    }

    fn encode_checkpoint(&self, _: &Checkpoint) -> Bytes {
        Bytes::new()
    }

    fn retire_checkpoint(&self, _: &Bytes) -> Result<Retired, Fault> {
        Err(missing())
    }

    fn halt_distribution(&self) -> Operation<()> {
        unneeded()
    }

    fn metadata_entry(&self, server: Id) -> Boundary {
        Boundary {
            key: self.metadata_key(server),
            value: storable(&ServerMetadata {
                created: self.voice.timer(),
                store_type: StoreType {
                    kind: StoreKind::Absent,
                },
            }),
        }
    }

    fn metadata_key(&self, server: Id) -> Bytes {
        let named = tuple::bytes(&server.encoded());
        Bytes::from([SERVER_METADATA, &named].concat())
    }

    fn hashed_order(&self, servers: &[Id]) -> Vec<Id> {
        servers.to_vec()
    }
}

fn bans(address: &Address) -> Vec<Bytes> {
    let process = format!("{}:{}", address.ip, address.port);
    let machine = address.ip.to_string();
    let named = [process, machine];
    let banned = BANS.into_iter().flat_map(|prefix| {
        let named = named.iter().map(move |name| [prefix, name.as_bytes()]);
        named
            .map(|parts| Bytes::from(parts.concat()))
            .collect::<Vec<_>>()
    });
    banned.collect()
}

pub fn joined(
    voice: &Voice,
    database: &NativeDatabase,
    interface: &StorageServerInterface,
) -> Operation<Enrolled> {
    let contact = server_contact(interface);
    let addresses = [Some(contact.primary), contact.secondary];
    let places = interface.locality.entries.iter().map(|entry| {
        let value = entry.value.clone().unwrap_or_default();
        Bytes::from([BANNED_PLACES, &entry.key, b":", &value].concat())
    });
    let recruit = Recruit {
        id: Id([interface.id.first, interface.id.second]),
        pair: None,
        datacenter: locality_name(interface),
        bans: addresses.iter().flatten().flat_map(bans).collect(),
        bans_by_place: places.collect(),
        listing: listing(interface),
    };
    let applicant = Applicant {
        voice: voice.clone(),
        registry: Registry(database.clone()),
    };
    enroll(applicant, recruit).boxed_local()
}
