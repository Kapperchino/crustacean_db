use std::{cell::RefCell, collections::BTreeMap, rc::Rc};

use bytes::{BufMut, Bytes, BytesMut};
use crustacean_backup::uid::Uid as DrawnId;
use crustacean_cluster_controller::{
    founding::{Mandate, Realm, Scribe, found},
    muster::{DataCenter, Reach},
};
use crustacean_commit_proxy::metadata::{Application, Occasion, Viewer};
use crustacean_core::{
    key::KeyRange,
    tag::{Locality, Tag},
    version::Version,
};
use crustacean_native_database::listing::{listing, server_attribute};
use crustacean_runtime::{event::Event, fault::Fault, host::Host};
use crustacean_transport::station::Station;
use crustacean_wire::{
    domain::Flag,
    interface::{
        common::{NO_TENANT, SpanContext, TenantInfo},
        configuration::Document,
        proxy::{CommitTransaction, CommitTransactionRequest, MutationRecord},
        settings::StoreType,
        storage::StorageServerInterface,
    },
    reply::ReplyPromise,
    streaming::Streamed,
    table,
    uid::Uid,
};

use super::{dominion::Dominion, translation::store_type};
use crate::{
    commit_call::change_of,
    storage::registering::{locality_key, locality_value, tag_value},
};

const TAGGED_VALUES: u64 = 0x0FDB_00B0_6201_0001;
const LOCK_AWARE: u32 = 1;
const UNDECIDED_STORE: i32 = 8;
const SERVER_TAGS: &[u8] = b"\xff/serverTag/";
const SERVER_LIST: &[u8] = b"\xff/serverList/";
const SERVER_METADATA: &[u8] = b"\xff/serverMetadata/";
const METADATA_CHANGE: &[u8] = b"\xff\x02/serverMetadataChanges";
const KEY_SERVERS: &[u8] = b"\xff/keyServers/";
const SERVER_KEYS: &[u8] = b"\xff/serverKeys/";
const END: &[u8] = b"\xff\xff";
const PAUSE: &[u8] = b"\xff\x02/backup-agent/\x01tasks\x00\x01pause\x00";

table!(StorageMetadata = 732123 => {
    created_time: f64,
    store_type: StoreType,
    wrongly_configured: Flag,
});

impl Document for StorageMetadata {}

struct NativeScribe {
    dominion: Rc<Dominion>,
    transaction: RefCell<CommitTransaction>,
}

struct Seedling {
    server: StorageServerInterface,
    tag: Tag,
}

fn joined(prefix: &[u8], suffix: &[u8]) -> Bytes {
    [prefix, suffix].concat().into()
}

fn server_keys(id: Uid) -> Bytes {
    joined(SERVER_KEYS, &[&id.to_bytes()[..], b"/"].concat())
}

pub fn metadata_key(id: Uid) -> Bytes {
    joined(SERVER_METADATA, &packed(&id.to_bytes()))
}

fn packed(text: &[u8]) -> Vec<u8> {
    let escaped = text.iter().flat_map(|byte| match byte {
        0 => vec![0, 0xff],
        byte => vec![*byte],
    });
    [1].into_iter().chain(escaped).chain([0]).collect()
}

fn holders(servers: &[Seedling]) -> Bytes {
    let ids: Vec<Uid> = servers.iter().map(|seedling| seedling.server.id).collect();
    let mut output = BytesMut::new();
    output.put_u64_le(TAGGED_VALUES);
    ids.write(&mut output);
    Vec::<Uid>::new().write(&mut output);
    output.freeze()
}

impl NativeScribe {
    fn put(&self, key: Bytes, value: Bytes) {
        let mut transaction = self.transaction.borrow_mut();
        transaction
            .write_conflicts
            .push(KeyRange::single(key.clone()));
        transaction.mutations.push(MutationRecord::set(key, value));
    }

    fn planted(&self) -> Vec<Seedling> {
        let mut next: BTreeMap<DataCenter, Tag> = BTreeMap::new();
        let seeds = self.dominion.seeds.borrow();
        let planted = seeds.iter().map(|server| {
            let data_center = server_attribute(server, b"dcid");
            let locality = Locality(next.len() as i8);
            let known = next.get(&data_center).copied();
            let tag = known.unwrap_or_else(|| {
                let key = locality_key(server);
                self.put(key, locality_value(locality).into());
                Tag { locality, id: 0 }
            });
            next.insert(
                data_center,
                Tag {
                    id: tag.id + 1,
                    ..tag
                },
            );
            Seedling {
                server: server.clone(),
                tag,
            }
        });
        let mut planted: Vec<Seedling> = planted.collect();
        planted.sort_by_key(|seedling| seedling.server.id);
        planted
    }

    fn cover(&self, prefix: &[u8], value: Bytes) {
        self.put(joined(prefix, b""), value);
        self.put(joined(prefix, END), Bytes::new());
    }
}

impl Scribe for NativeScribe {
    fn stored(&self, key: &[u8]) -> Option<Bytes> {
        self.dominion.stored(key)
    }

    fn set(&self, key: &[u8], value: &[u8]) {
        self.put(Bytes::copy_from_slice(key), Bytes::copy_from_slice(value));
    }

    fn clear(&self, range: &KeyRange) {
        let mut transaction = self.transaction.borrow_mut();
        transaction.write_conflicts.push(range.clone());
        transaction.mutations.push(MutationRecord::clear(range));
    }

    fn seed(&self) {
        let host = &self.dominion.voice.host;
        let servers = self.planted();
        let everything = KeyRange::new(Bytes::new(), Bytes::from_static(END));
        let mut transaction = self.transaction.borrow_mut();
        transaction.read_conflicts.extend(everything);
        drop(transaction);
        let metadata = StorageMetadata {
            created_time: host.timer(),
            store_type: store_type(UNDECIDED_STORE),
            wrongly_configured: Flag::Off,
        };
        servers.iter().for_each(|Seedling { server, tag }| {
            let id = server.id.to_bytes();
            self.put(joined(SERVER_TAGS, &id), tag_value(*tag).into());
            self.put(joined(SERVER_LIST, &id), listing(server));
            self.put(metadata_key(server.id), metadata.document());
        });
        self.put(
            Bytes::from_static(METADATA_CHANGE),
            host.random_id().to_string().into(),
        );
        self.cover(KEY_SERVERS, holders(&servers));
        servers.iter().for_each(|seedling| {
            self.cover(&server_keys(seedling.server.id), Bytes::from_static(b"1"));
        });
    }

    fn adopt_changes(&self) {
        let changes = self.dominion.changes.borrow();
        let mut transaction = self.transaction.borrow_mut();
        changes.iter().cloned().for_each(|change| {
            transaction.mutations.extend(change.mutations);
            transaction.write_conflicts.extend(change.write_conflicts);
        });
    }

    fn check_snapshot(&self, flag: Option<&Bytes>) {
        let flag = flag.map_or("N/A".to_owned(), |flag| {
            String::from_utf8_lossy(flag).into_owned()
        });
        let checked = Event::info(c"MasterRecoverySnapshotCheck").unnamed();
        self.dominion.report(
            checked
                .detail(c"SnapRecoveryFlag", flag)
                .detail(c"LastEpochEnd", self.dominion.bounds.get().end.0),
        );
    }

    fn pause_backups(&self) -> Bytes {
        let paused = Event::info(c"MasterRecoveryPauseBackupAgents");
        self.dominion.report(paused.unnamed());
        Bytes::from_static(PAUSE)
    }

    fn unique_id(&self) -> DrawnId {
        let Uid { first, second } = self.dominion.voice.host.random_id();
        DrawnId([first, second])
    }

    fn realm(&self) -> Realm {
        let dominion = &self.dominion;
        let household = &dominion.court.household;
        let home = dominion.home.borrow().clone();
        let logs = dominion.logs().map(|logs| logs.logs_value());
        Realm {
            locality: dominion.primary_locality.get(),
            coordinators: dominion.coordinators.clone(),
            logs: logs.unwrap_or_default(),
            home: super::court::attribute(&household.locality, b"dcid"),
            reach: Reach::OneRegion,
            primary: home.map(Some).into_iter().collect(),
            remote: Vec::new(),
        }
    }

    fn finish(&self) -> Result<(), Fault> {
        let metadata = self.dominion.metadata()?;
        let mutations = self.transaction.borrow().mutations.clone();
        let world = metadata.world.applying(mutations.clone());
        let occasion = Occasion::Commit { retiring_at: None };
        Application::new(&world, occasion, Viewer::Master, None)
            .apply(mutations.iter().map(change_of))
            .map_err(Fault::genuine)?;
        self.transaction.borrow_mut().read_snapshot = self.dominion.bounds.get().first;
        Ok(())
    }
}

pub fn first_transaction(dominion: &Rc<Dominion>) -> Result<CommitTransactionRequest, Fault> {
    let scribe = NativeScribe {
        dominion: dominion.clone(),
        transaction: RefCell::new(CommitTransaction {
            read_conflicts: Vec::new(),
            write_conflicts: Vec::new(),
            mutations: Vec::new(),
            read_snapshot: Version(0),
            report_conflicting_keys: Flag::Off,
            lock_aware: Flag::Off,
            span: None,
            tenants: None,
        }),
    };
    found(&scribe, dominion.bounds.get().end, Mandate::Ordinary)?;
    Ok(CommitTransactionRequest {
        transaction: scribe.transaction.into_inner(),
        reply: ReplyPromise::to(Uid::default()),
        flags: LOCK_AWARE,
        debug_id: None,
        cost: None,
        tags: None,
        span: SpanContext {
            trace: Uid::default(),
            span: 0,
            flags: 0,
        },
        tenant: TenantInfo {
            id: NO_TENANT,
            token: None,
        },
        idempotency_id: Bytes::new(),
    })
}
