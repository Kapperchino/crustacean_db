use bytes::Bytes;
use crustacean_backup::{uid::Uid, wire::Writer};
use crustacean_core::{key::KeyRange, tag::Locality, version::Version};
use crustacean_runtime::fault::Fault;

use crate::{
    muster::{DataCenter, Reach},
    regent::LAST_EPOCH_END,
};

const WRITE_RECOVERY: &[u8] = b"\xff/writeRecovery";
const SNAPSHOT_END: &[u8] = b"\xff/snapshotEndVersion";
const KILL_STORAGE: &[u8] = b"\xff/globals/killStorage";
const REBOOT_WHEN_DURABLE: &[u8] = b"\xff/globals/rebootWhenDurable";
const MOVE_KEYS_OWNER: &[u8] = b"\xff/moveKeysLock/Owner";
const PRIMARY_LOCALITY: &[u8] = b"\xff/globals/primaryLocality";
const BACKUP_FORMAT: &[u8] = b"\xff/backupDataFormat";
const CURRENT_BACKUP_FORMAT: &[u8] = b"4";
const COORDINATORS: &[u8] = b"\xff/coordinators";
const PREVIOUS_COORDINATORS: &[u8] = b"\xff/previousCoordinators";
const LOGS: &[u8] = b"\xff/logs";
const PRIMARY_DATA_CENTER: &[u8] = b"\xff/primaryDatacenter";
const LOG_DATA_CENTERS: &[u8] = b"\xff\x02/tLogDatacenters/";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mandate {
    Ordinary,
    Forced { safe: Locality },
}

#[derive(Clone, Debug)]
pub struct Realm {
    pub locality: Locality,
    pub coordinators: Bytes,
    pub logs: Bytes,
    pub home: DataCenter,
    pub reach: Reach,
    pub primary: Vec<DataCenter>,
    pub remote: Vec<DataCenter>,
}

pub trait Scribe {
    fn stored(&self, key: &[u8]) -> Option<Bytes>;
    fn set(&self, key: &[u8], value: &[u8]);
    fn clear(&self, range: &KeyRange);
    fn seed(&self);
    fn adopt_changes(&self);
    fn check_snapshot(&self, flag: Option<&Bytes>);
    fn pause_backups(&self) -> Bytes;
    fn unique_id(&self) -> Uid;
    fn realm(&self) -> Realm;
    fn finish(&self) -> Result<(), Fault>;
}

struct Founded<'a, S>(&'a S);

struct Amended<'a, S>(&'a S);

impl<'a, S: Scribe> Founded<'a, S> {
    fn new(scribe: &'a S, epoch_end: Version, mandate: Mandate) -> Self {
        match epoch_end {
            Version(0) => scribe.seed(),
            Version(end) => Self::continue_from(scribe, end, mandate),
        }
        Self(scribe)
    }

    fn continue_from(scribe: &S, end: i64, mandate: Mandate) {
        let end = end.to_le_bytes();
        let snapshot = scribe.stored(WRITE_RECOVERY);
        scribe.check_snapshot(snapshot.as_ref());
        if snapshot.is_some() {
            let pause = scribe.pause_backups();
            scribe.set(SNAPSHOT_END, &end);
            scribe.set(&pause, b"");
            scribe.clear(&KeyRange::single(Bytes::from_static(WRITE_RECOVERY)));
        }
        match mandate {
            Mandate::Ordinary => scribe.set(LAST_EPOCH_END, &end),
            Mandate::Forced { safe } => {
                scribe.set(KILL_STORAGE, &safe.0.to_le_bytes());
                scribe.set(LAST_EPOCH_END, &end);
                scribe.set(REBOOT_WHEN_DURABLE, b"");
                let owner = scribe.unique_id().write(Writer::default()).finish();
                scribe.set(MOVE_KEYS_OWNER, &owner);
            }
        }
    }

    fn amended(self) -> Amended<'a, S> {
        let Self(scribe) = self;
        scribe.adopt_changes();
        Amended(scribe)
    }
}

impl<S: Scribe> Amended<'_, S> {
    fn describe(self) -> Result<(), Fault> {
        let Self(scribe) = self;
        let realm = scribe.realm();
        scribe.set(PRIMARY_LOCALITY, &realm.locality.0.to_le_bytes());
        scribe.set(BACKUP_FORMAT, CURRENT_BACKUP_FORMAT);
        let former = scribe.stored(COORDINATORS);
        former
            .filter(|former| *former != realm.coordinators)
            .iter()
            .for_each(|former| scribe.set(PREVIOUS_COORDINATORS, former));
        scribe.set(COORDINATORS, &realm.coordinators);
        scribe.set(LOGS, &realm.logs);
        scribe.set(PRIMARY_DATA_CENTER, realm.home.as_deref().unwrap_or(b""));
        scribe.clear(&KeyRange::starting_with(Bytes::from_static(
            LOG_DATA_CENTERS,
        )));
        let remote = match realm.reach {
            Reach::OneRegion => Vec::new(),
            Reach::ManyRegions => realm.remote,
        };
        realm
            .primary
            .iter()
            .chain(&remote)
            .for_each(|data_center| scribe.set(&log_data_center(data_center), b""));
        scribe.finish()
    }
}

fn log_data_center(data_center: &DataCenter) -> Bytes {
    let key = Writer::starting_with(LOG_DATA_CENTERS);
    match data_center {
        Some(data_center) => key.bytes(&[1]).text(data_center),
        None => key.bytes(&[0]),
    }
    .finish()
}

pub fn found(scribe: &impl Scribe, epoch_end: Version, mandate: Mandate) -> Result<(), Fault> {
    Founded::new(scribe, epoch_end, mandate)
        .amended()
        .describe()
}
