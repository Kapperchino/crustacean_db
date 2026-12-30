use std::{cell::Cell, rc::Rc, thread::LocalKey};

use bytes::Bytes;
use crustacean_backup::{
    file::depot::{Keeper, Shop},
    replica::{
        craft::ReplicaCraft,
        mirror::{Crowding, Mirror, ReplicaKnobs},
    },
    task_bucket::{
        chore::{Chore, Premises},
        milestone::Milestones,
        workshop::{Craft, Tally, Workshop},
    },
    uid::Uid,
};
use crustacean_core::key::KeyRange;
use crustacean_encryption::json::Json;
use crustacean_native_database::{
    database::NativeDatabase, status::fetch, transaction::NativeTransaction,
};
use crustacean_native_network::station::Native;
use crustacean_runtime::{fault::Fault, host::Operation};
use futures::{FutureExt, future::ready};

use crate::{
    depot::{Room, dated, standard_ranges},
    settings::{Space, Tuning},
    shelf::random_id,
    task::NativeTask,
};

const SIZE_LIMIT: i32 = 503;
const WIDE_BYTES: i64 = 20_000_000;

thread_local! {
    static LAST_ERROR: Cell<f64> = const { Cell::new(0.0) };
}

pub struct CopyWork {
    craft: ReplicaCraft,
    shop: Shop<NativeMirror>,
}

pub struct OwnWork {
    chore: Chore,
    premises: Premises<NativeMirror>,
}

pub enum MirrorCraft {
    Copy(CopyWork),
    Own(OwnWork),
}

impl Craft<NativeMirror> for MirrorCraft {
    fn execute(&self, database: &NativeDatabase, task: &NativeTask<Native>) -> Operation<()> {
        match self {
            Self::Copy(CopyWork { craft, shop }) => {
                craft.execute(shop.clone(), database.clone(), task.clone())
            }
            Self::Own(_) => ready(Ok(())).boxed_local(),
        }
    }

    fn finish(&self, transaction: &NativeTransaction, task: &NativeTask<Native>) -> Operation<()> {
        match self {
            Self::Copy(CopyWork { craft, shop }) => {
                craft.finish(shop.clone(), transaction.clone(), task.clone())
            }
            Self::Own(OwnWork { chore, premises }) => chore.finish(premises, transaction, task),
        }
    }

    fn blame(
        &self,
        _database: &NativeDatabase,
        _task: &NativeTask<Native>,
        _fault: Fault,
    ) -> Operation<()> {
        ready(Ok(())).boxed_local()
    }
}

#[derive(Clone)]
pub struct NativeMirror {
    room: Room,
    source: NativeDatabase,
    tuning: Rc<Tuning>,
    milestones: Rc<Milestones>,
}

impl NativeMirror {
    pub fn open(host: Native, source: &NativeDatabase, tuning: Rc<Tuning>) -> Shop<Self> {
        Shop {
            bucket: Rc::new(Space::Replicas.bucket(&tuning)),
            depot: Self {
                milestones: Rc::new(Space::Replicas.milestones()),
                tuning,
                source: source.clone(),
                room: Room::new(host),
            },
        }
    }
}

impl Workshop for NativeMirror {
    type Host = Native;
    type Database = NativeDatabase;
    type Task = NativeTask<Native>;
    type Craft = MirrorCraft;

    fn host(&self) -> &Native {
        self.room.host()
    }

    fn unique_id(&self) -> Uid {
        random_id(self.room.host())
    }

    fn row_limit(&self) -> usize {
        self.tuning.row_limit
    }

    fn blank_task(&self) -> NativeTask<Native> {
        NativeTask::blank(self.room.host().clone())
    }

    fn craft(&self, kind: Option<&Bytes>) -> Result<Option<MirrorCraft>, Fault> {
        let craft = kind.and_then(|kind| ReplicaCraft::named(kind));
        let chore = kind.and_then(Chore::named);
        Ok(match (craft, chore) {
            (Some(craft), _) => Some(MirrorCraft::Copy(CopyWork {
                shop: Shop {
                    bucket: Rc::new(Space::Replicas.bucket(&self.tuning)),
                    depot: self.clone(),
                },
                craft,
            })),
            (None, Some(chore)) => Some(MirrorCraft::Own(OwnWork {
                premises: Premises {
                    bucket: Space::Replicas.bucket(&self.tuning),
                    milestones: Space::Replicas.milestones(),
                    workshop: self.clone(),
                },
                chore,
            })),
            (None, None) => None,
        })
    }

    fn count(&self, tally: Tally) {
        self.room.count(tally);
    }

    fn publish_tallies(&self) {
        self.room.publish_tallies();
    }
}

impl Keeper for NativeMirror {
    fn read_limit(&self) -> i32 {
        self.tuning.read_limit
    }

    fn row_bytes(&self) -> i64 {
        self.tuning.files.row_bytes
    }

    fn milestones(&self) -> &Milestones {
        &self.milestones
    }

    fn explain(&self, fault: Fault) -> String {
        fault.code.description().to_string()
    }

    fn dated(&self, epochs: i64) -> String {
        dated(epochs)
    }

    fn database_of(&self, transaction: &NativeTransaction) -> NativeDatabase {
        transaction.database().clone()
    }
}

impl Mirror for NativeMirror {
    type Agent = ();

    fn knobs(&self) -> &ReplicaKnobs {
        &self.tuning.replicas
    }

    fn source(&self) -> NativeDatabase {
        self.source.clone()
    }

    fn standard_ranges(&self) -> Vec<KeyRange> {
        standard_ranges()
    }

    fn crowding(&self) -> Crowding {
        Crowding::Heeded
    }

    fn meet_agent(&self) {}

    fn name(&self, fault: Fault) -> String {
        fault.code.name().to_string()
    }

    fn widen(&self, transaction: &NativeTransaction) {
        transaction
            .option(SIZE_LIMIT, Some(&WIDE_BYTES.to_le_bytes()))
            .unwrap_or_default();
    }

    fn last_error(&self) -> &'static LocalKey<Cell<f64>> {
        &LAST_ERROR
    }

    fn status(&self, database: &NativeDatabase) -> Operation<Json> {
        fetch(database.clone()).boxed_local()
    }
}
