use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, BTreeSet},
    rc::Rc,
};

use bytes::Bytes;
use crustacean_backup::{
    actor::Actor,
    applying::{
        applier::Applier,
        decoding::Prefixes,
        station::{Commit, Knobs, Reign, Standing, Station},
        versions::Versions,
    },
    change::{Change, Kind},
    file::depot::{Configuration, Encryption, Tenancy, Workers},
    replica::grouping::Origin,
};
use crustacean_commit_proxy::world::{Restore, Restores, StateStore};
use crustacean_core::{interval::Interval, version::Version};
use crustacean_native_database::{
    database::NativeDatabase,
    message::{NOBODY, fresh_span},
};
use crustacean_native_network::{
    service::{Place, Remote},
    station::NativeNetwork,
};
use crustacean_runtime::{crew::Crew, fault::Fault, host::Operation, permits::Permits};
use crustacean_wire::{
    domain::Flag,
    interface::{
        proxy::{CommitTransaction, CommitTransactionRequest, MutationRecord},
        settings::EncryptionKind,
    },
};
use futures::{FutureExt, future::ready};

use crate::{
    household::Household,
    key_ring::{Usage, domain_of, ring},
    proxy_stats::ProxyStats,
    state_world::StateWorld,
    voice::Voice,
};

const LOCK_AWARE: u32 = 1;
const READ_LIMIT: i32 = 1_000_000;
const TENANT_MODE: &[u8] = b"\xff/conf/tenant_mode";
const TENANTS_REQUIRED: &[u8] = b"2";
const KNOBS: Knobs = Knobs {
    lock_bytes: 100_000_000,
    batch_bytes: 1_000_000,
    most_read_bytes: 1_000_000_000,
    least_read_bytes: 11_000_000,
    versions_per_block: 200_000,
    versions_per_hash: 1_000_000,
    decay: 0.99,
    growth: 1.1,
};

#[derive(Clone)]
pub struct Workshop {
    pub voice: Voice,
    pub network: NativeNetwork,
    pub own: Place,
    pub database: NativeDatabase,
    pub stats: Rc<ProxyStats>,
    pub world: StateWorld,
    pub tenants: Rc<RefCell<BTreeSet<i64>>>,
    pub household: Rc<Household>,
    pub encryption: EncryptionKind,
}

fn record(
    Change {
        kind,
        first,
        second,
    }: &Change,
) -> MutationRecord {
    let whole = MutationRecord {
        kind: kind.0,
        first: first.clone(),
        second: second.clone(),
    };
    whole.abbreviated()
}

impl Origin for Workshop {
    type Host = Voice;
    type Database = NativeDatabase;

    fn host(&self) -> &Voice {
        &self.voice
    }

    fn read_limit(&self) -> i32 {
        READ_LIMIT
    }
}

impl Station for Workshop {
    type Draft = ();

    fn knobs(&self) -> &Knobs {
        &KNOBS
    }

    fn reign(&self) -> Reign {
        Reign::Settled
    }

    fn database(&self) -> NativeDatabase {
        self.database.clone()
    }

    fn committed(&self) -> Version {
        self.stats.committed.get()
    }

    fn tenant(&self, id: i64) -> Standing {
        match self.tenants.borrow().contains(&id) {
            true => Standing::Known,
            false => Standing::Unknown,
        }
    }

    fn configuration(&self) -> Operation<Configuration> {
        let mode = self.world.get(TENANT_MODE);
        let tenancy = match mode.as_deref() {
            Some(TENANTS_REQUIRED) => Tenancy::Required,
            _ => Tenancy::Other,
        };
        ready(Ok(Configuration {
            workers: Workers::Disabled,
            encryption: match self.encryption {
                EncryptionKind::Disabled => Encryption::Off,
                EncryptionKind::DomainAware => Encryption::DomainAware,
                EncryptionKind::ClusterAware => Encryption::ClusterAware,
            },
            tenancy,
        }))
        .boxed_local()
    }

    fn domain(&self, sealed: &Change) -> Result<i64, Fault> {
        domain_of(&sealed.first).map(|domain| domain.0)
    }

    fn unseal(&self, sealed: &Change) -> Operation<Change> {
        let ring = ring(&self.household, Usage::Restore);
        let Change { first, second, .. } = sealed.clone();
        async move {
            let opened = ring.unsealed(&first, &second).await?;
            Ok(Change {
                kind: Kind(opened.kind),
                first: opened.first,
                second: opened.second,
            })
        }
        .boxed_local()
    }

    fn draft(&self) {}

    fn commit(&self, (): (), commit: &Commit) -> Operation<()> {
        let transaction = CommitTransaction {
            read_conflicts: Vec::new(),
            write_conflicts: commit.conflicts.clone(),
            mutations: commit.changes.iter().map(record).collect(),
            read_snapshot: commit.snapshot,
            report_conflicting_keys: Flag::Off,
            lock_aware: Flag::Off,
            span: None,
            tenants: None,
        };
        let remote = Remote::at(&self.network, self.own);
        async move {
            let request = |reply| CommitTransactionRequest {
                transaction,
                reply,
                flags: LOCK_AWARE,
                debug_id: None,
                cost: None,
                tags: None,
                span: fresh_span(),
                tenant: NOBODY,
                idempotency_id: Bytes::new(),
            };
            remote.ask(request).await.map(drop)
        }
        .boxed_local()
    }
}

#[derive(Default)]
struct Restoration {
    worker: Option<Actor<()>>,
    goal: Rc<Cell<Version>>,
    versions: Rc<RefCell<Versions>>,
}

impl Restoration {
    fn is_running(&self) -> bool {
        let worker = self.worker.as_ref();
        worker.is_some_and(|worker| worker.outcome().is_none())
    }

    fn start(&mut self, workshop: &Workshop, restore: Restore) {
        let applier = Applier {
            permits: Permits::new(workshop.voice.clone(), KNOBS.lock_bytes),
            station: workshop.clone(),
            name: Bytes::copy_from_slice(restore.name),
            prefixes: Prefixes {
                added: Bytes::copy_from_slice(restore.added_prefix),
                removed: Bytes::copy_from_slice(restore.removed_prefix),
            },
            goal: self.goal.clone(),
            versions: self.versions.clone(),
            crew: Crew::default(),
        };
        self.worker = Some(Actor::launch(applier.run(restore.begin)));
    }
}

pub struct Restorations {
    workshop: Workshop,
    running: RefCell<BTreeMap<Bytes, Restoration>>,
}

impl Restorations {
    pub fn within(workshop: Workshop) -> Self {
        Self {
            workshop,
            running: RefCell::default(),
        }
    }

    fn versions_of(&self, name: &[u8]) -> Rc<RefCell<Versions>> {
        let mut running = self.running.borrow_mut();
        let restoration = running.entry(Bytes::copy_from_slice(name));
        restoration.or_default().versions.clone()
    }
}

impl Restores for Restorations {
    fn advance(&self, restore: Restore) {
        let mut running = self.running.borrow_mut();
        let restoration = running
            .entry(Bytes::copy_from_slice(restore.name))
            .or_default();
        restoration.goal.set(restore.end);
        if !restoration.is_running() {
            restoration.start(&self.workshop, restore);
        }
    }

    fn set_version(&self, name: &[u8], key: &[u8], version: Version) {
        let versions = self.versions_of(name);
        let key = Bytes::copy_from_slice(key);
        versions.borrow_mut().set_from(key, version);
    }

    fn clear_versions(&self, name: &[u8], keys: Interval) {
        let versions = self.versions_of(name);
        versions.borrow_mut().erase(keys.begin(), keys.end());
    }

    fn forget(&self, first: &[u8], end: Option<&[u8]>) {
        let is_forgotten =
            |name: &Bytes| name.as_ref() >= first && end.is_none_or(|end| name.as_ref() < end);
        let forgotten: Vec<Restoration> = {
            let mut running = self.running.borrow_mut();
            let forgotten = running.extract_if(.., |name, _| is_forgotten(name));
            forgotten.map(|(_, restoration)| restoration).collect()
        };
        drop(forgotten);
    }
}
