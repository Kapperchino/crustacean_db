use std::{
    path::Path,
    sync::{Arc, PoisonError, RwLock},
};

use anyhow::Result;
use bytes::Bytes;
use crustacean_core::{
    atomic::AtomicOp,
    conflict::{ConflictHistory, Verdict, Window},
    error::ErrorCode,
    mutation::{Mutation, Operation},
    protocol::{CommitRequest, Outcome},
    store::{Snapshot, VersionedStore},
    system::{COORDINATORS, DATABASE_LOCKED, GENERATION},
    version::{Version, Versionstamp},
};

use crate::{
    clock::{VERSIONS_PER_SECOND, VersionClock},
    idempotency::{IdempotencyId, IdempotencyLog},
    lookout::Lookouts,
    wal::{Record, Recovery, Wal},
};

pub const TRANSACTION_LIFETIME: i64 = 5 * VERSIONS_PER_SECOND;
const COMPACTION_FLOOR: usize = 64 << 20;

#[derive(Clone)]
pub struct StoreView(Arc<RwLock<VersionedStore>>);

impl StoreView {
    fn new(store: VersionedStore) -> Self {
        Self(Arc::new(RwLock::new(store)))
    }

    pub fn latest(&self) -> Version {
        self.read(VersionedStore::latest)
    }

    pub fn at(&self, version: Version) -> Result<Snapshot, ErrorCode> {
        self.read(|store| store.at(version).cloned())
    }

    fn read<T>(&self, inspect: impl FnOnce(&VersionedStore) -> T) -> T {
        inspect(&self.0.read().unwrap_or_else(PoisonError::into_inner))
    }

    fn publish(&self, version: Version, snapshot: Snapshot) {
        let mut store = self.0.write().unwrap_or_else(PoisonError::into_inner);
        store.publish(version, snapshot);
        store.forget_before(Version(version.0 - TRANSACTION_LIFETIME));
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Presence {
    Absent,
    Present,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Guard {
    key: Bytes,
    expected: Presence,
    otherwise: ErrorCode,
}

impl Guard {
    pub fn unlocked() -> Self {
        Self {
            key: Bytes::from_static(DATABASE_LOCKED),
            expected: Presence::Absent,
            otherwise: ErrorCode::DATABASE_LOCKED,
        }
    }

    pub fn present(key: Bytes, otherwise: ErrorCode) -> Self {
        Self {
            key,
            expected: Presence::Present,
            otherwise,
        }
    }

    fn violated_by(&self, snapshot: &Snapshot) -> Option<ErrorCode> {
        let found = snapshot
            .get(&self.key)
            .map_or(Presence::Absent, |_| Presence::Present);
        (found != self.expected).then_some(self.otherwise)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Proposal {
    pub request: CommitRequest,
    pub guards: Vec<Guard>,
    pub idempotency: Option<IdempotencyId>,
}

impl From<CommitRequest> for Proposal {
    fn from(request: CommitRequest) -> Self {
        Self {
            request,
            guards: vec![Guard::unlocked()],
            idempotency: None,
        }
    }
}

struct Batch {
    snapshot: Snapshot,
    mutations: Vec<Mutation>,
    outcomes: Vec<Outcome>,
    idempotency: IdempotencyLog,
}

impl Batch {
    fn with(mut self, proposal: &Proposal, stamp: Versionstamp, verdict: &Verdict) -> Self {
        let violation = proposal
            .guards
            .iter()
            .find_map(|guard| guard.violated_by(&self.snapshot));
        let outcome = match (proposal.request.outcome(stamp, verdict), violation) {
            (Outcome::Committed(_), Some(error)) => Outcome::Rejected(error),
            (outcome, _) => outcome,
        };
        if matches!(outcome, Outcome::Committed(_)) {
            self = proposal.request.finalize(stamp).fold(self, Self::applying);
            proposal
                .idempotency
                .iter()
                .for_each(|id| self.idempotency.record(stamp, id));
        }
        self.outcomes.push(outcome);
        self
    }

    fn applying(mut self, mutation: Mutation) -> Self {
        self.snapshot = mutation.apply(self.snapshot);
        self.mutations.push(mutation);
        self
    }

    fn sealed(mut self, version: Version) -> Self {
        std::mem::take(&mut self.idempotency)
            .into_mutations(version)
            .fold(self, Self::applying)
    }
}

pub struct Engine {
    wal: Wal,
    clock: VersionClock,
    store: StoreView,
    conflicts: ConflictHistory,
    lookouts: Lookouts,
}

impl Engine {
    pub const MAX_BATCH: usize = u16::MAX as usize;

    pub fn open(path: &Path) -> Result<Self> {
        let Recovery { wal, records } = Wal::open(path)?;
        let durable = records.last().map_or(Version(0), |record| record.version);
        let snapshot = records
            .iter()
            .flat_map(|record| &record.mutations)
            .fold(Snapshot::default(), |snapshot, mutation| {
                mutation.apply(snapshot)
            });
        let clock = VersionClock::recovered_from(durable);
        Ok(Self {
            wal,
            store: StoreView::new(VersionedStore::new(clock.last(), snapshot)),
            conflicts: ConflictHistory::starting_at(clock.last()),
            clock,
            lookouts: Lookouts::default(),
        })
    }

    pub fn announce(&mut self, coordinators: String, metadata: Vec<Mutation>) -> Result<()> {
        let generation = Mutation::Atomic {
            op: AtomicOp::Add,
            key: Bytes::from_static(GENERATION),
            operand: Bytes::copy_from_slice(&1u64.to_le_bytes()),
        };
        let address = Mutation::Set {
            key: Bytes::from_static(COORDINATORS),
            value: Bytes::from(coordinators),
        };
        let announcement = CommitRequest {
            read_version: Version::default(),
            reads: Vec::new(),
            writes: Vec::new(),
            operations: [generation, address]
                .into_iter()
                .chain(metadata)
                .map(Operation::Plain)
                .collect(),
        };
        self.commit(&[Proposal {
            request: announcement,
            guards: Vec::new(),
            idempotency: None,
        }])
        .map(|_| ())
    }

    pub fn read_version(&self) -> Version {
        self.store.latest()
    }

    pub fn view(&self) -> StoreView {
        self.store.clone()
    }

    pub(crate) fn lookouts(&self) -> Lookouts {
        self.lookouts.clone()
    }

    pub fn commit(&mut self, proposals: &[Proposal]) -> Result<Vec<Outcome>> {
        let version = self.clock.advance();
        let stamps = (0..=u16::MAX).map(|batch| Versionstamp { version, batch });
        let stamped_keys: Vec<_> = proposals
            .iter()
            .zip(stamps.clone())
            .map(|(proposal, stamp)| proposal.request.stamped_keys(stamp))
            .collect();
        let claims: Vec<_> = proposals
            .iter()
            .zip(&stamped_keys)
            .map(|(proposal, stamped_keys)| proposal.request.claims(stamped_keys))
            .collect();
        let window = Window {
            horizon: Version(version.0 - TRANSACTION_LIFETIME),
            version,
        };
        let verdicts = self.conflicts.resolve(window, &claims);
        let batch = Batch {
            snapshot: self.store.at(self.store.latest())?,
            mutations: Vec::new(),
            outcomes: Vec::with_capacity(proposals.len()),
            idempotency: IdempotencyLog::default(),
        };
        let batch = proposals
            .iter()
            .zip(stamps)
            .zip(&verdicts)
            .fold(batch, |batch, ((proposal, stamp), verdict)| {
                batch.with(proposal, stamp, verdict)
            })
            .sealed(version);
        let record = Record {
            version,
            mutations: batch.mutations,
        };
        self.wal.append(&record)?;
        self.store.publish(version, batch.snapshot);
        self.lookouts.alert(&record.mutations);
        self.compact()?;
        Ok(batch.outcomes)
    }

    fn compact(&mut self) -> Result<()> {
        let version = self.store.latest();
        let live = self.store.at(version)?;
        match self.wal.len() > COMPACTION_FLOOR + 2 * live.measure().0 {
            false => Ok(()),
            true => self.wal.replace_with(&Record {
                version,
                mutations: live
                    .iter()
                    .map(|entry| Mutation::Set {
                        key: entry.key.clone(),
                        value: entry.value.clone(),
                    })
                    .collect(),
            }),
        }
    }
}
