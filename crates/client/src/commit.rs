use std::sync::Arc;

use crustacean_core::{
    error::ErrorCode,
    key::KeyRange,
    protocol::{CommitRequest, Request, Response},
    version::{Version, Versionstamp},
};

use crate::{
    attempt::Attempt,
    database::{failure, lock},
    options::ConflictReports,
    scan::View,
    tenant::{Prefix, TenantPlan},
    work::{Changes, Draft},
};

const IDENTITY_SPACE: &[u8] = b"\xff/SC/";
const IDENTITY_LENGTH: usize = 16;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Settlement {
    ReadOnly,
    At(Versionstamp),
}

impl Settlement {
    pub fn version(self) -> Version {
        match self {
            Self::ReadOnly => Version(-1),
            Self::At(stamp) => stamp.version,
        }
    }
}

pub struct PendingCommit(Arc<Attempt>);

impl PendingCommit {
    pub fn new(attempt: Arc<Attempt>) -> Self {
        Self(attempt)
    }

    pub async fn finish(&self) -> Result<(), ErrorCode> {
        self.0
            .fate()
            .guard(async {
                self.0.quiesce().await;
                let settled = self.submit().await;
                self.0.conclude(settled);
                settled.map(|_| ())
            })
            .await
    }

    async fn submit(&self) -> Result<Settlement, ErrorCode> {
        let draft = lock(self.0.work()).draft(self.0.database().dialect())?;
        match draft {
            Draft::ReadOnly => Ok(Settlement::ReadOnly),
            Draft::Changes(changes) => self.send(changes).await,
        }
    }

    async fn send(&self, changes: Changes) -> Result<Settlement, ErrorCode> {
        let identity = KeyRange::single(
            IDENTITY_SPACE
                .iter()
                .copied()
                .chain(std::iter::repeat_with(|| fastrand::u8(..)).take(IDENTITY_LENGTH))
                .collect(),
        );
        let prefix = self.0.obtain_prefix().await?;
        let reads = changes.reads.clone();
        let request = self.assemble(changes, &prefix, &identity).await?;
        let connection = self.0.database().connection();
        match connection?.attempt(Request::Commit(request)).await {
            Ok(Response::Committed(stamp)) => Ok(Settlement::At(stamp)),
            Ok(Response::Conflicted(ranges)) => {
                self.report(reads, &ranges, &prefix);
                Err(ErrorCode::NOT_COMMITTED)
            }
            Ok(other) => Err(failure(other)),
            Err(_) => {
                self.fence(identity).await?;
                Err(ErrorCode::COMMIT_UNKNOWN_RESULT)
            }
        }
    }

    async fn assemble(
        &self,
        changes: Changes,
        prefix: &Prefix,
        identity: &KeyRange,
    ) -> Result<CommitRequest, ErrorCode> {
        let mut plan = TenantPlan::new(View::system(self.0.clone()));
        for edit in &changes.edits {
            plan = plan.with(edit).await?;
        }
        let operations: Vec<_> = changes
            .operations
            .iter()
            .map(|operation| prefix.operation(operation))
            .chain(plan.operations)
            .collect();
        let meter = self.0.meter();
        operations
            .iter()
            .for_each(|operation| meter.write(operation));
        Ok(CommitRequest {
            read_version: self.0.obtain_read_version().await?,
            reads: changes
                .reads
                .iter()
                .map(|range| prefix.range(range))
                .chain(plan.reads)
                .chain(self.0.space().record().map(KeyRange::single))
                .chain([identity.clone()])
                .collect(),
            writes: changes
                .writes
                .iter()
                .map(|range| prefix.range(range))
                .chain(plan.writes)
                .chain([identity.clone()])
                .collect(),
            operations,
        })
    }

    fn report(&self, reads: Vec<KeyRange>, conflicting: &[KeyRange], prefix: &Prefix) {
        match self.0.options().conflict_reports {
            ConflictReports::Omitted => (),
            ConflictReports::Kept => {
                lock(self.0.ledger()).conflicting = reads
                    .into_iter()
                    .filter(|range| conflicting.contains(&prefix.range(range)))
                    .collect();
            }
        }
    }

    async fn fence(&self, identity: KeyRange) -> Result<(), ErrorCode> {
        let barrier = Request::Commit(CommitRequest {
            read_version: Version::default(),
            reads: Vec::new(),
            writes: vec![identity],
            operations: Vec::new(),
        });
        self.0.database().connection()?.persist(barrier).await;
        Ok(())
    }
}
