use crustacean_core::{error::ErrorCode, key::KeyRange, version::Version};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
};
use crustacean_storage::table::Extent;
use futures::{FutureExt, future::LocalBoxFuture};

use crate::{
    audit::{
        Admission, Audit, Comparison, Desk, Finding, Pace, Progress, Verdict, inspect, overlap,
    },
    visit::Rows,
};

const ROUNDS_BETWEEN_RECORDS: u64 = 100;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[repr(C)]
pub struct Work {
    pub rounds: u64,
    pub keys: i64,
    pub bytes: i64,
}

pub trait ReplicaDesk: Desk {
    type Copy: Rows;
    type Rival;

    fn report_round(&self, rest: &KeyRange);
    fn find_servers(&self) -> Operation<()>;
    fn choose_version(&self) -> Operation<Version>;
    fn remotes(&self) -> usize;
    fn copy(&self, index: usize, rest: &KeyRange) -> Result<Self::Copy, Fault>;
    fn copy_bytes(&self, index: usize) -> i64;
    fn identify(&self, server: usize) -> Self::Rival;
    fn report_nothing_to_compare(&self);
    fn report_difference(
        &self,
        rival: &Self::Rival,
        row: usize,
        verdict: Verdict,
        claim: &KeyRange,
    );
    fn report_statistics(&self, claim: &KeyRange, work: Work);
    fn report_errors(&self, errors: usize, claim: &KeyRange);
    fn report_copies_complete(&self, claim: &KeyRange, work: Work, pace: Pace, elapsed: f64);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Coverage {
    Partial,
    Complete,
}

struct Tally {
    claim: KeyRange,
    errors: usize,
}

struct ReplicaAudit<D> {
    desk: D,
    rest: KeyRange,
    coverage: Coverage,
    bytes: i64,
    work: Work,
}

impl<D: ReplicaDesk> ReplicaAudit<D> {
    fn receive(&mut self, index: usize) -> Result<D::Copy, Fault> {
        let copy = self.desk.copy(index, &self.rest)?;
        let bytes = self.desk.copy_bytes(index);
        self.bytes += bytes;
        self.work.bytes += bytes;
        if copy.extent() == Extent::Exhausted {
            self.coverage = Coverage::Complete;
        }
        Ok(copy)
    }

    fn compare(
        &mut self,
        server: usize,
        tally: Tally,
        local: &D::Copy,
        remote: &D::Copy,
    ) -> Result<Tally, Fault> {
        let rival = self.desk.identify(server);
        let compared = Comparison::between(&self.desk.range(), self.rest.begin(), local, remote);
        self.work.keys += compared.agreed as i64;
        let claim = overlap(
            &tally.claim,
            &KeyRange::covering(self.rest.begin().clone(), [compared.covered]),
        );
        let (shown, errors) = match compared.verdict {
            Verdict::Agreeing => (None, 0),
            Verdict::OutOfRange => (Some(&tally.claim), 0),
            Verdict::DifferentKeys | Verdict::DifferentValues => (Some(&tally.claim), 1),
            Verdict::MissingLocally | Verdict::MissingRemotely => (Some(&claim), 1),
        };
        if let Some(shown) = shown {
            self.desk
                .report_difference(&rival, compared.agreed, compared.verdict, shown);
        }
        match compared.verdict {
            Verdict::OutOfRange => Err(Fault::genuine(ErrorCode::WRONG_SHARD_SERVER)),
            _ => Ok(Tally {
                claim,
                errors: tally.errors + errors,
            }),
        }
    }

    async fn record(&mut self, claim: &KeyRange) -> Result<(), Fault> {
        let range = self.desk.range();
        let covered = match (self.coverage, self.work.rounds % ROUNDS_BETWEEN_RECORDS) {
            (Coverage::Complete, _) => Some(range),
            (Coverage::Partial, 0) => Some(range.until(claim.end())),
            (Coverage::Partial, _) => None,
        };
        match covered {
            Some(covered) => self.desk.persist(Finding::Agreement, &covered).await,
            None => Ok(()),
        }
    }

    async fn settle(&mut self, tally: Tally, pace: Pace, since: f64) -> Result<Progress, Fault> {
        let claim = tally.claim;
        match tally.errors {
            0 => {
                self.record(&claim).await?;
                match self.coverage {
                    Coverage::Complete => {
                        self.desk.accept();
                        let elapsed = self.desk.host().now() - since;
                        self.desk
                            .report_copies_complete(&claim, self.work, pace, elapsed);
                        Ok(Progress::Finished)
                    }
                    Coverage::Partial => {
                        self.desk.report_partial(&claim, pace);
                        self.rest = self.desk.range().since(claim.end());
                        Ok(Progress::Partial)
                    }
                }
            }
            errors => {
                self.desk.report_errors(errors, &claim);
                self.desk.persist(Finding::Corruption, &claim).await?;
                self.desk.refuse(ErrorCode::AUDIT_STORAGE_ERROR);
                Ok(Progress::Finished)
            }
        }
    }

    async fn try_round(&mut self, pace: Pace, since: f64) -> Result<Progress, Fault> {
        self.bytes = 0;
        self.desk.report_round(&self.rest);
        self.desk.restart();
        self.desk.find_servers().await?;
        self.desk.choose_version().await?;
        self.desk.read(&self.rest).await?;
        let remotes = self.desk.remotes();
        let copies = (0..=remotes)
            .map(|index| self.receive(index))
            .collect::<Result<Vec<_>, _>>()?;
        if remotes == 0 {
            self.desk.report_nothing_to_compare();
            self.coverage = Coverage::Complete;
        }
        let all = Tally {
            claim: self.rest.clone(),
            errors: 0,
        };
        let tally = (0..remotes).try_fold(all, |tally, server| {
            self.compare(server, tally, &copies[remotes], &copies[server])
        })?;
        self.desk.report_statistics(&tally.claim, self.work);
        self.settle(tally, pace, since).await
    }
}

impl<D: ReplicaDesk> Audit for ReplicaAudit<D> {
    type Desk = D;

    fn desk(&self) -> &D {
        &self.desk
    }

    fn admit(&self) -> Admission {
        Admission::Admitted
    }

    fn round(&mut self, pace: Pace, since: f64) -> LocalBoxFuture<'_, Result<Progress, Fault>> {
        self.try_round(pace, since).boxed_local()
    }

    fn abandon_round(&mut self) {}

    fn bytes(&self) -> i64 {
        self.bytes
    }

    fn close_round(&mut self) {
        self.work.rounds += 1;
    }

    fn reason(&self) -> &'static str {
        ""
    }

    fn close(&mut self) {}
}

pub async fn audit_replicas(desk: impl ReplicaDesk) -> Result<(), Fault> {
    let rest = desk.range();
    inspect(ReplicaAudit {
        desk,
        rest,
        coverage: Coverage::Partial,
        bytes: 0,
        work: Work::default(),
    })
    .await
}
