use std::ffi::CStr;

use bytes::Bytes;
use crustacean_core::{error::ErrorCode, key::KeyRange, selector::KeySelector};
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::Host,
    priority::Priority,
    witness::witnessed,
};
use crustacean_wire::greeting::ProtocolVersion;

use crate::{
    database::{
        Blank, Database, Dialect, Direction, Isolation, Privilege, Selection, Transaction, persist,
    },
    identity::Id,
    keyspace::{SERVER_LIST, owned_by},
    reasons::{AUDIT_CANCELLED, AUDIT_FAILED, AUDIT_NOT_CANCELLED, AUDIT_OUTDATED},
    region_map::{Portion, Region, Rows},
    scrub::{
        errand::is_cancelled,
        office::Coverage,
        record::{Kind, Phase, Stretch},
        stored::{Stored, surplus},
        subject::{Sphere, Subject, records_of},
    },
};

const MOST_ATTEMPTS: u32 = 31;
const PAUSE: f64 = 0.5;

pub fn prepare(transaction: &impl Transaction, access: Privilege) {
    transaction.claim(Privilege::FirstInLine);
    transaction.claim(access);
    transaction.claim(Privilege::ChangeLockedDatabase);
}

pub async fn kept_record(
    transaction: &impl Transaction,
    subject: Subject,
) -> Result<Option<Stored>, Fault> {
    let value = transaction.get(&subject.key()).await?;
    value.as_ref().map(Stored::decoded).transpose()
}

pub fn records_in(range: &KeyRange, rows: Option<i32>, direction: Direction) -> Selection {
    Selection {
        begin: KeySelector::first_at_or_after(range.begin().clone()),
        end: KeySelector::first_at_or_after(range.end().clone()),
        rows,
        bytes: None,
        isolation: Isolation::Serializable,
        direction,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Listing {
    pub direction: Direction,
    pub most: Option<i32>,
    pub phase: Option<Phase>,
}

impl Listing {
    pub const EVERY: Self = Self {
        direction: Direction::Forward,
        most: None,
        phase: None,
    };

    fn is_full(&self, found: &[Stored]) -> bool {
        self.most.is_some_and(|most| found.len() == most as usize)
    }

    fn wants(&self, stored: &Stored) -> bool {
        self.phase.is_none_or(|phase| phase == stored.phase())
    }

    fn rest(&self, range: &KeyRange, rows: &Rows) -> Option<KeyRange> {
        match (rows, self.direction) {
            (Rows::Complete(_), _) => None,
            (Rows::Limited(rows), Direction::Backward) => {
                rows.first().map(|row| range.until(&row.key))
            }
            (Rows::Limited(rows), Direction::Forward) => rows
                .last()
                .map(|row| range.since(KeyRange::single(row.key.clone()).end())),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Standing {
    Open,
    Closed,
}

fn standing(kept: &Stored, noted: &Stored) -> Result<Standing, Fault> {
    let owner = kept.owner();
    match (owner.is_none(), owner == noted.owner(), kept.phase()) {
        (true, _, _) => Err(Fault::violated("a kept audit has an owner")),
        (false, false, _) => Err(Fault::genuine(AUDIT_OUTDATED)),
        (false, true, Phase::Complete) => Ok(Standing::Closed),
        (false, true, Phase::Running) => Ok(Standing::Open),
        (false, true, Phase::Failed) => Err(Fault::genuine(AUDIT_CANCELLED)),
        (false, true, _) => Err(Fault::violated("a kept audit runs or has ended")),
    }
}

fn stretch(region: Region) -> Result<Stretch, Fault> {
    let stored = (!region.value.is_empty()).then(|| Stored::decoded(&region.value));
    let (phase, error) = stored
        .transpose()?
        .map_or((Phase::Unexamined, Bytes::new()), |stored| {
            (stored.phase(), stored.error)
        });
    Ok(Stretch {
        keys: region.keys,
        phase,
        error,
    })
}

pub struct Archive<'a, H: Host, D: Database> {
    pub host: &'a H,
    pub database: &'a D,
    pub portion: Portion,
    pub release: ProtocolVersion,
}

impl<H: Host, D: Database> Archive<'_, H, D> {
    fn debug(&self, kind: &'static CStr) -> Event {
        Event::new(Severity::Debug, kind).unnamed()
    }

    async fn attempts<R>(
        &self,
        transaction: D::Transaction,
        failed: impl Fn() -> Event,
        attempt: impl AsyncFn(&D::Transaction) -> Result<R, Fault>,
    ) -> Result<R, Fault> {
        persist(&transaction, async |transaction| {
            let report = |fault| self.host.report(failed().because(fault));
            witnessed(report, attempt(transaction)).await
        })
        .await
    }

    pub async fn is_removed(&self, server: Id) -> Result<bool, Fault> {
        let event = |kind| self.debug(kind).detail(c"StorageServer", server);
        self.host
            .report(event(c"AuditUtilStorageServerRemovedStart"));
        let failed = || event(c"AuditUtilStorageServerRemovedError");
        let listing = self.attempts(
            self.database.begin(Dialect::Native),
            failed,
            async |transaction| {
                prepare(transaction, Privilege::ReadSystemKeys);
                transaction.get(&owned_by(SERVER_LIST, server)).await
            },
        );
        let is_removed = listing.await?.is_none();
        self.host.report(
            event(c"AuditUtilStorageServerRemovedEnd").detail(c"Removed", i64::from(is_removed)),
        );
        Ok(is_removed)
    }

    pub async fn record(&self, subject: Subject) -> Result<Option<Stored>, Fault> {
        let event = |kind| {
            let event = Event::new(Severity::Debug, kind).about(subject.id);
            event
                .detail(c"AuditID", subject.id)
                .detail(c"AuditType", subject.kind)
                .detail(c"AuditKey", subject.key())
        };
        let failed = || event(c"AuditUtilReadAuditStateError");
        let record = self.attempts(
            self.database.begin(Dialect::Native),
            failed,
            async |transaction| {
                prepare(transaction, Privilege::ReadSystemKeys);
                kept_record(transaction, subject).await
            },
        );
        let record = record.await?;
        self.host.report(event(c"AuditUtilReadAuditState"));
        Ok(record)
    }

    pub async fn records(&self, kind: Kind, listing: Listing) -> Result<Vec<Stored>, Fault> {
        match listing.most {
            Some(0) => Ok(Vec::new()),
            _ => {
                let transaction = self.database.begin(Dialect::Native);
                persist(&transaction, async |transaction| {
                    self.listed(transaction, kind, &listing).await
                })
                .await
            }
        }
    }

    async fn listed(
        &self,
        transaction: &D::Transaction,
        kind: Kind,
        listing: &Listing,
    ) -> Result<Vec<Stored>, Fault> {
        let mut found = Vec::new();
        let mut rest = Some(records_of(kind));
        while let Some(range) = rest {
            prepare(transaction, Privilege::ReadSystemKeys);
            let selection = records_in(&range, listing.most, listing.direction);
            let rows = transaction.select(&selection).await?;
            let mut kept = rows.boundaries().iter();
            while let Some(row) = kept.next().filter(|_| !listing.is_full(&found)) {
                let stored = Stored::decoded(&row.value)?;
                found.extend(listing.wants(&stored).then_some(stored));
            }
            rest = listing
                .rest(&range, &rows)
                .filter(|_| !listing.is_full(&found));
            rest.iter().for_each(|_| transaction.reset());
        }
        Ok(found)
    }

    pub async fn withdraw(&self, subject: Subject) -> Result<(), Fault> {
        self.database.spend(Blank::Transaction);
        let event = |severity, kind| {
            let event = Event::new(severity, kind).about(subject.id);
            event.detail(c"AuditKey", subject.key())
        };
        let started = c"AuditUtilCancelAuditMetadataStart";
        self.host.report(event(Severity::Info, started));
        let failed = || event(Severity::Warning, c"AuditUtilCancelAuditMetadataError");
        let withdrawn = self.attempts(
            self.database.begin_untraced(Dialect::Native),
            failed,
            async |transaction| {
                prepare(transaction, Privilege::ChangeSystemKeys);
                match kept_record(transaction, subject).await? {
                    None => Ok(()),
                    Some(kept) => {
                        let kept = Some(kept)
                            .filter(|kept| kept.subject() == Ok(subject))
                            .ok_or_else(|| Fault::violated("an audit is kept under its own key"))?;
                        let failed = kept.become_phase(Phase::Failed);
                        transaction.set(&subject.key(), &failed.encoded(self.release));
                        transaction.clear(&subject.all_progress());
                        transaction.commit().await?;
                        let ended = c"AuditUtilCancelAuditMetadataEnd";
                        self.host.report(event(Severity::Info, ended));
                        Ok(())
                    }
                }
            },
        );
        withdrawn
            .await
            .map_err(|_| Fault::genuine(AUDIT_NOT_CANCELLED))
    }

    pub async fn prune(&self, kind: Kind, latest: Id, kept: i32) {
        let started = self.debug(c"AuditUtilClearAuditMetadataForTypeStart");
        self.host.report(
            started
                .detail(c"AuditType", kind)
                .detail(c"MaxAuditIdToClear", latest),
        );
        let transaction = self.database.begin(Dialect::Native);
        let pruned = persist(&transaction, async |transaction| {
            let records = self.records(kind, Listing::EVERY).await?;
            let old = records.into_iter();
            let old: Vec<Stored> = old
                .filter(|stored| stored.id().first() <= latest.first())
                .collect();
            prepare(transaction, Privilege::ChangeSystemKeys);
            let discarded = surplus(&old, kept).map(|stored| stored.discard(transaction));
            let discarded: Vec<()> = discarded.collect::<Result<_, _>>()?;
            transaction.commit().await?;
            Ok(discarded.len())
        });
        let failed = |fault| {
            let event = Event::info(c"AuditUtilClearAuditMetadataForTypeError").unnamed();
            self.host
                .report(event.detail(c"AuditType", kind).then_because(fault));
        };
        if let Ok(count) = witnessed(failed, pruned).await {
            let ended = self.debug(c"AuditUtilClearAuditMetadataForTypeEnd");
            self.host.report(
                ended
                    .detail(c"AuditType", kind)
                    .detail(c"NumCleanedFinishAudits", count),
            );
        }
    }

    pub async fn note(&self, noted: &Stored, sphere: Sphere) -> Result<(), Fault> {
        let subject = noted.subject()?;
        let failed = || {
            let event = self
                .debug(c"AuditUtilPersistAuditStateByRangeError")
                .detail(c"AuditID", subject.id)
                .detail(c"AuditType", subject.kind)
                .detail(c"AuditPhase", i64::from(noted.phase));
            match sphere {
                Sphere::Everywhere => event,
                Sphere::On(server) => event.detail(c"AuditServerID", server),
            }
        };
        self.attempts(
            self.database.begin(Dialect::Native),
            failed,
            async |transaction| {
                prepare(transaction, Privilege::ChangeSystemKeys);
                let kept = kept_record(transaction, subject).await?;
                let kept = kept.ok_or(Fault::genuine(AUDIT_CANCELLED))?;
                match standing(&kept, noted)? {
                    Standing::Closed => Ok(()),
                    Standing::Open => {
                        let value = noted.encoded(self.release);
                        let progress = subject.progress(sphere);
                        progress.overwrite(transaction, &noted.keys, &value).await?;
                        transaction.commit().await
                    }
                }
            },
        )
        .await
    }

    pub async fn progress(
        &self,
        subject: Subject,
        sphere: Sphere,
        keys: &KeyRange,
    ) -> Result<Vec<Stretch>, Fault> {
        let failed = || {
            let event = self
                .debug(c"AuditUtilGetAuditStateForRangeError")
                .detail(c"AuditID", subject.id);
            match sphere {
                Sphere::Everywhere => event,
                Sphere::On(server) => event
                    .detail(c"AuditType", subject.kind)
                    .detail(c"AuditServerID", server),
            }
        };
        let map = subject.progress(sphere);
        let regions = self.attempts(
            self.database.begin(Dialect::Native),
            failed,
            async |transaction| {
                prepare(transaction, Privilege::ReadSystemKeys);
                map.read(transaction, keys, self.portion).await
            },
        );
        regions.await?.into_iter().map(stretch).collect()
    }

    pub async fn coverage(
        &self,
        subject: Subject,
        sphere: Sphere,
        keys: &KeyRange,
        settled: impl Fn(),
    ) -> Result<Coverage, Fault> {
        let event = |severity, kind| {
            let event = Event::new(severity, kind).unnamed();
            let event = match sphere {
                Sphere::Everywhere => event,
                Sphere::On(server) => event.detail(c"ServerID", server),
            };
            event
                .detail(c"AuditID", subject.id)
                .detail(c"AuditRange", keys)
                .detail(c"AuditType", subject.kind)
        };
        let (mut coverage, mut rest, mut attempts) = (Coverage::Complete, keys.clone(), 0);
        while coverage == Coverage::Complete && !rest.is_empty() {
            match self.progress(subject, sphere, &rest).await {
                Ok(stretches) => {
                    let mut unexamined = stretches
                        .iter()
                        .filter(|stretch| stretch.phase == Phase::Unexamined);
                    match unexamined.next() {
                        Some(stretch) => {
                            let kind = c"AuditUtilCheckAuditProgressNotFinished";
                            let unfinished = event(Severity::Warning, kind);
                            self.host
                                .report(unfinished.detail(c"UnfinishedRange", &stretch.keys));
                            settled();
                            coverage = Coverage::Partial;
                        }
                        None => {
                            let covered = stretches.last().expect("progress covers some keys");
                            rest = rest.since(covered.keys.end());
                        }
                    }
                }
                Err(fault) if is_cancelled(fault) => Err(fault)?,
                Err(_) if attempts == MOST_ATTEMPTS => {
                    let kind = c"AuditUtilCheckAuditProgressFailed";
                    self.host.report(event(Severity::Warning, kind));
                    settled();
                    Err(Fault::genuine(AUDIT_FAILED))?;
                }
                Err(_) => {
                    self.host.pause(PAUSE, Priority::DEFAULT_DELAY).await?;
                    attempts += 1;
                }
            }
        }
        if coverage == Coverage::Complete {
            settled();
            let kind = c"AuditUtilCheckAuditProgressFinish";
            self.host.report(event(Severity::Info, kind));
        }
        Ok(coverage)
    }
}

pub fn or_missing(record: Option<Stored>) -> Result<Stored, Fault> {
    record.ok_or(Fault::genuine(ErrorCode::KEY_NOT_FOUND))
}
