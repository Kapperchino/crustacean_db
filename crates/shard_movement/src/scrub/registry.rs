use std::{cell::Cell, collections::BTreeMap, ffi::CStr};

use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Setting},
    witness::witnessed,
};

use crate::{
    database::{
        Blank, Database, Dialect, Direction, Isolation, Privilege, Retrying, Transaction, persist,
    },
    identity::Id,
    keyspace::AUDITS,
    lease::{Lease, Standing, is_conflict},
    mover::everything,
    reasons::{AUDIT_CANCELLED, AUDIT_NOT_RECORDED, MOVE_KEYS_CONFLICT},
    region_map::Rows,
    scrub::{
        archive::{kept_record, prepare, records_in},
        errand::is_cancelled,
        office::{Office, TransactionOf},
        record::{Phase, Record},
        stored::{Stored, surplus},
        subject::{Subject, records_of},
    },
};

const CONFLICT: Fault = Fault::genuine(MOVE_KEYS_CONFLICT);
const MOST_FAILURES: u32 = 51;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Access {
    Enabled,
    Disabled,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Enrolment {
    Kept(Id),
    Wanted(Id),
}

impl Enrolment {
    fn after(chosen: Id, newest: Option<Id>) -> Result<Self, Fault> {
        let next = |newest: u64| Self::Wanted(Id([newest + 1, 0]));
        match (newest.map(Id::first), chosen.first()) {
            (None, _) => Ok(next(0)),
            (Some(newest), 0) => Ok(next(newest)),
            (Some(newest), chosen_first) if newest == chosen_first => Ok(Self::Kept(chosen)),
            (Some(newest), chosen_first) if newest + 1 == chosen_first => Ok(next(newest)),
            _ => Err(Fault::violated("only one distributor starts audits")),
        }
    }
}

enum Reloading {
    Trying { failures: u32 },
    Settled,
}

pub struct Registry<'a, O: Office> {
    office: &'a O,
    lease: Lease,
    access: Access,
}

impl<'a, O: Office> Registry<'a, O> {
    pub fn held(office: &'a O, lease: Lease) -> Self {
        Self {
            office,
            lease,
            access: match office.is_enabled() {
                true => Access::Enabled,
                false => Access::Disabled,
            },
        }
    }

    fn debug(&self, kind: &'static CStr) -> Event {
        Event::new(Severity::Debug, kind).unnamed()
    }

    fn leased(&self, event: Event) -> Event {
        event
            .detail(c"PrevOwner", self.lease.previous_owner.to_string())
            .detail(c"PrevWrite", self.lease.previous_write.to_string())
            .detail(c"MyOwner", self.lease.owner.to_string())
    }

    async fn claim(&self, transaction: &TransactionOf<O>) -> Result<(), Fault> {
        transaction.claim(Privilege::ReadSystemKeys);
        match self.access {
            Access::Enabled => self.claim_lease(transaction).await,
            Access::Disabled => {
                self.office
                    .report(self.debug(c"AuditUtilDisabledByInMemoryCheck"));
                Err(CONFLICT)
            }
        }
    }

    async fn claim_lease(&self, transaction: &TransactionOf<O>) -> Result<(), Fault> {
        match self.lease.standing(transaction).await? {
            Standing::Untouched => {
                let writer = self.office.random_id();
                self.lease.seize(transaction, writer);
                let event = Event::info(c"AuditUtilCheckMoveKeysLock").unnamed();
                let event = self.leased(event);
                self.office
                    .report(event.detail(c"Writer", writer.to_string()));
                Ok(())
            }
            Standing::Held => {
                self.lease.renew(transaction, self.office.random_id());
                Ok(())
            }
            Standing::Disturbed { .. } => {
                self.office.report(self.debug(c"ConflictWithPreviousOwner"));
                Err(CONFLICT)
            }
            Standing::Lost { owner } => {
                let event = self.debug(c"AuditUtilConflictWithNewOwner");
                let event = event.detail(c"CurrentOwner", owner.to_string());
                self.office.report(self.leased(event));
                Err(CONFLICT)
            }
        }
    }

    pub async fn begin(&self, draft: &Record) -> Result<Id, Fault> {
        self.office.database().spend(Blank::Transaction);
        let chosen = Cell::new(Id::NONE);
        let event = |severity, kind| {
            let id = chosen.get();
            let subject = Subject {
                kind: draft.kind,
                id,
            };
            let event = Event::new(severity, kind).about(id);
            event.detail(c"AuditKey", subject.key())
        };
        let started = Event::new(Severity::Debug, c"AuditUtilPersistedNewAuditStateStart");
        self.office.report(started.about(Id::NONE));
        let transaction = self.office.database().begin_untraced(Dialect::Native);
        let enrolled = persist(&transaction, async |transaction| {
            let failed = |fault| {
                let failed = event(Severity::Debug, c"AuditUtilPersistedNewAuditStateError");
                self.office.report(failed.because(fault));
            };
            let enrolled = witnessed(failed, self.enrol(transaction, draft, &chosen)).await?;
            if enrolled != Enrolment::Kept(chosen.get()) {
                let kept = c"AuditUtilPersistedNewAuditState";
                self.office.report(event(Severity::Debug, kept));
            }
            Ok(chosen.get())
        });
        let failed = |fault| {
            let kind = c"AuditUtilPersistedNewAuditStateUnretriableError";
            self.office
                .report(event(Severity::Warning, kind).because(fault));
        };
        witnessed(failed, enrolled).await.map_err(|fault| {
            match (
                is_cancelled(fault),
                is_conflict(fault.code),
                self.office.setting(),
            ) {
                (true, _, _) => fault,
                (false, false, Setting::Simulated) => {
                    Fault::violated("only a lost lease keeps an audit from being recorded")
                }
                _ => Fault::genuine(AUDIT_NOT_RECORDED),
            }
        })
    }

    async fn enrol(
        &self,
        transaction: &TransactionOf<O>,
        draft: &Record,
        chosen: &Cell<Id>,
    ) -> Result<Enrolment, Fault> {
        prepare(transaction, Privilege::ChangeSystemKeys);
        self.claim(transaction).await?;
        let newest = records_in(&records_of(draft.kind), Some(1), Direction::Backward);
        let rows = transaction.select(&newest).await?;
        let newest = rows.boundaries().first();
        let newest = newest.map(|row| Stored::decoded(&row.value)).transpose()?;
        let enrolment = Enrolment::after(chosen.get(), newest.map(|stored| stored.id()))?;
        match enrolment {
            Enrolment::Kept(_) => {}
            Enrolment::Wanted(id) => {
                chosen.set(id);
                let record = Record {
                    id,
                    ..draft.clone()
                };
                let kind = c"AuditUtilPersistedNewAuditStateIdSelected";
                self.office
                    .mention(Event::new(Severity::Verbose, kind).about(id), |event| {
                        event.detail(c"AuditKey", record.subject().key())
                    });
                self.keep(transaction, &record);
                transaction.commit().await?;
            }
        }
        Ok(enrolment)
    }

    fn keep(&self, transaction: &TransactionOf<O>, record: &Record) {
        let stored = Stored::from(record).encoded(self.office.rules().release());
        transaction.set(&record.subject().key(), &stored);
    }

    pub async fn save(&self, record: &Record, occasion: &'static CStr) -> Result<(), Fault> {
        let event = |severity, kind| {
            let occasion = String::from_utf8_lossy(occasion.to_bytes()).into_owned();
            let event = Event::new(severity, kind).about(record.id);
            event
                .detail(c"AuditID", record.id)
                .detail(c"AuditType", record.kind)
                .detail(c"AuditPhase", i64::from(i32::from(record.phase)))
                .detail(c"AuditKey", record.subject().key())
                .detail(c"Context", occasion)
        };
        let transaction = self.office.database().begin(Dialect::Native);
        let saved = persist(&transaction, async |transaction| {
            let failed = |fault| {
                let failed = event(Severity::Warning, c"AuditUtilPersistAuditStateError");
                self.office.report(failed.because(fault));
            };
            witnessed(failed, self.replace(transaction, record)).await
        });
        saved.await?;
        let kept = c"AuditUtilPersistAuditState";
        self.office.report(event(Severity::Info, kept));
        Ok(())
    }

    async fn replace(&self, transaction: &TransactionOf<O>, record: &Record) -> Result<(), Fault> {
        let subject = record.subject();
        prepare(transaction, Privilege::ChangeSystemKeys);
        self.claim(transaction).await?;
        if record.phase == Phase::Complete {
            transaction.clear(&subject.all_progress());
        }
        let kept = kept_record(transaction, subject).await?;
        kept.filter(|kept| kept.phase() != Phase::Failed)
            .ok_or(Fault::genuine(AUDIT_CANCELLED))?;
        self.keep(transaction, record);
        transaction.commit().await
    }

    pub async fn resume(&self) -> Result<Vec<Record>, Fault> {
        let transaction = self.office.database().begin(Dialect::Native);
        let mut running = Vec::new();
        let mut reloading = Reloading::Trying { failures: 0 };
        while let Reloading::Trying { failures } = reloading {
            let attempt = self.reload(&transaction, &mut running);
            let attempt = Retrying::on(&transaction).settle(attempt).await;
            reloading = match attempt {
                Ok(()) => Reloading::Settled,
                Err(fault) if is_cancelled(fault) || is_conflict(fault.code) => Err(fault)?,
                Err(fault) if failures == MOST_FAILURES => {
                    let kind = c"AuditUtilInitAuditMetadataExceedRetryMax";
                    let event = Event::new(Severity::Alarm, kind).about(self.office.id());
                    self.office.report(event.because(fault));
                    Reloading::Settled
                }
                Err(fault) => match transaction.recover(fault).await {
                    Ok(()) => Reloading::Trying { failures },
                    Err(_) => {
                        transaction.reset();
                        Reloading::Trying {
                            failures: failures + 1,
                        }
                    }
                },
            };
        }
        running.iter().map(Record::try_from).collect()
    }

    async fn reload(
        &self,
        transaction: &TransactionOf<O>,
        running: &mut Vec<Stored>,
    ) -> Result<(), Fault> {
        running.clear();
        prepare(transaction, Privilege::ChangeSystemKeys);
        self.claim(transaction).await?;
        let every = everything(AUDITS, Isolation::Serializable);
        let rows = transaction.select(&every).await?;
        self.report_missing(&rows);
        let mut by_kind: BTreeMap<u8, Vec<Stored>> = BTreeMap::new();
        for row in rows.boundaries() {
            let stored = Stored::decoded(&row.value)?;
            self.mention(&stored);
            if stored.phase() == Phase::Running {
                let owned = stored.clone().owned_by(self.office.id());
                let release = self.office.rules().release();
                transaction.set(&stored.subject()?.key(), &owned.encoded(release));
            }
            by_kind.entry(stored.kind).or_default().push(stored);
        }
        for mut records in by_kind.into_values().rev() {
            records.sort_by_key(Stored::id);
            for finished in surplus(&records, self.office.rules().kept) {
                finished.discard(transaction)?;
                self.report_fate(c"AuditUtilMetadataCleared", finished);
            }
            let resumed = records.into_iter();
            running.extend(
                resumed
                    .filter(|stored| stored.phase() == Phase::Running)
                    .inspect(|stored| {
                        self.report_fate(c"AuditUtilMetadataAddedToResume", stored);
                    }),
            );
        }
        transaction.commit().await
    }

    fn report_missing(&self, rows: &Rows) {
        match rows {
            Rows::Complete(_) => {}
            Rows::Limited(found) => {
                let severity = match self.office.setting() {
                    Setting::Simulated => Severity::Error,
                    Setting::Real => Severity::Alarm,
                };
                self.office.report(
                    Event::new(severity, c"AuditUtilLoadMetadataIncomplete")
                        .about(self.office.id())
                        .detail(c"ResMore", 1_i64)
                        .detail(c"ResSize", found.len()),
                );
            }
        }
    }

    fn mention(&self, stored: &Stored) {
        let event = Event::new(Severity::Verbose, c"AuditUtilLoadMetadataEach");
        let id = self.office.id();
        self.office.mention(event.about(id), |event| {
            event
                .detail(c"CurrentDDID", id)
                .detail(c"AuditDDID", stored.owner())
                .detail(c"AuditType", i64::from(stored.kind))
                .detail(c"AuditID", stored.id())
                .detail(c"AuditPhase", i64::from(stored.phase))
        });
    }

    fn report_fate(&self, kind: &'static CStr, stored: &Stored) {
        self.office.report(
            Event::info(kind)
                .about(self.office.id())
                .detail(c"AuditID", stored.id())
                .detail(c"AuditType", i64::from(stored.kind))
                .detail(c"AuditRange", &stored.keys),
        );
    }
}
