use std::cell::Cell;

use crustacean_core::key::KeyRange;
use crustacean_runtime::{
    assertion::asserting,
    event::{Event, Severity},
    fault::Fault,
    host::Host,
};
use futures::future::try_join_all;

use crate::{
    database::{Blank, Database},
    reasons::{
        AUDIT_CANCELLED, AUDIT_FAILED, AUDIT_LIMIT_EXCEEDED, AUDIT_MISMATCH, AUDIT_OUTDATED,
        NOT_IMPLEMENTED,
    },
    scrub::{
        errand::{Errand, count, is_cancelled},
        office::{Exam, Examinee, Office, Place, Role, archive},
        record::{Engine, Kind, Phase, Record},
        stored::Stored,
        subject::Sphere,
    },
};

enum Halt {
    Ignored(&'static str),
    Failed(Fault),
}

impl From<Fault> for Halt {
    fn from(fault: Fault) -> Self {
        Self::Failed(fault)
    }
}

struct Stage<'a, S> {
    wanted: &'a KeyRange,
    current: &'a KeyRange,
    place: &'a Place<S>,
}

struct Panel<S> {
    examiner: S,
    members: Vec<S>,
    exam: Exam,
}

#[derive(Default)]
struct Tally {
    issued: Cell<i64>,
    skipped: Cell<i64>,
}

#[derive(Default)]
struct Ratio {
    total: i64,
    complete: i64,
}

fn ended(reason: &'static str) -> Event {
    Event::info(c"DDScheduleAuditOnRangeEnd").detail(c"Reason", reason)
}

pub struct ReplicaSurvey<O: Office>(pub Errand<O>);

impl<O: Office> Clone for ReplicaSurvey<O> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<O: Office> ReplicaSurvey<O> {
    pub async fn dispatch(self) -> Result<(), Fault> {
        let Self(errand) = &self;
        let event = |kind| {
            errand.typed(
                errand
                    .identified(Event::info(kind))
                    .detail(c"Range", &errand.audit.record.keys),
            )
        };
        errand.office.report(event(c"DDDispatchAuditStorageBegin"));
        let dispatched = self.divide().await.map(|Ratio { total, complete }| {
            errand.office.report(
                event(c"DDDispatchAuditStorageEnd")
                    .detail(c"TotalRanges", total)
                    .detail(c"TotalComplete", complete)
                    .detail(c"CompleteRatio", complete as f64 / total as f64),
            );
        });
        errand.conclude_dispatch(dispatched, c"DDDispatchAuditStorageError")
    }

    async fn divide(&self) -> Result<Ratio, Fault> {
        let Self(errand) = self;
        let (office, audit) = (&errand.office, &errand.audit);
        let whole = &audit.record.keys;
        let mut ratio = Ratio::default();
        let mut rest = whole.clone();
        while !rest.is_empty() {
            let stretches = archive(office)
                .progress(audit.record.subject(), Sphere::Everywhere, &rest)
                .await?;
            let covered = stretches.last().expect("progress covers some keys");
            let next = rest.since(covered.keys.end());
            let event = Event::info(c"DDDispatchAuditStorageDispatch");
            let event = errand
                .identified(event)
                .detail(c"Range", whole)
                .detail(c"CurrentRange", &rest);
            office.report(
                errand
                    .typed(event)
                    .detail(c"NextBegin", covered.keys.end())
                    .detail(c"NumAuditStates", stretches.len()),
            );
            for stretch in &stretches {
                ratio.total += 1;
                match audit.unexamined(stretch) {
                    None => ratio.complete += 1,
                    Some(keys) => {
                        audit.budget.available().await?;
                        audit.crew.add(self.clone().schedule(keys));
                    }
                }
            }
            errand.rest().await?;
            rest = next;
        }
        Ok(ratio)
    }

    async fn schedule(self, keys: KeyRange) -> Result<(), Fault> {
        let Self(errand) = &self;
        let (office, tally) = (&errand.office, Tally::default());
        office.database().spend(Blank::Server);
        let event = |event| errand.typed(errand.ranged(event).detail(c"RangeToSchedule", &keys));
        office.report(
            event(Event::info(c"DDScheduleAuditOnRangeBegin"))
                .detail(c"RemainingBudget", i64::from(errand.audit.budget.left())),
        );
        let partition = async { Ok(self.partition(&keys, &tally).await) };
        let scheduled = asserting(partition)
            .await
            .unwrap_or_else(|fault| Err(Halt::Failed(fault)));
        let tallied = |started| {
            event(started)
                .detail(c"SkippedShardsCountInThisSchedule", tally.skipped.get())
                .detail(c"IssuedDoAuditCountInThisSchedule", tally.issued.get())
        };
        match scheduled {
            Ok(()) => {
                office.report(tallied(ended("End")));
                Ok(())
            }
            Err(Halt::Ignored(reason)) => {
                office.report(errand.typed(errand.ranged(ended(reason))));
                Ok(())
            }
            Err(Halt::Failed(fault)) if is_cancelled(fault) => Err(fault),
            Err(Halt::Failed(fault)) => {
                office.report(tallied(Event::info(c"DDScheduleAuditOnRangeError")).because(fault));
                errand.audit.note_mishap();
                Ok(())
            }
        }
    }

    async fn partition(&self, keys: &KeyRange, tally: &Tally) -> Result<(), Halt> {
        let Self(errand) = self;
        let mut rest = keys.clone();
        while !rest.is_empty() {
            let places = errand.office.places(&rest).await?;
            let covered = places.last().expect("every key has a place");
            self.detail(|| {
                errand
                    .event(Severity::Info, c"DDScheduleAuditOnCurrentRange")
                    .detail(c"RangeToSchedule", keys)
                    .detail(c"CurrentRangeToSchedule", &rest)
                    .detail(c"NumTaskRanges", places.len())
                    .detail(c"RangeLocationsBackKey", covered.keys.end())
            });
            let next = rest.since(covered.keys.end());
            for place in &places {
                self.detail(|| {
                    errand
                        .event(Severity::Info, c"DDScheduleAuditOnCurrentRangeTask")
                        .detail(c"RangeToSchedule", keys)
                        .detail(c"CurrentRangeToSchedule", &rest)
                        .detail(c"TaskRange", &place.keys)
                });
                let stage = Stage {
                    wanted: keys,
                    current: &rest,
                    place,
                };
                self.assign(&stage, tally).await?;
                self.detail(|| Event::info(c"DDScheduleAuditOnCurrentRangeTaskAssigned"));
                errand.rest().await?;
            }
            self.detail(|| {
                Event::info(c"DDScheduleAuditOnCurrentRangeAssigned")
                    .detail(c"AssignedRangeTasks", places.len())
                    .detail(c"NextCurrentRangeToScheduleBegin", next.begin())
                    .detail(c"BreakRangeEnd", keys.end())
                    .detail(c"RangeToSchedule", keys)
            });
            rest = next;
        }
        Ok(())
    }

    fn detail(&self, event: impl FnOnce() -> Event) {
        let office = &self.0.office;
        if office.rules().verbose.is_on() {
            office.report(event());
        }
    }

    async fn assign(&self, stage: &Stage<'_, O::Server>, tally: &Tally) -> Result<(), Halt> {
        let Self(errand) = self;
        let Stage {
            wanted,
            current,
            place,
        } = *stage;
        let (office, audit) = (&errand.office, &errand.audit);
        let mut rest = place.keys.clone();
        while !rest.is_empty() {
            let stretches = archive(office)
                .progress(audit.record.subject(), Sphere::Everywhere, &rest)
                .await?;
            let covered = stretches.last().expect("progress covers some keys");
            self.detail(|| {
                errand
                    .event(Severity::Info, c"DDScheduleAuditOnRangeSubTask")
                    .detail(c"AuditRange", &audit.record.keys)
                    .detail(c"RangeToSchedule", wanted)
                    .detail(c"CurrentRangeToSchedule", current)
                    .detail(c"TaskRange", &place.keys)
                    .detail(c"SubTaskBegin", rest.begin())
                    .detail(c"SubTaskEnd", covered.keys.end())
                    .detail(c"NumAuditStates", stretches.len())
            });
            let next = rest.since(covered.keys.end());
            for stretch in &stretches {
                if let Some(keys) = audit.unexamined(stretch) {
                    office.database().spend(Blank::Server);
                    let panel = self.panel(place, keys)?;
                    errand.take_budget("scheduleAuditOnRange1").await?;
                    self.launch(panel, tally).await?;
                }
            }
            self.detail(|| {
                Event::info(c"DDScheduleAuditOnRangeSubTaskAssigned")
                    .detail(c"TaskRange", &place.keys)
                    .detail(c"NextTaskRangeBegin", next.begin())
                    .detail(c"BreakRangeEnd", place.keys.end())
            });
            rest = next;
        }
        Ok(())
    }

    fn panel(&self, place: &Place<O::Server>, keys: KeyRange) -> Result<Panel<O::Server>, Halt> {
        let Errand { office, audit } = &self.0;
        let pick = |group: &Vec<O::Server>| {
            let chosen = office.between(0..group.len() as i64);
            group[chosen as usize].clone()
        };
        let (examiner, members) = match (audit.record.kind, place.groups.as_slice()) {
            (Kind::Regions, [] | [_]) => Err(Halt::Ignored("Single DC, ignore"))?,
            (Kind::Regions, groups) => {
                let members: Vec<O::Server> = groups.iter().map(pick).collect();
                (members[0].clone(), members)
            }
            (_, groups) => {
                let first = groups.first().map(pick);
                let members: Vec<O::Server> = groups.iter().flatten().cloned().collect();
                let replicated = first.filter(|_| members.len() > 1);
                (
                    replicated.ok_or(Halt::Ignored("Single replica, ignore"))?,
                    members,
                )
            }
        };
        let targets = members.iter().map(Examinee::id);
        Ok(Panel {
            exam: Exam {
                audit: audit.record.id,
                owner: office.id(),
                kind: audit.record.kind,
                keys,
                targets: targets.filter(|id| *id != examiner.id()).collect(),
            },
            examiner,
            members,
        })
    }

    async fn launch(&self, panel: Panel<O::Server>, tally: &Tally) -> Result<(), Fault> {
        let wanted = self.0.audit.record.engine;
        let concerned = match wanted {
            Engine::ANY => true,
            _ => {
                let loan = self.0.lend("scheduleAuditOnRange");
                let engines = self.engines(&panel.members).await?;
                loan.settle();
                engines.contains(&wanted)
            }
        };
        let crew = &self.0.audit.crew;
        match concerned {
            true => {
                count(&tally.issued);
                crew.add(self.clone().examine(panel.examiner, panel.exam));
            }
            false => {
                count(&tally.skipped);
                crew.add(self.clone().skip(panel.exam.keys));
            }
        }
        Ok(())
    }

    async fn engines(&self, servers: &[O::Server]) -> Result<Vec<Engine>, Fault> {
        let office = &self.0.office;
        let answers = servers.iter().map(|server| office.engine(server));
        let answers = match try_join_all(answers.collect::<Vec<_>>()).await {
            Err(fault) if !is_cancelled(fault) => {
                let failed = Event::info(c"AuditStorageErrorGetStorageType").unnamed();
                office.report(failed.because(fault));
                Vec::new()
            }
            answers => answers?,
        };
        let known = servers.iter().zip(answers).filter_map(|(server, answer)| {
            answer
                .inspect_err(|fault| {
                    let event =
                        Event::new(Severity::Warning, c"AuditStorageFailedToGetStorageType");
                    office.report(
                        event
                            .unnamed()
                            .because(*fault)
                            .detail(c"StorageServer", server.id())
                            .detail(
                                c"IsTSS",
                                match server.role() {
                                    Role::Twin => "True",
                                    Role::Storage => "False",
                                },
                            ),
                    );
                })
                .ok()
        });
        Ok(known.collect())
    }

    async fn examine(self, server: O::Server, exam: Exam) -> Result<(), Fault> {
        let Self(errand) = &self;
        let audit = &errand.audit;
        match errand.examine(&server, &exam).await {
            Ok(()) => Ok(()),
            Err(fault) if is_cancelled(fault) => Err(fault),
            Err(fault) => match fault.code {
                NOT_IMPLEMENTED | AUDIT_LIMIT_EXCEEDED | AUDIT_CANCELLED | AUDIT_OUTDATED => {
                    Err(fault)
                }
                AUDIT_MISMATCH => {
                    audit.note_mismatch();
                    Ok(())
                }
                _ if errand.is_exhausted() => Err(Fault::genuine(AUDIT_FAILED)),
                _ => {
                    audit.count_retry();
                    audit.crew.add(self.clone().schedule(exam.keys));
                    Ok(())
                }
            },
        }
    }

    async fn skip(self, keys: KeyRange) -> Result<(), Fault> {
        let Self(errand) = &self;
        let (office, audit) = (&errand.office, &errand.audit);
        let event = |kind| {
            let event = errand.typed(errand.ranged(Event::info(kind)));
            audit.tallied(event.detail(c"KeyValueStoreType", audit.record.engine))
        };
        count(&audit.issued);
        let skipped = Record {
            keys: keys.clone(),
            owner: office.id(),
            engine: Engine::ANY,
            phase: Phase::Complete,
            ..audit.record.clone()
        };
        match archive(office)
            .note(&Stored::from(&skipped), Sphere::Everywhere)
            .await
        {
            Ok(()) => {
                count(&audit.skipped);
                office.report(event(c"DDSkipAuditOnRangeComplete"));
                errand.give_back_budget("skipAuditOnRange");
                Ok(())
            }
            Err(fault) if is_cancelled(fault) => Err(fault),
            Err(fault) => {
                office.report(event(c"DDSkipAuditOnRangeError").because(fault));
                errand.give_back_budget("skipAuditOnRange");
                match fault.code {
                    AUDIT_CANCELLED | AUDIT_OUTDATED => Err(fault),
                    _ if errand.is_exhausted() => Err(Fault::genuine(AUDIT_FAILED)),
                    _ => {
                        audit.crew.add(self.clone().schedule(keys));
                        Ok(())
                    }
                }
            }
        }
    }
}
