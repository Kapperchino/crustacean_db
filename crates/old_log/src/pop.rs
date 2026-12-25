use std::{ffi::CStr, rc::Rc};

use crustacean_core::{
    tag::{Locality, Tag},
    version::Version,
};
use crustacean_log::{
    child::Child,
    generation::Generation,
    pop::{Admission, Gatekeeper, Pop},
    shared::PopGate,
    station::Redirection,
    tag_log::{Origin, PopRecord, Predecessor, TagLog},
};
use crustacean_runtime::{
    event::{Event, Reporter, Severity},
    fault::Fault,
    host::Host,
    priority::Priority,
};
use futures::future::try_join_all;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Reception {
    Applied,
    Ignored,
    Overdue,
}

struct Target {
    tag: Tag,
    to: Version,
}

pub struct Pops<H: Host>(pub Rc<Generation<H>>);

impl<H: Host> Pops<H> {
    pub fn close(&self, owner: String) -> Admission {
        Gatekeeper(&self.0).close(owner)
    }

    pub async fn request(self, tag: Tag, to: Version) -> Result<(), Fault> {
        if self.reception() == Reception::Overdue {
            self.announce(c"EnableTLogPlayAllIgnoredPops");
            let replayed = self.replay();
            self.0.postponed_pops.take();
            try_join_all(replayed).await?;
            self.announce_reset();
        }
        Self(self.0.clone()).pop(Target { tag, to }).await
    }

    pub async fn open(self, owner: String) -> Result<Admission, Fault> {
        let current = self.gate().owner();
        match current == owner {
            false => {
                self.report(
                    Event::new(Severity::Warning, c"TLogPopDisableEnableUidMismatch")
                        .detail(c"IgnorePopUid", current)
                        .detail(c"UidStr", owner),
                );
                Ok(Admission::Refused)
            }
            true => {
                self.announce(c"EnableTLogPlayAllIgnoredPops2");
                let replayed = self.replay();
                self.announce_opened(owner);
                try_join_all(replayed).await?;
                self.0.postponed_pops.take();
                Ok(Admission::Granted)
            }
        }
    }

    fn report(&self, event: Event) {
        self.0.shared.host.report(event.by(Reporter::Nobody));
    }

    fn gate(&self) -> &PopGate {
        &self.0.shared.pop_gate
    }

    fn reception(&self) -> Reception {
        let gate = self.gate();
        let overdue = self.0.shared.host.now() > gate.deadline();
        match (gate.owner().is_empty(), overdue) {
            (true, _) => Reception::Applied,
            (false, false) => Reception::Ignored,
            (false, true) => Reception::Overdue,
        }
    }

    fn announce(&self, kind: &'static CStr) {
        self.report(Event::info(kind));
    }

    fn announce_reset(&self) {
        let now = self.0.shared.host.now();
        self.report(
            Event::info(c"ResetIgnorePopRequest")
                .detail(c"Now", now)
                .detail(c"IgnorePopRequest", self.ignoring())
                .detail(c"IgnorePopDeadline", self.gate().deadline()),
        );
    }

    fn announce_opened(&self, owner: String) {
        let (generation, marks) = (&self.0, &self.0.marks);
        self.report(
            Event::info(c"TLogExecCmdPopEnable")
                .detail(c"UidStr", owner)
                .detail(c"IgnorePopUid", self.gate().owner())
                .detail(c"IgnporePopRequest", self.ignoring())
                .detail(c"IgnporePopDeadline", self.gate().deadline())
                .detail(c"PersistentDataVersion", marks.spilled.get().0)
                .detail(
                    c"PersistentDatadurableVersion",
                    marks.durably_spilled.get().0,
                )
                .detail(c"QueueCommittedVersion", generation.queue_committed.get().0)
                .detail(c"Version", generation.version.get().0),
        );
    }

    fn ignoring(&self) -> i64 {
        i64::from(self.reception() != Reception::Applied)
    }

    fn replay(&self) -> Vec<Child<()>> {
        self.gate().expire();
        self.gate().disown();
        let postponed = self.0.postponed_pops.borrow().clone();
        postponed
            .into_iter()
            .map(|(tag, to)| {
                self.report(
                    Event::info(c"PlayIgnoredPop")
                        .detail(c"Tag", tag.to_string())
                        .detail(c"Version", to.0),
                );
                Child::spawn(Self(self.0.clone()).pop(Target { tag, to }))
            })
            .collect()
    }

    async fn pop(self, target: Target) -> Result<(), Fault> {
        match self.reception() {
            Reception::Applied => self.apply(target).await,
            Reception::Ignored | Reception::Overdue => {
                self.postpone(target);
                Ok(())
            }
        }
    }

    fn postpone(&self, target: Target) {
        let ignored = Event::new(Severity::Debug, c"IgnoringPopRequest")
            .detail(c"IgnorePopDeadline", self.gate().deadline());
        self.report(ignored.clone());
        self.0
            .postponed_pops
            .borrow_mut()
            .entry(target.tag)
            .and_modify(|to| *to = target.to.max(*to))
            .or_insert(target.to);
        self.report(
            ignored
                .detail(c"Tag", target.tag.to_string())
                .detail(c"Version", target.to.0),
        );
    }

    async fn apply(&self, target: Target) -> Result<(), Fault> {
        match self.redirect(target)? {
            Some(target) => self.advance(target).await,
            None => Ok(()),
        }
    }

    fn redirect(&self, target: Target) -> Result<Option<Target>, Fault> {
        let Target { tag, to } = target;
        match tag.locality.is_pseudo() {
            false => Ok(Some(target)),
            true => match self.0.station.redirect(tag, to) {
                Redirection::To(to) => Ok(Some(Target {
                    tag: Tag {
                        locality: Locality::LOG_ROUTER,
                        id: tag.id,
                    },
                    to,
                })),
                Redirection::Unmapped => Err(Fault::violated(
                    "a popped pseudo tag belongs to the log system",
                )),
                Redirection::Unavailable => {
                    self.0.shared.host.report(
                        Event::new(Severity::Warning, c"TLogPopNoLogSystem")
                            .detail(c"Locality", i64::from(tag.locality.0))
                            .detail(c"Version", to.0),
                    );
                    Ok(None)
                }
            },
        }
    }

    async fn advance(&self, target: Target) -> Result<(), Fault> {
        let generation = &self.0;
        match generation.messages.tag(target.tag) {
            None => {
                generation.create(target.tag, Origin::fresh(target.to));
                Ok(())
            }
            Some(log) if target.to > log.popped.get() => {
                log.popped.set(target.to);
                log.pop_record.set(PopRecord::Stale);
                self.release_predecessor(&log, target.to);
                let pop = Pop {
                    generation: generation.clone(),
                    tag: target.tag,
                    to: target.to,
                };
                pop.trace(&log);
                match target.to > generation.marks.durably_spilled.get() {
                    true => {
                        generation
                            .erase_before(&log, target.to, Priority::TLOG_POP)
                            .await
                    }
                    false => Ok(()),
                }
            }
            Some(_) => Ok(()),
        }
    }

    fn release_predecessor(&self, log: &TagLog, to: Version) {
        let (generation, marks) = (&self.0, &self.0.marks);
        let recovered = marks.recovered_at.get();
        if log.predecessor.get() == Predecessor::Needed && to > recovered {
            log.predecessor.set(Predecessor::Released);
            generation.recovery.release(log.tag);
            let durable = marks.durable_known_committed.get();
            generation.host.report(
                Event::info(c"TLogPoppedTag")
                    .detail(c"Tags", generation.recovery.remaining())
                    .detail(c"Tag", log.tag.to_string())
                    .detail(c"DurableKCVer", durable.0)
                    .detail(c"RecoveredAt", recovered.0),
            );
            if generation.recovery.remaining() == 0 && durable >= recovered {
                generation.recovery.complete.settle(Ok(()));
            }
        }
    }
}
