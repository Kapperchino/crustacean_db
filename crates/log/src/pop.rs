use std::{ffi::CStr, rc::Rc};

use crustacean_core::{
    tag::{Locality, Tag},
    version::Version,
};
use crustacean_runtime::{
    event::{Event, Reporter, Severity},
    fault::Fault,
    host::{Host, Setting},
    priority::Priority,
};
use futures::future::try_join_all;

use crate::{
    child::Child,
    generation::Generation,
    shared::Tracing,
    station::Redirection,
    tag_log::{Origin, Persistence, PopRecord, Predecessor, TagLog},
};

const GRACE: f64 = 0.0001;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Admission {
    Refused,
    Granted,
}

pub struct Gatekeeper<'a, H: Host>(pub &'a Generation<H>);

impl<H: Host> Gatekeeper<'_, H> {
    pub fn close(&self, owner: String) -> Admission {
        let shared = &self.0.shared;
        let current = shared.pop_gate.owner();
        match current.is_empty() {
            true => {
                let deadline = shared.host.now() + shared.tuning.longest_pop_pause;
                shared.pop_gate.close(owner, deadline);
                Admission::Granted
            }
            false => {
                let refused = Event::new(Severity::Warning, c"TLogPopDisableonDisable")
                    .by(Reporter::Nobody)
                    .detail(c"IgnorePopUid", current)
                    .detail(c"UidStr", owner);
                self.report(refused, c"PersistentDatadurableVersion");
                Admission::Refused
            }
        }
    }

    pub fn open(&self, owner: String) -> Admission {
        let gate = &self.0.shared.pop_gate;
        let current = gate.owner();
        match current == owner {
            true => {
                let opened = Event::info(c"EnableTLogPlayAllIgnoredPops2")
                    .detail(c"UidStr", owner)
                    .detail(c"IgnorePopUid", current)
                    .detail(c"IgnorePopDeadline", gate.deadline());
                self.report(opened, c"PersistentDataDurableVersion");
                gate.expire();
                Admission::Granted
            }
            false => {
                self.0.host.report(
                    Event::new(Severity::Warning, c"TLogPopDisableEnableUidMismatch")
                        .by(Reporter::Nobody)
                        .detail(c"IgnorePopUid", current)
                        .detail(c"UidStr", owner),
                );
                Admission::Refused
            }
        }
    }

    fn report(&self, event: Event, durable: &'static CStr) {
        let (generation, marks) = (self.0, &self.0.marks);
        generation.host.report(
            event
                .detail(c"PersistentDataVersion", marks.spilled.get().0)
                .detail(durable, marks.durably_spilled.get().0)
                .detail(c"QueueCommittedVersion", generation.queue_committed.get().0)
                .detail(c"Version", generation.version.get().0),
        );
    }
}

pub struct Pop<H: Host> {
    pub generation: Rc<Generation<H>>,
    pub tag: Tag,
    pub to: Version,
}

impl<H: Host> Pop<H> {
    pub async fn request(self) -> Result<(), Fault> {
        match self.generation.host.now() < self.generation.shared.pop_gate.deadline() {
            true => {
                self.postpone();
                Ok(())
            }
            false => self.apply().await,
        }
    }

    fn postpone(&self) {
        let generation = &self.generation;
        let ignored = Event::new(Severity::Debug, c"IgnoringPopRequest")
            .detail(c"IgnorePopDeadline", generation.shared.pop_gate.deadline());
        generation.host.report(ignored.clone());
        if generation.postponed_pops.borrow().is_empty() {
            let replay = Replay(generation.clone());
            generation.station.adopt(Box::pin(replay.run()));
        }
        generation
            .postponed_pops
            .borrow_mut()
            .entry(self.tag)
            .and_modify(|to| *to = self.to.max(*to))
            .or_insert(self.to.max(Version(0)));
        generation.host.report(
            ignored
                .detail(c"Tag", self.tag.to_string())
                .detail(c"Version", self.to.0),
        );
    }

    pub async fn apply(self) -> Result<(), Fault> {
        match self.redirected()? {
            Some(pop) => pop.advance().await,
            None => Ok(()),
        }
    }

    fn redirected(self) -> Result<Option<Self>, Fault> {
        match self.tag.locality.is_pseudo() {
            false => Ok(Some(self)),
            true => self.mapped(),
        }
    }

    fn mapped(self) -> Result<Option<Self>, Fault> {
        let refusal = |kind| {
            Event::new(Severity::Warning, kind)
                .detail(c"Locality", i64::from(self.tag.locality.0))
                .detail(c"Version", self.to.0)
        };
        let host = self.generation.shared.host.clone();
        match self.generation.station.redirect(self.tag, self.to) {
            Redirection::To(to) => Ok(Some(Self {
                tag: Tag {
                    locality: Locality::LOG_ROUTER,
                    id: self.tag.id,
                },
                to,
                ..self
            })),
            Redirection::Unmapped => match (host.setting(), self.tag.locality) {
                (Setting::Real, _) | (_, Locality::LOG_ROUTER_MAPPED) => {
                    host.report(refusal(c"TLogPopNoPseudoLocality"));
                    Ok(None)
                }
                (Setting::Simulated, _) => Err(Fault::violated(
                    "only mapped log router tags are popped without a mapping",
                )),
            },
            Redirection::Unavailable => {
                host.report(refusal(c"TLogPopNoLogSystem"));
                Ok(None)
            }
        }
    }

    async fn advance(&self) -> Result<(), Fault> {
        match self.generation.messages.tag(self.tag) {
            None => {
                self.generation.create(self.tag, Origin::fresh(self.to));
                Ok(())
            }
            Some(log) if self.to > log.popped.get() => self.raise(&log).await,
            Some(_) => Ok(()),
        }
    }

    async fn raise(&self, log: &TagLog) -> Result<(), Fault> {
        let generation = &self.generation;
        log.popped.set(self.to);
        log.pop_record.set(PopRecord::Stale);
        if log.predecessor.get() == Predecessor::Needed {
            self.release_predecessors(log);
        }
        self.trace(log);
        match self.to > generation.marks.durably_spilled.get() {
            true => {
                generation
                    .erase_before(log, self.to, Priority::TLOG_POP)
                    .await
            }
            false => Ok(()),
        }
    }

    fn release_predecessors(&self, log: &TagLog) {
        let generation = &self.generation;
        let recovered = generation.marks.recovered_at.get();
        generation.recovery.retire_generations(self.tag, self.to);
        if self.to > recovered {
            log.predecessor.set(Predecessor::Released);
            generation.recovery.release(self.tag);
            generation.host.report(
                Event::info(c"TLogPoppedTag")
                    .detail(c"Tags", generation.recovery.remaining())
                    .detail(c"Tag", self.tag.to_string())
                    .detail(
                        c"DurableKCVer",
                        generation.marks.durable_known_committed.get().0,
                    )
                    .detail(c"RecoveredAt", recovered.0)
                    .detail(c"UnpoppedTags", generation.recovery.describe_unpopped()),
            );
            generation.finish_recovery();
        }
    }

    pub fn trace(&self, log: &TagLog) {
        let generation = &self.generation;
        let tuning = &generation.shared.tuning;
        let queue_popped = generation.marks.queue_popped.get();
        let lag = (generation.marks.durably_spilled.get().0 - queue_popped.0) as u64;
        let notable =
            log.predecessor.get() == Predecessor::Needed || lag >= tuning.traced_pop_lag as u64;
        if tuning.pop_tracing == Tracing::On && queue_popped > Version(0) && notable {
            let unpopped = match log.predecessor.get() {
                Predecessor::Needed => "True",
                _ => "False",
            };
            let nothing_persistent = match log.persistence.get() {
                Persistence::Nothing => "True",
                _ => "False",
            };
            generation.host.report(
                Event::info(c"TLogPopDetails")
                    .detail(c"Tag", self.tag.to_string())
                    .detail(c"UpTo", self.to.0)
                    .detail(c"PoppedVersionLag", lag as i64)
                    .detail(
                        c"MinPoppedTag",
                        generation.least_popped_tag.get().to_string(),
                    )
                    .detail(c"QueuePoppedVersion", queue_popped.0)
                    .detail(c"UnpoppedRecovered", unpopped.to_owned())
                    .detail(c"NothingPersistent", nothing_persistent.to_owned()),
            );
        }
    }
}

pub struct Replay<H: Host>(pub Rc<Generation<H>>);

impl<H: Host> Replay<H> {
    pub async fn run(self) -> Result<(), Fault> {
        let generation = self.0;
        let (host, gate) = (&generation.host, &generation.shared.pop_gate);
        while host.now() < gate.deadline() {
            let remaining = (gate.deadline() + GRACE - host.now()).max(0.0);
            host.pause(remaining, Priority::DEFAULT_DELAY).await?;
        }
        let postponed = generation.postponed_pops.take();
        gate.disown();
        let mut pops = Vec::with_capacity(postponed.len());
        for (tag, to) in postponed {
            host.report(
                Event::info(c"PlayIgnoredPop")
                    .detail(c"Tag", tag.to_string())
                    .detail(c"Version", to.0),
            );
            let pop = Pop {
                generation: generation.clone(),
                tag,
                to,
            };
            pops.push(Child::spawn(pop.apply()));
            if pops.len() as i64 % generation.shared.tuning.pop_batch == 0 {
                generation
                    .shared
                    .step_aside(Priority::DEFAULT_YIELD)
                    .await?;
            }
        }
        try_join_all(pops).await?;
        host.report(
            Event::info(c"ResetIgnorePopRequest").detail(c"IgnorePopDeadline", gate.deadline()),
        );
        Ok(())
    }
}
