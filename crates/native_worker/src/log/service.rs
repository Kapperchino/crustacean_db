use std::{cell::RefCell, rc::Rc};

use crustacean_log::{
    pull::{Knowledge, Pull},
    reception::receive,
    rejoining::Primacy,
    service::{
        Ending, LogService, Publication, Reach, RecoveryDesk, Removal, TrackingDesk,
        answer_recovered, answer_trackers, serve_generation,
    },
};
use crustacean_native_network::service::Asked;
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Operation},
    promise::Promised,
};
use crustacean_wire::interface::{common::Void, log::TrackTLogRecoveryReply};
use crustacean_worker::role::Role;
use futures::{FutureExt, TryFutureExt};

use crate::{
    counters::Ledger,
    employment::{await_failure, refresh},
    voice::Voice,
};

use super::{
    desks::{Desks, FrontDesk},
    era::{Era, House},
    lineage::Predecessors,
};

pub struct Service {
    pub house: Rc<House>,
    pub era: Rc<Era>,
    pub desks: Rc<Desks>,
    voice: Voice,
}

impl Service {
    pub fn new(house: &Rc<House>, era: &Rc<Era>, desks: &Rc<Desks>) -> Self {
        Self {
            house: house.clone(),
            era: era.clone(),
            desks: desks.clone(),
            voice: era.berth.voice(),
        }
    }

    pub fn serve(self, reach: Reach) -> Operation<()> {
        serve_generation(self, reach).boxed_local()
    }

    fn log_metrics(&self) -> Operation<()> {
        let ledger = Ledger {
            kind: c"TLogMetrics",
            topic: "TLogMetrics".into(),
            id: self.era.berth.id,
        };
        let (house, generation) = (self.house.clone(), self.era.generation.clone());
        let described = move |event: Event| {
            let (marks, shared) = (&generation.marks, &house.shared);
            event
                .detail(c"Version", generation.version.get().0)
                .detail(c"QueueCommittedVersion", generation.queue_committed.get().0)
                .detail(c"PersistentDataVersion", marks.spilled.get().0)
                .detail(
                    c"PersistentDataDurableVersion",
                    marks.durably_spilled.get().0,
                )
                .detail(c"KnownCommittedVersion", marks.known_committed.get().0)
                .detail(c"QueuePoppedVersion", marks.queue_popped.get().0)
                .detail(c"SharedBytesInput", shared.bytes.input.get())
                .detail(c"SharedBytesDurable", shared.bytes.durable.get())
                .detail(c"SharedOverheadBytesInput", shared.overhead.input.get())
                .detail(c"SharedOverheadBytesDurable", shared.overhead.durable.get())
                .detail(c"Generation", marks.recovery_count.get() as i64)
                .detail(c"KvstoreBytesUsed", house.engine.bytes())
                .detail(c"QueueDiskBytesUsed", house.queue.stored())
        };
        let counters = self.era.berth.counters.clone();
        counters
            .log(self.voice.clone(), ledger, described)
            .boxed_local()
    }
}

impl LogService for Service {
    type Host = Voice;

    fn host(&self) -> &Voice {
        &self.voice
    }

    fn removal(&self) -> Removal {
        match self.era.berth.removed().outcome() {
            None => Removal::Awaited,
            Some(outcome) => Removal::Due(outcome.err().unwrap_or(Fault::INTERNAL)),
        }
    }

    fn open(&self, reach: Reach) {
        let Era {
            generation, berth, ..
        } = self.era.as_ref();
        let crew = &berth.crew;
        let failures = self.desks.failures.take();
        failures
            .into_iter()
            .for_each(|inbox| crew.add(await_failure(inbox)));
        crew.add(berth.removed());
        crew.add(self.log_metrics());
        crew.add(receive(FrontDesk {
            house: self.house.clone(),
            era: self.era.clone(),
            desks: self.desks.clone(),
            news: RefCell::new(Promised::settled(Ok(()))),
        }));
        let sessions = &generation.sessions;
        crew.add(sessions.clone().keep_expiring(self.voice.clone()));
        crew.add(sessions.clone().keep_logging(self.voice.clone()));
        crew.add(refresh(
            self.voice.host.clone(),
            Role::TransactionLog,
            berth.id,
        ));
        if berth.terms.primacy == Primacy::Remote {
            let marks = &generation.marks;
            let begin = match reach {
                Reach::Recovered => marks.recovered_at.get().next(),
                Reach::Unrecovered => marks.unrecovered_before.get(),
            };
            let pull = Pull {
                generation: generation.clone(),
                source: Box::new(Predecessors::new(&self.era, vec![berth.terms.remote_tag])),
                begin,
                end: None,
                knowledge: Knowledge::FromPops,
            };
            crew.add(pull.run());
        }
    }

    fn work(&self) -> Operation<()> {
        self.era.berth.crew.failure().boxed_local()
    }

    fn remove(&self) -> Result<(), Fault> {
        self.house.remove(&self.era)
    }
}

pub struct Completions {
    pub era: Rc<Era>,
    pub desks: Rc<Desks>,
    pub voice: Voice,
}

impl RecoveryDesk for Completions {
    type Host = Voice;

    fn host(&self) -> &Voice {
        &self.voice
    }

    fn recovered(&self) -> Operation<()> {
        self.era
            .generation
            .recovery
            .complete
            .promised()
            .boxed_local()
    }

    fn publication(&self) -> Publication {
        Publication::Allowed
    }

    fn report_withheld(&self) {}

    fn report(&self, ending: Ending) {
        let finished = i64::from(ending == Ending::Finished);
        self.voice
            .report(Event::info(c"TLogRespondToRecovered").detail(c"Finished", finished));
    }

    fn completion_request(&self) -> Operation<()> {
        self.desks.completions.listen()
    }

    fn answer_completion(&self, ending: Ending) {
        let caller = self.desks.completions.take().caller;
        match ending {
            Ending::Finished => caller.answer(Ok(Void {})),
            Ending::Abandoned => caller.withhold(),
        }
    }
}

pub struct Trackers {
    pub era: Rc<Era>,
    pub desks: Rc<Desks>,
}

impl TrackingDesk for Trackers {
    fn tracking_request(&self) -> Operation<()> {
        self.desks.trackers.listen()
    }

    fn track(&self) {
        let Asked { request, caller } = self.desks.trackers.take();
        let known = request.oldest_generation_recover_at;
        let progress = self.era.generation.clone().await_progress(known);
        self.era.berth.crew.add(async move {
            let oldest_unrecovered_start = progress.await?;
            caller.answer(Ok(TrackTLogRecoveryReply {
                oldest_unrecovered_start,
            }));
            Ok(())
        });
    }
}

pub fn answer_recovery(era: &Rc<Era>, desks: &Rc<Desks>) {
    let completions = Completions {
        era: era.clone(),
        desks: desks.clone(),
        voice: era.berth.voice(),
    };
    let trackers = Trackers {
        era: era.clone(),
        desks: desks.clone(),
    };
    let crew = &era.berth.crew;
    crew.add(answer_recovered(completions).map_ok(|never| match never {}));
    crew.add(answer_trackers(trackers).map_ok(|never| match never {}));
}
