use std::{
    cell::{Cell, RefCell},
    ops::Range,
    rc::Rc,
    task::Poll,
};

use bytes::Bytes;
use crustacean_core::key::KeyRange;
use crustacean_runtime::{
    assertion::asserting,
    crew::Crew,
    event::{Event, Reporter},
    fault::Fault,
    host::{Host, Operation, Setting},
    priority::Priority,
    trigger::Watched,
};
use futures::{
    future::{Either, LocalBoxFuture, select},
    poll,
};

use crate::{
    cluster::{Cluster, Holding, Journal, ServerId},
    examination::{Itinerary, Reach, Round, Share, Twins, examine},
    halt::{Halt, passing},
    inspection::{Activity, Inspection, Strictness, persistently},
    locate::{PREFIX, locate},
    pace::Quota,
    record::{Restart, ScanRecord, Switch},
    replicas::Replication,
    survey::survey,
};

const SIMULATED_CEILING: i64 = 50_000_000;
const SIMULATED_INTERVAL: i64 = 7 * 24 * 60 * 60;
const UNUSED_SEEDS: Range<i64> = 0..10_000_000;
const RETRY_DELAY: f64 = 1.0;
const UNCONFIGURED: i64 = -1;

pub trait Dismissal {
    fn requester(&self) -> ServerId;
    fn acknowledge(self);
}

pub trait Post: 'static {
    type Dismissal: Dismissal;

    fn companions(&self) -> Operation<()>;
    fn next_dismissal(&self) -> Operation<Self::Dismissal>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Soundness {
    Sound,
    Flawed,
}

#[derive(Default)]
struct Plan {
    record: RefCell<ScanRecord>,
    switch: Watched<Switch>,
}

impl Plan {
    fn adopt(&self, record: ScanRecord) {
        let switch = record.switch;
        self.record.replace(record);
        self.switch.set(switch);
    }

    async fn refresh(&self, journal: &impl Journal) -> Result<(), Fault> {
        journal.begin()?;
        if let Some(record) = journal.read().await? {
            self.adopt(record);
        }
        let change = journal.watch();
        journal.commit().await?;
        change.await
    }

    async fn follow(self: Rc<Self>, journal: impl Journal) -> Result<(), Fault> {
        loop {
            if let Err(fault) = self.refresh(&journal).await {
                journal.recover(fault).await?;
            }
        }
    }
}

fn prepare(journal: &impl Journal, record: &ScanRecord) -> Result<(), Fault> {
    journal.begin()?;
    journal.write(record)
}

async fn save(journal: &impl Journal, record: &ScanRecord) -> Result<(), Fault> {
    persistently(journal, async || {
        prepare(journal, record)?;
        journal.commit().await
    })
    .await
}

struct Unfinished<F: Fn()>(F);

impl<F: Fn()> Unfinished<F> {
    fn finish(self) {
        std::mem::forget(self);
    }
}

impl<F: Fn()> Drop for Unfinished<F> {
    fn drop(&mut self) {
        (self.0)();
    }
}

type Validation<'a> = LocalBoxFuture<'a, Result<(), Fault>>;

type Lingering<'a> = Option<Validation<'a>>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Start {
    Decided,
    Repeated,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stage {
    Deciding,
    Scanning(Start),
    Retired,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Arrival {
    BeforeTheRound,
    DuringTheRound,
}

async fn meet<M: Future + Unpin>(
    mut meeting: M,
    lingering: &mut Lingering<'_>,
) -> (M::Output, Arrival) {
    match poll!(&mut meeting) {
        Poll::Ready(result) => (result, Arrival::BeforeTheRound),
        Poll::Pending => {
            lingering.take();
            (meeting.await, Arrival::DuringTheRound)
        }
    }
}

enum Interruption<D> {
    Validated,
    Dismissed(D, Arrival),
    Failed(Fault),
    Deserted(Fault),
}

pub struct Scan<H, C, P> {
    inspection: Inspection<H, C>,
    soundness: Rc<Cell<Soundness>>,
    plan: Rc<Plan>,
    post: P,
}

impl<H: Host, C: Cluster, P: Post> Scan<H, C, P> {
    pub fn new(host: H, cluster: C, post: P) -> Self {
        let soundness = Rc::new(Cell::new(Soundness::Sound));
        let mark = soundness.clone();
        Self {
            inspection: Inspection {
                host,
                cluster,
                activity: Activity::Busy,
                strictness: Strictness::Warnings,
                flaw: Rc::new(move || mark.set(Soundness::Flawed)),
            },
            soundness,
            plan: Rc::default(),
            post,
        }
    }

    pub async fn serve(self) -> Result<(), Fault> {
        self.report(Event::info(c"ConsistencyScan_Starting"));
        let _configured = match self.inspection.host.setting() {
            Setting::Simulated => Some(self.set_up_simulation().await?),
            Setting::Real => None,
        };
        let crew = Crew::default();
        crew.rely_on(self.post.companions());
        let journal = self.inspection.cluster.journal();
        crew.rely_on(self.plan.clone().follow(journal));
        let mut stage = Stage::Deciding;
        let mut lingering = Lingering::None;
        while stage != Stage::Retired {
            stage = match stage {
                Stage::Deciding => self.decide(&mut lingering).await?,
                Stage::Scanning(start) => self.scan(start, &crew, &mut lingering).await?,
                Stage::Retired => Stage::Retired,
            };
        }
        Ok(())
    }

    fn report(&self, event: Event) {
        self.inspection.host.report(event);
    }

    async fn set_up_simulation(&self) -> Result<C::Journal, Fault> {
        let record = match self.inspection.host.uniform() < 0.5 {
            true => ScanRecord {
                target_interval: self.inspection.cluster.limits().usual_interval,
                ..ScanRecord::default()
            },
            false => ScanRecord {
                switch: Switch::On,
                ceiling: SIMULATED_CEILING,
                target_interval: SIMULATED_INTERVAL,
                ..ScanRecord::default()
            },
        };
        let event = Event::info(c"SimulatedConsistencyScanConfigRandom")
            .by(Reporter::Nobody)
            .detail(
                c"ConsistencyScanEnabled",
                i64::from(record.switch == Switch::On),
            )
            .detail(c"MaxRate", record.ceiling)
            .detail(c"Interval", record.target_interval);
        self.report(event);
        let journal = self.inspection.cluster.journal();
        save(&journal, &record).await?;
        Ok(journal)
    }

    async fn decide(&self, lingering: &mut Lingering<'_>) -> Result<Stage, Fault> {
        match self.plan.switch.get() {
            Switch::On => Ok(Stage::Scanning(Start::Decided)),
            Switch::Off => {
                self.report(Event::info(c"ConsistencyScan_WaitingForConfigChange"));
                meet(self.plan.switch.next_change(), lingering).await.0?;
                Ok(Stage::Deciding)
            }
        }
    }

    async fn scan<'a>(
        &'a self,
        start: Start,
        crew: &Crew,
        lingering: &mut Lingering<'a>,
    ) -> Result<Stage, Fault> {
        let cancelled = Unfinished(|| {
            let event = Event::info(c"ConsistencyScan_ActorCanceled").because(Fault::CANCELLED);
            self.report(event);
        });
        let stage = self.go_through(start, crew, lingering).await;
        cancelled.finish();
        stage
    }

    async fn go_through<'a>(
        &'a self,
        start: Start,
        crew: &Crew,
        lingering: &mut Lingering<'a>,
    ) -> Result<Stage, Fault> {
        let mut validation: Validation = Box::pin(asserting(self.validate()));
        match self.interruption(&mut validation, crew, lingering).await {
            Interruption::Validated => self.conclude().await,
            Interruption::Dismissed(dismissal, arrival) => {
                match (arrival, start) {
                    (Arrival::BeforeTheRound, Start::Decided) => {
                        self.halt(dismissal);
                        drop(validation);
                    }
                    (Arrival::BeforeTheRound, Start::Repeated) => {
                        self.halt(dismissal);
                        lingering.replace(validation);
                    }
                    (Arrival::DuringTheRound, _) => {
                        drop(validation);
                        self.halt(dismissal);
                    }
                }
                Ok(Stage::Deciding)
            }
            Interruption::Failed(fault) => {
                self.report(Event::info(c"ConsistencyScan_Died").because(fault));
                Ok(Stage::Deciding)
            }
            Interruption::Deserted(fault) => {
                self.report(Event::info(c"ConsistencyScan_Died").because(fault));
                Err(fault)
            }
        }
    }

    fn halt(&self, dismissal: P::Dismissal) {
        let requester = dismissal.requester();
        dismissal.acknowledge();
        self.report(Event::info(c"ConsistencyScan_Halted").detail(c"ReqID", requester));
    }

    async fn conclude(&self) -> Result<Stage, Fault> {
        match self.soundness.replace(Soundness::Sound) {
            Soundness::Sound => {
                self.report(Event::info(c"ConsistencyScan_Done"));
                Ok(Stage::Retired)
            }
            Soundness::Flawed => {
                self.report(Event::info(c"ConsistencyScan_Failed"));
                let priority = Priority::DEFAULT_DELAY;
                self.inspection.host.pause(RETRY_DELAY, priority).await?;
                Ok(Stage::Scanning(Start::Repeated))
            }
        }
    }

    async fn interruption(
        &self,
        validation: &mut Validation<'_>,
        crew: &Crew,
        lingering: &mut Lingering<'_>,
    ) -> Interruption<P::Dismissal> {
        let summons = select(self.post.next_dismissal(), crew.failure());
        let (result, arrival) = meet(select(validation, summons), lingering).await;
        match result {
            Either::Left((Ok(()), _)) => Interruption::Validated,
            Either::Right((Either::Left((Ok(dismissal), _)), _)) => {
                Interruption::Dismissed(dismissal, arrival)
            }
            Either::Left((Err(fault), _)) | Either::Right((Either::Left((Err(fault), _)), _)) => {
                Interruption::Failed(fault)
            }
            Either::Right((Either::Right((outcome, _)), _)) => {
                let finished = || Fault::violated("the companions never finish");
                Interruption::Deserted(outcome.err().unwrap_or_else(finished))
            }
        }
    }

    async fn validate(&self) -> Result<(), Fault> {
        let cluster = &self.inspection.cluster;
        let journal = cluster.journal();
        let opening = ScanRecord {
            switch: Switch::On,
            round_started: cluster.epoch_seconds(),
            ..self.plan.record.borrow().clone()
        };
        let unfinished = Unfinished(|| {
            prepare(&journal, &self.close(&opening)).unwrap_or_default();
        });
        let mut holdings = Vec::new();
        let outcome = asserting(async { Ok(self.check(&mut holdings).await) })
            .await
            .unwrap_or_else(|fault| Err(Halt::Failed(fault)));
        unfinished.finish();
        match outcome {
            Ok(()) | Err(Halt::Abandoned) => {}
            Err(Halt::Failed(fault)) => {
                let event = Event::info(c"ConsistencyScan_Retry").because(passing(fault)?);
                self.inspection.report(event);
            }
        }
        save(&journal, &self.close(&opening)).await
    }

    fn close(&self, opening: &ScanRecord) -> ScanRecord {
        self.inspection
            .report(Event::info(c"ConsistencyScan_FinishedCheck"));
        let cluster = &self.inspection.cluster;
        let finished = cluster.epoch_seconds();
        let latest = self.plan.record.borrow().clone();
        ScanRecord {
            previous_bytes: latest.previous_bytes,
            progress: latest.progress,
            round_finished: finished,
            round_duration: cluster.smoothed(finished - opening.round_started),
            finished_rounds: latest.finished_rounds + 1,
            ..opening.clone()
        }
    }

    async fn check(&self, holdings: &mut Vec<Holding<C::Server>>) -> Result<(), Halt> {
        let range = KeyRange::starting_with(Bytes::from_static(PREFIX));
        *holdings = survey(&self.inspection, &range).await?;
        let locations = locate(&self.inspection, holdings).await?;
        self.inspection.host.between(UNUSED_SEEDS);
        let plan = self.plan.record.borrow().clone();
        let round = Round {
            locations,
            quota: Quota {
                ceiling: plan.ceiling,
                target_interval: plan.target_interval,
                previous_bytes: plan.previous_bytes,
            },
            replication: Replication {
                team_size: UNCONFIGURED,
                regions: 1,
            },
            share: Share {
                client: 0,
                clients: 1,
                reach: Reach::Alone,
                sample_factor: 1,
            },
            itinerary: match plan.restart {
                Restart::FromTheStart => Itinerary::InKeyOrder,
                Restart::WhereLeftOff => Itinerary::ResumedAt(plan.progress),
            },
            twins: Twins::Ignored,
        };
        let bytes = examine(&self.inspection, round).await?;
        self.plan.record.borrow_mut().previous_bytes = bytes;
        Ok(())
    }
}
