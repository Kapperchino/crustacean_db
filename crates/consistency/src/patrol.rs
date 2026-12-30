use std::{cell::Cell, convert::Infallible, ops::Range, rc::Rc};

use bytes::Bytes;
use crustacean_core::key::KeyRange;
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
    trigger::Watched,
};
use futures::future::{Either, select};

use crate::{
    cluster::Cluster,
    examination::{Itinerary, Reach, Round, Share, Twins, examine},
    halt::{Halt, passing},
    inspection::{Activity, Inspection, Strictness},
    locate::{PREFIX, locate},
    pace::Quota,
    replicas::Replication,
    survey::survey,
};

const CEILING: i64 = 50_000_000;
const TARGET_INTERVAL: i64 = 7 * 24 * 60 * 60;
const REST: f64 = 5.0;
const SEEDS: Range<i64> = 0..10_000_000;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Permit {
    #[default]
    Granted,
    Suspended,
}

pub trait Watchpost: 'static {
    fn permit(&self) -> &Watched<Permit>;
    fn replication(&self) -> Operation<Replication>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Step {
    Setting,
    Checking,
    Resting,
}

pub struct Patrol<H, C, W> {
    inspection: Inspection<H, C>,
    post: W,
    seed: i64,
    repetitions: Cell<i64>,
    previous_bytes: Cell<i64>,
}

impl<H: Host, C: Cluster, W: Watchpost> Patrol<H, C, W> {
    pub fn new(host: H, cluster: C, post: W) -> Self {
        Self {
            seed: host.between(SEEDS),
            inspection: Inspection {
                host,
                cluster,
                activity: Activity::Busy,
                strictness: Strictness::Errors,
                flaw: Rc::new(|| {}),
            },
            post,
            repetitions: Cell::default(),
            previous_bytes: Cell::default(),
        }
    }

    pub async fn walk(self) -> Result<Infallible, Fault> {
        self.inspection.report(Event::info(c"ConsistencyCheck"));
        let mut step = Step::Setting;
        loop {
            step = match step {
                Step::Setting => self.set_out().await?,
                Step::Checking => self.check_unless_suspended().await?,
                Step::Resting => {
                    let host = &self.inspection.host;
                    host.pause(REST, Priority::DEFAULT_DELAY).await?;
                    Step::Setting
                }
            };
        }
    }

    async fn set_out(&self) -> Result<Step, Fault> {
        let permit = self.post.permit();
        match permit.get() {
            Permit::Suspended => {
                let event = Event::info(c"ConsistencyCheck_Suspended");
                self.inspection.report(event);
                permit.next_change().await?;
                Ok(Step::Setting)
            }
            Permit::Granted => {
                let event = Event::info(c"ConsistencyCheck_StartingOrResuming");
                self.inspection.report(event);
                Ok(Step::Checking)
            }
        }
    }

    async fn check_unless_suspended(&self) -> Result<Step, Fault> {
        let change = self.post.permit().next_change();
        match select(Box::pin(self.go_round()), change).await {
            Either::Left(((), _)) => {
                self.repetitions.set(self.repetitions.get() + 1);
                Ok(Step::Resting)
            }
            Either::Right((changed, _)) => changed.map(|()| Step::Setting),
        }
    }

    async fn go_round(&self) {
        let host = &self.inspection.host;
        let began = host.now();
        match self.check().await.map_err(|halt| match halt {
            Halt::Abandoned => None,
            Halt::Failed(fault) => Some(passing(fault)),
        }) {
            Ok(()) | Err(None) => {}
            Err(Some(Ok(fault))) => {
                let event = Event::info(c"ConsistencyCheck_Retry").because(fault);
                self.inspection.report(event);
            }
            Err(Some(Err(fault))) => {
                let (code, name) = (fault.code.0, fault.code.name());
                self.inspection.fail(&format!("Error {code} - {name}"));
            }
        }
        self.inspection.report(
            Event::info(c"ConsistencyCheck_FinishedCheck")
                .detail(c"Repetitions", self.repetitions.get())
                .detail(c"TimeSpan", host.now() - began),
        );
    }

    async fn check(&self) -> Result<(), Halt> {
        let replication = self.post.replication().await?;
        let range = KeyRange::starting_with(Bytes::from_static(PREFIX));
        let holdings = survey(&self.inspection, &range).await?;
        let locations = locate(&self.inspection, &holdings).await?;
        let round = Round {
            locations,
            quota: Quota {
                ceiling: CEILING,
                target_interval: TARGET_INTERVAL,
                previous_bytes: self.previous_bytes.get(),
            },
            replication,
            share: Share {
                client: 0,
                clients: 1,
                reach: Reach::Alone,
                sample_factor: 1,
            },
            itinerary: Itinerary::Shuffled(self.seed + self.repetitions.get()),
            twins: Twins::Included,
        };
        let bytes = examine(&self.inspection, round).await?;
        self.previous_bytes.set(bytes);
        Ok(())
    }
}
