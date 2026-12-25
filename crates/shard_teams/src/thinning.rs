use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};

use crate::{roster::Pick, tracker::Answer};

const NEGLIGIBLE_DELAY: f64 = 0.01;

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Pressure {
    pub none_healthy: Answer,
    pub unhealthy: Answer,
    pub wiggling: Answer,
}

#[repr(i32)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Wiggles {
    Tolerated,
    Awaited,
}

impl Pressure {
    pub fn remains(&self, wiggles: Wiggles) -> Answer {
        let wiggling = match wiggles {
            Wiggles::Tolerated => Answer::No,
            Wiggles::Awaited => self.wiggling,
        };
        self.none_healthy.or(self.unhealthy).or(wiggling)
    }
}

#[repr(i32)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Watch {
    Absent,
    Running,
    Paused,
}

#[repr(i32)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Machines,
    Servers,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Stock {
    pub members: usize,
    pub healthy: usize,
    pub teams: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Surplus {
    pub pick: Pick,
    pub teams: usize,
    pub desired: usize,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Closing {
    pub desired: usize,
    pub healthy: usize,
    pub removed: usize,
}

#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct Pace {
    pub machine_delay: f64,
    pub server_delay: f64,
    pub calm_delay: f64,
    pub stall_check: f64,
    pub low_space_delay: f64,
    pub target_space: f64,
    pub redundancy: f64,
    pub desired_per_member: usize,
    pub yields_to_wiggle: Answer,
}

pub trait Ground {
    fn pressure(&self) -> Pressure;
    fn pressure_change(&self) -> Operation<()>;
    fn watch(&self) -> Watch;
    fn watch_change(&self) -> Operation<()>;
    fn ready(&self) -> Operation<()>;
    fn subset_added(&self) -> Operation<()>;
    fn discarded_gone(&self) -> Operation<()>;
    fn clear_discarded(&self);
    fn space_pivot(&self) -> f64;
    fn stock(&self, kind: Kind) -> Stock;
    fn spare(&self, kind: Kind) -> Option<Pick>;
    fn discard(&self, kind: Kind, surplus: Surplus);
    fn finished(&self, kind: Kind, closing: Closing);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Calm {
    Unseen,
    Seen,
    Settled,
}

enum Round {
    Cramped(f64),
    Unready,
    Removed,
    Complete { desired: usize, healthy: usize },
}

pub struct Thinning<H, G> {
    pub host: H,
    pub ground: G,
    pub pace: Pace,
    pub primary: Answer,
}

impl<H: Host, G: Ground> Thinning<H, G> {
    pub async fn calm(&self, extra: f64, wiggles: Wiggles) -> Result<(), Fault> {
        let mut calm = Calm::Unseen;
        while calm != Calm::Settled {
            calm = self.grow_calm(calm, extra, wiggles).await?;
        }
        Ok(())
    }

    async fn grow_calm(&self, mut calm: Calm, extra: f64, wiggles: Wiggles) -> Result<Calm, Fault> {
        while self.ground.pressure().remains(wiggles) == Answer::Yes {
            self.report_stall(self.ground.pressure());
            self.ground.pressure_change().await?;
            calm = Calm::Unseen;
        }
        self.host
            .pause(self.pace.stall_check, Priority::LOW)
            .await?;
        let remains = self.ground.pressure().remains(wiggles);
        match (remains, calm, extra <= NEGLIGIBLE_DELAY) {
            (Answer::Yes, ..) => Ok(calm),
            (Answer::No, Calm::Unseen, false) => {
                self.host.pause(extra, Priority::LOW).await?;
                Ok(Calm::Seen)
            }
            (Answer::No, ..) => Ok(Calm::Settled),
        }
    }

    pub async fn clear_discarded(&self) -> Result<(), Fault> {
        self.ground.ready().await?;
        self.calm(0.0, Wiggles::Tolerated).await?;
        self.ground.subset_added().await?;
        self.host.report(
            Event::info(c"DDRemovingBadServerTeams").detail(c"Primary", self.primary as i64),
        );
        self.ground.clear_discarded();
        Ok(())
    }

    pub async fn thin(&self, kind: Kind) -> Result<(), Fault> {
        let mut removed = 0;
        loop {
            self.wait_for_turn(kind).await?;
            self.ground.discarded_gone().await?;
            removed = match self.judge(kind) {
                Round::Unready => removed,
                Round::Removed => removed + 1,
                Round::Cramped(pivot) => {
                    self.report_cramped(kind, pivot);
                    self.host
                        .pause(self.pace.low_space_delay, Priority::DEFAULT_DELAY)
                        .await?;
                    removed
                }
                Round::Complete { desired, healthy } => {
                    let closing = Closing {
                        desired,
                        healthy,
                        removed,
                    };
                    self.finish(kind, closing);
                    0
                }
            };
        }
    }

    async fn wait_for_turn(&self, kind: Kind) -> Result<(), Fault> {
        let delay = match kind {
            Kind::Machines => self.pace.machine_delay,
            Kind::Servers => self.pace.server_delay,
        };
        self.host.pause(delay, Priority::DATA_DISTRIBUTION).await?;
        match (kind, self.pace.yields_to_wiggle, self.ground.watch()) {
            (Kind::Servers, Answer::Yes, Watch::Running | Watch::Paused) => {
                self.wiggle_pause().await
            }
            _ => self.calm(self.pace.calm_delay, Wiggles::Tolerated).await,
        }
    }

    async fn wiggle_pause(&self) -> Result<(), Fault> {
        while self.ground.watch() == Watch::Running {
            self.ground.watch_change().await?;
        }
        Ok(())
    }

    fn judge(&self, kind: Kind) -> Round {
        let pivot = self.ground.space_pivot();
        match self.pace.low_space_delay > 0.0 && pivot < self.pace.target_space {
            true => Round::Cramped(pivot),
            false => self.take_stock(kind),
        }
    }

    fn take_stock(&self, kind: Kind) -> Round {
        let stock = self.ground.stock(kind);
        match stock.healthy == stock.members {
            true => self.trim(kind, stock),
            false => Round::Unready,
        }
    }

    fn trim(&self, kind: Kind, stock: Stock) -> Round {
        let desired = self.pace.desired_per_member * stock.members;
        let tolerated = match kind {
            Kind::Machines => desired as f64,
            Kind::Servers => desired as f64 * (1.0 + self.pace.redundancy),
        };
        let teams = stock.teams;
        let spare = self.ground.spare(kind);
        match spare.filter(|_| teams as f64 > tolerated) {
            None => Round::Complete {
                desired,
                healthy: stock.healthy,
            },
            Some(pick) => {
                let surplus = Surplus {
                    pick,
                    teams,
                    desired,
                };
                self.ground.discard(kind, surplus);
                Round::Removed
            }
        }
    }

    fn finish(&self, kind: Kind, closing: Closing) {
        if closing.removed > 0 {
            self.ground.finished(kind, closing);
        }
    }

    fn report_stall(&self, pressure: Pressure) {
        self.host.report(
            Event::info(c"WaitUntilHealthyStalled")
                .detail(c"Primary", self.primary as i64)
                .detail(c"ZeroHealthy", pressure.none_healthy as i64)
                .detail(c"ProcessingUnhealthy", pressure.unhealthy as i64)
                .detail(c"ProcessingPerpetualWiggle", pressure.wiggling as i64),
        );
    }

    fn report_cramped(&self, kind: Kind, pivot: f64) {
        let name = match kind {
            Kind::Machines => c"MachineTeamRemoverDelayedForLowSpacePivot",
            Kind::Servers => c"ServerTeamRemoverDelayedForLowSpacePivot",
        };
        self.host.report(
            Event::new(Severity::Warning, name)
                .detail(c"IsPrimary", self.primary as i64)
                .detail(c"CurrentSpacePivot", pivot)
                .detail(c"TargetSpacePivot", self.pace.target_space),
        );
    }
}
