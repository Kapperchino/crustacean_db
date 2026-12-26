use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
    tasks::awaited,
    witness::witnessed,
};

use crate::splits::MeasureTrouble;

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Rests {
    pub crowded: f64,
    pub moved: f64,
    pub early: Option<f64>,
}

pub trait Measure: Host {
    fn ask(&self) -> Operation<()>;
    fn forget(&self);
    fn complain(&self, fault: Fault);
    fn start_over(&self) -> Operation<()>;
}

pub async fn measure(measure: impl Measure, moved: f64, early: f64) -> Result<(), Fault> {
    match measure.ask().await {
        Ok(()) => Ok(()),
        Err(fault) => {
            let rest = match MeasureTrouble::from(fault.code) {
                MeasureTrouble::Moved => {
                    measure.forget();
                    Ok(moved)
                }
                MeasureTrouble::Early => Ok(early),
                MeasureTrouble::Fatal => {
                    measure.complain(fault);
                    Err(fault)
                }
            }?;
            measure.pause(rest, Priority::DATA_DISTRIBUTION).await?;
            measure.start_over().await
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Review {
    Fitting,
    Settled,
    Crowded,
    CrowdedWithPenance,
}

pub trait Errand: Host {
    fn start(&self) -> Option<Operation<()>>;
    fn tenant(&self) -> Option<Operation<()>>;
    fn locate(&self) -> Operation<()>;
    fn review(&self) -> Review;
    fn ask(&self) -> Operation<()>;
    fn lament(&self, fault: Fault);
    fn complain(&self, fault: Fault);
    fn forget(&self);
}

async fn find_places(errand: &impl Errand) -> Result<(), Fault> {
    if let Some(started) = errand.start() {
        awaited(started).await?;
    }
    if let Some(tenant) = errand.tenant() {
        awaited(tenant).await?;
    }
    awaited(errand.locate()).await
}

pub async fn visit(errand: impl Errand) -> Result<(), Fault> {
    find_places(&errand).await?;
    errand.ask().await
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Stage {
    Searching,
    Done,
}

async fn recover(errand: &impl Errand, fault: Fault, rests: Rests) -> Result<Stage, Fault> {
    errand.lament(fault);
    let rest = match (MeasureTrouble::from(fault.code), rests.early) {
        (MeasureTrouble::Moved, _) => {
            errand.forget();
            Ok(rests.moved)
        }
        (MeasureTrouble::Early, Some(early)) => Ok(early),
        (MeasureTrouble::Early, None) | (MeasureTrouble::Fatal, _) => {
            errand.complain(fault);
            Err(fault)
        }
    }?;
    errand
        .pause(rest, Priority::DATA_DISTRIBUTION)
        .await
        .map(|()| Stage::Searching)
}

async fn try_once(errand: &impl Errand, rests: Rests) -> Result<Stage, Fault> {
    find_places(errand).await?;
    match errand.review() {
        Review::Settled => Ok(Stage::Done),
        Review::Fitting => match errand.ask().await {
            Ok(()) => Ok(Stage::Done),
            Err(fault) => recover(errand, fault, rests).await,
        },
        Review::Crowded => {
            errand
                .pause(rests.crowded, Priority::DATA_DISTRIBUTION)
                .await?;
            errand.forget();
            Ok(Stage::Searching)
        }
        Review::CrowdedWithPenance => {
            errand
                .pause_about(rests.crowded, Priority::DATA_DISTRIBUTION)
                .await?;
            errand.forget();
            Ok(Stage::Searching)
        }
    }
}

pub async fn run(errand: impl Errand, rests: Rests) -> Result<(), Fault> {
    let mut stage = Stage::Searching;
    while stage == Stage::Searching {
        stage = try_once(&errand, rests).await?;
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Bound {
    Within,
    Outside,
}

pub trait Totals: Host {
    fn ask_all(&self) -> Operation<()>;
    fn gather(&self) -> Bound;
    fn track(&self);
    fn hear(&self) -> Operation<()>;
    fn add(&self) -> Bound;
}

pub async fn total(totals: impl Totals) -> Result<(), Fault> {
    totals.ask_all().await?;
    let mut bound = totals.gather();
    if bound == Bound::Within {
        totals.track();
    }
    while bound == Bound::Within {
        awaited(totals.hear()).await?;
        bound = totals.add();
    }
    Ok(())
}

pub trait Tracking: Host {
    fn ask(&self) -> Operation<()>;
    fn tell(&self);
    fn fail(&self, fault: Fault);
}

async fn keep_telling(tracking: &impl Tracking) -> Result<(), Fault> {
    loop {
        awaited(tracking.ask()).await?;
        tracking.tell();
    }
}

pub async fn track(tracking: impl Tracking) -> Result<(), Fault> {
    witnessed(|fault| tracking.fail(fault), keep_telling(&tracking)).await
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Remainder {
    Nothing,
    Some,
}

pub trait Splitting: Host {
    fn places(&self) -> usize;
    fn enter(&self, place: usize);
    fn ask(&self, place: usize) -> Operation<()>;
    fn take(&self) -> Result<Remainder, Fault>;
    fn finish(&self);
    fn complain(&self, fault: Fault);
}

async fn split_places(splitting: &impl Splitting) -> Result<(), Fault> {
    for place in 0..splitting.places() {
        splitting.enter(place);
        let mut remainder = Remainder::Some;
        while remainder == Remainder::Some {
            splitting.ask(place).await?;
            remainder = splitting.take()?;
        }
    }
    splitting.finish();
    Ok(())
}

pub async fn split(splitting: impl Splitting) -> Result<(), Fault> {
    match split_places(&splitting).await {
        Err(fault) if MeasureTrouble::from(fault.code) != MeasureTrouble::Moved => {
            splitting.complain(fault);
            Err(fault)
        }
        _ => Ok(()),
    }
}

pub trait Spreading: Host {
    fn announce(&self);
    fn locate(&self) -> Operation<()>;
    fn begin(&self) -> usize;
    fn ask(&self, place: usize) -> Operation<()>;
    fn take(&self) -> Result<(), Fault>;
    fn publish(&self) -> Remainder;
    fn fail(&self, fault: Fault);
    fn forget(&self);
}

async fn spread_places(spreading: &impl Spreading) -> Result<Remainder, Fault> {
    for place in 0..spreading.begin() {
        spreading.ask(place).await?;
        spreading.take()?;
    }
    Ok(spreading.publish())
}

pub async fn spread(spreading: impl Spreading, moved: f64) -> Result<(), Fault> {
    spreading.announce();
    let mut remainder = Remainder::Some;
    while remainder == Remainder::Some {
        awaited(spreading.locate()).await?;
        remainder = match spread_places(&spreading).await {
            Ok(remainder) => remainder,
            Err(fault) => {
                match (fault.code, MeasureTrouble::from(fault.code)) {
                    (ErrorCode::OPERATION_CANCELLED, _) => Err(fault),
                    (_, MeasureTrouble::Moved) => {
                        spreading.forget();
                        Ok(())
                    }
                    (_, MeasureTrouble::Early | MeasureTrouble::Fatal) => {
                        spreading.fail(fault);
                        Err(fault)
                    }
                }?;
                spreading.pause(moved, Priority::DATA_DISTRIBUTION).await?;
                Remainder::Some
            }
        };
    }
    Ok(())
}
