use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};

const RETRY_DELAY: f64 = 0.5;

pub trait Deletion: 'static {
    type Host: Host;

    fn host(&self) -> &Self::Host;
    fn version(&self) -> Version;
    fn made_durable(&self, version: Version) -> Operation<()>;
    fn announce(&self);
    fn delete(&self) -> Operation<()>;
    fn forget(&self);
}

pub async fn delete_checkpoint(checkpoint: impl Deletion) -> Result<(), Fault> {
    checkpoint.host().pause(0.0, Priority::LOW).await?;
    checkpoint.made_durable(checkpoint.version()).await?;
    checkpoint.announce();
    checkpoint.delete().await?;
    checkpoint.forget();
    Ok(())
}

pub trait Creation: 'static {
    fn announce(&self) -> Result<(), Fault>;
    fn start(&self) -> Result<(), Fault>;
    fn created(&self) -> Operation<()>;
    fn register(&self) -> Result<(), Fault>;
    fn mark_failed(&self);
    fn persist(&self) -> Result<(), Fault>;
    fn committed(&self) -> Operation<()>;
    fn report_persisted(&self);
    fn discard(&self, fault: &Fault);
}

pub async fn create_checkpoint(checkpoint: impl Creation) -> Result<(), Fault> {
    checkpoint.announce()?;
    if tolerate(make(&checkpoint).await)?.is_some() {
        checkpoint.mark_failed();
    }
    match tolerate(save(&checkpoint).await)? {
        None => checkpoint.report_persisted(),
        Some(fault) => checkpoint.discard(&fault),
    }
    Ok(())
}

async fn make(checkpoint: &impl Creation) -> Result<(), Fault> {
    checkpoint.start()?;
    checkpoint.created().await?;
    checkpoint.register()
}

async fn save(checkpoint: &impl Creation) -> Result<(), Fault> {
    checkpoint.persist()?;
    checkpoint.committed().await
}

fn tolerate(outcome: Result<(), Fault>) -> Result<Option<Fault>, Fault> {
    match outcome {
        Ok(()) => Ok(None),
        Err(fault) if fault.code == ErrorCode::OPERATION_CANCELLED => Err(fault),
        Err(fault) => Ok(Some(fault)),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Extent {
    Partial,
    Complete,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Dump {
    Empty,
    Written,
}

pub trait Sampling: 'static {
    type Host: Host;

    fn host(&self) -> &Self::Host;
    fn retries(&self) -> u32;
    fn announce(&self);
    fn open(&self) -> Result<usize, Fault>;
    fn select(&self, range: usize);
    fn read(&self) -> Operation<()>;
    fn write(&self) -> Result<Extent, Fault>;
    fn finish(&self) -> Result<Dump, Fault>;
    fn report_failure(&self, fault: &Fault);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mishap {
    Reading,
    Preparing,
}

struct Failure {
    mishap: Mishap,
    fault: Fault,
}

impl Failure {
    fn reading(fault: Fault) -> Self {
        Self {
            mishap: Mishap::Reading,
            fault,
        }
    }

    fn preparing(fault: Fault) -> Self {
        Self {
            mishap: Mishap::Preparing,
            fault,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Remedy {
    Retry,
    GiveUp,
}

impl Remedy {
    fn new(mishap: Mishap, failures: u32, retries: u32) -> Self {
        match mishap {
            Mishap::Reading if failures < retries => Self::Retry,
            Mishap::Reading | Mishap::Preparing => Self::GiveUp,
        }
    }
}

pub async fn dump_sample(sample: impl Sampling) -> Result<Dump, Fault> {
    sample.announce();
    let retries = sample.retries();
    let mut failures = 0;
    let mut attempt = try_dump(&sample, failures).await;
    while let Err(Failure { mishap, fault }) = attempt {
        match Remedy::new(mishap, failures, retries) {
            Remedy::Retry => {
                sample
                    .host()
                    .pause(RETRY_DELAY, Priority::DEFAULT_DELAY)
                    .await
            }
            Remedy::GiveUp => {
                sample.report_failure(&fault);
                Err(fault)
            }
        }?;
        failures += 1;
        attempt = try_dump(&sample, failures).await;
    }
    attempt.map_err(|failure| failure.fault)
}

async fn try_dump(sample: &impl Sampling, failures: u32) -> Result<Dump, Failure> {
    let ranges = sample.open().map_err(Failure::preparing)?;
    for range in 0..ranges {
        sample.select(range);
        while let Extent::Partial = dump_part(sample, failures)
            .await
            .map_err(Failure::reading)?
        {}
    }
    sample.finish().map_err(Failure::preparing)
}

async fn dump_part(sample: &impl Sampling, failures: u32) -> Result<Extent, Fault> {
    let reading = Reading {
        sample: Some(sample),
        failures,
    };
    let read = sample.read().await;
    reading.conclude();
    read.and_then(|()| sample.write())
}

struct Reading<'a, S: Sampling> {
    sample: Option<&'a S>,
    failures: u32,
}

impl<S: Sampling> Reading<'_, S> {
    fn conclude(mut self) {
        self.sample = None;
    }
}

impl<S: Sampling> Drop for Reading<'_, S> {
    fn drop(&mut self) {
        if let Some(sample) = self.sample {
            match Remedy::new(Mishap::Reading, self.failures, sample.retries()) {
                Remedy::Retry => drop(sample.host().pause(RETRY_DELAY, Priority::DEFAULT_DELAY)),
                Remedy::GiveUp => sample.report_failure(&Fault::CANCELLED),
            }
        }
    }
}
