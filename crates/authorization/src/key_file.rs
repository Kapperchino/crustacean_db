use std::convert::Infallible;

use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};

const BEFORE_FILES: f64 = 1.0;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Written(pub i64);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Files {
    Missing,
    Reachable,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Sighting {
    Unseen,
    At(Written),
    Lost,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Change {
    None,
    Rewritten,
}

impl Sighting {
    fn compared_to(self, written: Written) -> Change {
        match self {
            Self::Unseen => Change::None,
            Self::At(known) if known == written => Change::None,
            Self::At(_) | Self::Lost => Change::Rewritten,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Extent {
    Empty,
    Fitting(usize),
    TooLarge,
}

impl Extent {
    pub fn new(size: i64, largest: i64) -> Self {
        match usize::try_from(size) {
            Err(_) | Ok(0) => Self::Empty,
            Ok(_) if size > largest => Self::TooLarge,
            Ok(size) => Self::Fitting(size),
        }
    }
}

pub trait KeyFile: 'static {
    type Host: Host;

    fn host(&self) -> &Self::Host;
    fn files(&self) -> Files;
    fn interval(&self) -> f64;
    fn written(&self) -> Operation<Written>;
    fn report_lost(&self);
    fn extent(&self) -> Operation<Extent>;
    fn report_empty(&self);
    fn adopt(&self, size: usize) -> Operation<()>;
    fn report_failure(&self, fault: &Fault, count: u32);
}

pub async fn keep_fresh(file: impl KeyFile) -> Result<Infallible, Fault> {
    let host = file.host();
    while file.files() == Files::Missing {
        host.pause(BEFORE_FILES, Priority::DEFAULT_DELAY).await?;
    }
    let mut sighting = Sighting::Unseen;
    let mut failures = 0;
    loop {
        let written = look(&file).await?;
        if let Some(Change::Rewritten) = written.map(|written| sighting.compared_to(written)) {
            failures = refresh(&file, failures).await?;
        }
        sighting = written.map_or(Sighting::Lost, Sighting::At);
        host.pause(file.interval(), Priority::DEFAULT_DELAY).await?;
    }
}

async fn look(file: &impl KeyFile) -> Result<Option<Written>, Fault> {
    match file.written().await {
        Ok(written) => Ok(Some(written)),
        Err(fault) if fault.code == ErrorCode::IO_ERROR => {
            file.report_lost();
            Ok(None)
        }
        Err(fault) => Err(fault),
    }
}

async fn refresh(file: &impl KeyFile, failures: u32) -> Result<u32, Fault> {
    match read(file, failures).await {
        Err(fault) if fault != Fault::CANCELLED => {
            file.report_failure(&fault, failures + 1);
            Ok(failures + 1)
        }
        outcome => outcome,
    }
}

async fn read(file: &impl KeyFile, failures: u32) -> Result<u32, Fault> {
    match file.extent().await? {
        Extent::Empty => {
            file.report_empty();
            Ok(failures)
        }
        Extent::Fitting(size) => file.adopt(size).await.map(|()| 0),
        Extent::TooLarge => Err(Fault::genuine(ErrorCode::FILE_TOO_LARGE)),
    }
}
