use std::pin::pin;

use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    event::{Event, Reporter},
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use crustacean_wire::uid::Uid;
use futures::{
    FutureExt,
    future::{Either, select},
};

use crate::role::{Departure, Role};

const GRACE: f64 = 0.00001;

pub struct Charge {
    pub id: Uid,
    pub work: Operation<()>,
    pub store: Operation<()>,
    pub closed: Operation<()>,
    pub longest_delay: f64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Standing {
    Silent,
    Ended,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum End {
    Work(Result<(), Fault>),
    Store(Fault),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Settling {
    Immediately,
    OnceClosed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Grace {
    Granted,
    Unneeded,
}

impl End {
    pub fn settling(self) -> Settling {
        match self {
            Self::Store(_)
            | Self::Work(Err(Fault {
                code: ErrorCode::PLEASE_REBOOT,
                ..
            })) => Settling::Immediately,
            Self::Work(_) => Settling::OnceClosed,
        }
    }

    pub fn grace(self, store: Standing) -> Grace {
        match (self, store) {
            (
                Self::Work(Err(Fault {
                    code: ErrorCode::BROKEN_PROMISE,
                    ..
                })),
                Standing::Silent,
            ) => Grace::Granted,
            _ => Grace::Unneeded,
        }
    }

    pub fn outcome(self) -> Result<(), Fault> {
        match self {
            Self::Work(outcome) => outcome,
            Self::Store(fault) => match fault.code {
                ErrorCode::FILE_NOT_FOUND => Ok(()),
                ErrorCode::LOCK_FILE_FAILURE => {
                    Err(Fault::genuine(ErrorCode::PLEASE_REBOOT_KV_STORE))
                }
                _ => Err(fault),
            },
        }
    }
}

pub async fn supervised(host: impl Host, charge: Charge) -> Result<(), Fault> {
    let Charge {
        id,
        work,
        store,
        closed,
        longest_delay,
    } = charge;
    let mut store = pin!(store.fuse());
    match select(work, store.as_mut()).await {
        Either::Left((finished, _)) => {
            let end = End::Work(finished);
            match end.settling() {
                Settling::Immediately => {}
                Settling::OnceClosed => closed.await?,
            }
            let standing = match store.as_mut().now_or_never() {
                None => Standing::Silent,
                Some(_) => Standing::Ended,
            };
            match end.grace(standing) {
                Grace::Unneeded => {}
                Grace::Granted => {
                    host.pause(GRACE + longest_delay, Priority::DEFAULT_DELAY)
                        .await?
                }
            }
            end.outcome()
        }
        Either::Right((broken, work)) => {
            let fault = broken
                .err()
                .ok_or_else(|| Fault::violated("a store only ends with an error"))?;
            host.report(
                Event::info(c"WorkerTerminatingByIOError")
                    .by(Reporter::Entity([id.first, id.second]))
                    .because(fault),
            );
            drop(work);
            End::Store(fault).outcome()
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Disk {
    Responsive,
    TimedOut,
}

impl Disk {
    fn judged(self, fault: Fault) -> Fault {
        match self {
            Self::Responsive => fault,
            Self::TimedOut => Fault {
                code: ErrorCode::IO_TIMEOUT,
                ..fault
            },
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StorageTimeout {
    Tolerated,
    RebootsWorker,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Aftermath {
    KeepRunning,
    StopWorker,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Verdict {
    pub fault: Fault,
    pub departure: Departure,
    pub aftermath: Aftermath,
}

pub fn departure(fault: Fault) -> Departure {
    match fault.code {
        ErrorCode::SUCCESS
        | ErrorCode::PLEASE_REBOOT
        | ErrorCode::OPERATION_CANCELLED
        | ErrorCode::REMOTE_KVS_CANCELLED
        | ErrorCode::COORDINATORS_CHANGED
        | ErrorCode::SHUTDOWN_IN_PROGRESS => Departure::Expected,
        _ => Departure::Unexpected,
    }
}

impl Verdict {
    pub fn on(
        role: Role,
        reported: Fault,
        disk: impl FnOnce() -> Disk,
        storage: StorageTimeout,
    ) -> Self {
        let departure = departure(reported);
        let fault = match departure {
            Departure::Expected => reported,
            Departure::Unexpected => disk().judged(reported),
        };
        let aftermath = match (fault.code, role, storage) {
            (ErrorCode::PLEASE_REBOOT, _, _)
            | (ErrorCode::IO_ERROR | ErrorCode::IO_TIMEOUT, Role::SharedTransactionLog, _)
            | (ErrorCode::IO_TIMEOUT, Role::StorageServer, StorageTimeout::RebootsWorker) => {
                Aftermath::StopWorker
            }
            _ => Aftermath::KeepRunning,
        };
        Self {
            fault,
            departure,
            aftermath,
        }
    }
}
