use std::{ffi::CStr, pin::pin};

use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    event::{Event, Reporter},
    fault::{Fault, Origin},
    host::{Host, Setting},
};
use crustacean_wire::{greeting::ProtocolVersion, uid::Uid};
use futures::future::poll_immediate;

use crate::{
    cabinet::{Access, Cabinet, Paper, Search, sought},
    stamped::{IDENTITY_FILES, opened, stamped, taken},
};

pub const PROCESS: &str = "processId";
pub const CLUSTER: &str = "clusterId";

struct Failure {
    event: &'static CStr,
    purpose: &'static str,
    file: &'static str,
}

impl Failure {
    const PROCESS: Self = Self {
        event: c"OpenProcessIdError",
        purpose: "process id",
        file: PROCESS,
    };
    const CLUSTER: Self = Self {
        event: c"OpenClusterIdError",
        purpose: "cluster id",
        file: CLUSTER,
    };

    fn announce(&self, host: &impl Host, cabinet: &impl Cabinet, fault: &Fault) {
        match (fault.code, fault.origin) {
            (ErrorCode::OPERATION_CANCELLED, _) => {}
            (_, Origin::Injected) => self.report(host, fault),
            (_, Origin::Genuine) => {
                cabinet.complain(self.purpose, self.file);
                self.report(host, fault);
            }
        }
    }

    fn report(&self, host: &impl Host, fault: &Fault) {
        host.report(
            Event::error(self.event)
                .by(Reporter::Nobody)
                .because(*fault),
        );
    }
}

pub fn read_id(host: &impl Host, file: Bytes) -> Result<Uid, Fault> {
    let mut contents = opened(host, file)?;
    taken(host, &mut contents).map(Uid::from_bytes)
}

#[derive(Debug)]
pub struct Identity<P> {
    pub id: Uid,
    pub held: Option<P>,
}

#[derive(Clone, Copy)]
enum Pace {
    Unbroken,
    Paused,
}

struct Loaded {
    contents: Bytes,
    pace: Pace,
}

async fn loaded(paper: &impl Paper) -> Result<Loaded, Fault> {
    let mut loading = pin!(async {
        let length = paper.size().await?;
        paper.read(length).await
    });
    let (contents, pace) = match poll_immediate(&mut loading).await {
        Some(contents) => (contents, Pace::Unbroken),
        None => (loading.await, Pace::Paused),
    };
    contents.map(|contents| Loaded { contents, pace })
}

struct Locked {
    id: Uid,
    pace: Pace,
}

pub async fn process_id<C: Cabinet>(
    host: impl Host,
    cabinet: C,
) -> Result<Identity<C::Paper>, Fault> {
    let mut held = None;
    let Locked { id, pace } = locked_process_id(&host, &cabinet, &mut held)
        .await
        .inspect_err(|fault| Failure::PROCESS.announce(&host, &cabinet, fault))?;
    let held = match pace {
        Pace::Unbroken => held,
        Pace::Paused => None,
    };
    Ok(Identity { id, held })
}

async fn locked_process_id<C: Cabinet>(
    host: &impl Host,
    cabinet: &C,
    held: &mut Option<C::Paper>,
) -> Result<Locked, Fault> {
    let mut locked = None;
    while locked.is_none() {
        locked = lock_process_id(host, cabinet, held).await?;
    }
    Ok(locked.expect("the process id file was locked"))
}

async fn lock_process_id<C: Cabinet>(
    host: &impl Host,
    cabinet: &C,
    held: &mut Option<C::Paper>,
) -> Result<Option<Locked>, Fault> {
    let search = sought(cabinet, PROCESS, Access::Locked).await;
    *held = None;
    match search? {
        Search::Missing => {
            let paper = held.insert(cabinet.open(PROCESS, Access::LockedReplacement).await?);
            let id = cabinet.fresh_id();
            paper.write(stamped(IDENTITY_FILES, &id.to_bytes())).await?;
            paper.sync().await?;
            Ok(None)
        }
        Search::Found(paper) => {
            let Loaded { contents, pace } = loaded(held.insert(paper)).await?;
            match (read_id(host, contents), host.setting()) {
                (Err(_), Setting::Simulated) => {
                    *held = None;
                    cabinet.remove(PROCESS).await?;
                    Ok(None)
                }
                (read, _) => read.map(|id| Some(Locked { id, pace })),
            }
        }
    }
}

pub async fn keep_cluster_id(
    host: impl Host,
    cabinet: impl Cabinet,
    protocol: ProtocolVersion,
    id: Uid,
) -> Result<(), Fault> {
    let mut held = None;
    match cabinet.holds(CLUSTER) {
        true => Ok(()),
        false => written_cluster_id(&cabinet, protocol, id, &mut held)
            .await
            .inspect_err(|fault| Failure::CLUSTER.announce(&host, &cabinet, fault)),
    }
}

async fn written_cluster_id<C: Cabinet>(
    cabinet: &C,
    protocol: ProtocolVersion,
    id: Uid,
    held: &mut Option<C::Paper>,
) -> Result<(), Fault> {
    match sought(cabinet, CLUSTER, Access::Locked).await? {
        Search::Found(_) => Err(Fault::violated(
            "a missing cluster id file cannot be opened",
        )),
        Search::Missing => {
            let paper = held.insert(cabinet.open(CLUSTER, Access::LockedReplacement).await?);
            paper.write(stamped(protocol, &id.to_bytes())).await?;
            paper.sync().await
        }
    }
}
