use std::future::pending;

use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use futures::{
    FutureExt,
    future::{Either, select},
};

use crate::{parent::Parent, process::Process};

pub const OUT_OF_MEMORY: i32 = 20;
const COMPLAINT: &str = "Out of memory";
const CHECK_SECONDS: f64 = 1.0;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MemoryLimit(pub u64);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Conclusion<T> {
    Finished(T),
    OutOfMemory,
    Orphaned,
}

impl MemoryLimit {
    fn is_exceeded(self) -> bool {
        Process::own().is_some_and(|process| process.resident_bytes > self.0)
    }

    async fn exceeded(self, host: impl Host) -> Result<(), Fault> {
        if self == Self(0) {
            pending::<()>().await;
        }
        host.pause(CHECK_SECONDS, Priority::DEFAULT_DELAY).await?;
        while !self.is_exceeded() {
            host.pause(CHECK_SECONDS, Priority::DEFAULT_DELAY).await?;
        }
        eprintln!("ERROR: {COMPLAINT}");
        let event = Event::error(c"OutOfMemory").unnamed();
        host.report(event.detail(c"Message", COMPLAINT));
        Ok(())
    }

    pub fn guard<T: 'static>(
        self,
        host: impl Host,
        work: impl Future<Output = Result<T, Fault>> + 'static,
    ) -> Operation<Conclusion<T>> {
        let watch = Watch {
            memory: self,
            parent: Parent::Unwatched,
        };
        watch.guard(host, work)
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Watch {
    pub memory: MemoryLimit,
    pub parent: Parent,
}

impl Watch {
    pub fn guard<T: 'static>(
        self,
        host: impl Host,
        work: impl Future<Output = Result<T, Fault>> + 'static,
    ) -> Operation<Conclusion<T>> {
        async move {
            let work = work.boxed_local();
            let exceeded = self.memory.exceeded(host.clone()).boxed_local();
            let lost = self.parent.lost(host).boxed_local();
            match select(work, select(exceeded, lost)).await {
                Either::Left((finished, _)) => finished.map(Conclusion::Finished),
                Either::Right((Either::Left((exceeded, _)), _)) => {
                    exceeded.map(|()| Conclusion::OutOfMemory)
                }
                Either::Right((Either::Right((lost, _)), _)) => lost.map(|()| Conclusion::Orphaned),
            }
        }
        .boxed_local()
    }
}
