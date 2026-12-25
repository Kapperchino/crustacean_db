use std::rc::Rc;

use bytes::Bytes;
use crustacean_coordination::{ask::Ask, codec::Coded};
use crustacean_core::version::Version;
use crustacean_runtime::{event::Event, fault::Fault, host::Host, tasks::checkpoint};
use futures::{Stream, StreamExt};

use crate::{
    archive::{Archive, Enrolment},
    follower::Snapshot,
    generation::Generation,
    setback::{Setback, deliver},
    span::Span,
    station::Station,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Registration {
    pub enrolment: Enrolment,
    pub seen: Version,
}

impl Coded for Registration {
    fn write(&self, output: &mut Vec<u8>) {
        self.enrolment.write(output);
        self.seen.0.write(output);
    }

    fn read(input: &mut Bytes) -> Result<Self, Fault> {
        Ok(Self {
            enrolment: Enrolment::read(input)?,
            seen: Version(i64::read(input)?),
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Readiness {
    pub coordinators: u64,
    pub snapshot: Snapshot,
    pub version: Version,
    pub live: Version,
}

impl Coded for Readiness {
    fn write(&self, output: &mut Vec<u8>) {
        self.coordinators.write(output);
        self.snapshot.write(output);
        self.version.0.write(output);
        self.live.0.write(output);
    }

    fn read(input: &mut Bytes) -> Result<Self, Fault> {
        Ok(Self {
            coordinators: u64::read(input)?,
            snapshot: Snapshot::read(input)?,
            version: Version(i64::read(input)?),
            live: Version(i64::read(input)?),
        })
    }
}

pub enum BroadcastRequest {
    Registered(Ask<(), Registration>),
    Ready(Ask<Readiness, ()>),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Term {
    UntilReady,
    Forever,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Progress {
    Waiting,
    Admitted,
}

impl Term {
    fn continues_after(self, progress: Progress) -> bool {
        match (self, progress) {
            (Self::UntilReady, Progress::Admitted) => false,
            (Self::UntilReady, Progress::Waiting) | (Self::Forever, _) => true,
        }
    }

    fn accepts_snapshot(self, lock: Option<u64>, coordinators: u64) -> bool {
        match (self, lock) {
            (_, Some(locked)) => locked != coordinators,
            (Self::UntilReady, None) => true,
            (Self::Forever, None) => false,
        }
    }
}

pub struct Reception<T: Station> {
    station: Rc<T>,
    archive: Archive<T>,
}

impl<T: Station> Reception<T> {
    pub fn new(station: Rc<T>) -> Self {
        Self {
            archive: Archive::new(station.clone()),
            station,
        }
    }

    pub async fn serve(
        &self,
        requests: &mut (impl Stream<Item = Result<BroadcastRequest, Fault>> + Unpin),
        term: Term,
    ) -> Result<(), Fault> {
        let mut progress = Progress::Waiting;
        while term.continues_after(progress) {
            let request = requests
                .next()
                .await
                .ok_or_else(|| Fault::violated("broadcasts keep arriving"))??;
            progress = self.handle(request, term).await?;
            checkpoint().await;
        }
        Ok(())
    }

    async fn handle(&self, request: BroadcastRequest, term: Term) -> Result<Progress, Fault> {
        match request {
            BroadcastRequest::Registered(ask) => {
                deliver(ask.reply, self.registration().await).map(|()| Progress::Waiting)
            }
            BroadcastRequest::Ready(ask) => {
                deliver(ask.reply, self.prepare(ask.question, term).await)
                    .map(|()| Progress::Admitted)
            }
        }
    }

    async fn registration(&self) -> Result<Registration, Setback> {
        let enrolment = self.archive.enrolment().await?;
        let generation = self.archive.generation().await?;
        self.station.host().report(
            Event::info(c"ConfigNodeSendingRegisteredReply")
                .detail(c"Generation", generation.to_string()),
        );
        Ok(Registration {
            enrolment,
            seen: generation.committed,
        })
    }

    async fn prepare(&self, readiness: Readiness, term: Term) -> Result<(), Setback> {
        let lock = self.archive.lock().await?;
        if term.accepts_snapshot(lock, readiness.coordinators) {
            self.adopt(&readiness)?;
        }
        self.archive.keep_coordinators(readiness.coordinators)?;
        self.archive.commit().await?;
        self.station.host().report(
            Event::info(c"ConfigNodeReady").detail(c"WasLocked", i64::from(lock.is_some())),
        );
        Ok(())
    }

    fn adopt(&self, readiness: &Readiness) -> Result<(), Fault> {
        if !readiness.snapshot.0.is_empty() {
            self.replace_contents(readiness)?;
        }
        self.archive.keep_lock(None)
    }

    fn replace_contents(&self, readiness: &Readiness) -> Result<(), Fault> {
        readiness.snapshot.0.iter().try_for_each(|(key, knob)| {
            self.station.host().report(
                Event::info(c"ConfigNodeSettingFromSnapshot")
                    .detail(c"ConfigClass", key.class_label())
                    .detail(c"KnobName", &key.knob)
                    .detail(c"Value", &knob.text)
                    .detail(c"Version", readiness.version.0),
            );
            self.archive.keep_knob(key, knob)
        })?;
        self.archive.keep_generation(Generation {
            committed: readiness.version,
            live: readiness.live,
        })?;
        self.archive
            .forget(Span::through(readiness.version, self.station.host())?)?;
        self.archive.keep_compacted(readiness.version)
    }
}
