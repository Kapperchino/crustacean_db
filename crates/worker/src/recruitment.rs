use std::ffi::CString;

use crustacean_core::tag::Tag;
use crustacean_runtime::{
    event::{Event, Reporter},
    host::Host,
};
use crustacean_wire::uid::Uid;

use crate::engine::Engine;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Request {
    New,
    Repeated,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Neighbor {
    pub id: Uid,
    pub engine: Engine,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Recruitment {
    Start,
    Repeat,
    Refuse,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Milestone {
    RoleStarted,
    StoreOpened,
}

impl Milestone {
    fn step(self) -> &'static str {
        match self {
            Self::RoleStarted => "2.RoleStarted",
            Self::StoreOpened => "3.KVStoreOpened",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StorageRequest {
    pub id: Uid,
    pub server: Uid,
    pub worker: Uid,
    pub engine: Engine,
}

fn entity(id: Uid) -> Reporter {
    Reporter::Entity([id.first, id.second])
}

impl StorageRequest {
    pub fn received(&self, seed: Option<Tag>, partner: Option<Uid>, running: &[Neighbor]) -> Event {
        let event = Event::info(c"StorageServerInitProgress")
            .by(entity(self.server))
            .detail(c"Step", "1.RequestReceived")
            .detail(c"ReqID", self.id.abbreviated())
            .detail(c"WorkerID", self.worker.abbreviated())
            .detail(c"StorageType", self.engine.name())
            .detail(c"SeedTag", seed.unwrap_or(Tag::INVALID).to_string())
            .detail(c"IsTssPair", i64::from(partner.is_some()));
        let paired = partner.into_iter().fold(event, |event, partner| {
            event.detail(c"TssPairID", partner.abbreviated())
        });
        running
            .iter()
            .enumerate()
            .fold(paired, |event, (index, neighbor)| {
                event
                    .detail(
                        numbered("RunningStorageIDOnSameWorker", index),
                        neighbor.id.abbreviated(),
                    )
                    .detail(
                        numbered("RunningStorageEngineOnSameWorker", index),
                        neighbor.engine.name(),
                    )
            })
    }

    pub fn reached(&self, milestone: Milestone) -> Event {
        Event::info(c"StorageServerInitProgress")
            .by(entity(self.server))
            .detail(c"ReqID", self.id.abbreviated())
            .detail(c"StorageType", self.engine.name())
            .detail(c"Step", milestone.step())
            .detail(c"WorkerID", self.worker.abbreviated())
    }

    pub fn decided(
        &self,
        host: &impl Host,
        request: Request,
        seed: Option<Tag>,
        running: &[Neighbor],
    ) -> Recruitment {
        let taken = running
            .iter()
            .any(|neighbor| neighbor.engine == self.engine);
        match (request, seed) {
            (Request::Repeated, _) => Recruitment::Repeat,
            (Request::New, None) if taken => {
                let refused = Event::info(c"AttemptedDoubleRecruitment")
                    .by(entity(self.worker))
                    .detail(c"ForRole", "StorageServer");
                host.report(refused);
                Recruitment::Refuse
            }
            (Request::New, _) => Recruitment::Start,
        }
    }
}

fn numbered(name: &str, index: usize) -> CString {
    let name = format!("{name}{index}").into_bytes();
    CString::new(name).unwrap_or_default()
}
