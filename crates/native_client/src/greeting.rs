use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    tasks::awaited,
};
use futures::TryFutureExt;

use crate::race::first;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Coordinator {
    Unknown,
    Known,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum News {
    Nothing,
    Protocol,
}

pub trait Greeting: Host {
    fn coordinator(&self) -> Coordinator;
    fn changed(&self) -> Operation<()>;
    fn resolve(&self) -> Option<Operation<()>>;
    fn connect(&self);
    fn answered(&self) -> Operation<()>;
    fn answer(&self) -> News;
    fn packet_seen(&self) -> Operation<()>;
    fn packet(&self) -> News;
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Line {
    Closed,
    Open,
}

enum Event {
    Changed,
    Answered,
    PacketSeen,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Stage {
    Listening(Line),
    Done,
}

impl Stage {
    fn after(news: News, line: Line) -> Self {
        match news {
            News::Protocol => Self::Done,
            News::Nothing => Self::Listening(line),
        }
    }
}

async fn listen(greeting: &impl Greeting, line: Line) -> Result<Stage, Fault> {
    if let Some(resolved) = greeting.resolve() {
        awaited(resolved).await?;
    }
    if line == Line::Closed {
        greeting.connect();
    }
    let changed = async { awaited(greeting.changed()).await };
    let answered = async { awaited(greeting.answered()).await };
    let packet = async { awaited(greeting.packet_seen()).await };
    let event = first(
        changed.map_ok(|()| Event::Changed),
        first(
            answered.map_ok(|()| Event::Answered),
            packet.map_ok(|()| Event::PacketSeen),
        ),
    );
    Ok(match event.await? {
        Event::Changed => Stage::Listening(Line::Closed),
        Event::Answered => Stage::after(greeting.answer(), Line::Open),
        Event::PacketSeen => Stage::after(greeting.packet(), Line::Closed),
    })
}

pub async fn greet(greeting: impl Greeting) -> Result<(), Fault> {
    let mut stage = Stage::Listening(Line::Closed);
    while let Stage::Listening(line) = stage {
        stage = match greeting.coordinator() {
            Coordinator::Known => listen(&greeting, line).await?,
            Coordinator::Unknown => {
                awaited(greeting.changed()).await?;
                Stage::Listening(line)
            }
        };
    }
    Ok(())
}
