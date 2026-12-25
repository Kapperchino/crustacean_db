use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use futures::future::{Either, select};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Presence {
    Available,
    Unavailable,
}

pub trait Post {
    type Host: Host;
    fn host(&self) -> &Self::Host;
    fn failure(&self) -> Operation<()>;
    fn enter(&self);
    fn presence(&self) -> Presence;
    fn presence_change(&self) -> Operation<()>;
    fn welcome_back(&self);
    fn strike_off(&self);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Notice {
    Moved,
    Failed,
}

pub async fn attend(post: impl Post) -> Result<(), Fault> {
    let mut failure = post.failure();
    post.enter();
    post.host().pause(0.0, Priority::DEFAULT_DELAY).await?;
    let mut notice = Notice::Moved;
    while notice != Notice::Failed {
        notice = observe(&post, &mut failure).await?;
        match (notice, post.presence()) {
            (Notice::Failed, _) => post.strike_off(),
            (Notice::Moved, Presence::Available) => post.welcome_back(),
            (Notice::Moved, Presence::Unavailable) => {}
        }
    }
    Ok(())
}

async fn observe(post: &impl Post, failure: &mut Operation<()>) -> Result<Notice, Fault> {
    match select(post.presence_change(), failure).await {
        Either::Left((moved, _)) => moved.map(|()| Notice::Moved),
        Either::Right((failed, _)) => failed.map(|()| Notice::Failed),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Reboots(pub i32);

impl Reboots {
    const FREQUENT: Self = Self(2);

    fn calm(self) -> bool {
        self.0 < Self::FREQUENT.0
    }
}

pub trait Register {
    type Host: Host;
    fn host(&self) -> &Self::Host;
    fn note_reboot(&self) -> Result<(), Fault>;
    fn forget_reboot(&self) -> Option<Reboots>;
    fn reconsider(&self);
}

pub async fn track_reboot(register: impl Register, memory: f64) -> Result<(), Fault> {
    register.note_reboot()?;
    let host = register.host();
    host.pause(memory, Priority::DEFAULT_DELAY).await?;
    if register.forget_reboot().is_some_and(Reboots::calm) {
        register.reconsider();
    }
    Ok(())
}
