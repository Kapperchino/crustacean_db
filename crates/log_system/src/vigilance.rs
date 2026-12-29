use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    eventual::{Eventual, Settler},
    fault::Fault,
    host::Operation,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Presence {
    Present,
    Absent,
}

pub trait Watched {
    fn presence(&self) -> Presence;
    fn track(&self) -> Operation<()>;
    fn give_up(&self);
    fn change(&self) -> Operation<()>;
}

pub async fn track_failures(watched: impl Watched) -> Result<(), Fault> {
    let mut tracking = None;
    loop {
        match watched.presence() {
            Presence::Absent => watched.give_up(),
            Presence::Present => drop(tracking.replace(watched.track())),
        }
        watched.change().await?;
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Duty {
    Log,
    Backup,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Post {
    pub duty: Duty,
    pub presence: Presence,
}

pub trait Muster {
    fn posts(&self) -> &[Post];
    fn loss(&self, post: usize) -> Operation<()>;
    fn occupation(&self, post: usize) -> Operation<()>;
}

pub trait Garrison {
    type Muster: Muster;
    fn muster(&self) -> Self::Muster;
    fn reorganisation(&self) -> Vec<Operation<()>>;
}

#[derive(Default)]
struct Watches {
    logs: Vec<Eventual<()>>,
    backups: Vec<Eventual<()>>,
    changes: Vec<Eventual<()>>,
}

impl Watches {
    fn over(garrison: &impl Garrison) -> Self {
        let watches = Self {
            backups: vec![Settler::default().eventual()],
            ..Self::default()
        };
        let muster = garrison.muster();
        let posts = muster.posts().iter().enumerate();
        let mut watches = posts.fold(watches, |mut watches, (place, post)| {
            let (list, work) = match (post.presence, post.duty) {
                (Presence::Absent, _) => (&mut watches.changes, muster.occupation(place)),
                (Presence::Present, Duty::Log) => (&mut watches.logs, muster.loss(place)),
                (Presence::Present, Duty::Backup) => (&mut watches.backups, muster.loss(place)),
            };
            list.push(Eventual::launch(work));
            watches
        });
        drop(muster);
        let changes = garrison.reorganisation().into_iter().map(Eventual::launch);
        watches.changes.extend(changes);
        watches
    }

    fn end(self) -> Result<Eventual<()>, Fault> {
        match self.logs.is_empty() {
            true => Err(Fault::violated("a log system has a log server")),
            false => Ok(Eventual::quorum(self.changes, 1)
                .or(loss(self.logs, ErrorCode(1205)))
                .or(loss(self.backups, ErrorCode(1212)))),
        }
    }
}

fn loss(watches: Vec<Eventual<()>>, code: ErrorCode) -> Eventual<()> {
    let first = Eventual::quorum(watches, 1);
    Eventual::launch(async move { first.await.and(Err(Fault::genuine(code))) })
}

pub async fn report_loss(garrison: impl Garrison) -> Result<(), Fault> {
    loop {
        Watches::over(&garrison).end()?.await?;
    }
}
