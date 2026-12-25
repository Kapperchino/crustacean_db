use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use futures::future::{Either, pending, select};

use crate::acquisition::Server;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Selection {
    Empty,
    Feeds,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Removal {
    Pending,
    Absent,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Watch {
    Idle,
    Fetching,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stage {
    Unregistered,
    Fetching,
}

pub trait Dispatch: 'static {
    type Host: Host;

    fn host(&self) -> &Self::Host;
    fn server(&self) -> Server;
    fn selection(&self) -> Selection;
    fn take_slot(&self) -> Operation<()>;
    fn hold_slot(&self);
    fn start(&self);
    fn removal(&self) -> Removal;
    fn next_removal(&self) -> Operation<()>;
    fn drop_removed(&self);
    fn drop_fetched(&self) -> Result<usize, Fault>;
    fn first_fetched(&self) -> Operation<()>;
    fn forget_feed_removals(&self);
}

pub async fn dispatch_feeds(feeds: impl Dispatch) -> Result<(), Fault> {
    match feeds.selection() {
        Selection::Empty => Ok(()),
        Selection::Feeds => {
            let mut fetching = Fetching {
                feeds,
                stage: Stage::Unregistered,
            };
            fetching.run().await
        }
    }
}

struct Fetching<D: Dispatch> {
    feeds: D,
    stage: Stage,
}

impl<D: Dispatch> Fetching<D> {
    async fn run(&mut self) -> Result<(), Fault> {
        self.feeds.take_slot().await?;
        self.feeds.hold_slot();
        self.stage = Stage::Fetching;
        self.feeds.start();
        while let Some(watch) = self.watch()? {
            self.wait(watch).await?;
        }
        self.stage = Stage::Unregistered;
        Ok(())
    }

    fn watch(&self) -> Result<Option<Watch>, Fault> {
        match self.feeds.removal() {
            Removal::Pending => Ok(Some(Watch::Idle)),
            Removal::Absent => {
                let left = self.feeds.drop_fetched()?;
                Ok((left > 0).then_some(Watch::Fetching))
            }
        }
    }

    async fn wait(&self, watch: Watch) -> Result<(), Fault> {
        let feeds = &self.feeds;
        let fetched = Box::pin(async {
            match watch {
                Watch::Idle => pending().await,
                Watch::Fetching => feeds.first_fetched().await,
            }
        });
        match select(feeds.next_removal(), fetched).await {
            Either::Left((removed, fetched)) => {
                drop(fetched);
                removed?;
                feeds.host().pause(0.0, Priority::DEFAULT_DELAY).await?;
                feeds.drop_removed();
                Ok(())
            }
            Either::Right((fetched, _)) => fetched,
        }
    }
}

impl<D: Dispatch> Drop for Fetching<D> {
    fn drop(&mut self) {
        if let (Stage::Fetching, Server::Running) = (self.stage, self.feeds.server()) {
            self.feeds.forget_feed_removals();
        }
    }
}
