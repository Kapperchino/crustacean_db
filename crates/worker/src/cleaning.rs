use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    event::{Event, Reporter},
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use crustacean_wire::uid::Uid;

use crate::interruption::Interruption;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Files {
    Present,
    Missing,
}

pub trait Remains {
    fn ask_about_server(&self) -> Option<Operation<()>>;
    fn files(&self) -> Files;
    fn delete(&self) -> Operation<()>;
    fn strike_off(&self);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Step {
    Check { retries: i64 },
    Rest { retries: i64 },
    Delete,
    Done,
}

pub struct Cleaning<H, R> {
    pub host: H,
    pub remains: R,
    pub id: Uid,
    pub file: String,
    pub most_retries: i64,
    pub interval: f64,
}

fn about(event: Event) -> Event {
    event.by(Reporter::Nobody)
}

impl<H: Host, R: Remains> Cleaning<H, R> {
    pub async fn run(self) -> Result<(), Fault> {
        let mut step = Step::Check { retries: 0 };
        while step != Step::Done {
            step = self.advanced(step).await?;
        }
        Ok(())
    }

    async fn advanced(&self, step: Step) -> Result<Step, Fault> {
        match step {
            Step::Check { retries } if retries > self.most_retries => {
                let skipped = Event::info(c"SkipDiskCleanup")
                    .detail(c"Filename", self.file.clone())
                    .detail(c"StoreID", self.id.abbreviated());
                self.host.report(about(skipped));
                Ok(Step::Done)
            }
            Step::Check { retries } => Ok(self.checked(retries).await),
            Step::Rest { retries } => {
                self.rest().await?;
                Ok(Step::Check { retries })
            }
            Step::Delete => {
                match self.remains.files() {
                    Files::Present => self.remains.delete().await?,
                    Files::Missing => {}
                }
                self.remains.strike_off();
                Ok(Step::Done)
            }
            Step::Done => Ok(Step::Done),
        }
    }

    async fn checked(&self, retries: i64) -> Step {
        let check = Event::info(c"StorageServerLivenessCheck")
            .detail(c"StoreID", self.id.abbreviated())
            .detail(c"Retry", retries);
        self.host.report(about(check));
        match self.remains.ask_about_server() {
            None => {
                self.host.report(about(Event::info(c"SkipDiskCleanup")));
                Step::Done
            }
            Some(question) => match self.answered(question).await.map_err(|fault| fault.code) {
                Ok(()) => Step::Rest {
                    retries: retries + 1,
                },
                Err(ErrorCode::WORKER_REMOVED) => Step::Delete,
                Err(_) => Step::Rest { retries },
            },
        }
    }

    async fn answered(&self, question: Operation<()>) -> Result<(), Fault> {
        let interruption = Interruption::causing(|| drop(self.rest()));
        let mut question = question;
        let answer = (&mut question).await;
        interruption.avoided();
        answer
    }

    fn rest(&self) -> Operation<()> {
        self.host.pause(self.interval, Priority::DEFAULT_DELAY)
    }
}

pub trait Leftover {
    fn initialize(&self) -> Result<Operation<()>, Fault>;
    fn dispose(&self);
}

pub async fn delete(
    host: impl Host,
    id: Uid,
    file: String,
    leftover: impl Leftover,
) -> Result<(), Fault> {
    let _initialized = leftover.initialize()?.await;
    leftover.dispose();
    let removed = Event::info(c"RemoveStorageDisk")
        .detail(c"Filename", file)
        .detail(c"StoreID", id.abbreviated());
    host.report(about(removed));
    Ok(())
}
