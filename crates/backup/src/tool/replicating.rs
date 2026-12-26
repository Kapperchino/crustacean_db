use bytes::Bytes;
use crustacean_core::key::KeyRange;
use crustacean_runtime::fault::Fault;

use crate::{
    database::transact,
    file::{agency::Agency, depot::Shop, restoring::moving::Moving},
    replica::{
        agency::{
            Abort, Course, Destination, Generation, Locking, Partners, Patience, ReplicaSubmission,
            Scrutiny, Switchover, abort_replica, submit_replica, switch_over, unlock_replica,
        },
        mirror::Mirror,
        start::Preparation,
        status::describe_replica,
    },
    task_bucket::agent::{Activity, Agent},
    tool::{console::Console, refusing::Command},
    trace::Printable,
};

const UNMOVED: Moving = Moving {
    removed: Bytes::new(),
    added: Bytes::new(),
};

pub struct ReplicaDesk<'a, M: Mirror, C: Console> {
    pub shop: &'a Shop<M>,
    pub copy: &'a M::Database,
    pub console: &'a C,
    pub tag: &'a str,
}

impl<M: Mirror, C: Console> ReplicaDesk<'_, M, C> {
    fn tag(&self) -> Bytes {
        Bytes::copy_from_slice(self.tag.as_bytes())
    }

    fn shown_tag(&self) -> String {
        Printable(self.tag.as_bytes()).to_string()
    }

    fn told(&self, command: Command, outcome: Result<String, Fault>) -> Result<(), Fault> {
        outcome
            .map(|line| self.console.say(&line))
            .map_err(|fault| command.refuse(self.console, &self.shown_tag(), fault))
    }

    pub async fn submit(&self, ranges: &[KeyRange]) -> Result<(), Fault> {
        let submission = ReplicaSubmission {
            tag: self.tag(),
            ranges: ranges.to_vec(),
            course: Course::Continuous,
            moving: UNMOVED,
            locking: Locking::Lock,
            preparation: Preparation::Verify,
        };
        let submitted = async {
            transact(self.copy, async |transaction| {
                submit_replica(self.shop, transaction, &submission).await
            })
            .await?;
            let agent = Agent {
                workshop: self.shop.depot.clone(),
                bucket: self.shop.bucket.clone(),
                database: self.copy.clone(),
            };
            let line = format!(
                "The DR on tag `{}' was successfully submitted",
                self.shown_tag()
            );
            match agent.check_activity().await? {
                Activity::Active => Ok(line + ".\n"),
                Activity::Idle => {
                    self.console
                        .say(&(line + " but no DR agents are responding.\n"));
                    Err(Fault::CANCELLED)
                }
            }
        };
        self.told(Command::SubmitReplica, submitted.await)
    }

    pub async fn switch_over(
        &self,
        reversed: &Shop<M>,
        ranges: &[KeyRange],
        scrutiny: Scrutiny,
    ) -> Result<(), Fault> {
        let switchover = Switchover {
            tag: self.tag(),
            ranges: ranges.to_vec(),
            moving: UNMOVED,
            scrutiny,
        };
        let line = format!(
            "The DR on tag `{}' was successfully switched.\n",
            self.shown_tag()
        );
        let switched = switch_over(self.shop, reversed, &switchover).await;
        self.told(Command::SwitchReplica, switched.map(|()| line))
    }

    pub async fn show_status(&self, errors: usize) -> Result<(), Fault> {
        let status = describe_replica(self.shop, self.copy, errors, &self.tag()).await;
        self.told(Command::Other, status.map(|status| status + "\n"))
    }

    pub async fn abort(&self, patience: Patience, partners: Partners) -> Result<(), Fault> {
        let abort = Abort {
            tag: self.tag(),
            patience,
            generation: Generation::Current,
            partners,
            destination: Destination::Optional,
        };
        let aborted = async {
            abort_replica(self.shop, self.copy, &abort).await?;
            transact(self.copy, async |transaction| {
                unlock_replica(self.shop.host(), transaction, &abort.tag).await
            })
            .await
        };
        let line = format!(
            "The DR on tag `{}' was successfully aborted.\n",
            self.shown_tag()
        );
        self.told(Command::AbortReplica, aborted.await.map(|()| line))
    }

    pub async fn change_agency(&self, agency: Agency) -> Result<(), Fault> {
        let changed = transact(self.copy, async |transaction| match agency {
            Agency::Paused => self.shop.bucket.pause(transaction),
            Agency::Resumed => self.shop.bucket.resume(transaction),
        });
        let done = match agency {
            Agency::Paused => "paused",
            Agency::Resumed => "resumed",
        };
        let line = format!("All DR agents have been {done}.\n");
        self.told(Command::Other, changed.await.map(|()| line))
    }
}
