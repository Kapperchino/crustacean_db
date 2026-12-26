use bytes::Bytes;
use crustacean_runtime::fault::Fault;

use crate::{
    database::{Database, Dialect, Transaction, persevere, transact},
    file::{
        agency::{
            Agency, Awaited, DUPLICATE, Ending, Inquiry, abort_backup, change_agency,
            discontinue_backup, wait_for_backup,
        },
        depot::{ACCESS, Depot, Shop},
        describing::{Errors, describe_backup, document_backup},
        records::{BACKUP_AGENT, BackupRecords, claim_of},
        restoring::locking::retry_unless_locked,
        status::BackupState,
        submission::{Submission, submit_backup},
    },
    task_bucket::agent::{Activity, Agent},
    tool::{console::Console, refusing::Command},
    trace::Printable,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Patience {
    UntilDone,
    UntilSubmitted,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Rehearsal {
    Real,
    Dry,
}

impl Rehearsal {
    fn mark(self) -> &'static str {
        match self {
            Self::Real => "",
            Self::Dry => " (DRY RUN)",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Form {
    Text(Errors),
    Document,
}

pub struct Desk<'a, D: Depot, C: Console> {
    pub shop: &'a Shop<D>,
    pub database: &'a D::Database,
    pub console: &'a C,
    pub tag: &'a str,
}

impl<D: Depot, C: Console> Desk<'_, D, C> {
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

    pub async fn submit(
        &self,
        submission: &Submission,
        patience: Patience,
        rehearsal: Rehearsal,
    ) -> Result<(), Fault> {
        let submitted = async {
            match rehearsal {
                Rehearsal::Dry => self.check_free().await?,
                Rehearsal::Real => {
                    let transaction = self.database.begin(Dialect::ReadsItsWrites);
                    retry_unless_locked(&transaction, async || {
                        submit_backup(self.shop, &transaction, submission).await?;
                        transaction.commit().await
                    })
                    .await?;
                }
            }
            self.follow(patience, rehearsal).await
        };
        self.told(Command::SubmitBackup, submitted.await)
    }

    async fn check_free(&self) -> Result<(), Fault> {
        let transaction = self.database.begin(Dialect::ReadsItsWrites);
        let tag = self.tag();
        let state = persevere(&transaction, &ACCESS, async |transaction| {
            match claim_of(BACKUP_AGENT, &tag).get(transaction).await? {
                None => Ok(BackupState::NeverRan),
                Some(claim) => {
                    let records = BackupRecords::of(claim.job);
                    records.state().demand(transaction).await
                }
            }
        })
        .await?;
        match state.is_runnable() {
            true => Err(DUPLICATE),
            false => Ok(()),
        }
    }

    async fn follow(&self, patience: Patience, rehearsal: Rehearsal) -> Result<String, Fault> {
        let (tag, mark) = (self.shown_tag(), rehearsal.mark());
        match patience {
            Patience::UntilDone => {
                self.console.say(&format!(
                    "Submitted and now waiting for the backup on tag `{tag}' to complete.{mark}\n"
                ));
                match rehearsal {
                    Rehearsal::Dry => Ok(()),
                    Rehearsal::Real => self.finish(Awaited::Stopped).await.map(drop),
                }?;
                Ok(String::new())
            }
            Patience::UntilSubmitted => match self.activity().await? {
                Activity::Active => Ok(format!(
                    "The backup on tag `{tag}' was successfully submitted.{mark}\n"
                )),
                Activity::Idle => {
                    self.console.say(&format!(
                        "The backup on tag `{tag}' was successfully submitted but no backup \
                         agents are responding.{mark}\n"
                    ));
                    Err(Fault::CANCELLED)
                }
            },
        }
    }

    async fn activity(&self) -> Result<Activity, Fault> {
        let agent = Agent {
            workshop: self.shop.depot.clone(),
            bucket: self.shop.bucket.clone(),
            database: self.database.clone(),
        };
        agent.check_activity().await
    }

    async fn finish(&self, awaited: Awaited) -> Result<BackupState, Fault> {
        let tag = self.tag();
        let ending = wait_for_backup(self.database, &tag, awaited, Inquiry::StateOnly);
        Ok(match ending.await? {
            Ending::NeverRan => BackupState::NeverRan,
            Ending::Reached { state, .. } => state,
        })
    }

    pub async fn show_status(&self, form: Form) -> Result<(), Fault> {
        let tag = self.tag();
        let status = match form {
            Form::Text(errors) => describe_backup(self.shop, self.database, &tag, errors).await,
            Form::Document => document_backup(self.shop, self.database, &tag)
                .await
                .map(|document| String::from_utf8_lossy(&document).into_owned()),
        };
        self.told(Command::Other, status.map(|status| status + "\n"))
    }

    pub async fn abort(&self) -> Result<(), Fault> {
        let tag = self.tag();
        let aborted = transact(self.database, async |transaction| {
            abort_backup(self.shop, transaction, &tag).await
        });
        let line = format!(
            "The backup on tag `{}' was successfully aborted.\n",
            self.shown_tag()
        );
        self.told(Command::AbortBackup, aborted.await.map(|()| line))
    }

    pub async fn wait(&self, awaited: Awaited) -> Result<(), Fault> {
        let state = self.finish(awaited).await;
        let line = |state: BackupState| {
            format!(
                "The backup on tag `{}' {}.\n",
                self.shown_tag(),
                state.text()
            )
        };
        self.told(Command::Other, state.map(line))
    }

    pub async fn discontinue(&self, patience: Patience) -> Result<(), Fault> {
        let tag = self.tag();
        let discontinued = async {
            transact(self.database, async |transaction| {
                discontinue_backup(self.shop, transaction, &tag).await
            })
            .await?;
            match patience {
                Patience::UntilSubmitted => Ok(format!(
                    "The backup on tag `{}' was successfully discontinued.\n",
                    self.shown_tag()
                )),
                Patience::UntilDone => {
                    self.console.say(&format!(
                        "Discontinued and now waiting for the backup on tag `{}' to complete.\n",
                        self.shown_tag()
                    ));
                    self.finish(Awaited::Stopped).await?;
                    Ok(String::new())
                }
            }
        };
        self.told(Command::DiscontinueBackup, discontinued.await)
    }

    pub async fn change_agency(&self, agency: Agency) -> Result<(), Fault> {
        let done = match agency {
            Agency::Paused => "paused",
            Agency::Resumed => "resumed",
        };
        let line = format!("All backup agents have been {done}.\n");
        let changed = change_agency(self.shop, self.database, agency).await;
        self.told(Command::Other, changed.map(|()| line))
    }
}
