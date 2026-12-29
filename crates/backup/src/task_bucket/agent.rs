use std::{ffi::CStr, future::poll_fn, pin::Pin, rc::Rc, task::Poll};

use bytes::Bytes;
use crustacean_core::version::Version;
use crustacean_runtime::{
    event::{Event, Severity, Value},
    fault::Fault,
    host::{Host, Odds, Operation, Site},
    priority::Priority as Urgency,
    trigger::Watched,
};
use futures::{FutureExt, future::select};

use crate::{
    actor::Actor,
    database::{Attempt, Database, Dialect, Transaction, persevere, transact},
    task_bucket::{
        bucket::{Bucket, Parameters, Standing, Stock, Validity},
        chore,
        task::{Description, KIND, PRIORITY, Priority, Task, VALID_KEY},
        workshop::{Craft, Tally, TransactionOf, Workshop},
    },
    trace::{Printable, blame, unsigned},
};

const IDLE: Description<'static> = Description {
    kind: chore::IDLE,
    version: 1,
    done: b"",
    priority: Priority::LOWEST,
};
const EXTENSION_SHARE: f64 = 0.8;
const LONG_EXTENSION_SECONDS: f64 = 300.0;
const LONG_POLL_SECONDS: f64 = 600.0;
const LATE_FINISH_SECONDS: f64 = 10.0;
const IRREGULAR_EXTENSION: Site = Site {
    component: "TaskBucket",
    number: 1,
};
const LATE_FINISH: Site = Site {
    component: "TaskBucket",
    number: 2,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Work {
    Done,
    Nothing,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Activity {
    Active,
    Idle,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Traffic {
    Flowing,
    Paused,
}

impl From<Option<Bytes>> for Traffic {
    fn from(paused: Option<Bytes>) -> Self {
        paused.map_or(Self::Flowing, |_| Self::Paused)
    }
}

#[derive(Clone, Copy)]
enum Condition {
    Stated,
    Absent,
}

#[derive(Clone, Copy)]
enum Search {
    Fruitful,
    Exhausted,
}

struct Slots {
    running: Vec<Option<Actor<Work>>>,
    free: Vec<usize>,
}

impl Slots {
    fn new(count: usize) -> Self {
        Self {
            running: (0..count).map(|_| None).collect(),
            free: (0..count).collect(),
        }
    }

    fn fill(&mut self, launch: impl FnOnce() -> Actor<Work>) {
        if let Some(slot) = self.free.pop() {
            self.running[slot] = Some(launch());
        }
    }

    async fn any_finished(&mut self) -> Result<(), Fault> {
        poll_fn(|context| {
            self.running
                .iter_mut()
                .flatten()
                .fold(Poll::Pending, |finished, work| {
                    match Pin::new(work).poll(context) {
                        Poll::Ready(_) => Poll::Ready(Ok(())),
                        Poll::Pending => finished,
                    }
                })
        })
        .await
    }

    fn reclaim(&mut self) {
        let Self { running, free } = self;
        running
            .iter_mut()
            .enumerate()
            .filter(|(_, work)| work.as_ref().is_some_and(|work| work.outcome().is_some()))
            .for_each(|(slot, work)| {
                free.push(slot);
                *work = None;
            });
    }
}

impl Drop for Slots {
    fn drop(&mut self) {
        while let Some(work) = self.running.pop() {
            drop(work);
        }
    }
}

struct Undertaking<W: Workshop> {
    craft: W::Craft,
    database: W::Database,
    task: W::Task,
    stage: Stage,
}

#[derive(Clone, Copy)]
enum Stage {
    Underway,
    Settled,
}

impl<W: Workshop> Drop for Undertaking<W> {
    fn drop(&mut self) {
        match self.stage {
            Stage::Underway => {
                let blamed = self
                    .craft
                    .blame(&self.database, &self.task, Fault::CANCELLED);
                drop(blamed);
            }
            Stage::Settled => {}
        }
    }
}

pub struct Agent<W: Workshop> {
    pub workshop: W,
    pub bucket: Rc<Bucket>,
    pub database: W::Database,
}

impl<W: Workshop> Clone for Agent<W> {
    fn clone(&self) -> Self {
        Self {
            workshop: self.workshop.clone(),
            bucket: self.bucket.clone(),
            database: self.database.clone(),
        }
    }
}

impl<W: Workshop> Agent<W> {
    fn begin(&self) -> TransactionOf<W> {
        self.database.begin(Dialect::ReadsItsWrites)
    }

    fn host(&self) -> &W::Host {
        self.workshop.host()
    }

    fn claim(&self, transaction: &TransactionOf<W>) -> Result<(), Fault> {
        self.bucket.access.claim(transaction)
    }

    fn misbehaves(&self, site: Site) -> bool {
        self.host().misbehaves(site, Odds::Usual)
    }

    async fn rest(&self, seconds: f64) -> Result<(), Fault> {
        self.host().pause(seconds, Urgency::DEFAULT_DELAY).await
    }

    pub async fn work(
        self,
        poll_seconds: impl Fn() -> f64 + 'static,
        limit: usize,
    ) -> Result<(), Fault> {
        let poll_seconds = Rc::new(poll_seconds);
        let traffic = Rc::new(Watched::new(Traffic::Paused));
        let watching = Actor::launch(self.clone().watch_traffic(traffic.clone()));
        self.workshop.publish_tallies();
        loop {
            while traffic.get() == Traffic::Paused {
                let interruption = select(traffic.next_change(), watching.promised());
                interruption.await.factor_first().0?;
            }
            let dispatching = Actor::launch(self.clone().dispatch(poll_seconds.clone(), limit));
            let interruption = select(traffic.next_change(), watching.promised())
                .map(|first| first.factor_first().0)
                .boxed_local();
            select(dispatching, interruption).await.factor_first().0?;
        }
    }

    async fn watch_traffic(self, traffic: Rc<Watched<Traffic>>) -> Result<(), Fault> {
        let mut transaction = self.begin();
        loop {
            let followed = Attempt::on(&transaction)
                .settle(self.follow_traffic(&transaction, &traffic))
                .await;
            if let Err(fault) = followed {
                transaction.recover(fault).await?;
            }
            transaction = self.begin();
        }
    }

    async fn follow_traffic(
        &self,
        transaction: &TransactionOf<W>,
        traffic: &Watched<Traffic>,
    ) -> Result<(), Fault> {
        self.claim(transaction)?;
        let key = self.bucket.pause_key();
        traffic.set(transaction.get(&key).await?.into());
        let changed = transaction.watch(&key);
        transaction.commit().await?;
        changed.await
    }

    async fn dispatch(
        self,
        poll_seconds: Rc<impl Fn() -> f64 + 'static>,
        limit: usize,
    ) -> Result<(), Fault> {
        let mut slots = Slots::new(limit);
        let mut batch = 1;
        loop {
            self.workshop.count(Tally::ChecksStarted);
            batch = self.fill(&mut slots, batch, limit).await;
            self.workshop.count(Tally::ChecksFinished);
            match slots.free.is_empty() {
                true => slots.any_finished().await?,
                false => {
                    let pause = self.poll_pause(poll_seconds());
                    let finished = slots.any_finished().boxed_local();
                    select(finished, pause).await.factor_first().0?;
                }
            }
            slots.reclaim();
        }
    }

    fn poll_pause(&self, seconds: f64) -> Operation<()> {
        if seconds > LONG_POLL_SECONDS {
            self.host().report(
                unsigned(Severity::Alarm, c"TaskBucketLongPollDelay")
                    .once_per_second()
                    .detail(c"Delay", seconds),
            );
        }
        let share = 0.9 + self.host().uniform() / 5.0;
        self.host().pause(seconds * share, Urgency::DEFAULT_DELAY)
    }

    async fn fill(&self, slots: &mut Slots, batch: usize, limit: usize) -> usize {
        let mut batch = batch;
        let mut search = Search::Fruitful;
        while let (Search::Fruitful, false) = (search, slots.free.is_empty()) {
            let claims: Vec<Actor<Option<W::Task>>> = (0..batch.min(slots.free.len()))
                .map(|_| Actor::launch(self.clone().claim_one()))
                .collect();
            for claim in &claims {
                claim.promised().await.ok();
            }
            search = claims.iter().filter_map(Actor::outcome).fold(
                Search::Fruitful,
                |search, claimed| match claimed {
                    Ok(Some(task)) => {
                        self.workshop.count(Tally::TasksStarted);
                        slots.fill(|| Actor::launch(self.clone().perform(task)));
                        search
                    }
                    Ok(None) => {
                        self.workshop.count(Tally::Idle);
                        Search::Exhausted
                    }
                    Err(_) => {
                        self.workshop.count(Tally::Failures);
                        Search::Exhausted
                    }
                },
            );
            batch = match search {
                Search::Fruitful => (batch * 2).min(limit),
                Search::Exhausted => 1,
            };
        }
        batch
    }

    async fn claim_one(self) -> Result<Option<W::Task>, Fault> {
        transact(&self.database, async |transaction| {
            self.bucket.claim_one(&self.workshop, transaction).await
        })
        .await
    }

    pub async fn work_once(self) -> Result<Work, Fault> {
        match self.clone().claim_one().await? {
            Some(task) => self.perform(task).await,
            None => Ok(Work::Nothing),
        }
    }

    pub async fn perform(self, task: W::Task) -> Result<Work, Fault> {
        match self.workshop.craft(task.find(KIND).as_ref())? {
            None => Ok(Work::Nothing),
            Some(craft) => {
                let mut held = None;
                let mut undertaking = Undertaking {
                    craft,
                    database: self.database.clone(),
                    task,
                    stage: Stage::Underway,
                };
                let outcome = self.carry_out(&undertaking, &mut held).await;
                undertaking.stage = Stage::Settled;
                if let Err(fault) = outcome {
                    self.lament(&undertaking, fault).await?;
                }
                Ok(Work::Done)
            }
        }
    }

    async fn lament(&self, undertaking: &Undertaking<W>, fault: Fault) -> Result<(), Fault> {
        let Undertaking { craft, task, .. } = undertaking;
        let failure = self.about(c"TaskBucketExecuteFailure", task, task.key())?;
        blame(self.host(), failure, fault);
        if let Err(fault) = craft.blame(&self.database, task, fault).await {
            let key = Printable(&task.key()).to_string();
            let failure = self.about(c"TaskBucketExecuteFailureLogErrorFailed", task, key)?;
            blame(self.host(), failure, fault);
        }
        Ok(())
    }

    fn about(
        &self,
        kind: &'static CStr,
        task: &W::Task,
        key: impl Into<Value>,
    ) -> Result<Event, Fault> {
        Ok(unsigned(Severity::Warning, kind)
            .detail(c"TaskUID", key)
            .detail(c"TaskType", Printable(&task.demand(KIND)).to_string())
            .detail(c"Priority", self.priority_of(task)?))
    }

    fn priority_of(&self, task: &W::Task) -> Result<i64, Fault> {
        let highest = self.bucket.limits.highest_priority;
        Priority::stored(task.find(PRIORITY).as_ref(), highest).map(|Priority(level)| level.into())
    }

    async fn carry_out(
        &self,
        undertaking: &Undertaking<W>,
        held: &mut Option<TransactionOf<W>>,
    ) -> Result<(), Fault> {
        let Undertaking { craft, task, .. } = undertaking;
        let condition = task
            .find(VALID_KEY)
            .map_or(Condition::Absent, |_| Condition::Stated);
        let validity = match condition {
            Condition::Absent => Validity::Valid,
            Condition::Stated => self.check(task, held).await?,
        };
        match validity {
            Validity::Invalid => Ok(()),
            Validity::Valid => {
                let work = craft.execute(&self.database, task);
                let extension = Actor::launch(self.clone().extend_repeatedly(task.clone()));
                select(work, extension).await.factor_first().0?;
                if self.misbehaves(LATE_FINISH) {
                    self.rest(LATE_FINISH_SECONDS).await?;
                }
                transact(&self.database, async |transaction| {
                    self.finish(transaction, craft, task, condition).await
                })
                .await
            }
        }
    }

    async fn check(
        &self,
        task: &W::Task,
        held: &mut Option<TransactionOf<W>>,
    ) -> Result<Validity, Fault> {
        let mut transaction: &TransactionOf<W> = held.insert(self.begin());
        let mut verdict = self.check_attempt(transaction, task).await;
        while let Err(fault) = verdict {
            transaction.recover(fault).await?;
            transaction = held.insert(self.begin());
            verdict = self.check_attempt(transaction, task).await;
        }
        verdict
    }

    async fn check_attempt(
        &self,
        transaction: &TransactionOf<W>,
        task: &W::Task,
    ) -> Result<Validity, Fault> {
        Attempt::on(transaction)
            .settle(self.check_once(transaction, task))
            .await
    }

    async fn check_once(
        &self,
        transaction: &TransactionOf<W>,
        task: &W::Task,
    ) -> Result<Validity, Fault> {
        self.claim(transaction)?;
        let validity = self.bucket.verify(self.host(), transaction, task).await?;
        match validity {
            Validity::Valid => {}
            Validity::Invalid => {
                match self.bucket.standing(transaction, task).await? {
                    Standing::Running => self.bucket.finish(transaction, task)?,
                    Standing::Finished => {}
                }
                transaction.commit().await?;
            }
        }
        Ok(validity)
    }

    async fn finish(
        &self,
        transaction: &TransactionOf<W>,
        craft: &W::Craft,
        task: &W::Task,
        condition: Condition,
    ) -> Result<(), Fault> {
        match self.bucket.standing(transaction, task).await? {
            Standing::Finished => Ok(()),
            Standing::Running => {
                let validity = match condition {
                    Condition::Absent => Validity::Valid,
                    Condition::Stated => self.bucket.verify(self.host(), transaction, task).await?,
                };
                match validity {
                    Validity::Valid => craft.finish(transaction, task).await,
                    Validity::Invalid => self.bucket.finish(transaction, task),
                }
            }
        }
    }

    async fn extend_repeatedly(self, task: W::Task) -> Result<(), Fault> {
        let transaction = self.begin();
        let start = self.host().now();
        let mut now = transact(&self.database, async |transaction| {
            self.claim(transaction)?;
            transaction.read_version().await
        })
        .await?;
        loop {
            self.rest(self.extension_seconds(&task, now)).await?;
            self.note_duration(&task, self.host().now() - start)?;
            let hold = task.hold().await?;
            now = self.extend(&transaction, &task).await?;
            drop(hold);
        }
    }

    fn extension_seconds(&self, task: &W::Task, now: Version) -> f64 {
        let irregularity = match self.misbehaves(IRREGULAR_EXTENSION) {
            true => 2.0 * self.host().uniform(),
            false => 1.0,
        };
        let left = task.deadline().0.wrapping_sub(now.0) as u64;
        EXTENSION_SHARE * irregularity * left as f64 / self.bucket.limits.versions_per_second as f64
    }

    fn note_duration(&self, task: &W::Task, seconds: f64) -> Result<(), Fault> {
        if seconds > LONG_EXTENSION_SECONDS {
            self.host().report(
                unsigned(Severity::Alarm, c"TaskBucketLongExtend")
                    .detail(c"Duration", seconds)
                    .detail(c"TaskUID", task.key())
                    .detail(c"TaskType", task.demand(KIND))
                    .detail(c"Priority", self.priority_of(task)?),
            );
        }
        Ok(())
    }

    async fn extend(
        &self,
        transaction: &TransactionOf<W>,
        task: &W::Task,
    ) -> Result<Version, Fault> {
        persevere(transaction, &[], async |transaction| {
            transaction.reset()?;
            self.claim(transaction)?;
            let deadline = self
                .bucket
                .extend(&self.workshop, transaction, task, Parameters::Kept, None)
                .await?;
            transaction.commit().await?;
            task.postpone(deadline);
            Ok(transaction.committed_version())
        })
        .await
    }

    pub async fn check_activity(self) -> Result<Activity, Fault> {
        let mut transaction = self.begin();
        let mark = persevere(&transaction, &[], async |transaction| {
            self.claim(transaction)?;
            match self.bucket.waiting(transaction).await? {
                Stock::Filled => {}
                Stock::Empty => self.add_idle(transaction)?,
            }
            let mark = transaction.get(&self.bucket.active_key()).await?;
            transaction.commit().await?;
            Ok(mark)
        })
        .await?;
        let mut activity = Activity::Idle;
        let mut checks = 0..self.bucket.limits.activity_checks;
        while let (Activity::Idle, Some(_)) = (activity, checks.next()) {
            transaction = self.begin();
            activity = persevere(&transaction, &[], async |transaction| {
                self.claim(transaction)?;
                self.rest(self.bucket.limits.activity_check_seconds).await?;
                self.claim(transaction)?;
                let latest = transaction.get(&self.bucket.active_key()).await?;
                match latest == mark {
                    true => Ok(Activity::Idle),
                    false => Ok(Activity::Active),
                }
            })
            .await?;
        }
        Ok(activity)
    }

    fn add_idle(&self, transaction: &TransactionOf<W>) -> Result<(), Fault> {
        self.claim(transaction)?;
        let task = self.workshop.blank_task();
        IDLE.describe(&task);
        self.bucket
            .add(&self.workshop, transaction, &task)
            .map(drop)
    }
}
