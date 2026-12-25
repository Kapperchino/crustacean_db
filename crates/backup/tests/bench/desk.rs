use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_backup::{
    actor::Actor,
    database::{Privilege, Row, Transaction},
    subspace::Subspace,
    task_bucket::{
        agent::Agent,
        bucket::{Access, Bucket, Limits, Urgency},
        milestone::Milestones,
        task::{ADDED_KIND, BLOCK, DONE, Description, FUTURE, KIND, Priority, Task},
        workshop::{Craft, Tally, Workshop},
    },
    uid::Uid,
};
use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    promise::Promised,
};
use futures::FutureExt;

use super::{
    Bench,
    store::{Attempt, Store},
};

pub const TIDY: &[u8] = b"tidy";
pub const ENDLESS: &[u8] = b"endless";
const FAILURE: Fault = Fault::genuine(ErrorCode::TIMED_OUT);

#[derive(Default)]
struct Sheet {
    key: Bytes,
    deadline: i64,
    parameters: BTreeMap<Bytes, Bytes>,
}

#[derive(Clone, Default)]
pub struct Paper(Rc<RefCell<Sheet>>);

impl Paper {
    pub fn described(description: &Description) -> Self {
        let paper = Self::default();
        description.describe(&paper);
        paper
    }
}

impl Task for Paper {
    type Hold = ();

    fn key(&self) -> Bytes {
        self.0.borrow().key.clone()
    }

    fn deadline(&self) -> Version {
        Version(self.0.borrow().deadline)
    }

    fn postpone(&self, deadline: Version) {
        self.0.borrow_mut().deadline = deadline.0;
    }

    fn claim(&self, key: &Bytes, deadline: Version) {
        self.0.borrow_mut().key = key.clone();
        self.postpone(deadline);
    }

    fn find(&self, name: &[u8]) -> Option<Bytes> {
        self.0.borrow().parameters.get(name).cloned()
    }

    fn demand(&self, name: &[u8]) -> Bytes {
        let name = Bytes::copy_from_slice(name);
        self.0
            .borrow_mut()
            .parameters
            .entry(name)
            .or_default()
            .clone()
    }

    fn set(&self, name: &[u8], value: &[u8]) {
        self.0
            .borrow_mut()
            .parameters
            .insert(Bytes::copy_from_slice(name), Bytes::copy_from_slice(value));
    }

    fn parameters(&self) -> Vec<Row> {
        let sheet = self.0.borrow();
        sheet
            .parameters
            .iter()
            .map(|(key, value)| Row {
                key: key.clone(),
                value: value.clone(),
            })
            .collect()
    }

    fn hold(&self) -> Operation<()> {
        Promised::settled(Ok(())).boxed_local()
    }
}

#[derive(Clone)]
pub struct Desk {
    pub bench: Bench,
    pub bucket: Rc<Bucket>,
    pub milestones: Milestones,
    pub blamed: Rc<RefCell<Vec<Fault>>>,
    pub executed: Rc<Cell<usize>>,
}

impl Desk {
    pub fn new(bench: &Bench, timeout_versions: u32) -> Self {
        let access = Access(vec![Privilege::LockAware]);
        let space = Subspace::starting_with(Bytes::from_static(b"desk"));
        Self {
            bench: bench.clone(),
            bucket: Rc::new(Bucket {
                space: space.within(&b"tasks"[..]),
                access: access.clone(),
                urgency: Urgency::Usual,
                limits: Limits {
                    highest_priority: Priority(1),
                    timeout_versions,
                    timeout_check_odds: 0.02,
                    timeout_jitter_offset: 0.9,
                    timeout_jitter_range: 0.2,
                    activity_check_seconds: 0.5,
                    activity_checks: 10,
                    requeued_keys: 7,
                    versions_per_second: 1_000,
                },
            }),
            milestones: Milestones {
                space: space.within(&b"milestones"[..]),
                access,
            },
            blamed: Rc::default(),
            executed: Rc::default(),
        }
    }

    pub fn agent(&self, store: &Store) -> Agent<Self> {
        Agent {
            workshop: self.clone(),
            bucket: self.bucket.clone(),
            database: store.clone(),
        }
    }

    pub fn hire(&self, store: &Store) -> Actor<()> {
        Actor::launch(self.agent(store).work(|| 0.05, 4))
    }
}

pub fn receipt(task: &Paper) -> Bytes {
    [b"receipt/", task.demand(b"name").as_ref()].concat().into()
}

impl Workshop for Desk {
    type Host = Bench;
    type Database = Store;
    type Task = Paper;
    type Craft = Trade;

    fn host(&self) -> &Bench {
        &self.bench
    }

    fn unique_id(&self) -> Uid {
        Uid([self.bench.dice.roll(), self.bench.dice.roll()])
    }

    fn row_limit(&self) -> usize {
        10_000
    }

    fn blank_task(&self) -> Paper {
        Paper::default()
    }

    fn craft(&self, kind: Option<&Bytes>) -> Result<Option<Trade>, Fault> {
        let skill = match kind.map(Bytes::as_ref) {
            Some(TIDY) => Some(Skill::Tidy),
            Some(ENDLESS) => Some(Skill::Endless),
            Some(b"UnblockFuture") => Some(Skill::Unblock),
            Some(b"AddTask") => Some(Skill::Add),
            Some(b"idle") => Some(Skill::Idle),
            _ => None,
        };
        Ok(skill.map(|skill| Trade {
            skill,
            desk: self.clone(),
        }))
    }

    fn count(&self, _tally: Tally) {}

    fn publish_tallies(&self) {}
}

#[derive(Clone, Copy)]
enum Skill {
    Tidy,
    Endless,
    Unblock,
    Add,
    Idle,
}

pub struct Trade {
    skill: Skill,
    desk: Desk,
}

impl Craft<Desk> for Trade {
    fn execute(&self, _database: &Store, _task: &Paper) -> Operation<()> {
        self.desk.executed.set(self.desk.executed.get() + 1);
        let bench = self.desk.bench.clone();
        match self.skill {
            Skill::Tidy => {
                let pause = bench.after(bench.dice.below(100) as f64 / 200.0);
                async move {
                    pause.await?;
                    match bench.dice.one_in(10) {
                        true => Err(FAILURE),
                        false => Ok(()),
                    }
                }
                .boxed_local()
            }
            Skill::Endless => Promised::never().boxed_local(),
            Skill::Unblock | Skill::Add | Skill::Idle => Promised::settled(Ok(())).boxed_local(),
        }
    }

    fn finish(&self, transaction: &Attempt, task: &Paper) -> Operation<()> {
        let (desk, transaction, task) = (self.desk.clone(), transaction.clone(), task.clone());
        match self.skill {
            Skill::Unblock => {
                let milestone = desk.milestones.find(task.demand(FUTURE));
                milestone
                    .unblock(desk, transaction, task.demand(BLOCK))
                    .boxed_local()
            }
            Skill::Add => {
                task.set(KIND, &task.demand(ADDED_KIND));
                let added = desk.bucket.add(&desk, &transaction, &task).map(drop);
                Promised::settled(added).boxed_local()
            }
            Skill::Idle | Skill::Endless => {
                Promised::settled(desk.bucket.finish(&transaction, &task)).boxed_local()
            }
            Skill::Tidy => async move {
                transaction.add(&receipt(&task), 1)?;
                desk.bucket.finish(&transaction, &task)?;
                match task.find(DONE) {
                    Some(done) => desk.milestones.find(done).reach(desk, transaction).await,
                    None => Ok(()),
                }
            }
            .boxed_local(),
        }
    }

    fn blame(&self, _database: &Store, _task: &Paper, fault: Fault) -> Operation<()> {
        self.desk.blamed.borrow_mut().push(fault);
        self.desk
            .bench
            .pause(0.001, crustacean_runtime::priority::Priority::DEFAULT_DELAY)
    }
}
