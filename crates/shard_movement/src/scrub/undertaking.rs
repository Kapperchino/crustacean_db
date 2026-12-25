use std::{
    cell::{Cell, RefCell},
    collections::BTreeSet,
};

use crustacean_core::key::KeyRange;
use crustacean_runtime::event::{Event, Value};

use crate::{
    identity::Id,
    jobs::Job,
    scrub::{
        budget::Budget,
        record::{Phase, Record, Stretch},
        workforce::Workforce,
    },
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Occasion {
    Resume = 1,
    Launch,
    Retry,
}

impl From<Occasion> for Value {
    fn from(occasion: Occasion) -> Self {
        Self::Number(occasion as i64)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Finding {
    Sound,
    Mishap,
    Mismatch,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fact {
    Occasion,
    Identity,
    Keys,
    Kind,
    Generation,
    Retries,
    State,
}

pub struct Audit {
    pub record: Record,
    phase: Cell<Phase>,
    occasion: Occasion,
    generation: i32,
    pub budget: Budget,
    pub crew: Workforce,
    pub issued: Cell<i64>,
    pub completed: Cell<i64>,
    pub skipped: Cell<i64>,
    pub examined: RefCell<BTreeSet<Id>>,
    retries: Cell<i32>,
    finding: Cell<Finding>,
    overseer: RefCell<Option<Job>>,
}

impl Audit {
    pub fn new(record: Record, occasion: Occasion, history: History, tasks: i32) -> Self {
        assert!(!record.id.is_none(), "an audit has an identity");
        assert!(!record.keys.is_empty(), "an audit covers some keys");
        assert_eq!(record.phase, Phase::Running, "a new audit is running");
        Self {
            phase: Cell::new(record.phase),
            record,
            occasion,
            generation: history.retries,
            budget: Budget::new(tasks),
            crew: Workforce::default(),
            issued: Cell::new(0),
            completed: Cell::new(0),
            skipped: Cell::new(0),
            examined: RefCell::new(history.examined),
            retries: Cell::new(history.retries),
            finding: Cell::new(Finding::Sound),
            overseer: RefCell::default(),
        }
    }

    pub fn state(&self) -> Record {
        Record {
            phase: self.phase.get(),
            ..self.record.clone()
        }
    }

    pub fn conclude(&self, phase: Phase) -> Record {
        self.phase.set(phase);
        self.state()
    }

    pub fn recounted(&self, event: Event, facts: &[Fact]) -> Event {
        facts.iter().fold(event, |event, fact| match fact {
            Fact::Occasion => event.detail(c"Context", self.occasion),
            Fact::Identity => event.detail(c"AuditID", self.record.id),
            Fact::Keys => event.detail(c"Range", &self.record.keys),
            Fact::Kind => event.detail(c"AuditType", self.record.kind),
            Fact::Generation => {
                event.detail(c"AuditStorageCoreGeneration", i64::from(self.generation))
            }
            Fact::Retries => event.detail(c"RetryCount", i64::from(self.retries())),
            Fact::State => event.detail(c"AuditState", self.state().to_string()),
        })
    }

    pub fn retries(&self) -> i32 {
        self.retries.get()
    }

    pub fn count_retry(&self) {
        self.retries.set(self.retries.get() + 1);
    }

    pub fn finding(&self) -> Finding {
        self.finding.get()
    }

    pub fn note_mismatch(&self) {
        self.finding.set(Finding::Mismatch);
    }

    pub fn note_mishap(&self) {
        self.finding.set(match self.finding.get() {
            Finding::Mismatch => Finding::Mismatch,
            Finding::Sound | Finding::Mishap => Finding::Mishap,
        });
    }

    pub fn unexamined(&self, stretch: &Stretch) -> Option<KeyRange> {
        match stretch.phase {
            Phase::Complete => None,
            Phase::Mismatched => {
                self.note_mismatch();
                None
            }
            Phase::Unexamined => Some(stretch.keys.clone()),
            Phase::Running | Phase::Failed | Phase::Unknown(_) => {
                panic!("a stretch of keys is unexamined, complete or mismatched")
            }
        }
    }

    pub fn oversee(&self, overseer: Job) {
        self.overseer.replace(Some(overseer));
    }

    pub fn cancel(&self) {
        drop(self.overseer.take());
        self.crew.dismiss();
    }

    pub fn history(&self) -> History {
        History {
            retries: self.retries.get(),
            examined: self.examined.borrow().clone(),
        }
    }

    pub fn tallied(&self, event: Event) -> Event {
        event
            .detail(c"DDDoAuditTaskIssue", self.issued.get())
            .detail(c"DDDoAuditTaskComplete", self.completed.get())
            .detail(c"DDDoAuditTaskSkip", self.skipped.get())
    }
}

#[derive(Clone, Debug, Default)]
pub struct History {
    pub retries: i32,
    pub examined: BTreeSet<Id>,
}
