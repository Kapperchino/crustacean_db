use crustacean_core::{tag::Tag, version::Version};
use crustacean_runtime::event::Event;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Stretch {
    pub tag: Tag,
    pub begin: Version,
    pub end: Version,
}

impl Stretch {
    pub fn event(&self, kind: &'static std::ffi::CStr) -> Event {
        Event::info(kind)
            .detail(c"Tag", self.tag.to_string())
            .detail(c"Begin", self.begin.0)
            .detail(c"End", self.end.0)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Pace {
    Sequential,
    Parallel,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reading {
    Server(usize),
    Quorum(usize),
    Sets(usize),
    Routers,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Leg {
    pub generation: usize,
    pub sets: Vec<usize>,
    pub best: usize,
    pub reading: Reading,
    pub stretch: Stretch,
    pub pace: Pace,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Gathering {
    Tagged,
    TaggedAcrossUpgrade,
    TransactionState,
    DiscardableTransactionState,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Slot(pub usize);

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Cursor {
    Leg(Leg),
    Nothing(Stretch, Pace),
    Chain {
        links: Vec<Slot>,
        ends: Vec<Version>,
    },
    Gather {
        parts: Vec<Slot>,
        begin: Version,
        end: Version,
        gathering: Gathering,
    },
}

#[derive(Debug)]
pub enum Step {
    Report(Event),
    Open(Cursor),
}

#[derive(Debug, Default)]
pub struct Program {
    steps: Vec<Step>,
    opened: usize,
}

impl Program {
    pub fn report(&mut self, event: Event) {
        self.steps.push(Step::Report(event));
    }

    pub fn open(&mut self, cursor: Cursor) -> Slot {
        let slot = Slot(self.opened);
        self.steps.push(Step::Open(cursor));
        self.opened += 1;
        slot
    }

    pub fn into_steps(self) -> Vec<Step> {
        self.steps
    }
}
