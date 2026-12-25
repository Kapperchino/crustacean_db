use crate::request::{Causality, Ticket, Urgency};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Tally {
    pub immediate: i64,
    pub normal: i64,
    pub batch: i64,
}

impl Tally {
    pub fn with(self, urgency: Urgency, amount: i64) -> Self {
        match urgency {
            Urgency::Immediate => Self {
                immediate: self.immediate + amount,
                ..self
            },
            Urgency::Normal => Self {
                normal: self.normal + amount,
                ..self
            },
            Urgency::Batch => Self {
                batch: self.batch + amount,
                ..self
            },
        }
    }

    pub fn plus(self, other: Self) -> Self {
        Self {
            immediate: self.immediate + other.immediate,
            normal: self.normal + other.normal,
            batch: self.batch + other.batch,
        }
    }

    pub fn total(&self) -> i64 {
        self.immediate + self.normal + self.batch
    }
}

pub struct Tickets<R>(Vec<Ticket<R>>);

impl<R> Tickets<R> {
    pub fn as_slice(&self) -> &[Ticket<R>] {
        &self.0
    }

    pub fn redeem(mut self) -> Vec<Ticket<R>> {
        std::mem::take(&mut self.0)
    }
}

impl<R> Drop for Tickets<R> {
    fn drop(&mut self) {
        while let Some(abandoned) = self.0.pop() {
            drop(abandoned);
        }
    }
}

pub struct Group<R> {
    pub causality: Causality,
    pub tickets: Tickets<R>,
    pub tally: Tally,
}

impl<R> Group<R> {
    fn new(causality: Causality) -> Self {
        Self {
            causality,
            tickets: Tickets(Vec::new()),
            tally: Tally::default(),
        }
    }

    fn take(&mut self, ticket: Ticket<R>) {
        let facts = ticket.facts;
        self.tally = self.tally.with(facts.urgency, facts.transactions);
        self.tickets.0.push(ticket);
    }
}

pub struct Start<R> {
    strict: Group<R>,
    risky: Group<R>,
}

impl<R> Default for Start<R> {
    fn default() -> Self {
        Self {
            strict: Group::new(Causality::Strict),
            risky: Group::new(Causality::Risky),
        }
    }
}

impl<R> Start<R> {
    pub fn take(&mut self, ticket: Ticket<R>) {
        match ticket.facts.causality {
            Causality::Strict => self.strict.take(ticket),
            Causality::Risky => self.risky.take(ticket),
        }
    }

    pub fn requests(&self) -> usize {
        self.strict.tickets.0.len() + self.risky.tickets.0.len()
    }

    pub fn tally(&self) -> Tally {
        self.strict.tally.plus(self.risky.tally)
    }

    pub fn groups(self) -> impl Iterator<Item = Group<R>> {
        [self.strict, self.risky]
            .into_iter()
            .filter(|group| !group.tickets.0.is_empty())
    }
}
