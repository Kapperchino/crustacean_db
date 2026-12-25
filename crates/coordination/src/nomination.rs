use std::collections::BTreeMap;

use crate::{identity::Identity, leader::Leader};

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Tempo {
    pub shortest_wait: f64,
    pub longest_wait: f64,
    pub growth: f64,
    pub polling: f64,
}

const STEADY_ROUNDS: u32 = 5;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Heartbeat {
    FromNominee,
    FromOther,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Tidings {
    Unchanged,
    Changed,
}

#[derive(Clone, Debug)]
pub struct Round {
    pub previous: Option<Leader>,
    pub tidings: Tidings,
    pub wait: f64,
}

#[derive(Default)]
struct Field(BTreeMap<Identity, Leader>);

impl Field {
    fn enter(&mut self, leader: Leader, previous: Identity) {
        self.0.remove(&previous);
        self.0.entry(leader.change).or_insert(leader);
    }

    fn best(&self) -> Option<&Leader> {
        self.0.values().next()
    }
}

pub struct Nomination {
    tempo: Tempo,
    candidates: Field,
    leaders: Field,
    nominee: Option<Leader>,
    wait: f64,
    led_rounds: u32,
}

impl Nomination {
    pub fn new(tempo: Tempo) -> Self {
        Self {
            tempo,
            candidates: Field::default(),
            leaders: Field::default(),
            nominee: None,
            wait: tempo.shortest_wait,
            led_rounds: 0,
        }
    }

    pub fn nominee(&self) -> Option<&Leader> {
        self.nominee.as_ref()
    }

    pub fn nominee_unknown_to(&self, known: Identity) -> Option<&Leader> {
        self.nominee().filter(|nominee| nominee.change != known)
    }

    pub fn is_idle(&self) -> bool {
        self.candidates.best().is_none() && self.leaders.best().is_none() && self.nominee.is_none()
    }

    pub fn stand(&mut self, candidate: Leader, previous: Identity) {
        self.candidates.enter(candidate, previous);
    }

    pub fn hear(&mut self, leader: Leader, previous: Identity) -> Heartbeat {
        let heartbeat = match &self.nominee {
            Some(nominee) if nominee.is_same_person(&leader) => Heartbeat::FromNominee,
            Some(_) | None => Heartbeat::FromOther,
        };
        self.leaders.enter(leader, previous);
        heartbeat
    }

    pub fn conclude(&mut self) -> Round {
        let next = self.favourite().cloned();
        let tidings = match (&self.nominee, &next) {
            (Some(before), Some(after)) if !after.is_news_after(before) => Tidings::Unchanged,
            _ => Tidings::Changed,
        };
        let wait = match self.leaders.best() {
            Some(_) => self.led(),
            None => self.leaderless(),
        };
        self.leaders = Field::default();
        self.candidates = Field::default();
        Round {
            previous: std::mem::replace(&mut self.nominee, next),
            tidings,
            wait,
        }
    }

    fn favourite(&self) -> Option<&Leader> {
        match (self.candidates.best(), self.leaders.best()) {
            (Some(candidate), None) => Some(candidate),
            (Some(candidate), Some(leader)) if leader.yields_to(candidate) => Some(candidate),
            (_, leader) => leader,
        }
    }

    fn led(&mut self) -> f64 {
        if self.led_rounds > STEADY_ROUNDS {
            self.wait = self.tempo.shortest_wait;
        }
        self.led_rounds += 1;
        self.tempo.polling
    }

    fn leaderless(&mut self) -> f64 {
        let wait = self.wait;
        self.wait = (wait * self.tempo.growth).min(self.tempo.longest_wait);
        self.led_rounds = 0;
        wait
    }
}
