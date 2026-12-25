use std::{cell::RefCell, collections::BTreeMap, rc::Rc};

use crustacean_core::{error::ErrorCode, tag::Tag, version::Version};
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::Host,
    priority::Priority,
    promise::{Promise, Promised},
};

use crate::{identity::LogId, peek::Scope};

const OBSOLETE: Fault = Fault::genuine(ErrorCode::OPERATION_OBSOLETE);
const EXPIRED: Fault = Fault::genuine(ErrorCode::TIMED_OUT);
const EXPIRY_MARGIN: f64 = 1.0e-6;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Handoff {
    pub begin: Version,
    pub scope: Scope,
}

#[derive(Clone, Copy, Debug)]
pub struct Turn {
    pub session: LogId,
    pub number: i32,
}

impl Turn {
    fn following(self) -> i32 {
        self.number + 1
    }
}

#[derive(Clone, Copy, Debug, Default)]
struct Span {
    total: f64,
    longest: f64,
}

impl Span {
    fn add(&mut self, seconds: f64) {
        self.total += seconds;
        self.longest = self.longest.max(seconds);
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Effort {
    pub queued: f64,
    pub blocked: f64,
    pub worked: f64,
    pub bytes: i64,
}

#[derive(Clone, Copy, Debug, Default)]
struct Statistics {
    since: f64,
    peeks: i64,
    bytes: i64,
    duplicates: i64,
    unblocked: i64,
    queued: Span,
    blocked: Span,
    worked: Span,
    idle: Span,
}

impl Statistics {
    fn starting(since: f64) -> Self {
        Self {
            since,
            ..Self::default()
        }
    }

    fn add(&mut self, effort: &Effort) {
        self.peeks += 1;
        self.bytes += effort.bytes;
        self.queued.add(effort.queued);
        self.blocked.add(effort.blocked);
        self.worked.add(effort.worked);
    }
}

struct Session {
    tag: Tag,
    touched: f64,
    handoffs: BTreeMap<i32, Promise<Handoff>>,
    statistics: Statistics,
}

impl Session {
    fn starting(now: f64) -> Self {
        Self {
            tag: Tag::INVALID,
            touched: 0.0,
            handoffs: BTreeMap::new(),
            statistics: Statistics::starting(now),
        }
    }

    fn first(&self) -> Option<i32> {
        self.handoffs.keys().next().copied()
    }

    fn precedes(&self, number: i32) -> bool {
        self.first().is_some_and(|first| number < first)
    }

    fn unsettled(handoffs: BTreeMap<i32, Promise<Handoff>>) -> Vec<Promise<Handoff>> {
        handoffs
            .into_values()
            .filter(|handoff| !handoff.is_settled())
            .collect()
    }

    fn retire(&mut self, oldest: i32) -> Vec<Promise<Handoff>> {
        let kept = self.handoffs.split_off(&oldest);
        Self::unsettled(std::mem::replace(&mut self.handoffs, kept))
    }

    fn summary(&self, now: f64) -> Event {
        let statistics = &self.statistics;
        Event::info(c"PeekMetrics")
            .detail(c"Tag", self.tag.to_string())
            .detail(c"Elapsed", now - statistics.since)
            .detail(c"MeanReplyBytes", statistics.bytes / statistics.peeks)
            .detail(c"TotalPeeks", statistics.peeks)
            .detail(c"UnblockedPeeks", statistics.unblocked)
            .detail(c"DuplicatePeeks", statistics.duplicates)
            .detail(c"Sequence", i64::from(self.first().unwrap_or(-1)))
            .detail(c"IdleSeconds", statistics.idle.total)
            .detail(c"IdleMax", statistics.idle.longest)
            .detail(c"QueueSeconds", statistics.queued.total)
            .detail(c"QueueMax", statistics.queued.longest)
            .detail(c"BlockSeconds", statistics.blocked.total)
            .detail(c"BlockMax", statistics.blocked.longest)
            .detail(c"WorkSeconds", statistics.worked.total)
            .detail(c"WorkMax", statistics.worked.longest)
    }

    fn handoff(&mut self, number: i32) -> Promise<Handoff> {
        self.handoffs.entry(number).or_default().clone()
    }
}

#[derive(Clone, Copy, Debug)]
pub struct SessionRules {
    pub window: i32,
    pub expiry: f64,
    pub logged: usize,
    pub logging_delay: f64,
}

pub struct Sessions {
    rules: SessionRules,
    sessions: RefCell<BTreeMap<LogId, Session>>,
}

impl Sessions {
    pub fn new(rules: SessionRules) -> Self {
        Self {
            rules,
            sessions: RefCell::default(),
        }
    }

    fn with<T>(&self, id: LogId, now: f64, act: impl FnOnce(&mut Session) -> T) -> T {
        let mut sessions = self.sessions.borrow_mut();
        act(sessions.entry(id).or_insert_with(|| Session::starting(now)))
    }

    pub fn enter(
        &self,
        turn: Turn,
        tag: Tag,
        asked: Handoff,
        now: f64,
    ) -> Result<Promised<Handoff>, Fault> {
        let known = self.sessions.borrow().contains_key(&turn.session);
        (known || turn.number < self.rules.window)
            .then_some(())
            .ok_or(OBSOLETE)?;
        let retired = self.with(turn.session, now, |session| {
            if turn.number == 0 && !session.handoffs.contains_key(&0) {
                session.tag = tag;
                session.handoff(0).settle(Ok(asked));
            }
            session.retire(turn.number - self.rules.window + 1)
        });
        retired
            .iter()
            .for_each(|handoff| handoff.settle(Err(OBSOLETE)));
        self.with(turn.session, now, |session| {
            (!session.precedes(turn.number))
                .then_some(())
                .ok_or(OBSOLETE)?;
            let handoff = session.handoff(turn.number);
            if handoff.is_settled() {
                session.statistics.unblocked += 1;
                session.statistics.idle.add(now - session.touched);
            }
            session.touched = now;
            Ok(handoff.promised())
        })
    }

    pub fn pass_on(&self, turn: Turn, next: Handoff, now: f64) {
        self.next_handoff(turn, now).settle(Ok(next));
    }

    pub fn hand_on(&self, turn: Turn, next: Handoff, now: f64) {
        self.with(turn.session, now, |session| {
            session.handoff(turn.following())
        })
        .settle(Ok(next));
    }

    pub fn conclude(&self, turn: Turn, next: Handoff, now: f64) -> Result<(), Fault> {
        let handoff = self.next_handoff(turn, now);
        match handoff.promised().outcome() {
            None => {
                handoff.settle(Ok(next));
                Ok(())
            }
            Some(earlier) => (earlier?.begin == next.begin).then_some(()).ok_or(OBSOLETE),
        }
    }

    pub fn record(&self, turn: Turn, effort: &Effort, now: f64) {
        let repeated = self.next_handoff(turn, now).is_settled();
        self.with(turn.session, now, |session| {
            session.statistics.add(effort);
            session.statistics.duplicates += i64::from(repeated);
        });
    }

    fn next_handoff(&self, turn: Turn, now: f64) -> Promise<Handoff> {
        self.with(turn.session, now, |session| {
            session.touched = now;
            session.handoff(turn.following())
        })
    }

    pub fn expire(&self, now: f64) -> f64 {
        let remaining = |session: &Session| session.touched + self.rules.expiry - now;
        let expired: Vec<Session> = self
            .sessions
            .borrow_mut()
            .extract_if(.., |_, session| remaining(session) < EXPIRY_MARGIN)
            .map(|(_, session)| session)
            .collect();
        expired
            .into_iter()
            .flat_map(|session| Session::unsettled(session.handoffs))
            .for_each(|handoff| handoff.settle(Err(EXPIRED)));
        self.sessions
            .borrow()
            .values()
            .map(remaining)
            .fold(self.rules.expiry, f64::min)
    }

    pub fn abandon(&self, reason: ErrorCode) {
        let sessions = self.sessions.take();
        sessions
            .into_values()
            .flat_map(|session| Session::unsettled(session.handoffs))
            .for_each(|handoff| handoff.settle(Err(Fault::genuine(reason))));
    }

    pub async fn keep_expiring<H: Host>(self: Rc<Self>, host: H) -> Result<(), Fault> {
        loop {
            let remaining = self.expire(host.now());
            host.pause(remaining, Priority::DEFAULT_DELAY).await?;
        }
    }

    pub async fn keep_logging<H: Host>(self: Rc<Self>, host: H) -> Result<(), Fault> {
        loop {
            let summaries = self.summaries(host.now());
            let delay = self.logging_delay(summaries.len());
            summaries
                .into_iter()
                .for_each(|summary| host.report(summary));
            host.pause(delay, Priority::DEFAULT_DELAY).await?;
        }
    }

    fn logging_delay(&self, logged: usize) -> f64 {
        self.rules.logging_delay * logged.max(1) as f64
    }

    pub fn summaries(&self, now: f64) -> Vec<Event> {
        let mut sessions = self.sessions.borrow_mut();
        let mut counts: Vec<i64> = sessions
            .values()
            .map(|session| session.statistics.peeks)
            .collect();
        let threshold = match counts.len().checked_sub(self.rules.logged) {
            None | Some(0) => 1,
            Some(pivot) => (*counts.select_nth_unstable(pivot).1).max(1),
        };
        sessions
            .values_mut()
            .filter(|session| session.statistics.peeks >= threshold)
            .map(|session| {
                let summary = session.summary(now);
                session.statistics = Statistics::starting(now);
                summary
            })
            .collect()
    }
}
