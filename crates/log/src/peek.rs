use std::rc::Rc;

use bytes::Bytes;
use crustacean_core::{
    error::ErrorCode,
    tag::{Locality, Tag},
    version::Version,
};
use crustacean_runtime::{
    event::{Event, Reporter},
    fault::Fault,
    host::Host,
    permits::Permit,
    priority::Priority,
};
use crustacean_storage::{
    excerpt::Extent,
    table::{Limits, Row},
};
use futures::future::{Either, select, try_join_all};

use crate::{
    child::Child,
    edition::{Refusals, RouterReads},
    entry::Entry,
    generation::{Gathered, Generation},
    harvest::Harvest,
    keys::{Keys, Method},
    packet::Packet,
    sessions::{Effort, Handoff, Turn},
    shared::Versioning,
    spilled::Spilled,
    station::Meter,
};

const ROW_BYTES: usize = 24;
const WHOLE_BATCHES: i64 = 1 << 30;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Scope {
    Everything,
    SpilledOnly,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Patience {
    Wait,
    Refuse,
}

pub struct Reply {
    pub begin: Option<Version>,
    pub end: Version,
    pub popped: Option<Version>,
    pub latest: Version,
    pub least_known_committed: Version,
    pub scope: Scope,
    pub messages: Harvest,
}

pub trait Caller {
    fn answer(self: Box<Self>, reply: Reply);
    fn refuse(self: Box<Self>, fault: Fault);
}

pub struct Request {
    pub tag: Tag,
    pub asked: Handoff,
    pub patience: Patience,
    pub turn: Option<Turn>,
}

struct Findings {
    messages: Harvest,
    end: Version,
    scope: Scope,
}

impl Findings {
    fn cut_short(messages: Harvest, last: Version) -> Self {
        Self {
            messages,
            end: last.next(),
            scope: Scope::SpilledOnly,
        }
    }

    fn after(self, mut earlier: Harvest) -> Self {
        earlier.append(self.messages);
        Self {
            messages: earlier,
            ..self
        }
    }
}

#[derive(Clone, Copy)]
struct Waits {
    queued_at: f64,
    blocked_at: f64,
}

struct Selection {
    extents: Vec<Extent>,
    bytes: i64,
    message_bytes: u32,
    scope: Scope,
}

impl Selection {
    fn among(spilled: Vec<Spilled>, begin: Version, limit: u32) -> Self {
        let empty = Self {
            extents: Vec::new(),
            bytes: 0,
            message_bytes: 0,
            scope: Scope::Everything,
        };
        spilled.iter().fold(empty, |selection, spilled| {
            match (selection.message_bytes >= limit, spilled.version >= begin) {
                (true, _) => Self {
                    scope: Scope::SpilledOnly,
                    ..selection
                },
                (false, true) => selection.with(spilled),
                (false, false) => selection,
            }
        })
    }

    fn with(mut self, spilled: &Spilled) -> Self {
        self.extents.push(spilled.extent());
        self.bytes += i64::from(spilled.length);
        self.message_bytes = self.message_bytes.wrapping_add(spilled.message_bytes);
        self
    }
}

pub struct Peek<H: Host> {
    pub generation: Rc<Generation<H>>,
    pub request: Request,
    pub caller: Box<dyn Caller>,
}

enum Opening {
    Recovered(Version),
    Exhausted,
    Open,
}

enum Outcome {
    Popped(Version),
    Found(Findings),
}

impl<H: Host> Peek<H> {
    pub async fn run(mut self) -> Result<(), Fault> {
        let queued_at = self.generation.host.now();
        self.request.tag = self.folded();
        match self.take_turn().await {
            Ok(asked) => {
                self.request.asked = asked;
                self.serve(queued_at).await
            }
            Err(fault)
                if matches!(
                    fault.code,
                    ErrorCode::TIMED_OUT | ErrorCode::OPERATION_OBSOLETE
                ) =>
            {
                self.caller.refuse(fault);
                Ok(())
            }
            Err(fault) => Err(fault),
        }
    }

    fn folded(&self) -> Tag {
        let (tag, count) = (self.request.tag, self.generation.settings.state_tags);
        match (tag.locality, count) {
            (Locality::TRANSACTION_STATE, 1..) => tag.folded(count),
            _ => tag,
        }
    }

    async fn take_turn(&self) -> Result<Handoff, Fault> {
        let (generation, asked) = (&self.generation, self.request.asked);
        match self.request.turn {
            None => Ok(asked),
            Some(turn) => {
                let earlier = generation
                    .sessions
                    .enter(turn, self.request.tag, asked, generation.host.now())?
                    .await?;
                generation
                    .shared
                    .step_aside(Priority::DEFAULT_YIELD)
                    .await?;
                Ok(Handoff {
                    begin: earlier.begin.max(asked.begin),
                    scope: earlier.scope,
                })
            }
        }
    }

    fn opening(&self) -> Opening {
        let generation = &self.generation;
        let behind = generation.version.get() < self.request.asked.begin;
        let recovered = generation
            .shared
            .recovery_version
            .get()
            .filter(|_| behind && generation.stopped.is_settled());
        match (recovered, behind, self.request.patience) {
            (Some(version), _, _) => Opening::Recovered(version),
            (None, true, Patience::Refuse) => Opening::Exhausted,
            (None, _, _) => Opening::Open,
        }
    }

    async fn serve(self, queued_at: f64) -> Result<(), Fault> {
        let blocked_at = self.generation.host.now();
        let waits = Waits {
            queued_at,
            blocked_at,
        };
        match self.opening() {
            Opening::Exhausted => {
                self.exhaust();
                Ok(())
            }
            Opening::Recovered(version) => {
                self.generation.host.report(
                    Event::info(c"TLogPeekMessagesClusterRecoveryVersion")
                        .by(Reporter::Nobody)
                        .detail(c"Version", version.0),
                );
                self.fulfil(Some(version), waits).await
            }
            Opening::Open => {
                self.await_begin().await?;
                self.await_recovery().await?;
                self.fulfil(None, waits).await
            }
        }
    }

    fn exhaust(self) {
        self.caller.refuse(Fault::genuine(ErrorCode::END_OF_STREAM));
        if let Some(turn) = self.request.turn {
            let (generation, asked) = (&self.generation, self.request.asked);
            match generation.shared.edition.refusals {
                Refusals::RenewSession => {
                    generation
                        .sessions
                        .pass_on(turn, asked, generation.host.now());
                }
                Refusals::KeepSessionAge => {
                    generation
                        .sessions
                        .hand_on(turn, asked, generation.host.now());
                }
            }
        }
    }

    async fn await_begin(&self) -> Result<(), Fault> {
        let (generation, begin) = (&self.generation, self.request.asked.begin);
        if generation.version.get() < begin {
            generation.version.at_least(begin).await?;
            let host = &generation.host;
            host.pause(generation.shared.tuning.peek_delay, host.priority())
                .await?;
        }
        Ok(())
    }

    async fn await_recovery(&self) -> Result<(), Fault> {
        let generation = &self.generation;
        let transaction = generation.marks.recovery_transaction.get();
        let early = !generation.stopped.is_settled()
            && !self.request.tag.carries_transaction_state()
            && generation.version.get() < transaction;
        match early {
            true => {
                select(
                    generation.version.at_least(transaction),
                    generation.stopped.promised(),
                )
                .await
                .factor_first()
                .0
            }
            false => Ok(()),
        }
    }

    async fn router_permit(&self) -> Result<Option<Permit<H>>, Fault> {
        let generation = &self.generation;
        let exempt = generation.shared.edition.router_reads == RouterReads::UnlimitedAtSatellites
            && generation.marks.locality.get() == Locality::SATELLITE;
        let limited = !exempt && self.request.tag.locality == Locality::LOG_ROUTER;
        match limited {
            true => {
                let permits = generation.shared.router_reads.clone();
                let permit = permits.take(1, Priority::DEFAULT_YIELD).await?;
                generation.host.pause(0.0, Priority::LOW).await?;
                Ok(Some(permit))
            }
            false => Ok(None),
        }
    }

    async fn fulfil(self, recovered: Option<Version>, waits: Waits) -> Result<(), Fault> {
        let _permit = self.router_permit().await?;
        let generation = self.generation.clone();
        let is_spilled = self.request.asked.begin <= generation.marks.durably_spilled.get();
        if is_spilled && !self.request.tag.carries_transaction_state() {
            generation
                .host
                .pause(0.0, Priority::TLOG_SPILLED_PEEK_REPLY)
                .await?;
        }
        let working_since = generation.host.now();
        let reply = match self.search(waits.blocked_at).await? {
            Outcome::Popped(popped) => self.popped_reply(popped),
            Outcome::Found(findings) => {
                let reply = self.found_reply(findings, recovered);
                self.record(&reply, waits, working_since);
                reply
            }
        };
        self.deliver(reply);
        Ok(())
    }

    fn popped_reply(&self, popped: Version) -> Reply {
        let findings = Findings {
            messages: Harvest::default(),
            end: popped,
            scope: Scope::Everything,
        };
        Reply {
            popped: Some(popped),
            ..self.found_reply(findings, None)
        }
    }

    fn found_reply(&self, findings: Findings, recovered: Option<Version>) -> Reply {
        Reply {
            begin: self.request.turn.map(|_| self.request.asked.begin),
            end: recovered.unwrap_or(findings.end),
            popped: None,
            latest: self.generation.version.get(),
            least_known_committed: self.generation.marks.least_known_committed.get(),
            scope: findings.scope,
            messages: findings.messages,
        }
    }

    fn record(&self, reply: &Reply, waits: Waits, working_since: f64) {
        let now = self.generation.host.now();
        if let Some(turn) = self.request.turn {
            let effort = Effort {
                queued: waits.blocked_at - waits.queued_at,
                blocked: working_since - waits.blocked_at,
                worked: now - working_since,
                bytes: reply.messages.length() as i64,
            };
            self.generation.sessions.record(turn, &effort, now);
        }
    }

    fn deliver(self, reply: Reply) {
        let next = Handoff {
            begin: reply.end,
            scope: reply.scope,
        };
        let now = self.generation.host.now();
        let concluded = self.request.turn.map_or(Ok(()), |turn| {
            self.generation.sessions.conclude(turn, next, now)
        });
        match concluded {
            Ok(()) => self.caller.answer(reply),
            Err(fault) => self.caller.refuse(fault),
        }
    }

    async fn search(&self, blocked_at: f64) -> Result<Outcome, Fault> {
        let mut outcome = self.attempt().await?;
        while self.gained_versions(&outcome, blocked_at).await? {
            outcome = self.attempt().await?;
        }
        Ok(outcome)
    }

    async fn gained_versions(&self, outcome: &Outcome, blocked_at: f64) -> Result<bool, Fault> {
        let (host, version) = (&self.generation.host, &self.generation.version);
        let interval = self.generation.shared.tuning.empty_peek_interval;
        let waited = host.now() - blocked_at;
        let fruitless = matches!(outcome, Outcome::Found(found) if found.messages.is_empty());
        match fruitless && waited <= interval {
            true => {
                let next = version.get().next();
                let elapsed = host.pause(interval - waited, Priority::DEFAULT_DELAY);
                select(version.at_least(next), elapsed)
                    .await
                    .factor_first()
                    .0?;
                Ok(version.get() >= next)
            }
            false => Ok(false),
        }
    }

    async fn attempt(&self) -> Result<Outcome, Fault> {
        let (generation, asked) = (&self.generation, self.request.asked);
        if self.may_block() {
            self.await_messages().await?;
        }
        let popped = generation.popped(self.request.tag);
        match popped > asked.begin {
            true => Ok(Outcome::Popped(popped)),
            false => self.find().await.map(Outcome::Found),
        }
    }

    fn may_block(&self) -> bool {
        let (generation, tag, asked) = (&self.generation, self.request.tag, self.request.asked);
        generation.shared.tuning.versioning == Versioning::Vector
            && generation.popped(tag) <= asked.begin
            && asked.begin > generation.marks.durably_spilled.get()
            && asked.scope == Scope::Everything
            && tag.locality >= Locality(0)
            && self.request.patience == Patience::Wait
            && generation.has_outlived_predecessor(tag)
    }

    async fn await_messages(&self) -> Result<(), Fault> {
        let (generation, tag) = (&self.generation, self.request.tag);
        let (host, station) = (&generation.host, &generation.station);
        let started = host.now();
        station.count(Meter::BlockingPeeks, 1);
        if !generation.holds_since(tag, self.request.asked.begin) {
            let timeout = generation.shared.tuning.blocking_peek_timeout;
            let elapsed = host.pause(timeout, Priority::DEFAULT_DELAY);
            match select(generation.arrivals.next(tag), elapsed).await {
                Either::Left((arrived, _)) => {
                    arrived?;
                    host.pause(0.0, Priority::DEFAULT_DELAY).await?;
                }
                Either::Right((elapsed, _)) => {
                    elapsed?;
                    station.count(Meter::BlockingPeekTimeouts, 1);
                }
            }
        }
        station.measure_blocking(tag, host.now() - started);
        Ok(())
    }

    async fn find(&self) -> Result<Findings, Fault> {
        let generation = &self.generation;
        let spilled = generation.marks.durably_spilled.get();
        let recent = self.recent(spilled);
        match (
            self.request.asked.begin <= spilled,
            generation.method(self.request.tag),
        ) {
            (false, _) => Ok(recent),
            (true, Method::ByValue) => self.read_values(spilled, recent).await,
            (true, Method::ByReference) => self.read_references(spilled, recent).await,
        }
    }

    fn recent(&self, spilled: Version) -> Findings {
        let (generation, asked) = (&self.generation, self.request.asked);
        let gathered = match asked.scope {
            Scope::SpilledOnly => Gathered {
                harvest: Harvest::default(),
                end: spilled.next(),
            },
            Scope::Everything => {
                let end = generation.version.get().next();
                generation.gather(self.request.tag, asked.begin, end)
            }
        };
        Findings {
            messages: gathered.harvest,
            end: gathered.end,
            scope: Scope::Everything,
        }
    }

    async fn scan(
        &self,
        method: Method,
        spilled: Version,
        limits: Limits,
    ) -> Result<Vec<Row>, Fault> {
        let generation = &self.generation;
        let range = generation
            .keys()
            .spilled_between(
                method,
                self.request.tag,
                self.request.asked.begin,
                spilled.next(),
            )
            .map_err(Fault::genuine)?;
        generation.shared.storage.scan(&range, limits).await
    }

    async fn read_values(&self, spilled: Version, recent: Findings) -> Result<Findings, Fault> {
        let limit = self.generation.shared.tuning.reply_bytes as usize;
        let limits = Limits {
            rows: limit,
            bytes: limit as i64,
        };
        let rows = self.scan(Method::ByValue, spilled, limits).await?;
        let size: usize = rows
            .iter()
            .map(|row| ROW_BYTES + row.key.len() + row.value.len())
            .sum();
        let mut messages = Harvest::default();
        let last = rows.into_iter().fold(Version(0), |_, row| {
            let version = Keys::version_of(&row.key);
            messages.add(version, vec![row.value]);
            version
        });
        Ok(match size >= limit {
            true => Findings::cut_short(messages, last),
            false => recent.after(messages),
        })
    }

    async fn read_references(&self, spilled: Version, recent: Findings) -> Result<Findings, Fault> {
        let shared = &self.generation.shared;
        let most = shared.tuning.peeked_batches as usize;
        let limits = Limits {
            rows: most + 1,
            bytes: WHOLE_BATCHES,
        };
        let rows = self.scan(Method::ByReference, spilled, limits).await?;
        let batches: Vec<Vec<Spilled>> = rows
            .iter()
            .take(most)
            .map(|row| Spilled::list(&row.value))
            .collect::<Result<_, _>>()?;
        let selection = Selection::among(
            batches.concat(),
            self.request.asked.begin,
            shared.tuning.reply_bytes as u32,
        );
        let scope = match rows.len() > most {
            true => Scope::SpilledOnly,
            false => selection.scope,
        };
        let memory = shared.peek_memory.clone();
        let reserved = memory
            .take(selection.bytes, Priority::TLOG_SPILLED_PEEK_REPLY)
            .await?;
        let mut messages = Harvest::default();
        let mut last = Version(0);
        for read in self.read_entries(selection.extents).await? {
            let entry = Entry::try_from(read)
                .map_err(|unreadable| unreadable.report(&self.generation.host))?;
            last = entry.version;
            messages.add(entry.version, self.relevant(entry).await?);
        }
        drop(reserved);
        Ok(match scope {
            Scope::SpilledOnly => Findings::cut_short(messages, last),
            Scope::Everything => recent.after(messages),
        })
    }

    async fn read_entries(&self, extents: Vec<Extent>) -> Result<Vec<Bytes>, Fault> {
        let reads: Vec<Child<Bytes>> = extents
            .into_iter()
            .map(|extent| Child::spawn(self.generation.shared.queue.clone().read(extent)))
            .collect();
        try_join_all(reads).await
    }

    async fn relevant(&self, entry: Entry) -> Result<Vec<Bytes>, Fault> {
        let packet = Packet::try_from(entry.messages)?;
        let mut frames = Vec::new();
        for message in packet.messages() {
            if message.tags().any(|tag| self.wants(tag)) {
                frames.push(packet.bytes().slice_ref(message.frame));
            }
            self.generation
                .shared
                .step_aside(Priority::DEFAULT_YIELD)
                .await?;
        }
        Ok(frames)
    }

    fn wants(&self, tag: Tag) -> bool {
        let count = self.generation.settings.router_tags;
        let routed = [self.request.tag, tag]
            .iter()
            .all(|tag| tag.locality == Locality::LOG_ROUTER);
        tag == self.request.tag || (routed && count > 0 && tag.folded(count) == self.request.tag)
    }
}
