use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, BTreeSet},
    rc::Rc,
};

use bytes::Bytes;
use crustacean_core::{
    error::ErrorCode,
    tag::{Locality, Tag},
    version::Version,
};
use crustacean_runtime::{
    event::{Event, Reporter, Severity},
    fault::Fault,
    host::Host,
    notified::Notified,
    priority::Priority,
    promise::Promise,
};
use crustacean_storage::excerpt::Extent;

use crate::{
    arrivals::Arrivals,
    edition::Stops,
    entry::Entry,
    harvest::Harvest,
    identity::LogId,
    interruption::Interruptions,
    keys::{Keys, Method},
    messages::{Messages, Portion, Sizes},
    packet::Packet,
    recovery::Recovery,
    sessions::Sessions,
    shared::{Balance, Shared},
    station::{Meter, Milestone, Station},
    tag_log::{Origin, Persistence, PopRecord, Predecessor, TagLog},
};

const SUCCEEDED: Fault = Fault::genuine(ErrorCode::END_OF_STREAM);
const CONGESTION_PAUSE: f64 = 0.005;
const CONGESTION_REPORT_INTERVAL: f64 = 1.0;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum SpillType {
    Value = 1,
    Reference = 2,
}

impl TryFrom<u32> for SpillType {
    type Error = Fault;

    fn try_from(persisted: u32) -> Result<Self, Fault> {
        match persisted {
            1 => Ok(Self::Value),
            2 => Ok(Self::Reference),
            _ => Err(Fault::violated("a persisted spill type is known")),
        }
    }
}

#[derive(Clone, Debug)]
pub struct Settings {
    pub id: LogId,
    pub router_tags: i32,
    pub state_tags: i32,
    pub tags: BTreeSet<Tag>,
    pub spill_type: SpillType,
    pub protocol: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Readiness {
    Initializing,
    Initialized,
}

#[derive(Debug)]
#[repr(C)]
pub struct Marks {
    pub queue_committing: Cell<Version>,
    pub known_committed: Cell<Version>,
    pub durable_known_committed: Cell<Version>,
    pub least_known_committed: Cell<Version>,
    pub queue_popped: Cell<Version>,
    pub least_popped: Cell<Version>,
    pub spilled: Cell<Version>,
    pub durably_spilled: Cell<Version>,
    pub unrecovered_before: Cell<Version>,
    pub recovered_at: Cell<Version>,
    pub recovery_transaction: Cell<Version>,
    pub recovery_count: Cell<u64>,
    pub locality: Cell<Locality>,
    pub readiness: Cell<Readiness>,
}

impl Default for Marks {
    fn default() -> Self {
        let nothing = || Cell::new(Version(0));
        let first = || Cell::new(Version(1));
        Self {
            queue_committing: nothing(),
            known_committed: nothing(),
            durable_known_committed: nothing(),
            least_known_committed: nothing(),
            queue_popped: nothing(),
            least_popped: nothing(),
            spilled: nothing(),
            durably_spilled: nothing(),
            unrecovered_before: first(),
            recovered_at: first(),
            recovery_transaction: first(),
            recovery_count: Cell::new(0),
            locality: Cell::new(Locality::INVALID),
            readiness: Cell::new(Readiness::Initializing),
        }
    }
}

pub struct Inheritance {
    pub start: Version,
    pub recover_at: Version,
    pub tags: Vec<Tag>,
    pub older_generations: Vec<Version>,
}

pub struct Gathered {
    pub harvest: Harvest,
    pub end: Version,
}

struct Admission {
    locality: Locality,
    router_tags: i32,
    state_tags: i32,
}

impl Admission {
    fn place(&self, tag: Tag) -> Option<Tag> {
        let accepted = match self.locality {
            Locality::SATELLITE => {
                tag.carries_transaction_state() || tag.locality == Locality::LOG_ROUTER
            }
            Locality::SPECIAL => true,
            local => tag.locality == local || tag.locality < Locality(0),
        };
        accepted.then(|| self.fold(tag)).flatten()
    }

    fn fold(&self, tag: Tag) -> Option<Tag> {
        match (tag.locality, self.router_tags, self.state_tags) {
            (Locality::LOG_ROUTER, 0, _) => None,
            (Locality::LOG_ROUTER, count, _) => Some(tag.folded(count)),
            (Locality::TRANSACTION_STATE, _, count @ 1..) => Some(tag.folded(count)),
            (Locality::TRANSACTION_STATE, _, _) => Some(Tag::TRANSACTION_STATE),
            _ => Some(tag),
        }
    }
}

pub struct Generation<H: Host> {
    pub station: Box<dyn Station>,
    pub shared: Rc<Shared<H>>,
    pub host: H,
    pub settings: Settings,
    pub marks: Marks,
    pub least_popped_tag: Cell<Tag>,
    pub bytes: Balance,
    pub version: Rc<Notified<Version>>,
    pub queue_committed: Rc<Notified<Version>>,
    pub stopped: Promise<()>,
    pub committing: Promise<()>,
    pub interruptions: Rc<Interruptions>,
    pub recovery: Recovery,
    pub messages: Messages,
    pub arrivals: Arrivals,
    pub sessions: Rc<Sessions>,
    pub postponed_pops: RefCell<BTreeMap<Tag, Version>>,
    entries: RefCell<BTreeMap<Version, Extent>>,
}

impl<H: Host> Drop for Generation<H> {
    fn drop(&mut self) {
        self.station.end();
        if !self.shared.terminated.get() {
            self.erase();
        }
        self.sessions.abandon(self.shared.edition.abandonment);
    }
}

impl<H: Host> Generation<H> {
    pub fn new(
        host: H,
        shared: Rc<Shared<H>>,
        station: Box<dyn Station>,
        settings: Settings,
    ) -> Self {
        Self {
            station,
            host,
            settings,
            marks: Marks::default(),
            least_popped_tag: Cell::new(Tag::INVALID),
            bytes: Balance::default(),
            version: Rc::new(Notified::new(Version(0))),
            queue_committed: Rc::new(Notified::new(Version(0))),
            stopped: Promise::default(),
            committing: Promise::default(),
            interruptions: Rc::default(),
            recovery: Recovery::default(),
            messages: Messages::new(shared.tuning.block_rules()),
            arrivals: Arrivals::default(),
            sessions: Rc::new(Sessions::new(shared.tuning.session_rules())),
            postponed_pops: RefCell::default(),
            entries: RefCell::default(),
            shared,
        }
    }

    pub fn keys(&self) -> Keys {
        Keys(self.settings.id)
    }

    pub fn reach(&self, milestone: Milestone, version: Version) {
        self.station.reach(milestone, version);
        match milestone {
            Milestone::Spilled => self.marks.spilled.set(version),
            Milestone::DurablySpilled => self.marks.durably_spilled.set(version),
            Milestone::Version => self.version.set(version),
            Milestone::QueueCommitted => self.queue_committed.set(version),
        }
    }

    pub async fn await_progress(self: Rc<Self>, known: Version) -> Result<Version, Fault> {
        let mut oldest = self.recovery.oldest_needed();
        while oldest.is_none_or(|oldest| oldest <= known) {
            self.recovery.progressed.next().await?;
            oldest = self.recovery.oldest_needed();
        }
        oldest.ok_or_else(|| Fault::violated("the wait ends at a needed version"))
    }

    pub fn stop(&self) {
        if !self.stopped.is_settled() {
            if self.shared.edition.stops == Stops::Reported {
                self.shared.host.report(
                    Event::new(Severity::Debug, c"StoppingTLog").detail(c"LogId", self.settings.id),
                );
            }
            self.stopped.settle(Ok(()));
        }
    }

    fn erase(&self) {
        let (shared, bytes) = (&self.shared, &self.bytes);
        shared.bytes.settle(bytes.outstanding());
        self.host.report(
            Event::info(c"TLogBytesWhenRemoved")
                .detail(c"SharedBytesInput", shared.bytes.input.get())
                .detail(c"SharedBytesDurable", shared.bytes.durable.get())
                .detail(c"LocalBytesInput", bytes.input.get())
                .detail(c"LocalBytesDurable", bytes.durable.get()),
        );
        assert!(!shared.bytes.is_overdrawn());
        self.keys()
            .everything(shared.edition.records)
            .for_each(|range| shared.storage.clear(&range));
    }

    pub fn inherit(&self, inheritance: Inheritance) {
        let Inheritance {
            start,
            recover_at,
            tags,
            older_generations,
        } = inheritance;
        let (marks, last) = (&self.marks, start.previous());
        marks.unrecovered_before.set(start);
        marks.recovered_at.set(recover_at);
        marks.known_committed.set(last);
        [
            Milestone::Spilled,
            Milestone::DurablySpilled,
            Milestone::QueueCommitted,
            Milestone::Version,
        ]
        .into_iter()
        .for_each(|milestone| self.reach(milestone, last));
        self.recovery.expect(&tags, &older_generations);
    }

    pub fn catch_up(&self, to: Version) {
        if self.version.get() < to && !self.stopped.is_settled() {
            self.enqueue(to, Bytes::new());
            self.reach(Milestone::Version, to);
        }
    }

    pub fn depart(&self) {
        self.shared.host.report(
            Event::info(c"TLogRemoved")
                .detail(c"LogId", self.settings.id)
                .detail(c"Input", self.bytes.input.get())
                .detail(c"Durable", self.bytes.durable.get()),
        );
        self.retire();
    }

    pub fn retire(&self) {
        self.stop();
        self.release_arrivals();
        if !self.recovery.complete.is_settled() {
            self.recovery.complete.settle(Err(SUCCEEDED));
        }
    }

    pub async fn lock(self: Rc<Self>) -> Result<Version, Fault> {
        let last = self.version.get();
        self.host
            .report(self.describe_lock(Event::info(c"TLogStop"), last));
        self.retire();
        self.queue_committed.at_least(last).await?;
        assert_eq!(self.version.get(), last, "a stopped log takes no versions");
        let stopped = Event::info(c"TLogStop2").detail(c"LogId", self.settings.id);
        self.shared.host.report(
            self.describe_lock(stopped, last)
                .detail(c"KnownCommitted", self.marks.known_committed.get().0),
        );
        Ok(last)
    }

    fn describe_lock(&self, event: Event, last: Version) -> Event {
        event
            .detail(c"Ver", last.0)
            .detail(c"IsStopped", i64::from(self.stopped.is_settled()))
            .detail(c"QueueCommitted", self.queue_committed.get().0)
    }

    pub async fn await_room(&self) -> Result<(), Fault> {
        let (host, shared) = (&self.host, &self.shared);
        let mut reported = 0.0;
        while shared.bytes.outstanding() >= shared.tuning.hard_limit && !self.stopped.is_settled() {
            if host.now() - reported >= CONGESTION_REPORT_INTERVAL {
                self.report_congestion();
                reported = host.now();
            }
            host.pause_about(CONGESTION_PAUSE, Priority::TLOG_COMMIT)
                .await?;
        }
        Ok(())
    }

    fn report_congestion(&self) {
        self.host.report(
            Event::new(Severity::Warning, c"TLogUpdateLag")
                .detail(c"Version", self.version.get().0)
                .detail(c"PersistentDataVersion", self.marks.spilled.get().0)
                .detail(
                    c"PersistentDataDurableVersion",
                    self.marks.durably_spilled.get().0,
                ),
        );
    }

    pub fn method(&self, tag: Tag) -> Method {
        match (self.settings.spill_type, tag.carries_transaction_state()) {
            (SpillType::Value, _) | (SpillType::Reference, true) => Method::ByValue,
            (SpillType::Reference, false) => Method::ByReference,
        }
    }

    pub fn create(&self, tag: Tag, origin: Origin) -> Rc<TagLog> {
        let recovered = self.marks.recovered_at.get();
        let newcomer = !tag.carries_transaction_state()
            && tag.locality != Locality::LOG_ROUTER
            && !self.settings.tags.is_empty()
            && !self.settings.tags.contains(&tag);
        let popped = match newcomer {
            true => origin.popped.max(recovered.next()),
            false => origin.popped,
        };
        self.messages
            .insert(TagLog::new(tag, Origin { popped, ..origin }))
    }

    pub fn start_tags(&self) {
        self.settings.tags.iter().for_each(|tag| {
            assert!(self.messages.tag(*tag).is_none(), "tags start only once");
            let log = self.create(*tag, Origin::succeeding());
            self.persist_pop(&log);
        });
    }

    pub fn restore_tag(&self, tag: Tag, popped: Version) -> Result<(), Fault> {
        match self.messages.tag(tag) {
            Some(_) => Err(Fault::violated("a tag is restored only once")),
            None => {
                self.create(tag, Origin::restored(popped))
                    .recorded_pop
                    .set(popped);
                Ok(())
            }
        }
    }

    pub fn popped(&self, tag: Tag) -> Version {
        match self.messages.tag(tag) {
            Some(log) => log.popped.get(),
            None if tag.carries_transaction_state() => Version(0),
            None => self
                .marks
                .recovered_at
                .get()
                .next()
                .max(self.marks.recovery_transaction.get()),
        }
    }

    pub fn record(&self, version: Version, packet: &Packet) {
        if !packet.bytes().is_empty() {
            self.receive(version, packet);
        }
    }

    fn receive(&self, version: Version, packet: &Packet) {
        let admission = Admission {
            locality: self.marks.locality.get(),
            router_tags: self.settings.router_tags,
            state_tags: self.settings.state_tags,
        };
        let held = self.messages.hold(version, packet);
        let mut sizes = Sizes::default();
        let mut entries = 0;
        packet.messages().for_each(|message| {
            message
                .tags()
                .filter_map(|tag| admission.place(tag))
                .map(|tag| {
                    self.messages
                        .tag(tag)
                        .unwrap_or_else(|| self.create(tag, Origin::fresh(Version(0))))
                })
                .filter(|log| version >= log.popped.get())
                .for_each(|log| {
                    log.push(version, &message);
                    sizes.grow(log.tag, self.measured(message.payload_length()));
                    self.arrivals.announce(log.tag);
                    entries += 1;
                });
        });
        let overhead = entries * self.shared.tuning.entry_bytes;
        self.messages.set_sizes(version, sizes);
        self.bytes.receive(held + overhead);
        self.station.count(Meter::BytesInput, held + overhead);
        self.shared.bytes.receive(held + overhead);
        self.shared.overhead.receive(overhead);
    }

    fn measured(&self, payload: usize) -> i64 {
        let size = payload as i64;
        if size > self.shared.tuning.largest_message {
            self.host.report(
                Event::new(Severity::Alarm, c"LargeMessage")
                    .by(Reporter::Nobody)
                    .detail(c"Size", size),
            );
        }
        size
    }

    pub fn gather(&self, tag: Tag, begin: Version, end: Version) -> Gathered {
        let limit = self.shared.tuning.reply_bytes as usize;
        let mut harvest = Harvest::default();
        let mut covered = begin.previous().max(self.marks.durably_spilled.get());
        let log = self.messages.tag(tag);
        let after = |version| log.as_ref().and_then(|log| log.group_after(version));
        let mut next = after(covered);
        while let Some(group) = next.take_if(|_| harvest.length() < limit) {
            let frames = log
                .as_ref()
                .map(|log| self.messages.frames(log, &group))
                .unwrap_or_default();
            harvest.add(group.version, frames);
            covered = group.version;
            next = after(covered);
        }
        let meter = match harvest.is_empty() {
            true => Meter::EmptyPeeks,
            false => Meter::NonEmptyPeeks,
        };
        self.station.count(meter, 1);
        Gathered {
            harvest,
            end: match next {
                Some(_) => covered.next(),
                None => end,
            },
        }
    }

    pub fn enqueue(&self, version: Version, messages: Bytes) {
        let bytes = messages.len() as i64;
        let entry = Entry {
            version,
            messages,
            known_committed: self.marks.known_committed.get(),
            id: self.settings.id,
        };
        self.note_entry(version, entry.append_to(self.shared.queue.as_ref()));
        self.shared.backlog.grow(bytes);
    }

    pub fn committing_up_to(&self) -> Version {
        self.marks
            .queue_committing
            .get()
            .max(self.queue_committed.get())
    }

    pub fn note_entry(&self, version: Version, place: Extent) {
        self.entries.borrow_mut().insert(version, place);
    }

    pub fn entry(&self, version: Version) -> Option<Extent> {
        self.entries.borrow().get(&version).copied()
    }

    pub fn entry_since(&self, version: Version) -> Option<(Version, Extent)> {
        self.entries
            .borrow()
            .range(version..)
            .next()
            .map(|(version, place)| (*version, *place))
    }

    pub fn last_entry_before(&self, version: Version) -> Option<Extent> {
        let entries = self.entries.borrow();
        let last = entries.range(..version).next_back();
        last.map(|(_, place)| *place)
    }

    pub fn forget_entries_before(&self, version: Version) {
        let mut entries = self.entries.borrow_mut();
        let last = entries.range(..version).next_back().map(|(last, _)| *last);
        if let Some(last) = last {
            *entries = entries.split_off(&last);
        }
    }

    pub fn settle(&self, bytes: i64) {
        self.bytes.settle(bytes);
        self.station.count(Meter::BytesDurable, bytes);
        self.shared.bytes.settle(bytes);
    }

    pub async fn erase_before(
        &self,
        log: &TagLog,
        before: Version,
        priority: Priority,
    ) -> Result<(), Fault> {
        while let Some(erased) = log.erase_oldest(before) {
            self.messages.shrink(log.tag, &erased);
            let bytes = erased.count as i64 * self.shared.tuning.entry_bytes;
            self.settle(bytes);
            self.shared.overhead.settle(bytes);
            self.shared.step_aside(priority).await?;
        }
        Ok(())
    }

    pub fn holds_since(&self, tag: Tag, version: Version) -> bool {
        self.messages
            .tag(tag)
            .is_some_and(|log| log.group_after(version.previous()).is_some())
    }

    pub fn has_outlived_predecessor(&self, tag: Tag) -> bool {
        self.messages
            .tag(tag)
            .is_some_and(|log| log.predecessor.get() == Predecessor::Released)
    }

    pub fn release_arrivals(&self) {
        self.arrivals.release().into_iter().for_each(|tag| {
            self.shared.host.report(
                Event::info(c"UnblockWaitingPeeks")
                    .detail(c"LogId", self.settings.id)
                    .detail(c"Tag", tag.to_string()),
            );
        });
    }

    pub fn persist_pop(&self, log: &TagLog) {
        if log.pop_record.replace(PopRecord::Current) == PopRecord::Stale {
            let popped = log.popped.get();
            self.shared
                .storage
                .set(&self.keys().popped(log.tag), &popped.0.to_le_bytes());
            log.recorded_pop.set(popped);
            self.clear_spilled(log);
        }
    }

    fn clear_spilled(&self, log: &TagLog) {
        let popped = log.popped.get();
        if log.persistence.get() == Persistence::Possible {
            let method = self.method(log.tag);
            let erased = self.keys().spilled_before(method, log.tag, popped);
            self.shared.storage.clear(&erased);
            if popped > self.marks.spilled.get() {
                log.persistence.set(Persistence::Nothing);
            }
        }
    }

    pub fn finish_recovery(&self) {
        let recovered = self.marks.recovered_at.get();
        let durable = self.marks.durable_known_committed.get();
        let finished = self.recovery.remaining() == 0
            && durable >= recovered
            && !self.recovery.complete.is_settled();
        if finished {
            self.host.report(
                Event::info(c"TLogRecoveryComplete")
                    .detail(c"Tags", self.recovery.remaining())
                    .detail(c"DurableKCVer", durable.0)
                    .detail(c"RecoveredAt", recovered.0),
            );
            self.recovery.complete.settle(Ok(()));
        }
    }

    pub fn whole_portion(&self, limit: i64) -> Portion {
        let latest = self.version.get();
        let start = Portion {
            until: latest,
            bytes: 0,
        };
        self.messages
            .oldest_portion(start, latest, |bytes, _| bytes < limit)
    }

    pub fn excess_portion(&self, limit: i64, volatile: i64) -> Portion {
        let latest = self.version.get();
        let held = self.bytes.input.get() - self.bytes.durable.get();
        match self.messages.has_sizes() {
            false => Portion {
                until: latest,
                bytes: 0,
            },
            true => {
                let start = Portion {
                    until: Version(0),
                    bytes: 0,
                };
                self.messages.oldest_portion(start, latest, |bytes, sizes| {
                    bytes < limit && (held - bytes >= volatile || sizes.data == 0)
                })
            }
        }
    }
}
