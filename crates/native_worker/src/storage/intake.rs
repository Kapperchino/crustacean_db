use std::{
    cell::{Cell, RefCell},
    collections::BTreeSet,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_core::{
    atomic::VALUE_SIZE_LIMIT, key::KeyRange, mutation::Mutation, tag::Locality, version::Version,
};
use crustacean_log_cursor::{cursor::Shared, position::LogVersion};
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Operation},
    last_first::gathered,
    permits::Permit,
    priority::Priority,
};
use crustacean_storage::table::{Limits as PageLimits, Order};
use crustacean_storage_server::{
    core::Pull,
    delivery::Origin,
    foresight::{ClearPolicy, Foresight, Gaze, Seer, Wishes, foresee},
    intake::{
        Brake, Contents as Content, Horizon, Intake, Limits, Portion, Queue, Reach, Registration,
        Step, Trouble,
    },
    updater::Updater,
};
use futures::{FutureExt, future::ready};

use crate::log::keeper::Sheet;

use super::{
    injection::{Injected, Injection},
    keeper::Amendment,
    ledger::{Count, Latency},
    letters::{Audience, Contents, Letter},
    server::{Pace, Server, Skip, Traffic},
    state::every_key,
};

const EVERY_KEY_END: &[u8] = b"\xff\xff";
const KEPT_VERSIONS: i64 = 5_000_000;
const REGISTRATION_LAG: i64 = 2 * KEPT_VERSIONS;
const NOTHING: Version = Version(-1);
const PORTION: Portion = Portion {
    bytes: 1_000_000,
    pause: 0.0001,
};
const FIRST_ROW: PageLimits = PageLimits {
    rows: 1,
    bytes: 1 << 30,
};

struct Dated {
    version: Version,
    contents: Contents,
}

struct Pile {
    letters: Vec<Dated>,
    next: usize,
    end: LogVersion,
}

pub struct Batch<H: Host> {
    server: Rc<Server<H>>,
    limits: Limits,
    received: Rc<Cell<Pull>>,
    cursor: RefCell<Option<Shared<Sheet>>>,
    held: RefCell<Rc<RefCell<Option<Permit<H>>>>>,
    pile: RefCell<Pile>,
    foresight: Rc<RefCell<Foresight>>,
    updater: RefCell<Updater>,
    expected: RefCell<Vec<Mutation>>,
    injection: Injection,
    changed_feeds: RefCell<BTreeSet<Bytes>>,
}

fn blank() -> Wishes {
    Wishes::new(ClearPolicy::Widening, VALUE_SIZE_LIMIT)
}

impl<H: Host> Batch<H> {
    pub fn new(server: Rc<Server<H>>, limits: Limits, received: Rc<Cell<Pull>>) -> Self {
        Self {
            server,
            limits,
            received,
            cursor: RefCell::default(),
            held: RefCell::default(),
            pile: RefCell::new(Pile {
                letters: Vec::new(),
                next: 0,
                end: LogVersion::default(),
            }),
            foresight: Rc::new(RefCell::new(blank().settle())),
            updater: RefCell::new(Updater::new(NOTHING, NOTHING)),
            expected: RefCell::default(),
            injection: Injection::default(),
            changed_feeds: RefCell::default(),
        }
    }

    fn cursor(&self) -> Shared<Sheet> {
        let cursor = self.cursor.borrow();
        cursor
            .clone()
            .expect("the cursor is open while a batch is read")
    }

    fn sort(&self) -> Result<Pile, Fault> {
        let ahead = self.cursor().snapshot();
        let mut letters = Vec::new();
        while let Some(message) = ahead.message() {
            letters.push(Dated {
                version: ahead.position().version().version,
                contents: Contents::read(&self.server.state.host, &message)?,
            });
            ahead.advance();
        }
        Ok(Pile {
            letters,
            next: 0,
            end: ahead.position().version(),
        })
    }

    fn expect(&self) {
        let mut wishes = blank();
        self.expected
            .borrow()
            .iter()
            .for_each(|mutation| wishes.expect(mutation));
        let injection = self.injection.borrow();
        let letters = injection.iter().flat_map(|injected| &injected.letters);
        letters
            .filter_map(|letter| letter.mutation().ok())
            .for_each(|mutation| wishes.expect(&mutation));
        self.foresight.replace(wishes.settle());
    }

    fn amend_with(&self, letter: &Letter, version: Version, origin: Origin) -> Result<(), Fault> {
        let foresight = self.foresight.borrow();
        let amendment = Amendment {
            server: &self.server,
            letter,
            foresight: &foresight,
            origin,
        };
        let mut updater = self.updater.borrow_mut();
        updater.apply(&amendment, &letter.order(), version)?;
        self.server.state.check_trouble()
    }

    fn amend(&self, dated: &Dated) -> Result<i64, Fault> {
        let Dated { version, contents } = dated;
        let state = &self.server.state;
        match contents {
            Contents::Span => Ok(0),
            Contents::Protocol(protocol) => {
                self.server.follow_protocol(*version, *protocol);
                Ok(0)
            }
            Contents::Change(letter) => {
                self.amend_with(letter, *version, Origin::Log)?;
                let ledger = &state.vault.ledger;
                ledger.add(Count::MutationBytes, letter.bytes);
                ledger.add(Count::LogicalBytesInput, letter.payload());
                ledger.count(Count::Mutations);
                letter
                    .counted()
                    .into_iter()
                    .for_each(|count| ledger.count(count));
                Ok(letter.bytes)
            }
        }
    }
}

fn content(letters: &[Dated]) -> Result<Content, Fault> {
    let audiences = letters.iter().enumerate();
    let audiences = audiences.filter_map(|(place, dated)| match &dated.contents {
        Contents::Change(letter) => Some((place, letter.audience())),
        Contents::Protocol(_) | Contents::Span => None,
    });
    let audiences: Vec<_> = audiences.collect();
    let mut ends = audiences
        .iter()
        .filter(|(_, audience)| *audience == Audience::EpochEnd);
    let follows_protocol = |place: usize| {
        let earlier = letters[..place].iter().rev();
        let mut earlier = earlier.filter(|dated| dated.contents != Contents::Span);
        let previous = earlier.next().map(|dated| &dated.contents);
        matches!(previous, Some(Contents::Protocol(_)))
    };
    let is_private = |audience: &Audience| *audience != Audience::Everyone;
    let starts_privately = audiences
        .first()
        .is_some_and(|(_, audience)| is_private(audience));
    match (ends.clone().next(), starts_privately) {
        _ if !ends.all(|(place, _)| follows_protocol(*place)) => {
            Err(Fault::violated("an epoch begins with its protocol"))
        }
        (Some(_), _) | (None, true) => Ok(Content::Settled),
        (None, false) => Ok(Content::Ordinary),
    }
}

impl<H: Host> Intake for Batch<H> {
    type Host = H;

    fn host(&self) -> &H {
        &self.server.state.host
    }

    fn limits(&self) -> Limits {
        self.limits
    }

    fn queue(&self) -> Queue {
        let state = &self.server.state;
        Queue {
            bytes: state.vault.memory.queued(),
            input: state.vault.ledger.total(Count::BytesInput),
            version: state.versions.current.get(),
            durable: state.versions.durable.get(),
            desired: state.versions.desired.get(),
            braked: self.server.reading.brake.get(),
        }
    }

    fn fall_behind(&self) {
        self.server.reading.pace.set(Pace::Behind);
    }

    fn release_brake(&self, brake: Brake) {
        self.server.reading.brake.set(brake);
    }

    fn trouble(&self) -> Trouble {
        Trouble::None
    }

    fn stay_stuck(&self) -> Operation<()> {
        ready(Ok(())).boxed_local()
    }

    fn is_held_up(&self) -> bool {
        false
    }

    fn sample_fits(&self) -> Option<Operation<()>> {
        let relief = self.server.state.vault.gauges.relief()?;
        Some(relief.boxed_local())
    }

    fn open_cursor(&self) {
        self.cursor
            .replace(self.server.reading.cursor.borrow().clone());
    }

    fn more(&self) -> Operation<()> {
        let more = self.cursor().more(Priority::TLOG_PEEK_REPLY);
        more.boxed_local()
    }

    fn is_exhausted(&self) -> bool {
        self.cursor().is_exhausted()
    }

    fn popped(&self) -> Version {
        self.cursor().popped()
    }

    fn acknowledge(&self) -> Result<(), Fault> {
        let state = &self.server.state;
        let known = self.cursor().known();
        state.vault.ledger.count(Count::UpdateBatches);
        state.versions.logged.set(known.latest);
        if known.committed > state.versions.committed.get() {
            state.versions.committed.set(known.committed);
        }
        let lag = known.latest.0 - state.versions.current.get().0;
        self.server.reading.lag.set(lag.max(0));
        match self.received.replace(Pull::Received) {
            Pull::Waiting => Ok(()),
            Pull::Received => Err(Fault::violated("a batch is received once")),
        }
    }

    fn took(&self, _: Step, _: f64) {}

    fn lock(&self) -> Operation<()> {
        let lock = self.server.state.journal_lock.clone();
        let slot = self.held.borrow().clone();
        async move {
            let permit = lock.take(1, Priority::TLOG_PEEK_REPLY).await?;
            slot.replace(Some(permit));
            Ok(())
        }
        .boxed_local()
    }

    fn hold(&self) {}

    fn last_balanced(&self) -> u64 {
        0
    }

    fn prepare(&self) {}

    fn epoch(&self) -> u64 {
        self.server.state.ground.changes()
    }

    fn collect(&self) -> Result<Content, Fault> {
        let pile = self.sort()?;
        let changes = pile.letters.iter();
        let changes = changes.filter_map(|dated| match &dated.contents {
            Contents::Change(letter) if letter.audience() == Audience::Everyone => Some(letter),
            _ => None,
        });
        let mutations = changes.map(Letter::mutation);
        self.expected.replace(mutations.collect::<Result<_, _>>()?);
        let content = content(&pile.letters);
        self.pile.replace(pile);
        content
    }

    fn find_keys(&self) -> Operation<()> {
        ready(Ok(())).boxed_local()
    }

    fn adopt_keys(&self) {}

    fn finish_fetches(&self) {
        self.server.state.turns.give(&self.injection);
    }

    fn read_eagerly(&self) -> Operation<()> {
        self.expect();
        let glance = Glance {
            server: self.server.clone(),
            foresight: self.foresight.clone(),
            seen: Rc::default(),
        };
        foresee(glance, ClearPolicy::Widening).boxed_local()
    }

    fn start_over(&self) {}

    fn start_applying(&self) -> Result<(), Fault> {
        let versions = &self.server.state.versions;
        let updater = Updater::new(versions.with_data.get(), versions.restored.get());
        self.updater.replace(updater);
        Ok(())
    }

    fn portion(&self) -> Portion {
        PORTION
    }

    fn changes(&self) -> usize {
        self.injection.borrow().len()
    }

    fn mutations(&self, change: usize) -> usize {
        self.injection.borrow()[change].letters.len()
    }

    fn apply_fetched(&self, change: usize, mutation: usize) -> Result<i64, Fault> {
        let injection = self.injection.borrow();
        let Injected { version, letters } = &injection[change];
        let letter = &letters[mutation];
        self.amend_with(letter, *version, Origin::Fetch)?;
        Ok(letter.bytes)
    }

    fn start_messages(&self) {}

    fn message(&self) -> Option<Version> {
        let pile = self.pile.borrow();
        pile.letters.get(pile.next).map(|dated| dated.version)
    }

    fn open_version(&self) {
        self.server.state.vault.ledger.count(Count::UpdateVersions);
    }

    fn apply_message(&self, _: Version) -> Result<i64, Fault> {
        let pile = self.pile.borrow();
        self.amend(&pile.letters[pile.next])
    }

    fn skip_message(&self) {
        self.pile.borrow_mut().next += 1;
    }

    fn apply_generated(&self, _: Version) -> Result<(), Fault> {
        Ok(())
    }

    fn close_feeds(&self, version: Version) {
        let changed = self.server.state.feeds.close(version);
        self.changed_feeds.borrow_mut().extend(changed);
    }

    fn last_with_data(&self, version: Version) {
        self.server.state.versions.with_data.set(version);
    }

    fn end_of_messages(&self) -> Version {
        self.pile.borrow().end.version
    }

    fn applied(&self) -> Version {
        self.updater.borrow().version()
    }

    fn finish_applying(&self) {}

    fn publish(&self, version: Version) -> Result<(), Fault> {
        let state = &self.server.state;
        let reading = &self.server.reading;
        state.vault.memory.window_mut().advance(version);
        state.check_trouble()?;
        let passed = version.0 - state.versions.current.get().0;
        state.vault.ledger.add(Count::FetchedVersions, passed);
        state.vault.ledger.count(Count::FetchesFromLogs);
        self.server.follow_source(self.cursor().current_server());
        reading.traffic.set(Traffic::Flowing);
        reading.last_update.set(state.host.now());
        state.versions.previous.set(state.versions.current.get());
        state.versions.current.set(version);
        let changed = self.changed_feeds.take().into_iter();
        changed
            .filter_map(|id| state.feeds.find(&id))
            .for_each(|feed| feed.changed.fire());
        state.check_trouble()
    }

    fn horizon(&self) -> Horizon {
        let versions = &self.server.state.versions;
        let reading = &self.server.reading;
        let skipped: i64 = reading
            .skips
            .borrow()
            .iter()
            .map(|skip| skip.versions)
            .sum();
        let primary = reading.primary.get();
        let is_home = reading.tag.get().is_some_and(|tag| tag.locality == primary);
        Horizon {
            oldest: versions.oldest.get(),
            desired: versions.desired.get(),
            first: versions.initial.get(),
            committed: self.cursor().known().committed,
            logged: versions.logged.get(),
            reach: match primary == Locality::SPECIAL || is_home {
                true => Reach::Primary,
                false => Reach::Local,
            },
            kept_versions: KEPT_VERSIONS + skipped,
        }
    }

    fn retain_from(&self, version: Version) {
        let mut skips = self.server.reading.skips.borrow_mut();
        let passed = skips.partition_point(|Skip { at, .. }| *at < version);
        skips.drain(..passed);
        drop(skips);
        self.server.state.versions.desired.set(version);
    }

    fn check(&self) -> Result<(), Fault> {
        Ok(())
    }

    fn registration(&self) -> Registration {
        let versions = &self.server.state.versions;
        let is_near = versions.logged.get().0 - versions.current.get().0 < REGISTRATION_LAG;
        match is_near && !self.server.reading.accepting.is_settled() {
            true => Registration::Open,
            false => Registration::Done,
        }
    }

    fn register(&self) -> Operation<()> {
        self.server.reading.accepting.settle(Ok(()));
        self.server.reading.registered.promised().boxed_local()
    }

    fn finish(&self) -> Result<(), Fault> {
        let reading = &self.server.reading;
        let end = self.pile.borrow().end;
        let current = reading.cursor.borrow().clone();
        current
            .into_iter()
            .for_each(|cursor| cursor.advance_to(end));
        let reached = self.cursor().position().version().version;
        let logged = self.server.state.versions.logged.get();
        if reached >= logged && reading.pace.replace(Pace::Following) == Pace::Behind {
            self.host().report(
                Event::info(c"StorageServerNoLongerBehind")
                    .detail(c"CursorVersion", reached.0)
                    .detail(c"TLogVersion", logged.0),
            );
        }
        Ok(())
    }

    fn succeeded(&self, seconds: f64) {
        self.server
            .state
            .vault
            .ledger
            .took(Latency::Update, seconds);
    }

    fn failed(&self, fault: Fault, severity: Severity) {
        self.host()
            .report(Event::new(severity, c"SSUpdateError").because(fault));
    }

    fn became_durable(&self) -> Operation<()> {
        self.server.state.round.borrow().promised().boxed_local()
    }
}

#[derive(Default)]
struct Seen {
    next_keys: Vec<Bytes>,
    values: Vec<Option<Bytes>>,
}

struct Glance<H: Host> {
    server: Rc<Server<H>>,
    foresight: Rc<RefCell<Foresight>>,
    seen: Rc<RefCell<Seen>>,
}

impl<H: Host> Glance<H> {
    fn count(&self, count: Count, amount: usize) {
        self.server.state.vault.ledger.add(count, amount as i64);
    }

    fn look_for_keys(&self) -> Operation<()> {
        let engine = self.server.state.vault.engine();
        let foresight = self.foresight.borrow();
        let ends = foresight.ends().iter();
        let reads: Vec<_> = ends
            .map(|end| {
                let onwards = every_key().since(end);
                engine.page(&onwards, FIRST_ROW, Order::Ascending)
            })
            .collect();
        self.count(Count::EagerReadsKeys, reads.len());
        self.count(Count::KvScans, reads.len());
        let seen = self.seen.clone();
        async move {
            let pages = gathered(reads).await?.into_iter();
            let first = pages.map(|page| page.rows.into_iter().next());
            let keys =
                first.map(|row| row.map_or(Bytes::from_static(EVERY_KEY_END), |row| row.key));
            seen.borrow_mut().next_keys = keys.collect();
            Ok(())
        }
        .boxed_local()
    }

    fn look_for_values(&self) -> Operation<()> {
        let engine = self.server.state.vault.engine();
        let foresight = self.foresight.borrow();
        let reads: Vec<_> = foresight
            .glimpses()
            .iter()
            .map(|glimpse| {
                let read = engine.read(&glimpse.key);
                let prefix = glimpse.prefix;
                async move {
                    let value = read.await?;
                    Ok(value.map(|value| value.slice(..value.len().min(prefix))))
                }
                .boxed_local()
            })
            .collect();
        self.count(Count::KvGets, reads.len());
        let seen = self.seen.clone();
        async move {
            let values = gathered(reads).await?;
            seen.borrow_mut().values = values;
            Ok(())
        }
        .boxed_local()
    }
}

impl<H: Host> Seer for Glance<H> {
    fn look(&self, gaze: Gaze) -> Operation<()> {
        match gaze {
            Gaze::NextKeys => self.look_for_keys(),
            Gaze::Values => self.look_for_values(),
        }
    }

    fn learn(&self, gaze: Gaze) {
        let Seen { next_keys, values } = self.seen.take();
        let mut foresight = self.foresight.borrow_mut();
        match gaze {
            Gaze::NextKeys => next_keys.into_iter().for_each(|key| {
                self.count(Count::KvScanBytes, key.len());
                foresight.learn_next_key(key);
            }),
            Gaze::Values => {
                self.count(Count::EagerReadsKeys, values.len());
                values.into_iter().for_each(|value| {
                    self.count(Count::KvGetBytes, value.as_ref().map_or(0, Bytes::len));
                    foresight.learn_value(value);
                });
            }
        }
    }
}

pub fn onwards(key: &Bytes) -> KeyRange {
    every_key().since(key)
}
