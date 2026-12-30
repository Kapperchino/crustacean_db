use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use bytes::Bytes;
use crustacean_backup::database::{
    Dialect, Isolation, Privilege, Row as Stored, Rows, Selection, Transaction,
};
use crustacean_core::{
    error::ErrorCode, key::KeyRange, selector::KeySelector, tuple::printable, version::Version,
};
use crustacean_native_client::{
    admission::Operation as Code,
    debriefing::LongRun,
    entrance::{Claim, OwnWrites, RangeErrand},
    lifetime::{Deadline, Manner, Retries, Session, commit, expire, finish_lost_commit, retry},
    own_wishes::{Denial, History, OwnGrant, OwnRight, replayed},
    retreat::Retreat,
    wishes::{Grant, Parameter, Question, Right, Standing, Wish},
};
use crustacean_native_network::station::Native;
use crustacean_read_your_writes::{
    ledger::Isolation as Regard,
    page::{Limits, Page, Query, Rest},
    view::Sight,
};
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Hosted, Operation},
    priority::Priority,
    shared::Shared,
};
use crustacean_special_keys::reading::Reach as SpecialReach;
use crustacean_tenancy::deed::{Candour, Deed, Deferred};
use crustacean_transport::station::Station;
use futures::{FutureExt, TryFutureExt, future::ready};

use crate::{
    attempt::Attempt,
    conduct::Given,
    database::NativeDatabase,
    freshness::Sharing,
    lineage::{Lineage, Parent},
    message::fresh_span,
    mischief::{LostCommit, Spot},
    options::{CommitGuard, Counting, Keeper, Lock, Options, Reach, RetryLog, SpecialKeys},
    special::Sitting,
    tenant::NativeTenant,
    trail::Trail,
};

const UNLIMITED: i32 = -1;
const CANCELLED: Fault = Fault::genuine(ErrorCode::TRANSACTION_CANCELLED);
const NEW_DATABASE: Version = Version(0);
const MILLISECONDS: f64 = 1e-3;
const FIRST_API_WITH_VERSION_CACHE: i32 = 720;

struct Desk {
    database: NativeDatabase,
    dialect: Dialect,
    attempt: RefCell<Rc<Attempt>>,
    persistent: RefCell<Vec<Given>>,
    flaw: Cell<Option<Fault>>,
    most_retries: Cell<i32>,
    seconds: Cell<f64>,
    retries: Cell<i32>,
    pause: Cell<f64>,
    began: Cell<f64>,
    committed: Cell<Version>,
    deadline: RefCell<Option<Shared<()>>>,
    failures: Cell<i32>,
    diary: RefCell<Diary>,
    lineage: Lineage,
}

struct Diary {
    name: Bytes,
    written: f64,
}

impl Drop for Desk {
    fn drop(&mut self) {
        self.attempt.get_mut().part();
    }
}

#[derive(Clone)]
pub struct NativeTransaction(Rc<Desk>);

fn regard(isolation: Isolation) -> Regard {
    match isolation {
        Isolation::Serializable => Regard::Serializable,
        Isolation::Snapshot => Regard::Snapshot,
    }
}

fn found(page: Page) -> Rows {
    let rows = page.rows.iter().map(|row| Stored {
        key: row.key.clone(),
        value: row.value.clone(),
    });
    let rows = rows.collect();
    match page.rest {
        Rest::Nothing => Rows::Complete(rows),
        Rest::More => Rows::Limited(rows),
    }
}

struct Outlook<'a> {
    attempt: &'a Attempt,
    failures: i32,
    value: Option<&'a [u8]>,
}

impl Standing for Outlook<'_> {
    fn holds(&self, question: Question) -> bool {
        let options = self.attempt.options();
        match question {
            Question::HasReadVersion => self.attempt.has_version(),
            Question::IsLockAware => options.lock != Lock::Respected,
            Question::HasLog => self.attempt.chronicle().is_open(),
            Question::HasNamedLog => self.attempt.chronicle().name().is_some(),
            Question::HasLogOfOtherName => {
                let name = self.attempt.chronicle().name();
                name.is_some_and(|name| self.value != Some(&name[..]))
            }
            Question::HasIdempotencyId => options.identity.is_some(),
            Question::LacksSharedVersions => {
                let database = self.attempt.database();
                database.api_version() >= FIRST_API_WITH_VERSION_CACHE
                    && database.memory().sharing() == Sharing::Alone
            }
            Question::HasTenant | Question::HasResolvedTenant => self.attempt.tenant().is_some(),
            Question::HasFailed => self.failures > 0,
        }
    }
}

const PERSISTENT: [i32; 4] = [500, 501, 502, 2_000];
const NAME_LOG: i32 = 403;
const LOG: i32 = 404;
const TRACE_REQUESTS: i32 = 406;
const WITHOUT_TIME_LIMIT: Given = Given {
    code: 500,
    value: None,
};

impl NativeTransaction {
    pub fn begin(database: &NativeDatabase, dialect: Dialect) -> Self {
        Self::begin_in(database, dialect, None)
    }

    pub fn begin_in(
        database: &NativeDatabase,
        dialect: Dialect,
        tenant: Option<NativeTenant>,
    ) -> Self {
        let options = database.fresh_options();
        let transaction = Self::over(Attempt::begin(database, dialect, tenant, options));
        if dialect == Dialect::ReadsItsWrites {
            transaction.adopt_defaults();
        }
        transaction
    }

    pub fn over(attempt: Rc<Attempt>) -> Self {
        let (database, dialect) = (attempt.database().clone(), attempt.dialect());
        let (began, pause) = (database.host().now(), database.tuning().first_pause);
        Self(Rc::new(Desk {
            attempt: RefCell::new(attempt),
            began: Cell::new(began),
            lineage: Lineage::new(&database),
            database,
            dialect,
            persistent: RefCell::default(),
            flaw: Cell::default(),
            most_retries: Cell::new(UNLIMITED),
            seconds: Cell::new(0.0),
            retries: Cell::new(0),
            pause: Cell::new(pause),
            committed: Cell::new(Version::NONE),
            deadline: RefCell::default(),
            failures: Cell::default(),
            diary: RefCell::new(Diary {
                name: Bytes::new(),
                written: began,
            }),
        }))
    }

    fn adopt_defaults(&self) {
        let defaults = self.0.database.conduct().defaults();
        self.0.persistent.replace(defaults);
        self.replay_options();
    }

    fn replay_options(&self) {
        let given = self.0.persistent.borrow().clone();
        let codes: Vec<i32> = given.iter().map(|given| given.code).collect();
        let replayed = replayed(&codes)
            .into_iter()
            .map(|place| &given[place])
            .filter(|given| **given != WITHOUT_TIME_LIMIT)
            .try_for_each(|Given { code, value }| self.follow_option(*code, value.as_deref()));
        self.0.flaw.set(replayed.err());
    }

    pub fn flaw(&self) -> Option<Fault> {
        self.0.flaw.get()
    }

    pub fn attempt(&self) -> Rc<Attempt> {
        self.0.attempt.borrow().clone()
    }

    pub fn database(&self) -> &NativeDatabase {
        &self.0.database
    }

    fn restart(&self) {
        let earlier = self.attempt();
        let options = self.0.database.fresh_options();
        let fresh = Attempt::begin(
            &self.0.database,
            self.0.dialect,
            earlier.tenant().cloned(),
            options,
        );
        fresh.trace_as(earlier.span());
        fresh.note_conflicts(earlier.conflicts());
        self.0.attempt.replace(fresh);
        self.0.most_retries.set(UNLIMITED);
        self.0.seconds.set(0.0);
        self.set_deadline();
        self.replay_options();
        earlier.part();
    }

    fn start_over(&self) {
        self.0.lineage.finish();
        self.0.retries.set(0);
        self.0.pause.set(self.0.database.tuning().first_pause);
        self.0.began.set(self.0.database.host().now());
        self.0.diary.borrow_mut().written = self.0.began.get();
        let defaults = match self.0.dialect {
            Dialect::ReadsItsWrites => self.0.database.conduct().defaults(),
            Dialect::Native => Vec::new(),
        };
        self.0.persistent.replace(defaults);
        self.restart();
        self.attempt().trace_as(fresh_span());
    }

    fn set_deadline(&self) {
        let seconds = self.0.seconds.get();
        let interval = self.0.database.tuning().deadline_interval;
        let deadline = (seconds > 0.0).then(|| {
            let clock = Clock(self.attempt());
            let end = self.0.began.get() + seconds;
            Shared::launch(expire(clock, end, interval))
        });
        let earlier = self.0.deadline.replace(deadline);
        drop(earlier);
    }

    pub fn option(&self, code: i32, value: Option<&[u8]>) -> Result<(), Fault> {
        self.follow_option(code, value)?;
        if PERSISTENT.contains(&code) {
            let value = value.map(Bytes::copy_from_slice);
            self.0.persistent.borrow_mut().push(Given { code, value });
        }
        Ok(())
    }

    fn follow_option(&self, code: i32, value: Option<&[u8]>) -> Result<(), Fault> {
        let attempt = self.attempt();
        let parameter = Parameter(value);
        let history = match attempt.is_unused() {
            true => History::Untouched,
            false => History::Used,
        };
        let own = OwnGrant::asked(code, parameter, history).map_err(|denial| {
            Fault::genuine(match denial {
                Denial::BadValue => ErrorCode::INVALID_OPTION_VALUE,
                Denial::AlreadyUsed => ErrorCode::CLIENT_INVALID_OPERATION,
            })
        })?;
        self.own_right(&attempt, own, value);
        let outlook = Outlook {
            attempt: &attempt,
            failures: self.0.failures.get(),
            value,
        };
        let granted = Wish::from(code).granted(
            parameter,
            &outlook,
            self.0.database.tuning().transaction_size,
        );
        let grant = granted.map_err(|refusal| Fault::genuine(refusal.into()))?;
        let value = value.map(Bytes::copy_from_slice).unwrap_or_default();
        self.right(&attempt, grant, value)?;
        if matches!(code, NAME_LOG | TRACE_REQUESTS) {
            self.announce_trail(&attempt);
        }
        Ok(())
    }

    fn announce_trail(&self, attempt: &Attempt) {
        let name = attempt.chronicle().name();
        let Trail(id) = Trail::from(&attempt.options().read);
        if let Some((name, id)) = name.zip(id) {
            let traced = Event::info(c"TransactionBeingTraced").unnamed();
            self.0.database.host().report(
                traced
                    .detail(c"DebugTransactionID", printable(&name))
                    .detail(c"ServerTraceID", id.to_string()),
            );
        }
    }

    fn own_right(
        &self,
        attempt: &Rc<Attempt>,
        OwnGrant { right, amount }: OwnGrant,
        value: Option<&[u8]>,
    ) {
        let options = attempt.options();
        match right {
            OwnRight::Nothing | OwnRight::ReadWithoutAhead => {}
            OwnRight::LogRetries => {
                let name = Bytes::copy_from_slice(value.unwrap_or_default());
                self.0.diary.borrow_mut().name = name;
                attempt.choose(Options {
                    retry_log: RetryLog::Kept,
                    ..options
                });
            }
            OwnRight::UseDuringCommit => attempt.choose(Options {
                guard: CommitGuard::Lenient,
                ..options
            }),
            OwnRight::RelaxSpecialKeys => attempt.choose(Options {
                special_reach: SpecialReach::WholeSpace,
                ..options
            }),
            OwnRight::IgnoreOwnWrites => attempt.ignore_own_writes(),
            OwnRight::WriteWithoutConflict => attempt.choose(Options {
                next_claim: Claim::Free,
                ..options
            }),
            OwnRight::AccessSystemKeys => attempt.choose(Options {
                reach: Reach::WritesSystem,
                ..options
            }),
            OwnRight::ReadSystemKeys => attempt.choose(Options {
                reach: match options.reach {
                    Reach::WritesSystem => Reach::WritesSystem,
                    Reach::Ordinary | Reach::ReadsSystem => Reach::ReadsSystem,
                },
                ..options
            }),
            OwnRight::ReadUnreadable => attempt.choose(Options {
                sight: Sight::Unguarded,
                ..options
            }),
            OwnRight::ChangeSpecialKeys => attempt.choose(Options {
                special_keys: SpecialKeys::Writable,
                ..options
            }),
            OwnRight::ShowOwnWritesInSnapshots => attempt.show_in_snapshots(1),
            OwnRight::HideOwnWritesInSnapshots => attempt.show_in_snapshots(-1),
            OwnRight::LimitRetries => self.0.most_retries.set(amount as i32),
            OwnRight::LimitTime => {
                let patience = amount as f64 * MILLISECONDS;
                self.0.seconds.set(patience);
                attempt.choose(Options {
                    patience,
                    ..attempt.options()
                });
                self.set_deadline();
            }
        }
    }

    fn right(
        &self,
        attempt: &Rc<Attempt>,
        Grant { right, amount }: Grant,
        value: Bytes,
    ) -> Result<(), Fault> {
        let options = attempt.options();
        match right {
            Right::StartAtZero => {
                attempt.start_at(NEW_DATABASE);
                self.right(attempt, Right::RiskCausalWrites.into(), value)
            }
            Right::LimitSize => {
                attempt.choose(Options {
                    largest: amount,
                    ..options
                });
                Ok(())
            }
            Right::LimitRetryDelay => {
                attempt.choose(Options {
                    longest_pause: amount as f64 * MILLISECONDS,
                    ..options
                });
                Ok(())
            }
            Right::Tag => options
                .tagged(value, Counting::ByServers, self.0.database.tuning())
                .map(|options| attempt.choose(options)),
            Right::TagWithThrottling => options
                .tagged(value, Counting::ByEveryone, self.0.database.tuning())
                .map(|options| attempt.choose(options)),
            Right::NameAndStartLog => {
                self.follow_option(NAME_LOG, Some(&value))?;
                self.follow_option(LOG, None)
            }
            Right::OpenLog | Right::NameLog => {
                attempt.chronicle().rename(value);
                Ok(())
            }
            Right::StartLog => {
                attempt.chronicle().trace();
                Ok(())
            }
            Right::LimitLoggedFields => {
                attempt.chronicle().limit_fields(amount as i32);
                Ok(())
            }
            Right::IdentifyCommit => {
                attempt.choose(Options {
                    identity: Some(value),
                    keeper: Keeper::Application,
                    ..options
                });
                Ok(())
            }
            Right::AdoptSpanParent => {
                self.0.lineage.adopt(Parent::try_from(&value[..])?);
                Ok(())
            }
            Right::AdoptToken => {
                attempt.choose(Options {
                    token: Some(value),
                    ..options
                });
                Ok(())
            }
            Right::GenerateIdentity => {
                let identity = self.0.database.host().random_id().to_bytes();
                attempt.choose(Options {
                    identity: Some(Bytes::copy_from_slice(&identity)),
                    keeper: Keeper::Client,
                    ..options
                });
                Ok(())
            }
            right => options
                .with(right)
                .map(|options| attempt.choose(options))
                .ok_or(Fault::genuine(ErrorCode::UNSUPPORTED_OPERATION)),
        }
    }

    fn pause_after(&self, code: ErrorCode) -> f64 {
        let longest = self.attempt().options().longest_pause;
        let growth = self.0.database.tuning().growth(longest);
        let pause = self.0.pause.get();
        self.0.pause.set(growth.next(pause, code));
        let host = self.0.database.host();
        let pause = match code {
            ErrorCode::TAG_THROTTLED => {
                let options = self.attempt().options();
                let (tags, now) = (options.tag_names(), host.now());
                let restraint = self.0.database.restraint();
                restraint.pause(options.urgency, &tags, pause, now)
            }
            _ => pause,
        };
        pause * host.uniform()
    }

    fn rest(&self, fault: Fault) -> Operation<()> {
        let host = self.0.database.host();
        let longest = self.attempt().options().longest_pause;
        match Retreat::from(fault.code) {
            Retreat::Misused => {
                let misused = Fault::genuine(ErrorCode::CLIENT_INVALID_OPERATION);
                ready(Err(misused)).boxed_local()
            }
            Retreat::Surrender => ready(Err(fault)).boxed_local(),
            Retreat::BackOff(_) => {
                host.pause(self.pause_after(fault.code), Priority::DEFAULT_ENDPOINT)
            }
            Retreat::Pause(_) => {
                let delay = self.0.database.tuning().conflict_delay;
                host.pause(delay.min(longest), Priority::DEFAULT_ENDPOINT)
            }
        }
    }

    fn write_diary(&self, failure: Option<Fault>) {
        let host = self.0.database.host();
        let (now, mut diary) = (host.now(), self.0.diary.borrow_mut());
        let run = LongRun {
            silence: now - diary.written,
            elapsed: now - self.0.began.get(),
            retries: self.0.retries.get(),
            name: &diary.name,
            failure: failure.map(|fault| fault.code.description()),
        };
        let is_kept = self.attempt().options().retry_log == RetryLog::Kept;
        if let Some(warning) = run.warning().filter(|_| is_kept) {
            eprint!("{warning}");
            let event = Event::info(c"LongTransaction").unnamed();
            let event = failure.map_or(event.clone(), |fault| event.because(fault));
            let event = match diary.name.is_empty() {
                true => event,
                false => event.detail(c"TransactionName", &diary.name),
            };
            host.report(
                event
                    .detail(c"Elapsed", run.elapsed)
                    .detail(c"Retries", i64::from(run.retries))
                    .detail(c"Committed", i64::from(failure.is_none())),
            );
            diary.written = now;
        }
    }

    pub fn cancel(&self) {
        self.attempt().interrupt(CANCELLED);
    }

    pub fn estimated_bytes(&self, range: &KeyRange) -> Operation<i64> {
        self.attempt().estimated_bytes(range)
    }

    pub fn versionstamp(&self) -> Operation<Bytes> {
        self.attempt().stamp().boxed_local()
    }

    pub fn change(&self, code: Code, key: &[u8], operand: &[u8]) -> Result<(), Fault> {
        let [key, operand] = [key, operand].map(Bytes::copy_from_slice);
        self.attempt().atomic(code as u32, key, operand)
    }

    pub fn erase(&self, key: &[u8]) -> Result<(), Fault> {
        self.attempt().erase(Bytes::copy_from_slice(key))
    }

    pub fn page(&self, selection: &Selection) -> Operation<Page> {
        let query = Query {
            begin: selection.begin.clone(),
            end: selection.end.clone(),
            limits: Limits {
                rows: selection.rows,
                least_rows: selection.least_rows,
                bytes: selection.bytes,
            },
        };
        let isolation = regard(selection.isolation);
        self.attempt().scan(query, selection.direction, isolation)
    }
}

#[derive(Clone)]
struct Clock(Rc<Attempt>);

impl Hosted for Clock {
    type Host = Native;

    fn host(&self) -> &Native {
        self.0.database().host()
    }
}

impl Deadline for Clock {
    fn interrupt(&self, fault: Fault) {
        self.0.interrupt(fault);
    }
}

#[derive(Clone)]
struct Seance {
    transaction: NativeTransaction,
    attempt: Rc<Attempt>,
}

impl Hosted for Seance {
    type Host = Native;

    fn host(&self) -> &Native {
        self.transaction.0.database.host()
    }
}

impl Session for Seance {
    fn api_version(&self) -> i32 {
        self.transaction.0.database.api_version()
    }

    fn interruption(&self) -> Operation<()> {
        self.attempt.interruption().boxed_local()
    }

    fn interrupted(&self) -> Option<Fault> {
        self.attempt.interrupted()
    }

    fn interrupt(&self, fault: Fault) {
        self.attempt.interrupt(fault);
    }

    fn renew(&self) {
        self.transaction.restart();
    }

    fn begin_commit(&self) {
        self.attempt.commits();
    }

    fn withdraw_commit(&self) {}

    fn commit_special_keys(&self) -> Option<Operation<()>> {
        let is_writable = self.attempt.special_keys() == SpecialKeys::Writable;
        is_writable.then(|| Sitting::of(&self.attempt).commit())
    }

    fn reads_finished(&self) -> Operation<()> {
        self.attempt.reads_finished()
    }

    fn manner(&self) -> Manner {
        match self.attempt.own_writes() {
            OwnWrites::Shown => Manner::WithOwnWrites,
            OwnWrites::Ignored => Manner::Directly,
        }
    }

    fn stash_ranges(&self) {}

    fn hand_over_writes(&self) -> Result<(), Fault> {
        self.attempt.hand_over()
    }

    fn loses_commit(&self, manner: Manner) -> bool {
        let spot = match manner {
            Manner::WithOwnWrites => Spot::CommitOfOwnWrites,
            Manner::Directly => Spot::CommitWithoutOwnWrites,
        };
        let has_time_limit = self.attempt.options().patience > 0.0;
        let mischief = self.transaction.0.database.mischief();
        mischief.strikes(spot, self.host()) && has_time_limit
    }

    fn lose_commit(&self) {
        let flight = finish_lost_commit(LostCommit::of(&self.attempt));
        self.transaction.0.database.employ(flight);
    }

    fn commit(&self) -> Operation<()> {
        let committed = self.attempt.commit();
        let session = self.clone();
        async move {
            committed.await?;
            let version = session.attempt.committed();
            session.transaction.0.committed.set(version);
            Ok(())
        }
        .boxed_local()
    }

    fn log_success(&self) {
        self.transaction.0.failures.set(0);
        self.transaction.write_diary(None);
    }

    fn start_over(&self) {
        self.transaction.start_over();
    }

    fn discard(&self) {}

    fn complain(&self, _: Fault) {}

    fn retries(&self) -> Retries {
        Retries {
            made: self.transaction.0.retries.get(),
            most: self.transaction.0.most_retries.get(),
        }
    }

    fn keep_retries(&self, made: i32) {
        self.transaction.0.retries.set(made);
    }

    fn recover(&self, fault: Fault) -> Operation<()> {
        let failures = &self.transaction.0.failures;
        failures.set(failures.get().saturating_add(1));
        self.transaction.rest(fault)
    }

    fn log_retry(&self, fault: Fault) {
        self.transaction.write_diary(Some(fault));
    }
}

impl NativeTransaction {
    fn session(&self) -> Seance {
        Seance {
            transaction: self.clone(),
            attempt: self.attempt(),
        }
    }
}

const OPTION_CODES: [i32; 14] = [
    200, 301, 700, 302, 702, 201, 40, 30, 711, 10, 303, 714, 20, 300,
];

impl Transaction for NativeTransaction {
    fn claim(&self, privilege: Privilege) -> Result<(), Fault> {
        self.option(OPTION_CODES[privilege as usize], None)
    }

    fn get(&self, key: &[u8]) -> Operation<Option<Bytes>> {
        let key = Bytes::copy_from_slice(key);
        self.attempt().get(key, Regard::Serializable)
    }

    fn property(&self, key: &[u8]) -> Operation<Option<Bytes>> {
        self.get(key)
    }

    fn glance(&self, key: &[u8]) -> Operation<Option<Bytes>> {
        let key = Bytes::copy_from_slice(key);
        self.attempt().get(key, Regard::Snapshot)
    }

    fn scan(&self, range: &KeyRange, rows: usize) -> Operation<Rows> {
        self.select(&Selection {
            rows: Some(rows.min(i32::MAX as usize) as i32),
            ..Selection::from(range)
        })
    }

    fn select(&self, selection: &Selection) -> Operation<Rows> {
        self.page(selection).map_ok(found).boxed_local()
    }

    fn resolve(&self, selector: &KeySelector, isolation: Isolation) -> Operation<Bytes> {
        self.attempt().find(selector.clone(), regard(isolation))
    }

    fn read_version(&self) -> Operation<Version> {
        let attempt = self.attempt();
        match attempt.interrupted() {
            Some(fault) => ready(Err(fault)).boxed_local(),
            None => attempt.await_version(),
        }
    }

    fn watch(&self, key: &[u8]) -> Operation<()> {
        self.attempt().watch(Bytes::copy_from_slice(key))
    }

    fn set(&self, key: &[u8], value: &[u8]) -> Result<(), Fault> {
        let [key, value] = [key, value].map(Bytes::copy_from_slice);
        self.attempt().set(key, value)
    }

    fn add(&self, key: &[u8], amount: i64) -> Result<(), Fault> {
        self.change(Code::Add, key, &amount.to_le_bytes())
    }

    fn stamp(&self, key: &[u8], value: &[u8]) -> Result<(), Fault> {
        self.change(Code::SetVersionstampedValue, key, value)
    }

    fn clear(&self, range: &KeyRange) -> Result<(), Fault> {
        self.attempt().clear(range)
    }

    fn guard_reads(&self, range: &KeyRange) -> Result<(), Fault> {
        self.attempt().guard(range, RangeErrand::NoteRead)
    }

    fn guard_writes(&self, range: &KeyRange) -> Result<(), Fault> {
        self.attempt().guard(range, RangeErrand::ClaimWrite)
    }

    fn commit(&self) -> Operation<()> {
        match self.attempt().admits_commit() {
            Err(fault) => ready(Err(fault)).boxed_local(),
            Ok(()) => {
                let committing = Shared::launch(commit(self.session()));
                async move { committing.promised().await }.boxed_local()
            }
        }
    }

    fn committed_version(&self) -> Version {
        self.0.committed.get()
    }

    fn recover(&self, fault: Fault) -> Operation<()> {
        let recovering = Shared::launch(retry(self.session(), fault));
        async move { recovering.promised().await }.boxed_local()
    }

    fn reset(&self) -> Result<(), Fault> {
        self.start_over();
        Ok(())
    }

    fn renew(&self) -> Result<(), Fault> {
        self.start_over();
        Ok(())
    }
}

impl Deed for NativeTransaction {
    fn span(&self, begin: Bytes, end: Bytes) -> Result<KeyRange, Fault> {
        KeyRange::new(begin.clone(), end.clone()).map_err(|code| {
            let inverted = Event::info(c"InvertedRange").unnamed();
            let inverted = inverted.detail(c"Begin", &begin).detail(c"End", &end);
            self.0.database.host().report(inverted);
            Fault::genuine(code)
        })
    }

    fn defer(&self, key: &[u8]) -> Deferred<Option<Bytes>> {
        let read = Shared::launch(self.get(key));
        Box::new(move || async move { read.promised().await }.boxed_local())
    }

    fn defer_rows(&self, range: &KeyRange, rows: usize) -> Deferred<Rows> {
        let read = Shared::launch(self.scan(range, rows));
        Box::new(move || async move { read.promised().await }.boxed_local())
    }

    fn erase(&self, key: &[u8]) -> Result<(), Fault> {
        Self::erase(self, key)
    }

    fn commit_with(&self, _: Candour) -> Operation<()> {
        self.commit()
    }
}
