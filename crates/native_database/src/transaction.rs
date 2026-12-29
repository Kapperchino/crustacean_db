use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use bytes::Bytes;
use crustacean_backup::database::{
    Dialect, Isolation, Privilege, Row as Stored, Rows, Selection, Transaction,
};
use crustacean_core::{error::ErrorCode, key::KeyRange, selector::KeySelector, version::Version};
use crustacean_native_client::{
    admission::Operation as Code,
    entrance::{Claim, OwnWrites, RangeErrand},
    lifetime::{Deadline, Manner, Retries, Session, commit, expire, retry},
    own_wishes::{Denial, History, OwnGrant, OwnRight},
    retreat::{Growth, Retreat},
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
use crustacean_tenancy::deed::{Candour, Deed, Deferred};
use futures::{FutureExt, TryFutureExt, future::ready};

use crate::{
    attempt::Attempt,
    database::NativeDatabase,
    knobs::{API_VERSION, DEADLINE_INTERVAL, FIRST_PAUSE, PAUSES, RETRY_DELAY, TRANSACTION_SIZE},
    options::{Lock, Options, Reach, SpecialKeys},
    special::Sitting,
};

const UNLIMITED: i32 = -1;
const NEW_DATABASE: Version = Version(0);
const MILLISECONDS: f64 = 1e-3;

#[derive(Clone, Copy, Debug)]
struct Endurance {
    largest: i64,
    longest_pause: f64,
    most_retries: i32,
    seconds: f64,
}

impl Default for Endurance {
    fn default() -> Self {
        Self {
            largest: TRANSACTION_SIZE,
            longest_pause: PAUSES.longest,
            most_retries: UNLIMITED,
            seconds: 0.0,
        }
    }
}

struct Desk {
    database: NativeDatabase,
    dialect: Dialect,
    attempt: RefCell<Rc<Attempt>>,
    endurance: Cell<Endurance>,
    retries: Cell<i32>,
    pause: Cell<f64>,
    began: Cell<f64>,
    committed: Cell<Version>,
    deadline: RefCell<Option<Shared<()>>>,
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

struct Outlook<'a>(&'a Attempt);

impl Standing for Outlook<'_> {
    fn holds(&self, question: Question) -> bool {
        match question {
            Question::HasReadVersion => self.0.has_version(),
            Question::IsLockAware => self.0.options().lock != Lock::Respected,
            Question::LacksSharedVersions => true,
            Question::HasTenant
            | Question::HasResolvedTenant
            | Question::HasLog
            | Question::HasNamedLog
            | Question::HasLogOfOtherName
            | Question::HasFailed
            | Question::HasIdempotencyId => false,
        }
    }
}

impl NativeTransaction {
    pub fn begin(database: &NativeDatabase, dialect: Dialect) -> Self {
        let attempt = Attempt::begin(database, dialect, Options::default());
        Self::over(attempt)
    }

    pub fn over(attempt: Rc<Attempt>) -> Self {
        let endurance = Endurance::default();
        let (database, dialect) = (attempt.database().clone(), attempt.dialect());
        Self(Rc::new(Desk {
            attempt: RefCell::new(attempt),
            began: Cell::new(database.host().now()),
            database,
            dialect,
            endurance: Cell::new(endurance),
            retries: Cell::new(0),
            pause: Cell::new(FIRST_PAUSE),
            committed: Cell::new(Version::NONE),
            deadline: RefCell::default(),
        }))
    }

    pub fn attempt(&self) -> Rc<Attempt> {
        self.0.attempt.borrow().clone()
    }

    pub fn database(&self) -> &NativeDatabase {
        &self.0.database
    }

    fn restart(&self) {
        let Endurance {
            largest,
            longest_pause,
            ..
        } = self.0.endurance.get();
        let options = Options {
            largest,
            longest_pause,
            ..Options::default()
        };
        let fresh = Attempt::begin(&self.0.database, self.0.dialect, options);
        let earlier = self.0.attempt.replace(fresh);
        earlier.part();
        self.set_deadline();
    }

    fn start_over(&self) {
        self.0.retries.set(0);
        self.0.pause.set(FIRST_PAUSE);
        self.0.began.set(self.0.database.host().now());
        self.restart();
    }

    fn set_deadline(&self) {
        let seconds = self.0.endurance.get().seconds;
        let deadline = (seconds > 0.0).then(|| {
            let clock = Clock(self.attempt());
            let end = self.0.began.get() + seconds;
            Shared::launch(expire(clock, end, DEADLINE_INTERVAL))
        });
        let earlier = self.0.deadline.replace(deadline);
        drop(earlier);
    }

    pub fn option(&self, code: i32, value: Option<&[u8]>) -> Result<(), Fault> {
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
        self.own_right(&attempt, own);
        let granted = Wish::from(code).granted(parameter, &Outlook(&attempt), TRANSACTION_SIZE);
        let grant = granted.map_err(|refusal| Fault::genuine(refusal.into()))?;
        self.right(&attempt, grant)
    }

    fn own_right(&self, attempt: &Rc<Attempt>, OwnGrant { right, amount }: OwnGrant) {
        let options = attempt.options();
        match right {
            OwnRight::Nothing | OwnRight::ReadWithoutAhead | OwnRight::LogRetries => {}
            OwnRight::UseDuringCommit | OwnRight::RelaxSpecialKeys => {}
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
            OwnRight::LimitRetries => self.0.endurance.set(Endurance {
                most_retries: amount as i32,
                ..self.0.endurance.get()
            }),
            OwnRight::LimitTime => {
                self.0.endurance.set(Endurance {
                    seconds: amount as f64 * MILLISECONDS,
                    ..self.0.endurance.get()
                });
                self.set_deadline();
            }
        }
    }

    fn right(&self, attempt: &Rc<Attempt>, Grant { right, amount }: Grant) -> Result<(), Fault> {
        let options = attempt.options();
        match right {
            Right::StartAtZero => {
                attempt.start_at(NEW_DATABASE);
                self.right(attempt, Right::RiskCausalWrites.into())
            }
            Right::LimitSize => {
                self.0.endurance.set(Endurance {
                    largest: amount,
                    ..self.0.endurance.get()
                });
                attempt.choose(Options {
                    largest: amount,
                    ..options
                });
                Ok(())
            }
            Right::LimitRetryDelay => {
                let longest_pause = amount as f64 * MILLISECONDS;
                self.0.endurance.set(Endurance {
                    longest_pause,
                    ..self.0.endurance.get()
                });
                attempt.choose(Options {
                    longest_pause,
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
        let growth = Growth { longest, ..PAUSES };
        let pause = self.0.pause.get();
        self.0.pause.set(growth.next(pause, code));
        pause * self.0.database.host().uniform()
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
            Retreat::Pause(_) => host.pause(RETRY_DELAY.min(longest), Priority::DEFAULT_ENDPOINT),
        }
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
        API_VERSION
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

    fn loses_commit(&self, _: Manner) -> bool {
        false
    }

    fn lose_commit(&self) {}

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

    fn log_success(&self) {}

    fn start_over(&self) {
        self.transaction.start_over();
    }

    fn discard(&self) {}

    fn complain(&self, _: Fault) {}

    fn retries(&self) -> Retries {
        Retries {
            made: self.transaction.0.retries.get(),
            most: self.transaction.0.endurance.get().most_retries,
        }
    }

    fn keep_retries(&self, made: i32) {
        self.transaction.0.retries.set(made);
    }

    fn recover(&self, fault: Fault) -> Operation<()> {
        self.transaction.rest(fault)
    }

    fn log_retry(&self, _: Fault) {}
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
        let committing = Shared::launch(commit(self.session()));
        async move { committing.promised().await }.boxed_local()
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
