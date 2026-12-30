use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use bytes::Bytes;
use crustacean_backup::database::{Dialect, Rows, Transaction};
use crustacean_core::{error::ErrorCode, key::KeyRange, version::Version};
use crustacean_native_client::{
    commit::Operands,
    write_check::{Content, Judgment, WriteCheck, check_writes, expected},
};
use crustacean_native_network::station::Native;
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Hosted, Operation},
    promise::Promise,
};
use futures::FutureExt;

use crate::{
    attempt::Attempt, database::NativeDatabase, order::Order, submission::Submission,
    transaction::NativeTransaction,
};

struct Claim {
    range: KeyRange,
    value: Option<Bytes>,
}

struct Case {
    database: NativeDatabase,
    attempt: Rc<Attempt>,
    order: Order,
    submission: RefCell<Option<Submission>>,
    told: Promise<()>,
    version: Cell<Version>,
    claims: RefCell<Vec<Claim>>,
    transaction: RefCell<Option<NativeTransaction>>,
    found: RefCell<Rows>,
}

#[derive(Clone)]
struct Inspector(Rc<Case>);

pub fn commit_and_check(attempt: &Rc<Attempt>, order: Order) -> Operation<()> {
    let database = attempt.database().clone();
    let inspector = Inspector(Rc::new(Case {
        database: database.clone(),
        attempt: attempt.clone(),
        submission: RefCell::new(Some(Submission::new(attempt, order.clone()))),
        order,
        told: Promise::default(),
        version: Cell::new(Version::NONE),
        claims: RefCell::default(),
        transaction: RefCell::default(),
        found: RefCell::new(Rows::Complete(Vec::new())),
    }));
    let told = inspector.0.told.promised();
    database.employ(check_writes(inspector));
    told.boxed_local()
}

impl Hosted for Inspector {
    type Host = Native;

    fn host(&self) -> &Native {
        self.0.database.host()
    }
}

impl Case {
    fn claimed(&self) -> Result<Vec<Claim>, Fault> {
        let mutations = self.order.mutations.iter();
        let operands = mutations.map(|mutation| Operands {
            kind: mutation.kind,
            first: &mutation.first,
            second: &mutation.second,
        });
        let claims = expected(operands).into_iter().map(|expected| {
            let range = KeyRange::new(expected.begin.into(), expected.end.into());
            Ok(Claim {
                range: range.map_err(Fault::genuine)?,
                value: match expected.content {
                    Content::Value(value) => Some(Bytes::copy_from_slice(value)),
                    Content::Nothing => None,
                },
            })
        });
        claims.collect()
    }
}

impl WriteCheck for Inspector {
    fn committed(&self) -> Operation<()> {
        let submission = self.0.submission.take();
        async move { submission.ok_or(Fault::INTERNAL)?.submit().await }.boxed_local()
    }

    fn tell(&self, outcome: Result<(), Fault>) {
        self.0.version.set(self.0.attempt.committed());
        self.0.told.settle(outcome);
    }

    fn expect(&self) -> Result<usize, Fault> {
        let transaction = NativeTransaction::begin(&self.0.database, Dialect::Native);
        transaction.attempt().set_version(self.0.version.get())?;
        self.0.transaction.replace(Some(transaction));
        self.0.claims.replace(self.0.claimed()?);
        Ok(self.0.claims.borrow().len())
    }

    fn read(&self, position: usize) -> Operation<()> {
        let case = self.0.clone();
        async move {
            let transaction = case.transaction.borrow().clone().ok_or(Fault::INTERNAL)?;
            let range = case.claims.borrow()[position].range.clone();
            let found = transaction.scan(&range, 1).await?;
            case.found.replace(found);
            Ok(())
        }
        .boxed_local()
    }

    fn judge(&self, position: usize) -> Judgment {
        let claim = &self.0.claims.borrow()[position];
        let found = self.0.found.borrow();
        let (Rows::Complete(rows) | Rows::Limited(rows)) = &*found;
        let failed = Event::new(Severity::Error, c"CheckWritesFailed").unnamed();
        let (complaint, is_right) = match &claim.value {
            None => (
                failed
                    .detail(c"Class", "Clear")
                    .detail(c"KeyBegin", claim.range.begin())
                    .detail(c"KeyEnd", claim.range.end()),
                rows.is_empty(),
            ),
            Some(value) => {
                let row = rows.first();
                let is_right =
                    row.is_some_and(|row| row.key == *claim.range.begin() && row.value == *value);
                let failed = failed
                    .detail(c"Class", "Set")
                    .detail(c"Key", claim.range.begin())
                    .detail(c"Expected", value);
                let failed = match row {
                    Some(row) => failed.detail(c"Actual", &row.value),
                    None => failed.detail(c"Actual", "_Value Missing_"),
                };
                (failed, is_right)
            }
        };
        match is_right {
            true => Judgment::Right,
            false => {
                self.report(complaint);
                Judgment::Wrong
            }
        }
    }

    fn praise(&self) {
        let checked = Event::info(c"CheckWritesSuccess").unnamed();
        self.report(
            checked
                .detail(c"Version", self.0.version.get().0)
                .detail(c"MutationCount", self.0.order.mutations.len())
                .detail(c"CheckedRanges", self.0.claims.borrow().len()),
        );
    }

    fn lament(&self, fault: Fault) {
        let severity = match fault.code {
            ErrorCode::TRANSACTION_TOO_OLD | ErrorCode::FUTURE_VERSION => Severity::Warning,
            _ => Severity::Error,
        };
        let failed = Event::new(severity, c"CheckWritesFailed").unnamed();
        self.report(failed.because(fault));
    }
}
