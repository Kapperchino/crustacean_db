use std::{
    future::Future,
    sync::{Arc, Mutex},
    time::Duration,
};

use crustacean_core::{
    error::{ErrorCode, RetryClass},
    version::Version,
};
use tokio::time::{Instant, sleep};

use crate::{
    attempt::{Attempt, Ledger},
    database::{Database, lock},
    dialect::{AfterCommit, AfterFailedRetry},
    tenant::Space,
};

const INITIAL_BACKOFF: Duration = Duration::from_millis(10);
const STALE_READ_PAUSE: Duration = Duration::from_millis(10);
const RESOURCE_BACKOFF_LIMIT: Duration = Duration::from_secs(30);

struct Session {
    attempt: Arc<Attempt>,
    started: Instant,
    retries: u32,
    backoff: Duration,
}

impl Session {
    fn pause(&mut self, error: ErrorCode) -> Duration {
        let limit = self.attempt.options().max_retry_delay;
        match error {
            ErrorCode::TRANSACTION_TOO_OLD | ErrorCode::FUTURE_VERSION => {
                STALE_READ_PAUSE.min(limit)
            }
            ErrorCode::COMMIT_PROXY_MEMORY_LIMIT_EXCEEDED
            | ErrorCode::GRV_PROXY_MEMORY_LIMIT_EXCEEDED => {
                self.back_off(limit.max(RESOURCE_BACKOFF_LIMIT))
            }
            _ => self.back_off(limit),
        }
    }

    fn back_off(&mut self, limit: Duration) -> Duration {
        let pause = self.backoff.min(limit).mul_f64(fastrand::f64());
        self.backoff = (self.backoff * 2).min(limit);
        pause
    }
}

struct Inner {
    database: Database,
    space: Space,
    ledger: Ledger,
    session: Mutex<Session>,
}

impl Inner {
    fn begin(database: &Database, space: &Space, ledger: &Ledger) -> Session {
        let started = Instant::now();
        Session {
            attempt: Attempt::start(
                database.clone(),
                space.clone(),
                ledger.clone(),
                started,
                database.baseline(),
                Vec::new(),
            ),
            started,
            retries: 0,
            backoff: INITIAL_BACKOFF,
        }
    }

    fn current(&self) -> Arc<Attempt> {
        lock(&self.session).attempt.clone()
    }

    fn restart(&self) {
        let session = Self::begin(&self.database, &self.space, &self.ledger);
        let previous = std::mem::replace(&mut *lock(&self.session), session);
        previous.attempt.abandon(ErrorCode::TRANSACTION_CANCELLED);
    }

    fn renew(&self, spent: &Arc<Attempt>) {
        let mut session = lock(&self.session);
        if Arc::ptr_eq(&session.attempt, spent) {
            session.attempt = Attempt::start(
                self.database.clone(),
                self.space.clone(),
                self.ledger.clone(),
                session.started,
                self.database.baseline(),
                spent.carried(),
            );
        }
        drop(session);
        spent.abandon(ErrorCode::TRANSACTION_CANCELLED);
    }

    fn give_up(&self, attempt: &Arc<Attempt>) {
        match self.database.dialect().after_failed_retry {
            AfterFailedRetry::Cancel => attempt.fate().seal(ErrorCode::TRANSACTION_CANCELLED),
            AfterFailedRetry::Restart => self.renew(attempt),
        }
    }

    fn plan_retry(&self, attempt: &Arc<Attempt>, error: ErrorCode) -> Result<Duration, ErrorCode> {
        attempt.fate().verdict()?;
        let planned = {
            let mut session = lock(&self.session);
            let permitted = attempt.options().retry_limit.permits(session.retries);
            session.retries = session.retries.saturating_add(1);
            match (permitted, error, error.retry_class()) {
                (false, _, _) => Err(error),
                (true, ErrorCode::SUCCESS, _) => Err(ErrorCode::CLIENT_INVALID_OPERATION),
                (true, ErrorCode::CLUSTER_VERSION_CHANGED, _) | (true, _, RetryClass::Fatal) => {
                    Err(error)
                }
                (true, _, RetryClass::NotCommitted | RetryClass::MaybeCommitted) => {
                    Ok(session.pause(error))
                }
            }
        };
        planned.inspect_err(|_| self.give_up(attempt))
    }
}

pub struct Transaction(Arc<Inner>);

impl Drop for Transaction {
    fn drop(&mut self) {
        self.attempt().abandon(ErrorCode::TRANSACTION_CANCELLED);
    }
}

impl Transaction {
    pub fn new(database: Database, space: Space) -> Self {
        let ledger = Ledger::default();
        Self(Arc::new(Inner {
            session: Mutex::new(Inner::begin(&database, &space, &ledger)),
            database,
            space,
            ledger,
        }))
    }

    pub fn database(&self) -> &Database {
        &self.0.database
    }

    pub fn attempt(&self) -> Arc<Attempt> {
        self.0.current()
    }

    pub fn committed_version(&self) -> Version {
        lock(&self.0.ledger).committed
    }

    pub fn cancel(&self) {
        self.attempt().fate().seal(ErrorCode::TRANSACTION_CANCELLED);
    }

    pub fn reset(&self) {
        self.0.restart();
    }

    pub fn commit(&self) -> impl Future<Output = Result<(), ErrorCode>> + Send + use<> {
        let inner = self.0.clone();
        let attempt = self.attempt();
        let pending = attempt.begin_commit();
        async move {
            let outcome = pending?.finish().await;
            match (inner.database.dialect().after_commit, outcome) {
                (AfterCommit::Refuse, _) => (),
                (AfterCommit::Restart, Ok(())) => inner.restart(),
                (AfterCommit::Restart, Err(_)) => {
                    let _ = attempt.fate().verdict().map(|_| inner.renew(&attempt));
                }
            }
            outcome
        }
    }

    pub fn on_error(
        &self,
        error: ErrorCode,
    ) -> impl Future<Output = Result<(), ErrorCode>> + Send + use<> {
        let inner = self.0.clone();
        let attempt = self.attempt();
        let planned = inner.plan_retry(&attempt, error);
        async move {
            let pause = planned?;
            attempt
                .fate()
                .guard(async {
                    sleep(pause).await;
                    Ok(())
                })
                .await?;
            inner.renew(&attempt);
            Ok(())
        }
    }
}
