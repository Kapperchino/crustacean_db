use std::{cell::RefCell, rc::Rc};

use bytes::Bytes;
use crustacean_backup::database::{
    Privilege, Row as Stored, Rows as Scanned, Selection, Transaction,
};
use crustacean_balancing::team::Delivery;
use crustacean_core::{
    error::ErrorCode,
    key::KeyRange,
    version::{Version, Versionstamp},
};
use crustacean_native_client::{
    journey::Shard,
    retreat::CommitFailure,
    submission::{
        CommitRecord, Decoy, Finding, Inquest, Moment, Repetition, Row, Rows, Sighting, Submitter,
        submit,
    },
};
use crustacean_native_network::{service::Interface, station::Native};
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Hosted, Operation},
};
use crustacean_transport::network::Manner;
use crustacean_wire::{
    interface::proxy::{
        CommitCostEstimate, CommitId, CommitTransaction, CommitTransactionRequest,
        ExpireIdempotencyId, ExpiredIdempotencyIds,
    },
    packet::decode,
    reply::ReplyPromise,
    uid::Uid,
};
use futures::{FutureExt, TryFutureExt, future::pending};

use crate::{
    attempt::Attempt,
    chronicle::{Happening, change_of},
    costing::commit_cost,
    mischief::Spot,
    options::{Dump, Keeper, Lock, Options, Place, Quota, Risk, Route},
    order::Order,
    proxies::commit,
    tenant::Domain,
    trail::{self, Trail},
    transaction::NativeTransaction,
    versions::Urgency,
};

const EXPIRED: &[u8] = b"\xff\x02/idmpExpiredVersion";

const LOCK_AWARE: u32 = 1;
const FIRST_IN_BATCH: u32 = 2;
const BYPASSES_QUOTA: u32 = 4;

struct Desk {
    attempt: Rc<Attempt>,
    order: Order,
    placed: RefCell<Order>,
    cost: RefCell<Option<CommitCostEstimate>>,
    domain: RefCell<Domain>,
    options: Options,
    snapshot: RefCell<Version>,
    reply: RefCell<Option<Rc<CommitId>>>,
    began: f64,
    served_by: RefCell<Option<Rc<Interface>>>,
    trail: Trail,
}

#[derive(Clone)]
pub struct Submission(Rc<Desk>);

impl Submission {
    pub fn new(attempt: &Rc<Attempt>, order: Order) -> Self {
        let options = attempt.options();
        let order = match &options.identity {
            Some(id) => order.identified(id),
            None => order,
        };
        let order = match options.writes {
            Risk::Avoided => order.conflicting_with_itself(),
            Risk::Taken => order,
        };
        let host = attempt.database().host();
        let trail = Trail::from(&options.read).branch(host, c"CommitAttachID");
        let submission = Self(Rc::new(Desk {
            attempt: attempt.clone(),
            placed: RefCell::new(order.clone()),
            domain: RefCell::default(),
            cost: RefCell::default(),
            order,
            options,
            snapshot: RefCell::new(Version::NONE),
            reply: RefCell::default(),
            began: attempt.database().host().now(),
            served_by: RefCell::default(),
            trail,
        }));
        if submission.0.options.dump == Dump::Written {
            submission.dump();
        }
        submission
    }

    fn dump(&self) {
        let Uid { first, second } = Uid::random();
        self.report(Event::info(c"TransactionDump").about([first, second]));
        self.0.order.mutations.iter().for_each(|mutation| {
            let event = Event::info(c"TransactionMutation").about([first, second]);
            let change = change_of(mutation);
            self.report(
                event
                    .detail(c"T", i64::from(change.kind.0))
                    .detail(c"P1", &change.first)
                    .detail(c"P2", &change.second),
            );
        });
    }

    fn expire_identity(&self, reply: &CommitId) {
        let desk = &self.0;
        let is_ours = desk.options.keeper == Keeper::Client;
        let served_by = desk.served_by.borrow();
        served_by
            .iter()
            .filter(|_| is_ours)
            .for_each(|proxy: &Rc<Interface>| {
                let expired = ExpireIdempotencyId {
                    commit_version: reply.version,
                    batch_high_byte: (reply.batch >> 8) as u8,
                    tenant: desk.domain.borrow().info(),
                };
                let place = proxy.place().adjusted(commit::EXPIRE_ID);
                place
                    .send(proxy.network(), &expired, Manner::Connecting)
                    .unwrap_or_default();
            });
    }

    pub async fn submit(self) -> Result<(), Fault> {
        submit(self).await
    }

    fn flags(&self) -> u32 {
        let options = &self.0.options;
        let lock = match options.lock {
            Lock::Respected => 0,
            Lock::Ignored | Lock::IgnoredByReads => LOCK_AWARE,
        };
        let place = match options.place {
            Place::Anywhere => 0,
            Place::FirstInBatch => FIRST_IN_BATCH,
        };
        let quota = match options.quota {
            Quota::Respected => 0,
            Quota::Bypassed => BYPASSES_QUOTA,
        };
        lock | place | quota
    }

    fn transaction(&self) -> CommitTransaction {
        let desk = &self.0;
        let placed = desk.placed.borrow().clone();
        placed.transaction(*desk.snapshot.borrow(), desk.options.conflicts)
    }

    fn record(&self, happening: Happening<'_>) {
        let attempt = &self.0.attempt;
        let database = attempt.database();
        attempt
            .chronicle()
            .record(database, self.0.began, happening);
    }

    fn request(&self) -> impl Fn(ReplyPromise<CommitId>) -> CommitTransactionRequest + 'static {
        let desk = &self.0;
        let transaction = self.transaction();
        let flags = self.flags();
        let tenant = desk.domain.borrow().info();
        let identity = desk.options.identity.clone().unwrap_or_default();
        let (span, Trail(debug_id)) = (desk.attempt.span(), desk.trail);
        desk.trail
            .mark(self.host(), trail::COMMIT, "NativeAPI.commit.Before");
        let (cost, tags) = (desk.cost.borrow().clone(), desk.options.packed_tags());
        move |reply| CommitTransactionRequest {
            transaction: transaction.clone(),
            reply,
            flags,
            debug_id,
            cost: cost.clone(),
            tags: tags.clone(),
            span: span.clone(),
            tenant: tenant.clone(),
            idempotency_id: identity.clone(),
        }
    }
}

impl Hosted for Submission {
    type Host = Native;

    fn host(&self) -> &Native {
        self.0.attempt.database().host()
    }
}

impl Submitter for Submission {
    type Decoy = Distraction;
    type Inquest = Investigation;

    fn start(&self) -> Operation<()> {
        let version = self.0.attempt.version_at_risk().promised();
        let desk = self.0.clone();
        async move {
            desk.snapshot.replace(version.await?);
            let domain = desk.attempt.domain().await?;
            desk.placed.replace(desk.order.clone().placed(&domain)?);
            desk.domain.replace(domain);
            Ok(())
        }
        .boxed_local()
    }

    fn misfires(&self, _: Moment) -> bool {
        false
    }

    fn estimate_cost(&self) -> Option<Operation<()>> {
        let options = &self.0.options;
        let is_counted = !options.tags.is_empty() && options.urgency != Urgency::Immediate;
        let desk = self.0.clone();
        is_counted.then(|| {
            async move {
                let cost = commit_cost(desk.attempt.clone(), &desk.order.mutations).await?;
                desk.cost.replace(cost);
                Ok(())
            }
            .boxed_local()
        })
    }

    fn prepare(&self) -> Result<(), Fault> {
        let mischief = self.0.attempt.database().mischief();
        mischief.disturb_commit(self.host())
    }

    fn send(&self) -> Operation<i64> {
        let desk = self.0.clone();
        let request = self.request();
        let proxies = desk.attempt.database().proxies(desk.options.generation);
        async move {
            let proxies = match proxies {
                Some(proxies) => proxies,
                None => pending().await,
            };
            let reply = match (desk.options.route, &proxies.first_commit) {
                (Route::FirstProxy, Some(first)) => {
                    Rc::new(first.attempt(commit::COMMIT, request).await?)
                }
                (Route::FirstProxy, None) => pending().await,
                (Route::AnyProxy, _) => {
                    let delivery = Delivery::AtMostOnce;
                    let asked = proxies
                        .commit
                        .ask_someone(commit::COMMIT, delivery, request);
                    let served = asked.await?;
                    desk.served_by.replace(Some(served.by));
                    served.reply
                }
            };
            let version = reply.version.0;
            let (host, mischief) = {
                let database = desk.attempt.database();
                (database.host(), database.mischief())
            };
            if reply.version != Version::NONE && mischief.strikes(Spot::AfterCommit, host) {
                Err(Fault::genuine(ErrorCode::COMMIT_UNKNOWN_RESULT))?;
            }
            desk.trail
                .mark(host, trail::COMMIT, "NativeAPI.commit.After");
            desk.reply.replace(Some(reply));
            Ok(version)
        }
        .boxed_local()
    }

    fn proxies_changed(&self) -> Operation<()> {
        self.0.attempt.database().proxies_changed().boxed_local()
    }

    fn accept(&self) {
        let reply = self.0.reply.borrow();
        if let Some(reply) = reply.as_ref() {
            self.0.attempt.note_commit(reply.version);
            let database = self.0.attempt.database();
            database.memory().confirm(reply.version, self.0.began);
            self.expire_identity(reply);
            self.stamp(CommitRecord {
                version: reply.version.0,
                batch: reply.batch,
            });
            if self.0.attempt.chronicle().is_open() {
                self.record(Happening::Commit {
                    latency: self.now() - self.0.began,
                    version: reply.version,
                    transaction: &self.transaction(),
                });
            }
        }
    }

    fn reject(&self) {
        let reply = self.0.reply.borrow();
        let indices = reply
            .as_ref()
            .and_then(|reply| reply.conflicting_ranges.clone());
        let reads = &self.0.order.reads;
        let conflicting = indices.into_iter().flatten();
        let ranges = conflicting.filter_map(|index| reads.get(index as usize).cloned());
        self.0.attempt.note_conflicts(ranges.collect());
    }

    fn lament(&self, fault: Fault) {
        if CommitFailure::from(fault.code) == CommitFailure::Unexpected && fault != Fault::CANCELLED
        {
            let failed = Event::new(Severity::Error, c"TryCommitError").unnamed();
            self.report(failed.because(fault));
        }
        if self.0.attempt.chronicle().is_open() {
            self.record(Happening::CommitFailed {
                code: fault.code,
                transaction: &self.transaction(),
            });
        }
    }

    fn repetition(&self) -> Repetition {
        match self.0.options.writes {
            Risk::Taken => Repetition::Harmless,
            Risk::Avoided => Repetition::Harmful,
        }
    }

    fn idempotency_id(&self) -> Option<Bytes> {
        self.0.options.identity.clone()
    }

    fn snapshot(&self) -> i64 {
        self.0.snapshot.borrow().0
    }

    fn decoy(&self) -> Distraction {
        Distraction {
            transaction: self.0.attempt.companion(),
            attempt: self.0.attempt.clone(),
            key: self.0.placed.borrow().overlap().unwrap_or_default(),
        }
    }

    fn inquest(&self) -> Investigation {
        Investigation {
            transaction: self.0.attempt.companion(),
            attempt: self.0.attempt.clone(),
        }
    }

    fn stamp(&self, record: CommitRecord) {
        let stamp = Versionstamp {
            version: Version(record.version),
            batch: record.batch,
        };
        self.0.attempt.note_stamp(stamp);
    }
}

#[derive(Clone)]
pub struct Distraction {
    transaction: NativeTransaction,
    attempt: Rc<Attempt>,
    key: Bytes,
}

impl Hosted for Distraction {
    type Host = Native;

    fn host(&self) -> &Native {
        self.attempt.database().host()
    }
}

impl Distraction {
    fn arrange(&self) -> Result<(), Fault> {
        let range = KeyRange::single(self.key.clone());
        self.transaction.attempt().choose(Options {
            identity: None,
            read: None,
            ..self.attempt.options()
        });
        [
            Privilege::RawAccess,
            Privilege::RiskyWrites,
            Privilege::LockAware,
        ]
        .into_iter()
        .try_for_each(|privilege| self.transaction.claim(privilege))?;
        self.transaction.guard_reads(&range)?;
        self.transaction.guard_writes(&range)
    }
}

impl Decoy for Distraction {
    fn commit(&self, retries: i32) -> Operation<()> {
        self.report(
            Event::info(c"CommitDummyTransaction")
                .unnamed()
                .detail(c"Key", &self.key)
                .detail(c"Retries", i64::from(retries)),
        );
        let arranged = self.arrange();
        let transaction = self.transaction.clone();
        async move {
            arranged?;
            transaction.commit().await
        }
        .boxed_local()
    }

    fn lament(&self, fault: Fault, retries: i32) {
        self.report(
            Event::info(c"CommitDummyTransactionError")
                .unnamed()
                .because(fault)
                .detail(c"Key", &self.key)
                .detail(c"Retries", i64::from(retries)),
        );
    }

    fn recover(&self, fault: Fault) -> Operation<()> {
        self.transaction.recover(fault)
    }
}

#[derive(Clone)]
pub struct Investigation {
    transaction: NativeTransaction,
    attempt: Rc<Attempt>,
}

impl Hosted for Investigation {
    type Host = Native;

    fn host(&self) -> &Native {
        self.attempt.database().host()
    }
}

impl Inquest for Investigation {
    fn expired_version(&self) -> Operation<i64> {
        let transaction = self.transaction.clone();
        async move {
            transaction.claim(Privilege::ReadSystemKeys)?;
            transaction.claim(Privilege::ReadLockAware)?;
            let stored = transaction.get(EXPIRED).await?;
            let expired = stored.map(decode::<ExpiredIdempotencyIds>).transpose();
            expired
                .map(|ids| ids.map_or(0, |ids| ids.expired.0))
                .map_err(|_| Fault::genuine(ErrorCode::SERIALIZATION_FAILED))
        }
        .boxed_local()
    }

    fn read_version(&self) -> Operation<i64> {
        let version = self.transaction.read_version();
        version.map_ok(|version| version.0).boxed_local()
    }

    fn sight(&self, _: Sighting) {}

    fn rows(&self, keys: &Shard) -> Operation<Rows> {
        let range = KeyRange::new(keys.begin.clone(), keys.end.clone());
        let transaction = self.transaction.clone();
        let most = transaction.database().tuning().most_rows;
        async move {
            let selection = Selection {
                rows: Some(most),
                ..Selection::from(&range.map_err(Fault::genuine)?)
            };
            let found = transaction.select(&selection).await?;
            let more = matches!(found, Scanned::Limited(_));
            let row = |row: Stored| Row {
                key: row.key,
                value: row.value,
            };
            Ok(Rows {
                rows: found.every().into_iter().map(row).collect(),
                more,
            })
        }
        .boxed_local()
    }

    fn conclude(&self, _: Finding, _: i32) {}

    fn lament(&self, _: Fault, _: i32) {}

    fn recover(&self, fault: Fault) -> Operation<()> {
        self.transaction.recover(fault)
    }
}
