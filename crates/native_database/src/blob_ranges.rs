use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use bytes::Bytes;
use crustacean_backup::database::{Dialect, Privilege, Transaction};
use crustacean_blob::{
    migration::Phase,
    purge::{Intent, Purge as Extent, Reach},
};
use crustacean_core::{
    error::ErrorCode,
    key::{KeyRange, successor},
    version::Version,
};
use crustacean_granules::{
    manager::ledger::{
        BLOBBED, PURGES, PURGES_CHANGED, RANGES, RANGES_CHANGED, UNBLOBBED, noted_change,
        noted_intent,
    },
    records::{MAPPING, decoded_owner, worker_key},
    regions::{Portion, Regions, assign},
    restoration::{Status, argument_key, command_key, encoded_argument},
};
use crustacean_native_client::{
    admission::Operation as Code,
    blob_ranges::{
        Activity, Alignment, Checking, Flushing, Listing, Marking, Outlasting, Presence, Progress,
        Purge, Remainder, Restoring, Span, Verdict, Verifying, Wish, check, flush, list, mark,
        outlast, purge, restore, verify,
    },
};
use crustacean_native_network::{service::Interface, station::Native};
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Hosted, Operation},
    priority::Priority,
    promise::Promise,
    shared::Shared,
};
use crustacean_tenancy::stored::stored;
use crustacean_wire::{
    domain::Flag,
    interface::{
        blob_worker::{BlobWorkerInterface, FlushGranuleRequest as FlushRequest},
        common::Void,
    },
    reply::ReplyPromise,
    uid::Uid,
};
use futures::{FutureExt, TryFutureExt, future::try_join, future::try_join_all};

use crate::{
    database::NativeDatabase,
    granules::{granules, summaries},
    tenant::{NativeTenant, domain_of},
    transaction::NativeTransaction,
};

const LATEST: Version = Version(-2);
const NEVER: Version = Version(-1);
const GRANULES_PER_CHECK: usize = 10_000;
const CHECKS_PER_LOAD: i32 = 20;
const REST: f64 = 0.1;
const NO_GRANULES: Fault = Fault::genuine(ErrorCode::BLOB_GRANULE_TRANSACTION_TOO_OLD);
const REQUEST_FAILED: Fault = Fault::genuine(ErrorCode::BLOB_GRANULE_REQUEST_FAILED);

type Reply = ReplyPromise<Void>;

fn range(Span { begin, end }: &Span) -> Result<KeyRange, Fault> {
    KeyRange::new(begin.clone(), end.clone()).map_err(Fault::genuine)
}

fn span(range: &KeyRange) -> Span {
    Span {
        begin: range.begin().clone(),
        end: range.end().clone(),
    }
}

fn at(key: &Bytes) -> Result<KeyRange, Fault> {
    KeyRange::new(key.clone(), successor(key)).map_err(Fault::genuine)
}

struct Roll {
    transaction: NativeTransaction,
    left: RefCell<Bytes>,
    end: Bytes,
    rows: i32,
    regions: RefCell<Option<Regions>>,
    kept: RefCell<Vec<KeyRange>>,
}

#[derive(Clone)]
struct Clerk(Rc<Roll>);

impl Hosted for Clerk {
    type Host = Native;

    fn host(&self) -> &Native {
        self.0.transaction.database().host()
    }
}

impl Listing for Clerk {
    fn read(&self) -> Operation<()> {
        let roll = self.0.clone();
        async move {
            let left = KeyRange::new(roll.left.borrow().clone(), roll.end.clone());
            let portion = Portion {
                rows: roll.rows,
                bytes: None,
            };
            let left = left.map_err(Fault::genuine)?;
            let regions = Regions::read_whole(&roll.transaction, RANGES, &left, portion).await?;
            if let Some(last) = regions.boundaries.last() {
                roll.left.replace(last.key.clone());
            }
            roll.regions.replace(Some(regions));
            Ok(())
        }
        .boxed_local()
    }

    fn activities(&self) -> Vec<Activity> {
        let regions = self.0.regions.borrow();
        let boundaries = regions.iter().flat_map(|regions| &regions.boundaries);
        boundaries
            .map(|boundary| match boundary.value.is_empty() {
                true => Activity::Inactive,
                false => Activity::Active,
            })
            .collect()
    }

    fn keep(&self, row: usize) {
        let regions = self.0.regions.borrow();
        let pair = regions.as_ref().and_then(|regions| {
            let [begin, end] = regions.boundaries.get(row..row + 2)? else {
                None?
            };
            KeyRange::new(begin.key.clone(), end.key.clone()).ok()
        });
        self.0.kept.borrow_mut().extend(pair);
    }

    fn remainder(&self) -> Remainder {
        let regions = self.0.regions.borrow();
        let has_more = regions
            .as_ref()
            .is_some_and(|it| it.remainder == crustacean_granules::regions::Remainder::More);
        match has_more {
            true => Remainder::Some,
            false => Remainder::Nothing,
        }
    }
}

async fn blob_ranges(
    transaction: &NativeTransaction,
    within: &KeyRange,
    limit: i32,
) -> Result<Vec<KeyRange>, Fault> {
    transaction.claim(Privilege::SystemKeys)?;
    let clerk = Clerk(Rc::new(Roll {
        transaction: transaction.clone(),
        left: RefCell::new(within.begin().clone()),
        end: within.end().clone(),
        rows: limit.saturating_mul(2).saturating_add(2),
        regions: RefCell::default(),
        kept: RefCell::default(),
    }));
    list(clerk.clone(), limit.max(0) as usize).await?;
    Ok(clerk.0.kept.take())
}

async fn placed(tenant: Option<&NativeTenant>, keys: &KeyRange) -> Result<KeyRange, Fault> {
    domain_of(tenant).await?.range(keys)
}

pub async fn blobbified(
    database: NativeDatabase,
    tenant: Option<NativeTenant>,
    keys: KeyRange,
    limit: i32,
) -> Result<Vec<KeyRange>, Fault> {
    let prefix = domain_of(tenant.as_ref()).await?.prefix();
    let keys = placed(tenant.as_ref(), &keys).await?;
    let transaction = NativeTransaction::begin(&database, Dialect::Native);
    let mut found = blob_ranges(&transaction, &keys, limit).await;
    while let Err(fault) = found {
        transaction.recover(fault).await?;
        found = blob_ranges(&transaction, &keys, limit).await;
    }
    let is_own =
        |range: &KeyRange| range.begin().starts_with(&prefix) && range.end().starts_with(&prefix);
    let own = found?.into_iter().filter(is_own).map(|range| {
        let [begin, end] = [range.begin(), range.end()].map(|key| key.slice(prefix.len()..));
        KeyRange::new(begin, end).map_err(Fault::genuine)
    });
    own.collect()
}

struct Mark {
    transaction: NativeTransaction,
    keys: KeyRange,
    value: &'static [u8],
    found: RefCell<Option<Span>>,
    verdict: Cell<Verdict>,
}

#[derive(Clone)]
struct Marker(Rc<Mark>);

impl Marker {
    fn find(&self, within: Result<KeyRange, Fault>) -> Operation<()> {
        let mark = self.0.clone();
        async move {
            mark.transaction.claim(Privilege::SystemKeys)?;
            mark.transaction.claim(Privilege::FirstInLine)?;
            let found = blob_ranges(&mark.transaction, &within?, 1).await?;
            mark.found.replace(found.first().map(span));
            Ok(())
        }
        .boxed_local()
    }
}

impl Hosted for Marker {
    type Host = Native;

    fn host(&self) -> &Native {
        self.0.transaction.database().host()
    }
}

impl Marking for Marker {
    fn tenant_ready(&self) -> Option<Operation<()>> {
        None
    }

    fn enter_tenant(&self) {}

    fn range(&self) -> Span {
        span(&self.0.keys)
    }

    fn find_begin(&self) -> Operation<()> {
        self.find(Ok(self.0.keys.clone()))
    }

    fn find_end(&self) -> Operation<()> {
        self.find(at(self.0.keys.end()))
    }

    fn found(&self) -> Option<Span> {
        self.0.found.borrow().clone()
    }

    fn write(&self) -> Operation<()> {
        let mark = self.0.clone();
        async move {
            let Mark {
                transaction,
                keys,
                value,
                ..
            } = &*mark;
            let signal = Uid::random().to_string();
            transaction.set(RANGES_CHANGED, signal.as_bytes())?;
            let value = Bytes::from_static(value);
            assign(transaction.clone(), RANGES, keys.clone(), value).await?;
            let change = noted_change(keys, mark.value);
            transaction.change(Code::SetVersionstampedKey, &change.key, &change.value)
        }
        .boxed_local()
    }

    fn write_log(&self) {}

    fn commit(&self) -> Operation<()> {
        self.0.transaction.commit()
    }

    fn recover(&self, fault: Fault) -> Operation<()> {
        self.0.transaction.recover(fault)
    }

    fn settle(&self, verdict: Verdict) {
        self.0.verdict.set(verdict);
    }
}

pub async fn set_blobbified(
    database: NativeDatabase,
    tenant: Option<NativeTenant>,
    keys: KeyRange,
    wish: Wish,
) -> Result<Verdict, Fault> {
    let marker = Marker(Rc::new(Mark {
        keys: placed(tenant.as_ref(), &keys).await?,
        transaction: NativeTransaction::begin(&database, Dialect::ReadsItsWrites),
        value: match wish {
            Wish::Mark => BLOBBED,
            Wish::Clear => UNBLOBBED,
        },
        found: RefCell::default(),
        verdict: Cell::new(Verdict::Refused),
    }));
    mark(marker.clone(), wish).await?;
    Ok(marker.0.verdict.get())
}

pub async fn blobbify_and_wait(
    database: NativeDatabase,
    tenant: Option<NativeTenant>,
    keys: KeyRange,
) -> Result<Verdict, Fault> {
    let marking = set_blobbified(database.clone(), tenant.clone(), keys.clone(), Wish::Mark);
    let verdict = marking.await?;
    let mut checked = match verdict {
        Verdict::Done => NEVER,
        Verdict::Refused => LATEST,
    };
    while checked == NEVER {
        let verifying = verified(database.clone(), tenant.clone(), keys.clone(), Some(LATEST));
        checked = verifying.await?;
        if checked == NEVER {
            let host = database.host();
            host.pause(REST, Priority::DEFAULT_DELAY).await?;
        }
    }
    Ok(verdict)
}

struct Sweep {
    transaction: NativeTransaction,
    keys: KeyRange,
    reach: Reach,
    begin: RefCell<Option<KeyRange>>,
    end: RefCell<Option<KeyRange>>,
    stamp: RefCell<Option<Operation<Bytes>>>,
    key: RefCell<Bytes>,
}

#[derive(Clone)]
struct Sweeper(Rc<Sweep>);

impl Sweeper {
    fn reject(&self, kind: &'static std::ffi::CStr, version: Version) {
        let force = i64::from(self.0.reach == Reach::Everything);
        let event = Event::info(kind).unnamed().detail(c"Version", version.0);
        self.report(event.detail(c"Force", force));
    }
}

impl Hosted for Sweeper {
    type Host = Native;

    fn host(&self) -> &Native {
        self.0.transaction.database().host()
    }
}

impl Purge for Sweeper {
    fn prefer(&self) {
        let claimed = self.0.transaction.claim(Privilege::FirstInLine);
        claimed.unwrap_or_default();
    }

    fn read_version(&self) -> Operation<i64> {
        let version = Transaction::read_version(&self.0.transaction);
        version.map_ok(|version| version.0).boxed_local()
    }

    fn reset(&self) {
        self.0.transaction.reset().unwrap_or_default();
    }

    fn reject_version(&self, version: Version) {
        self.reject(c"PurgeInvalidVersion", version);
    }

    fn tenant_ready(&self) -> Option<Operation<()>> {
        None
    }

    fn enter_tenant(&self) {}

    fn find_edges(&self) -> Operation<()> {
        let sweep = self.0.clone();
        async move {
            let Sweep {
                transaction, keys, ..
            } = &*sweep;
            let privileges = [
                Privilege::SystemKeys,
                Privilege::FirstInLine,
                Privilege::LockAware,
            ];
            privileges
                .into_iter()
                .try_for_each(|privilege| transaction.claim(privilege))?;
            let (first, last) = (at(keys.begin())?, at(keys.end())?);
            let begin = blob_ranges(transaction, &first, 1);
            let end = blob_ranges(transaction, &last, 1);
            let (begin, end) = try_join(begin, end).await?;
            sweep.begin.replace(begin.into_iter().next());
            sweep.end.replace(end.into_iter().next());
            Ok(())
        }
        .boxed_local()
    }

    fn alignment(&self) -> Alignment {
        let Sweep {
            keys, begin, end, ..
        } = &*self.0;
        let crosses = |found: &Option<KeyRange>, edge: &Bytes| {
            found.as_ref().is_some_and(|found| found.begin() < edge)
        };
        let is_crooked =
            crosses(&begin.borrow(), keys.begin()) || crosses(&end.borrow(), keys.end());
        match is_crooked {
            true => Alignment::Crooked,
            false => Alignment::Straight,
        }
    }

    fn reject_range(&self, version: Version) {
        self.reject(c"UnalignedPurge", version);
    }

    fn write(&self, version: Version) {
        let Sweep {
            transaction,
            keys,
            reach,
            stamp,
            ..
        } = &*self.0;
        let intent = noted_intent(&Intent {
            range: keys.clone(),
            purge: Extent {
                until: version,
                reach: *reach,
            },
        });
        let signal = Uid::random().to_string();
        let written = transaction
            .change(Code::SetVersionstampedKey, &intent.key, &intent.value)
            .and_then(|()| transaction.set(PURGES_CHANGED, signal.as_bytes()));
        stamp.replace(Some(match written {
            Ok(()) => transaction.versionstamp(),
            Err(fault) => async move { Err(fault) }.boxed_local(),
        }));
    }

    fn commit(&self) -> Operation<()> {
        self.0.transaction.commit()
    }

    fn learn_key(&self) -> Operation<()> {
        let sweep = self.0.clone();
        async move {
            let stamp = sweep.stamp.take().ok_or(Fault::INTERNAL)?;
            let key = [PURGES, &stamp.await?].concat();
            sweep.key.replace(key.into());
            Ok(())
        }
        .boxed_local()
    }

    fn recover(&self, fault: Fault) -> Operation<()> {
        self.0.transaction.recover(fault)
    }
}

pub async fn purged(
    database: NativeDatabase,
    tenant: Option<NativeTenant>,
    keys: KeyRange,
    version: Version,
    reach: Reach,
) -> Result<Bytes, Fault> {
    let sweeper = Sweeper(Rc::new(Sweep {
        keys: placed(tenant.as_ref(), &keys).await?,
        transaction: NativeTransaction::begin(&database, Dialect::Native),
        reach,
        begin: RefCell::default(),
        end: RefCell::default(),
        stamp: RefCell::default(),
        key: RefCell::default(),
    }));
    purge(sweeper.clone(), version).await?;
    Ok(sweeper.0.key.take())
}

struct Vigil {
    transaction: NativeTransaction,
    key: Bytes,
    presence: Cell<Presence>,
    change: RefCell<Option<Operation<()>>>,
}

#[derive(Clone)]
struct Watchman(Rc<Vigil>);

impl Hosted for Watchman {
    type Host = Native;

    fn host(&self) -> &Native {
        self.0.transaction.database().host()
    }
}

impl Outlasting for Watchman {
    fn read(&self) -> Operation<()> {
        let vigil = self.0.clone();
        async move {
            vigil.transaction.claim(Privilege::SystemKeys)?;
            vigil.transaction.claim(Privilege::FirstInLine)?;
            let value = Transaction::get(&vigil.transaction, &vigil.key).await?;
            vigil.presence.set(match value {
                Some(_) => Presence::Present,
                None => Presence::Absent,
            });
            Ok(())
        }
        .boxed_local()
    }

    fn presence(&self) -> Presence {
        self.0.presence.get()
    }

    fn watch(&self) {
        let watching = Transaction::watch(&self.0.transaction, &self.0.key);
        self.0.change.replace(Some(watching));
    }

    fn commit(&self) -> Operation<()> {
        self.0.transaction.commit()
    }

    fn changed(&self) -> Operation<()> {
        let change = self.0.change.take();
        change.unwrap_or_else(|| async { Err(Fault::INTERNAL) }.boxed_local())
    }

    fn reset(&self) {
        self.0.transaction.reset().unwrap_or_default();
    }

    fn recover(&self, fault: Fault) -> Operation<()> {
        self.0.transaction.recover(fault)
    }
}

pub async fn purge_finished(database: NativeDatabase, key: Bytes) -> Result<(), Fault> {
    let transaction = NativeTransaction::begin(&database, Dialect::ReadsItsWrites);
    outlast(Watchman(Rc::new(Vigil {
        transaction,
        key,
        presence: Cell::new(Presence::Present),
        change: RefCell::default(),
    })))
    .await
}

struct Probe {
    transaction: NativeTransaction,
    keys: KeyRange,
    version: Promise<Version>,
}

#[derive(Clone)]
struct Prober(Rc<Probe>);

impl Hosted for Prober {
    type Host = Native;

    fn host(&self) -> &Native {
        self.0.transaction.database().host()
    }
}

impl Checking for Prober {
    fn read_version(&self) -> Operation<i64> {
        let version = Transaction::read_version(&self.0.transaction);
        version.map_ok(|version| version.0).boxed_local()
    }

    fn summarize(&self, version: Version) -> Operation<()> {
        let attempt = self.0.transaction.attempt();
        let keys = self.0.keys.clone();
        let summaries = summaries(attempt, keys, Some(version), i32::MAX as usize);
        summaries.map_ok(drop).boxed_local()
    }

    fn recover(&self, fault: Fault) -> Operation<()> {
        self.0.transaction.recover(fault)
    }

    fn settle(&self, version: Version) {
        self.0.version.settle(Ok(version));
    }
}

async fn checked(
    database: NativeDatabase,
    keys: KeyRange,
    version: Option<Version>,
) -> Result<Version, Fault> {
    let prober = Prober(Rc::new(Probe {
        transaction: NativeTransaction::begin(&database, Dialect::Native),
        keys,
        version: Promise::default(),
    }));
    check(prober.clone(), version).await?;
    prober.0.version.promised().await
}

struct Inspection {
    transaction: NativeTransaction,
    keys: KeyRange,
    granules: RefCell<Vec<KeyRange>>,
    checks: RefCell<Vec<Shared<Version>>>,
    verified: Cell<Version>,
}

#[derive(Clone)]
struct Inspector(Rc<Inspection>);

impl Hosted for Inspector {
    type Host = Native;

    fn host(&self) -> &Native {
        self.0.transaction.database().host()
    }
}

impl Verifying for Inspector {
    fn read_version(&self) -> Operation<i64> {
        let version = Transaction::read_version(&self.0.transaction);
        version.map_ok(|version| version.0).boxed_local()
    }

    fn reject_version(&self, version: Version) {
        let event = Event::info(c"VerifyBlobInvalidVersion").unnamed();
        self.report(event.detail(c"Version", version.0));
    }

    fn tenant_ready(&self) -> Option<Operation<()>> {
        None
    }

    fn enter_tenant(&self) {}

    fn range(&self) -> Span {
        span(&self.0.keys)
    }

    fn load(&self, begin: &Bytes) -> Operation<()> {
        let inspection = self.0.clone();
        let left = KeyRange::new(begin.clone(), inspection.keys.end().clone());
        async move {
            let left = left.map_err(Fault::genuine)?;
            let limit = GRANULES_PER_CHECK as i32 * CHECKS_PER_LOAD;
            let attempt = inspection.transaction.attempt();
            let found = granules(attempt, left, limit).await?;
            inspection.granules.replace(found);
            Ok(())
        }
        .boxed_local()
    }

    fn granules(&self) -> Vec<Span> {
        self.0.granules.borrow().iter().map(span).collect()
    }

    fn check(&self, span: &Span, version: Option<Version>) {
        let database = self.0.transaction.database().clone();
        let keys = range(span);
        let check = Shared::launch(async move { checked(database, keys?, version).await });
        self.0.checks.borrow_mut().push(check);
    }

    fn checked(&self) -> Operation<i64> {
        let checks = self.0.checks.take();
        async move {
            let outcomes = checks.iter().map(Shared::promised);
            let outcomes = try_join_all(outcomes).await?;
            let last = outcomes.last().copied();
            last.map(|version| version.0).ok_or(Fault::INTERNAL)
        }
        .boxed_local()
    }

    fn recover(&self, fault: Fault) -> Operation<()> {
        self.0.transaction.recover(fault)
    }

    fn settle(&self, version: Version) {
        self.0.verified.set(version);
    }
}

pub async fn verified(
    database: NativeDatabase,
    tenant: Option<NativeTenant>,
    keys: KeyRange,
    version: Option<Version>,
) -> Result<Version, Fault> {
    let inspector = Inspector(Rc::new(Inspection {
        keys: placed(tenant.as_ref(), &keys).await?,
        transaction: NativeTransaction::begin(&database, Dialect::Native),
        granules: RefCell::default(),
        checks: RefCell::default(),
        verified: Cell::new(NEVER),
    }));
    verify(inspector.clone(), version, GRANULES_PER_CHECK).await?;
    Ok(inspector.0.verified.get())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Afterwards {
    Nothing,
    Compact,
}

struct Flush {
    transaction: NativeTransaction,
    keys: KeyRange,
    version: Cell<Option<Version>>,
    compact: Flag,
    left: RefCell<Bytes>,
    verdict: Cell<Verdict>,
}

impl Flush {
    fn request(
        &self,
        range: KeyRange,
        version: Version,
    ) -> impl FnOnce(Reply) -> FlushRequest + use<> {
        let compact_after = self.compact;
        move |reply| FlushRequest {
            manager_epoch: -1,
            range,
            flush_version: version,
            compact_after,
            reply,
        }
    }

    async fn worker_of(&self, owner: &Bytes) -> Result<Interface, Fault> {
        let worker = match owner.is_empty() {
            true => Err(NO_GRANULES),
            false => decoded_owner(owner),
        }?;
        (worker != crustacean_backup::uid::Uid::default())
            .then_some(())
            .ok_or(NO_GRANULES)?;
        let listed = Transaction::get(&self.transaction, &worker_key(worker)).await?;
        let listed = listed.ok_or(REQUEST_FAILED)?;
        let worker: BlobWorkerInterface = stored(&listed)?;
        let database = self.transaction.database();
        let place = database.host().place(&worker.wait_failure);
        Ok(Interface::at(database.network(), place))
    }

    async fn step(&self) -> Result<(), Fault> {
        const FLUSH: u32 = 7;
        let Self { transaction, .. } = self;
        let version = self.version.get().ok_or(Fault::INTERNAL)?;
        let privileges = [
            Privilege::SystemKeys,
            Privilege::FirstInLine,
            Privilege::LockAware,
        ];
        privileges
            .into_iter()
            .try_for_each(|privilege| transaction.claim(privilege))?;
        let left = KeyRange::new(self.left.borrow().clone(), self.keys.end().clone());
        let left = left.map_err(Fault::genuine)?;
        let portion = Portion {
            rows: 64,
            bytes: None,
        };
        let regions = Regions::read(transaction, MAPPING, &left, portion).await?;
        let mut asked = Vec::new();
        for pair in regions.boundaries.windows(2) {
            let worker = self.worker_of(&pair[0].value).await?;
            let range = KeyRange::new(pair[0].key.clone(), pair[1].key.clone());
            let request = self.request(range.map_err(Fault::genuine)?, version);
            let asking = async move { worker.attempt(FLUSH, request).await.map(drop) };
            asked.push((pair[0].key.clone(), Shared::launch(asking)));
        }
        for (begin, answer) in asked {
            let answer = answer.promised().await;
            answer.map_err(|fault| match fault.code {
                ErrorCode::WRONG_SHARD_SERVER
                | ErrorCode::REQUEST_MAYBE_DELIVERED
                | ErrorCode::BROKEN_PROMISE
                | ErrorCode::CONNECTION_FAILED => {
                    self.left.replace(begin);
                    REQUEST_FAILED
                }
                _ => fault,
            })?;
        }
        let reached = regions.boundaries.last().map(|last| last.key.clone());
        self.left.replace(reached.ok_or(Fault::INTERNAL)?);
        Ok(())
    }
}

#[derive(Clone)]
struct Flusher(Rc<Flush>);

impl Hosted for Flusher {
    type Host = Native;

    fn host(&self) -> &Native {
        self.0.transaction.database().host()
    }
}

impl Flushing for Flusher {
    fn tenant_ready(&self) -> Option<Operation<()>> {
        None
    }

    fn enter_tenant(&self) {}

    fn read_version(&self) -> Option<Operation<()>> {
        let flush = self.0.clone();
        let is_unknown = flush.version.get().is_none();
        is_unknown.then(|| {
            async move {
                let version = Transaction::read_version(&flush.transaction).await?;
                flush.version.set(Some(version));
                flush.transaction.reset()
            }
            .boxed_local()
        })
    }

    fn flush(&self) -> Operation<()> {
        let flush = self.0.clone();
        async move {
            while *flush.left.borrow() < *flush.keys.end() {
                if let Err(fault) = flush.step().await {
                    flush.transaction.recover(fault).await?;
                }
            }
            Ok(())
        }
        .boxed_local()
    }

    fn settle(&self, verdict: Verdict) {
        self.0.verdict.set(verdict);
    }
}

pub async fn flushed(
    database: NativeDatabase,
    tenant: Option<NativeTenant>,
    keys: KeyRange,
    version: Option<Version>,
    afterwards: Afterwards,
) -> Result<Verdict, Fault> {
    let keys = placed(tenant.as_ref(), &keys).await?;
    let flusher = Flusher(Rc::new(Flush {
        transaction: NativeTransaction::begin(&database, Dialect::Native),
        left: RefCell::new(keys.begin().clone()),
        keys,
        version: Cell::new(version),
        compact: Flag::from(afterwards == Afterwards::Compact),
        verdict: Cell::new(Verdict::Refused),
    }));
    flush(flusher.clone()).await?;
    Ok(flusher.0.verdict.get())
}

struct Recovery {
    transaction: NativeTransaction,
    keys: KeyRange,
    target: Option<Version>,
    former: RefCell<Option<Bytes>>,
    verdict: Cell<Verdict>,
}

#[derive(Clone)]
struct Restorer(Rc<Recovery>);

impl Hosted for Restorer {
    type Host = Native;

    fn host(&self) -> &Native {
        self.0.transaction.database().host()
    }
}

impl Restoring for Restorer {
    fn read(&self) -> Operation<()> {
        let recovery = self.0.clone();
        async move {
            let transaction = &recovery.transaction;
            transaction.claim(Privilege::SystemKeys)?;
            transaction.claim(Privilege::FirstInLine)?;
            transaction.claim(Privilege::LockAware)?;
            let former = transaction.get(&command_key(&recovery.keys)).await?;
            recovery.former.replace(former);
            Ok(())
        }
        .boxed_local()
    }

    fn progress(&self) -> Result<Progress, Fault> {
        let former = self.0.former.borrow();
        let former = former.as_deref().map(Status::decoded).transpose()?;
        Ok(match former.is_some_and(|former| former.is_unfinished()) {
            true => Progress::Busy,
            false => Progress::Idle,
        })
    }

    fn write(&self) {
        let Recovery {
            transaction,
            keys,
            target,
            ..
        } = &*self.0;
        let command = Status::from(Phase::Init).encoded();
        let written = transaction.set(&command_key(keys), &command);
        let written =
            written.and_then(|()| transaction.set(&argument_key(keys), &encoded_argument(*target)));
        written.unwrap_or_default();
    }

    fn commit(&self) -> Operation<()> {
        self.0.transaction.commit()
    }

    fn recover(&self, fault: Fault) -> Operation<()> {
        self.0.transaction.recover(fault)
    }

    fn settle(&self, verdict: Verdict) {
        self.0.verdict.set(verdict);
    }
}

pub async fn restored(
    database: NativeDatabase,
    keys: KeyRange,
    target: Option<Version>,
) -> Result<Verdict, Fault> {
    let restorer = Restorer(Rc::new(Recovery {
        transaction: NativeTransaction::begin(&database, Dialect::ReadsItsWrites),
        keys,
        target,
        former: RefCell::default(),
        verdict: Cell::new(Verdict::Refused),
    }));
    restore(restorer.clone()).await?;
    Ok(restorer.0.verdict.get())
}
