use bytes::Bytes;
use crustacean_core::{
    error::ErrorCode,
    key::{KeyRange, successor},
    selector::KeySelector,
    version::Version,
};
use crustacean_runtime::{
    event::Severity,
    fault::Fault,
    host::{Host, Odds, Site},
};

use crate::{
    config::Ranges,
    database::{Isolation, Privilege, Rows, Selection, Transaction},
    file::{
        depot::{ACCESS, Depot, Shop},
        legacy::abort_claim,
        records::{JOB, RESTORE_AGENT, Records, claim_of},
        schema::{Collection, Extent, Property, Stored, Tally},
    },
    keys::INVALID,
    packed::{Element, Packed},
    task_bucket::task::Task,
    trace::{blame, unsigned},
    uid::Uid,
    wire::Reader,
};

const LOADED: &[u8] = b"\xff\x02/alog/";
const APPLIED_END: &[u8] = b"\xff/applyMutationsEnd/";
const APPLIED_BEGIN: &[u8] = b"\xff/applyMutationsBegin/";
const ADDED_PREFIX: &[u8] = b"\xff/applyMutationsAddPrefix/";
const REMOVED_PREFIX: &[u8] = b"\xff/applyMutationsRemovePrefix/";
const RANGE_VERSIONS: &[u8] = b"\xff/applyMutationsKeyVersionMap/";
const RANGE_VERSION_COUNT: &[u8] = b"\xff\x02/applyMutationsKeyVersionCount/";
const LOCK: &[u8] = b"\xff/dbLocked";
const LOCK_HEADER: &[u8; 10] = b"0123456789";
const NORMAL_END: &[u8] = b"\xff";
const LOCKED: Fault = Fault::genuine(ErrorCode(1038));
const ONE_RANGE: Site = Site {
    component: "FileBackupAgent",
    number: 6,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RestoreState {
    Uninitialized,
    Queued,
    Starting,
    Running,
    Completed,
    Aborted,
}

const STATES: [RestoreState; 6] = [
    RestoreState::Uninitialized,
    RestoreState::Queued,
    RestoreState::Starting,
    RestoreState::Running,
    RestoreState::Completed,
    RestoreState::Aborted,
];

impl RestoreState {
    pub fn is_runnable(self) -> bool {
        match self {
            Self::Queued | Self::Starting | Self::Running => true,
            Self::Uninitialized | Self::Completed | Self::Aborted => false,
        }
    }

    pub fn text(self) -> &'static str {
        match self {
            Self::Uninitialized => "unitialized",
            Self::Queued => "queued",
            Self::Starting => "starting",
            Self::Running => "running",
            Self::Completed => "completed",
            Self::Aborted => "aborted",
        }
    }
}

impl Stored for RestoreState {
    fn packed(&self) -> Bytes {
        (*self as i64).packed()
    }

    fn unpacked(value: &Bytes) -> Result<Self, Fault> {
        let number = i64::unpacked(value)?;
        STATES
            .into_iter()
            .find(|state| *state as i64 == number)
            .ok_or_else(|| Fault::violated("a restore state is known"))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FileKind {
    Log,
    Range,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RestoreFile {
    pub version: Version,
    pub name: Bytes,
    pub kind: FileKind,
    pub bytes: i64,
    pub block_bytes: i64,
    pub end: Version,
}

impl RestoreFile {
    pub fn first_at(version: Version, name: Bytes) -> Self {
        Self {
            version,
            name,
            kind: FileKind::Log,
            bytes: 0,
            block_bytes: 0,
            end: INVALID,
        }
    }

    pub fn label(&self) -> String {
        String::from_utf8_lossy(&self.name).into_owned()
    }

    pub fn blocks(&self) -> Result<i64, Fault> {
        (self.bytes + self.block_bytes - 1)
            .checked_div(self.block_bytes)
            .ok_or_else(|| Fault::violated("a restore file has a block size"))
    }
}

impl Stored for RestoreFile {
    fn packed(&self) -> Bytes {
        Bytes::from(&Packed(vec![
            Element::Number(self.version.0),
            Element::Text(self.name.clone()),
            Element::Number(i64::from(self.kind == FileKind::Range)),
            Element::Number(self.bytes),
            Element::Number(self.block_bytes),
            Element::Number(self.end.0),
        ]))
    }

    fn unpacked(value: &Bytes) -> Result<Self, Fault> {
        let file = Packed::try_from(value)?;
        Ok(Self {
            version: Version(file.element(0)?.number()?),
            name: file.element(1)?.text()?.clone(),
            kind: match file.element(2)?.number()? {
                0 => FileKind::Log,
                _ => FileKind::Range,
            },
            bytes: file.element(3)?.number()?,
            block_bytes: file.element(4)?.number()?,
            end: Version(file.element(5)?.number()?),
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RangeVersions {
    Kept,
    Cleared,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RestoreRecords(pub Records);

impl RestoreRecords {
    pub fn of(job: Uid) -> Self {
        Self(Records::of(RESTORE_AGENT, job))
    }

    pub fn of_task(task: &impl Task) -> Result<Self, Fault> {
        JOB.demand(task).map(Self::of)
    }

    pub fn job(&self) -> Uid {
        self.0.job
    }

    pub fn state(&self) -> Property<RestoreState> {
        self.0.property("stateEnum")
    }

    pub fn added_prefix(&self) -> Property<Bytes> {
        self.0.property("addPrefix")
    }

    pub fn removed_prefix(&self) -> Property<Bytes> {
        self.0.property("removePrefix")
    }

    pub fn applies_only_logs(&self) -> Property<bool> {
        self.0.property("onlyApplyMutationLogs")
    }

    pub fn takes_inconsistent_snapshot(&self) -> Property<bool> {
        self.0.property("inconsistentSnapshotOnly")
    }

    pub fn unlocks_afterwards(&self) -> Property<bool> {
        self.0.property("unlockDBAfterRestore")
    }

    pub fn batch_milestone(&self) -> Property<Bytes> {
        self.0.property("batchFuture")
    }

    pub fn begin(&self) -> Property<Version> {
        self.0.property("beginVersion")
    }

    pub fn version(&self) -> Property<Version> {
        self.0.property("restoreVersion")
    }

    pub fn source_address(&self) -> Property<Bytes> {
        self.0.property("sourceContainer")
    }

    pub fn first_consistent(&self) -> Property<Version> {
        self.0.property("firstConsistentVersion")
    }

    pub fn container(&self) -> Bytes {
        self.source_address().key
    }

    pub fn bytes_written(&self) -> Tally {
        self.0.tally("bytesWritten")
    }

    pub fn blocks_dispatched(&self) -> Tally {
        self.0.tally("filesBlocksDispatched")
    }

    pub fn blocks_finished(&self) -> Tally {
        self.0.tally("fileBlocksFinished")
    }

    pub fn file_count(&self) -> Tally {
        self.0.tally("fileCount")
    }

    pub fn block_count(&self) -> Tally {
        self.0.tally("fileBlockCount")
    }

    pub fn files(&self) -> Collection<RestoreFile> {
        self.0.collection("fileSet")
    }

    pub fn loaded_logs(&self) -> Bytes {
        self.own(LOADED)
    }

    pub fn range_versions(&self) -> Bytes {
        self.own(RANGE_VERSIONS)
    }

    fn own(&self, prefix: &[u8]) -> Bytes {
        [prefix, &self.job().bytes()].concat().into()
    }

    pub async fn ranges<D: Depot>(
        &self,
        shop: &Shop<D>,
        transaction: &impl Transaction,
    ) -> Result<Vec<KeyRange>, Fault> {
        let rows = match shop.host().misbehaves(ONE_RANGE, Odds::Usual) {
            true => 1,
            false => shop.knobs().restore_ranges as usize,
        };
        let listed = self.0.collection::<KeyRange>("restoreRangeSet");
        let mut ranges: Vec<KeyRange> = Vec::new();
        let mut extent = Extent::Part;
        while extent == Extent::Part {
            let from = ranges
                .last()
                .map(|last| KeyRange::new(last.begin().clone(), successor(last.end())))
                .transpose()
                .map_err(Fault::genuine)?;
            let listing = listed.list(transaction, from.as_ref(), rows).await?;
            ranges.extend(listing.items);
            extent = listing.extent;
        }
        match ranges.is_empty() {
            false => Ok(ranges),
            true => self.older_ranges(transaction).await,
        }
    }

    async fn older_ranges(&self, transaction: &impl Transaction) -> Result<Vec<KeyRange>, Fault> {
        let several = self.0.property::<Ranges>("restoreRanges");
        match several.get(transaction).await? {
            Some(Ranges(ranges)) if !ranges.is_empty() => Ok(ranges),
            _ => {
                let one = self.0.property::<KeyRange>("restoreRange");
                let nothing = KeyRange::new(Bytes::new(), Bytes::new()).map_err(Fault::genuine)?;
                Ok(vec![one.get(transaction).await?.unwrap_or(nothing)])
            }
        }
    }

    pub async fn lag(&self, transaction: &impl Transaction) -> Result<i64, Fault> {
        let keys = [self.own(APPLIED_BEGIN), self.own(APPLIED_END)];
        let [begin, end] = &keys;
        let bounds = futures::try_join!(transaction.glance(begin), transaction.glance(end))?;
        match bounds {
            (Some(begin), Some(end)) => {
                let [begin, end] = [begin, end].map(|value| Reader::new(&value).version());
                Ok(end?.0 - begin?.0)
            }
            _ => Ok(0),
        }
    }

    pub async fn applied_until(&self, transaction: &impl Transaction) -> Result<Version, Fault> {
        match transaction.get(&self.own(APPLIED_BEGIN)).await? {
            Some(value) => Reader::new(&value).version(),
            None => Ok(Version(0)),
        }
    }

    pub fn begin_applying_at(
        &self,
        transaction: &impl Transaction,
        Version(begin): Version,
    ) -> Result<(), Fault> {
        transaction.set(&self.own(APPLIED_BEGIN), &begin.to_le_bytes())
    }

    pub fn apply_until(
        &self,
        transaction: &impl Transaction,
        Version(end): Version,
    ) -> Result<(), Fault> {
        transaction.set(&self.own(APPLIED_END), &end.to_le_bytes())
    }

    pub fn prepare_applying(
        &self,
        transaction: &impl Transaction,
        moving: &super::moving::Moving,
        versions: RangeVersions,
    ) -> Result<(), Fault> {
        self.added_prefix().set(transaction, &moving.added)?;
        self.removed_prefix().set(transaction, &moving.removed)?;
        self.stop_applying(transaction, versions)?;
        transaction.set(&self.own(ADDED_PREFIX), &moving.added)?;
        transaction.set(&self.own(REMOVED_PREFIX), &moving.removed)?;
        match versions {
            RangeVersions::Kept => Ok(()),
            RangeVersions::Cleared => {
                transaction.set(&self.own(RANGE_VERSION_COUNT), &0_i64.to_le_bytes())?;
                transaction.set(&self.own(RANGE_VERSIONS), &INVALID.0.to_le_bytes())
            }
        }
    }

    pub fn forget_range_versions(&self, transaction: &impl Transaction) -> Result<(), Fault> {
        let versions = self.own(RANGE_VERSIONS);
        transaction.clear(&KeyRange::starting_with(versions.clone()))?;
        transaction.set(&self.own(RANGE_VERSION_COUNT), &0_i64.to_le_bytes())?;
        transaction.set(&versions, &INVALID.0.to_le_bytes())?;
        [APPLIED_END, APPLIED_BEGIN]
            .iter()
            .try_for_each(|prefix| transaction.clear(&KeyRange::single(self.own(prefix))))
    }

    pub fn stop_applying(
        &self,
        transaction: &impl Transaction,
        versions: RangeVersions,
    ) -> Result<(), Fault> {
        transaction.claim(Privilege::FirstProxy)?;
        let forget = |prefix| transaction.clear(&KeyRange::single(self.own(prefix)));
        let forget_all = |prefix| transaction.clear(&KeyRange::starting_with(self.own(prefix)));
        forget(ADDED_PREFIX)?;
        forget(REMOVED_PREFIX)?;
        match versions {
            RangeVersions::Kept => forget_all(LOADED),
            RangeVersions::Cleared => {
                forget(RANGE_VERSION_COUNT)?;
                forget_all(RANGE_VERSIONS)?;
                forget_all(LOADED)?;
                forget(APPLIED_END)?;
                forget(APPLIED_BEGIN)
            }
        }
    }
}

pub async fn abort_restore(
    transaction: &impl Transaction,
    tag: &Bytes,
) -> Result<RestoreState, Fault> {
    ACCESS
        .into_iter()
        .chain([Privilege::FirstProxy])
        .try_for_each(|privilege| transaction.claim(privilege))?;
    match claim_of(RESTORE_AGENT, tag).get(transaction).await? {
        None => Ok(RestoreState::Uninitialized),
        Some(claim) => {
            let records = RestoreRecords::of(claim.job);
            let state = records.state().get(transaction).await?;
            match state.unwrap_or(RestoreState::Uninitialized) {
                state if !state.is_runnable() => Ok(state),
                _ => {
                    records.state().set(transaction, &RestoreState::Aborted)?;
                    records.stop_applying(transaction, RangeVersions::Cleared)?;
                    abort_claim(transaction, RESTORE_AGENT, tag).await?;
                    unlock(transaction, claim.job).await?;
                    Ok(RestoreState::Aborted)
                }
            }
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Lock {
    Absent,
    Own,
}

async fn lock_of(transaction: &impl Transaction, job: Uid) -> Result<Lock, Fault> {
    ACCESS
        .iter()
        .try_for_each(|privilege| transaction.claim(*privilege))?;
    match transaction.get(LOCK).await? {
        None => Ok(Lock::Absent),
        Some(lock) => {
            let mut reader = Reader::new(&lock);
            reader.bytes(LOCK_HEADER.len())?;
            match Uid::read(&mut reader)? == job {
                true => Ok(Lock::Own),
                false => Err(LOCKED),
            }
        }
    }
}

pub async fn check_lock(transaction: &impl Transaction, job: Uid) -> Result<(), Fault> {
    lock_of(transaction, job).await.map(|_| ())
}

pub async fn lock(transaction: &impl Transaction, job: Uid) -> Result<(), Fault> {
    match lock_of(transaction, job).await? {
        Lock::Own => Ok(()),
        Lock::Absent => {
            let value = [LOCK_HEADER.as_ref(), &job.bytes(), &[0; 4]].concat();
            transaction.stamp(LOCK, &value)?;
            transaction.guard_writes(
                &KeyRange::new(Bytes::new(), Bytes::from_static(NORMAL_END))
                    .map_err(Fault::genuine)?,
            )
        }
    }
}

pub async fn unlock(transaction: &impl Transaction, job: Uid) -> Result<(), Fault> {
    match lock_of(transaction, job).await? {
        Lock::Absent => Ok(()),
        Lock::Own => transaction.clear(&KeyRange::single(Bytes::from_static(LOCK))),
    }
}

pub async fn set_range(
    transaction: impl Transaction,
    prefix: Bytes,
    range: KeyRange,
    value: [u8; 8],
) -> Result<(), Fault> {
    let [begin, end] =
        [range.begin(), range.end()].map(|key| Bytes::from([prefix.as_ref(), key].concat()));
    let selection = Selection {
        begin: KeySelector::last_at_or_before(end.clone()),
        end: KeySelector::first_after(end.clone()),
        rows: Some(1),
        isolation: Isolation::Snapshot,
        ..Selection::from(&range)
    };
    let (Rows::Complete(rows) | Rows::Limited(rows)) = transaction.select(&selection).await?;
    let old = rows.first().filter(|row| row.key.starts_with(&prefix));
    let read_from = old.map_or(prefix.clone(), |row| row.key.clone());
    let guarded = KeyRange::new(read_from, successor(&end)).map_err(Fault::genuine)?;
    transaction.guard_reads(&guarded)?;
    transaction.clear(&KeyRange::new(begin.clone(), end.clone()).map_err(Fault::genuine)?)?;
    transaction.set(&begin, &value)?;
    transaction.set(&end, old.map_or(b"", |row| row.value.as_ref()))
}

pub async fn blame_restore<D: Depot>(
    shop: &Shop<D>,
    database: &D::Database,
    records: &RestoreRecords,
    fault: Fault,
    message: String,
) -> Result<(), Fault> {
    match records.job().is_valid() {
        false => {
            blame(
                shop.host(),
                unsigned(Severity::Error, c"FileRestoreErrorNoUID").detail(c"Description", message),
                fault,
            );
            Ok(())
        }
        true => {
            blame(
                shop.host(),
                unsigned(Severity::Warning, c"FileRestoreError")
                    .detail(c"RestoreUID", records.job())
                    .detail(c"Description", message.clone())
                    .detail(c"TaskInstance", 0_i64),
                fault,
            );
            shop.record_error(database, &records.0, fault, message)
                .await
        }
    }
}
