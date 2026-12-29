use std::{cell::Cell, rc::Rc};

use bytes::Bytes;
use crustacean_backup::{
    database::{Database, Dialect, Privilege, Rows, Transaction, persevere},
    uid::Uid,
};
use crustacean_blob::{
    chunker::ChunkBytes,
    container::{Cipher, Contents, Filter, Wrapping},
    deltas,
    evaluation::Stamp,
    fence::Lock,
    inheritance::{Heir, Stage, Step},
    lineage::GranuleId,
    snapshot::{self, Arrangement},
};
use crustacean_core::{error::ErrorCode, interval::Interval, key::KeyRange, version::Version};
use crustacean_management::{
    feed::{self, Change},
    office::Office,
};
use crustacean_runtime::{
    event::{Event, Repetition, Severity},
    eventual::Eventual,
    fault::Fault,
    host::Setting,
    priority::Priority,
};

use crate::{
    cipher::CipherKeys,
    depot::{Opener, Placement, Store},
    records::{
        CipherNote, FileKey, Inheritance, Kind, Lease, SplitKey, StoredFile, encoded_history,
        encoded_stage, feed_key, history_key,
    },
    rows::{Gathered, RowPage},
    tenants::Directory,
    worker::{
        compaction::ask_for_split,
        desk::{Desk, Place, give_way},
        world::{Batch, Budget, Counter, EarlyStop, Latency, Recent, Work, World},
    },
};

const PRIVILEGES: &[Privilege] = &[
    Privilege::SystemKeys,
    Privilege::FirstInLine,
    Privilege::LockAware,
];
const MANY_HEIRS: usize = 10_000;
const FILTER_ODDS: f64 = 0.1;
const OVERSIZED: i64 = 5;
const HOPELESS: i64 = 3;
const LARGE: i64 = 2;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Title {
    pub range: KeyRange,
    pub granule: GranuleId,
    pub stamp: Stamp,
}

pub struct Reservation<W: World> {
    desk: Rc<Desk<W>>,
    budget: Budget,
    amount: i64,
}

impl<W: World> Reservation<W> {
    pub fn new(desk: Rc<Desk<W>>, budget: Budget, amount: i64) -> Self {
        Self {
            desk,
            budget,
            amount,
        }
    }
}

impl<W: World> Drop for Reservation<W> {
    fn drop(&mut self) {
        self.desk.world.give_back(self.budget, self.amount);
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fate {
    Unlisted,
    Listed,
}

struct Upload<W: World> {
    desk: Rc<Desk<W>>,
    placement: Placement<StoreOf<W>>,
    fate: Cell<Fate>,
}

type StoreOf<W> = <<W as Directory>::Opener as Opener>::Store;

impl<W: World> Drop for Upload<W> {
    fn drop(&mut self) {
        let _ = self.withdraw();
    }
}

impl<W: World> Upload<W> {
    fn new(desk: &Rc<Desk<W>>, placement: Placement<StoreOf<W>>) -> Self {
        Self {
            desk: desk.clone(),
            placement,
            fate: Cell::new(Fate::Unlisted),
        }
    }

    fn withdraw(&self) -> Result<(), Fault> {
        match self.fate.replace(Fate::Listed) {
            Fate::Listed => Ok(()),
            Fate::Unlisted => {
                self.desk.world.count(Counter::Deletes, 1);
                let deletion = self.placement.store.delete(&self.placement.name)?;
                self.desk.crew.rely_on(deletion);
                Ok(())
            }
        }
    }

    async fn oversee<T>(
        &self,
        listing: impl Future<Output = Result<T, Fault>>,
    ) -> Result<T, Fault> {
        match listing.await {
            Ok(listed) => Ok(listed),
            Err(fault) => {
                self.withdraw()?;
                Err(fault)
            }
        }
    }
}

fn joined(contents: &Contents) -> Bytes {
    contents.parts().concat().into()
}

impl<W: World> Desk<W> {
    fn file_name(&self, granule: GranuleId, version: Version, kind: Kind) -> String {
        let [random, worker] =
            [self.world.office().unique_id(), self.id()].map(|id| format!("{:08x}", id.0[0] >> 32));
        let granule = granule.0[0];
        let Version(version) = version;
        let suffix = kind.suffix();
        format!("{random}_{worker}_{granule:016x}_V{version}{suffix}")
    }

    fn filter(&self) -> Option<Filter> {
        self.knobs
            .filter
            .map(|filter| match self.mishap(1, FILTER_ODDS) {
                true => self.world.random_filter(),
                false => filter,
            })
    }

    fn wrapped(
        &self,
        keys: Option<&CipherKeys>,
        write: impl FnOnce(Wrapping) -> Result<Contents, ErrorCode>,
    ) -> Result<Bytes, Fault> {
        let cipher = keys.map(|keys| self.world.cipher(keys));
        let wrapping = Wrapping {
            filter: self.filter(),
            zstd: &self.world,
            cipher: cipher.as_ref().map(|cipher| cipher as &dyn Cipher),
        };
        write(wrapping)
            .map(|contents| joined(&contents))
            .map_err(Fault::genuine)
    }

    async fn upload(
        &self,
        place: &Place<W>,
        name: String,
        contents: Bytes,
        kind: Kind,
    ) -> Result<Placement<StoreOf<W>>, Fault> {
        let stored_bytes = contents.len();
        let placement = place.place(&self.world, name);
        let started = self.world.timer();
        placement.write(contents, self.knobs.upload).await?;
        let (files, bytes, latency) = match kind {
            Kind::Snapshot => (
                Counter::SnapshotFiles,
                Counter::SnapshotBytes,
                Latency::SnapshotWrite,
            ),
            Kind::Delta => (
                Counter::DeltaFiles,
                Counter::DeltaBytes,
                Latency::DeltaWrite,
            ),
        };
        self.world.count(Counter::Puts, 1);
        self.world.count(files, 1);
        self.world.count(bytes, stored_bytes as i64);
        self.world.measure(latency, self.world.timer() - started);
        Ok(placement)
    }

    fn count_packing(&self, logical_bytes: usize, stored_bytes: usize) {
        self.world.count(Counter::RawBytes, logical_bytes as i64);
        self.world.count(Counter::PackedBytes, stored_bytes as i64);
    }
}

pub async fn confirm_lease(transaction: &impl Transaction, title: &Title) -> Result<(), Fault> {
    let key = Lease::key(&title.range);
    let lease = transaction.get(&key).await?;
    let conflict = Fault::genuine(ErrorCode::GRANULE_ASSIGNMENT_CONFLICT);
    let lease = Lease::decoded(&lease.ok_or(conflict)?)?;
    match Lock::new(title.stamp, lease.stamp).map_err(Fault::genuine)? {
        Lock::Lost => Err(conflict),
        Lock::Held => transaction.guard_reads(&KeyRange::single(key)),
    }
}

fn stage_code(stage: Stage) -> u32 {
    match stage {
        Stage::Initialized => 1,
        Stage::Assigned => 2,
        Stage::Done => 3,
        Stage::Unrecognized => 4,
    }
}

pub async fn inherit<W: World>(
    desk: &Desk<W>,
    transaction: &Work<W>,
    parent: GranuleId,
    child: GranuleId,
    stage: Stage,
) -> Result<(), Fault> {
    let every = SplitKey::all_of(parent);
    let most = desk.knobs.split_fanout;
    let heirs = transaction.scan(&every, most + 1).await?;
    transaction.guard_writes(&every)?;
    let heirs = match heirs {
        Rows::Complete(heirs) if heirs.len() <= most => heirs,
        _ => transaction.scan(&every, MANY_HEIRS).await?.complete()?,
    };
    let heirs = heirs
        .iter()
        .map(|row| {
            let key = SplitKey::decoded(&row.key)?;
            match key.parent == parent {
                true => Ok(Heir {
                    id: key.child,
                    stage: Inheritance::decoded(&row.value)?.stage,
                }),
                false => Err(Fault::violated("heirs belong to one parent")),
            }
        })
        .collect::<Result<Vec<_>, Fault>>()?;
    let nowhere = KeyRange::everything().until(&Bytes::new());
    let change = async |change| {
        let id = feed_key(parent);
        feed::update(desk.world.office(), transaction, &id, change, &nowhere).await
    };
    let own = SplitKey { parent, child }.encoded();
    let advance = || transaction.stamp(&own, &encoded_stage(stage_code(stage)));
    match Step::new(&heirs, child, stage).map_err(Fault::genuine)? {
        Step::Settled | Step::Stale => Ok(()),
        Step::RetireParent => {
            change(Change::Destroy).await?;
            transaction.clear(&every)
        }
        Step::StopParent => {
            advance()?;
            change(Change::Stop).await
        }
        Step::Advance => advance(),
    }
}

pub struct DeltaDraft<W: World> {
    pub title: Title,
    pub deltas: Vec<Recent<W>>,
    pub until: Version,
    pub previous: Eventual<StoredFile>,
    pub committed: Eventual<()>,
    pub leaves: Option<GranuleId>,
    pub room: Eventual<()>,
    pub budget: i64,
}

pub async fn write_deltas<W: World>(
    desk: Rc<Desk<W>>,
    place: Place<W>,
    draft: DeltaDraft<W>,
) -> Result<StoredFile, Fault> {
    let DeltaDraft {
        title,
        deltas,
        until,
        previous,
        committed,
        leaves,
        room,
        budget,
    } = draft;
    room.clone().await?;
    let reservation = Reservation::new(desk.clone(), Budget::DeltaWrites, budget);
    let world = &desk.world;
    world
        .pause(0.0, Priority::BLOB_WORKER_UPDATE_STORAGE)
        .await?;
    let name = desk.file_name(title.granule, until, Kind::Delta);
    let keys = desk.new_keys(&title.range).await?;
    let contents = packed_deltas(&desk, &deltas, &title.range, keys.as_ref())?;
    let logical_bytes = deltas.iter().map(|delta| delta.logical_bytes).sum();
    let stored_bytes = contents.len();
    desk.count_packing(logical_bytes, stored_bytes);
    drop(deltas);
    let placement = desk.upload(&place, name, contents, Kind::Delta).await?;
    drop(reservation);
    let file = StoredFile::whole(
        until,
        Bytes::copy_from_slice(placement.name.as_bytes()),
        stored_bytes,
        logical_bytes,
        keys.as_ref().map(CipherNote::from),
    );
    let upload = Upload::new(&desk, placement);
    let started = world.timer();
    let listing = async {
        committed.clone().await?;
        previous.clone().await?;
        world.pause(0.0, Priority::BLOB_WORKER_UPDATE_FDB).await?;
        let transaction = world.database().begin(Dialect::ReadsItsWrites);
        persevere(&transaction, PRIVILEGES, async |transaction| {
            confirm_lease(transaction, &title).await?;
            upload.fate.set(Fate::Listed);
            let key = FileKey {
                granule: title.granule,
                version: until,
                kind: Kind::Delta,
            };
            transaction.set(&key.encoded(), &file.encoded(desk.knobs.sizing))?;
            settle_inheritance(&desk, transaction, leaves, title.granule).await?;
            transaction.commit().await?;
            desk.note_grv(transaction.read_version().await?);
            desk.risk_restart(2).await?;
            desk.risk_delay(3, 0.01).await?;
            world.measure(Latency::DeltaUpdate, world.timer() - started);
            Ok(())
        })
        .await
    };
    upload.oversee(listing).await?;
    Ok(file)
}

fn packed_deltas<W: World>(
    desk: &Desk<W>,
    deltas: &[Recent<W>],
    range: &KeyRange,
    keys: Option<&CipherKeys>,
) -> Result<Bytes, Fault> {
    let mutations = deltas
        .iter()
        .map(|delta| delta.batch.mutations(delta.place))
        .collect::<Result<Vec<_>, _>>()?
        .concat();
    let range = Interval::new(range.begin(), range.end()).map_err(Fault::genuine)?;
    let chunk = ChunkBytes(desk.knobs.delta_chunk_bytes);
    desk.wrapped(keys, |wrapping| match deltas {
        [] => deltas::write_empty(wrapping),
        _ => deltas::write(&mutations, range, chunk, wrapping),
    })
}

async fn settle_inheritance<W: World>(
    desk: &Desk<W>,
    transaction: &Work<W>,
    leaves: Option<GranuleId>,
    granule: GranuleId,
) -> Result<(), Fault> {
    match leaves {
        Some(parent) => {
            let beneath = desk.world.beneath(transaction);
            inherit(desk, &beneath, parent, granule, Stage::Done).await
        }
        None => Ok(()),
    }
}

pub struct ExtensionDraft {
    pub title: Title,
    pub since: Version,
    pub until: Version,
    pub previous: Eventual<StoredFile>,
    pub committed: Eventual<()>,
    pub leaves: Option<GranuleId>,
}

pub async fn extend_deltas<W: World>(
    desk: Rc<Desk<W>>,
    draft: ExtensionDraft,
) -> Result<StoredFile, Fault> {
    let world = &desk.world;
    let title = &draft.title;
    match draft.since < draft.until {
        true => Ok(()),
        false => Err(Fault::violated("an extension reaches further")),
    }?;
    world
        .pause(0.0, Priority::BLOB_WORKER_UPDATE_STORAGE)
        .await?;
    draft.committed.clone().await?;
    draft.previous.clone().await?;
    world.pause(0.0, Priority::BLOB_WORKER_UPDATE_FDB).await?;
    let [former, extended] = [draft.since, draft.until].map(|version| {
        FileKey {
            granule: title.granule,
            version,
            kind: Kind::Delta,
        }
        .encoded()
    });
    let known: Cell<Option<Bytes>> = Cell::new(None);
    let transaction = world.database().begin(Dialect::ReadsItsWrites);
    persevere(&transaction, PRIVILEGES, async |transaction| {
        confirm_lease(transaction, title).await?;
        let stored = match known.take() {
            Some(stored) => {
                known.set(Some(stored.clone()));
                transaction.guard_reads(&KeyRange::single(former.clone()))?;
                stored
            }
            None => {
                let stored = transaction.get(&former).await?;
                if stored.is_none() {
                    world.report(
                        Event::info(c"MissingFileEmptyWrite")
                            .detail(c"Granule", &title.range)
                            .detail(c"PrevVersion", draft.since.0)
                            .detail(c"CurrentVersion", draft.until.0)
                            .detail(c"PrevKey", &former)
                            .detail(c"NewKey", &extended),
                    );
                }
                let stored =
                    stored.ok_or_else(|| Fault::violated("the extended file is listed"))?;
                known.set(Some(stored.clone()));
                stored
            }
        };
        transaction.clear(&KeyRange::single(former.clone()))?;
        transaction.set(&extended, &stored)?;
        settle_inheritance(&desk, transaction, draft.leaves, title.granule).await?;
        transaction.commit().await?;
        desk.note_grv(transaction.read_version().await?);
        desk.risk_restart(4).await?;
        desk.risk_delay(5, 0.01).await?;
        Ok(StoredFile::extension(draft.until))
    })
    .await
}

pub trait RowSource {
    fn next(&self) -> impl Future<Output = Result<RowPage, Fault>>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Occasion {
    First,
    Compaction,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Injection {
    Nothing,
    TooBig,
}

struct Intake {
    occasion: Occasion,
    early_stop: EarlyStop,
    injection: Injection,
    file_bytes: i64,
}

impl Intake {
    fn exceeds(&self, rows: &Gathered, files: i64) -> bool {
        self.occasion == Occasion::First
            && rows.len() > 1
            && (self.injection == Injection::TooBig
                || rows.bytes() as i64 >= files * self.file_bytes)
    }

    async fn next(&self, source: &impl RowSource, rows: &Gathered) -> Result<RowPage, Fault> {
        match self.early_stop == EarlyStop::Allowed && self.exceeds(rows, HOPELESS) {
            true => Err(Fault::genuine(ErrorCode::TRANSACTION_TOO_OLD)),
            false => source.next().await,
        }
    }
}

async fn gather<W: World>(
    desk: &Rc<Desk<W>>,
    title: &Title,
    source: &impl RowSource,
    intake: Intake,
) -> Result<Gathered, Fault> {
    let mut rows = Gathered::default();
    let mut open = true;
    while open {
        let received = match intake.next(source, &rows).await {
            Ok(page) => {
                rows.add(page);
                give_way(&desk.world, Priority::BLOB_WORKER_UPDATE_STORAGE).await
            }
            Err(fault) => Err(fault),
        };
        match received {
            Ok(()) => {}
            Err(fault) if fault.code == ErrorCode::END_OF_STREAM => open = false,
            Err(fault)
                if fault.code == ErrorCode::TRANSACTION_TOO_OLD && intake.exceeds(&rows, LARGE) =>
            {
                let middle = rows
                    .middle()
                    .map(|row| Bytes::copy_from_slice(row.key))
                    .ok_or_else(|| Fault::violated("a large snapshot has a middle"))?;
                ask_for_split(desk, title, middle).await?;
                Err(Fault::violated(
                    "a large first snapshot waits for its split",
                ))?
            }
            Err(fault) => Err(fault)?,
        }
    }
    Ok(rows)
}

fn confirm_order<W: World>(desk: &Desk<W>, range: &KeyRange, rows: &Gathered) -> Result<(), Fault> {
    match desk.world.setting() {
        Setting::Real => Ok(()),
        Setting::Simulated => {
            let ordered = rows.iter().is_sorted_by(|one, next| one.key < next.key);
            let begin: &[u8] = range.begin();
            let end: &[u8] = range.end();
            let within = rows.iter().next().is_none_or(|first| begin <= first.key)
                && rows.iter().last().is_none_or(|last| last.key < end);
            match ordered && within {
                true => Ok(()),
                false => Err(Fault::violated("snapshot rows ascend within the granule")),
            }
        }
    }
}

pub async fn write_snapshot<W: World>(
    desk: Rc<Desk<W>>,
    place: Place<W>,
    title: Title,
    version: Version,
    source: Rc<impl RowSource>,
    occasion: Occasion,
) -> Result<StoredFile, Fault> {
    let world = &desk.world;
    let name = desk.file_name(title.granule, version, Kind::Snapshot);
    let injected =
        occasion == Occasion::First && world.setting() == Setting::Simulated && desk.mishap(6, 0.1);
    let intake = Intake {
        occasion,
        early_stop: desk.knobs.early_stop,
        injection: match injected {
            true => Injection::TooBig,
            false => Injection::Nothing,
        },
        file_bytes: desk.knobs.snapshot_file_bytes,
    };
    world
        .pause(0.0, Priority::BLOB_WORKER_UPDATE_STORAGE)
        .await?;
    let rows = gather(&desk, &title, source.as_ref(), intake).await?;
    world
        .pause(0.0, Priority::BLOB_WORKER_UPDATE_STORAGE)
        .await?;
    confirm_order(&desk, &title.range, &rows)?;
    let keys = desk.new_keys(&title.range).await?;
    let chunk = ChunkBytes(desk.knobs.snapshot_chunk_bytes);
    let contents = desk.wrapped(keys.as_ref(), |wrapping| {
        snapshot::write(rows.iter(), Arrangement::Sorted, chunk, wrapping)
    })?;
    let logical_bytes = rows.bytes();
    let stored_bytes = contents.len();
    desk.count_packing(logical_bytes, stored_bytes);
    drop(rows);
    if stored_bytes as i64 >= OVERSIZED * desk.knobs.snapshot_file_bytes {
        world.report(
            Event::new(Severity::Warning, c"BGSnapshotTooBig")
                .repeated(Repetition::OncePerMinute)
                .detail(c"GranuleID", Uid(title.granule.0))
                .detail(c"Granule", &title.range)
                .detail(c"Version", version.0)
                .detail(c"Size", stored_bytes),
        );
    }
    let placement = desk.upload(&place, name, contents, Kind::Snapshot).await?;
    let file = StoredFile::whole(
        version,
        Bytes::copy_from_slice(placement.name.as_bytes()),
        stored_bytes,
        logical_bytes,
        keys.as_ref().map(CipherNote::from),
    );
    world.pause(0.0, Priority::BLOB_WORKER_UPDATE_FDB).await?;
    let transaction = world.database().begin(Dialect::ReadsItsWrites);
    let upload = Upload::new(&desk, placement);
    let listing = persevere(&transaction, PRIVILEGES, async |transaction| {
        confirm_lease(transaction, &title).await?;
        upload.fate.set(Fate::Listed);
        let key = FileKey {
            granule: title.granule,
            version,
            kind: Kind::Snapshot,
        };
        transaction.set(&key.encoded(), &file.encoded(desk.knobs.sizing))?;
        if occasion == Occasion::First {
            let key = history_key(&title.range, version);
            transaction.set(&key, &encoded_history(title.granule, &[]))?;
        }
        transaction.commit().await?;
        desk.note_grv(transaction.read_version().await?);
        Ok(())
    });
    upload.oversee(listing).await?;
    desk.risk_delay(7, 0.1).await?;
    desk.risk_restart(8).await?;
    Ok(file)
}
