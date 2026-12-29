use std::{cell::RefCell, rc::Rc};

use bytes::Bytes;
use crustacean_backup::{
    database::{Database, Dialect, Privilege, Selection, Transaction, persevere},
    uid::Uid,
};
use crustacean_blob::{
    splitting::{Heat, Occasion, threshold},
    territory::{Change, Listing},
};
use crustacean_core::{error::ErrorCode, key::KeyRange, selector::KeySelector, version::Version};
use crustacean_runtime::{
    event::{Event, Severity},
    eventual::Eventual,
    fault::Fault,
    host::{Odds, Setting},
    priority::Priority,
};
use crustacean_tenancy::stored::stored;

use crate::{
    manager::{
        aligning::without_last_elements,
        desk::{Desk, SYSTEM_WRITER},
        ledger::{
            MERGE_BOUNDARIES, RANGES, RANGES_CHANGED, RangeChange, SplitPoints, encoded_buddy,
            placed, range_log_since, range_log_until, standing,
        },
        world::{Keeping, Limit, Points, Work, World},
    },
    migrating::user_keys,
    records::{MAPPING, encoded_owner},
    regions::{Portion, Regions, Remainder, assign},
    tenants::Source,
    worker::world::Switch,
};

const PATIENT_READER: &[Privilege] = &[Privilege::FirstInLine, Privilege::LockAware];
const TENANT_REST: f64 = 1.0;
const OVERFLOW_REST: f64 = 600.0;
const USUAL_CHUNK: usize = 1000;
const CLEANING_ODDS: f64 = 0.2;
const NEVER: Version = Version(-1);

pub struct Occasioned {
    pub heat: Heat,
    pub occasion: Occasion,
}

impl Occasioned {
    pub const FIRST: Self = Self {
        heat: Heat::Normal,
        occasion: Occasion::FirstSplit,
    };
}

struct Reading {
    marker: Option<Bytes>,
    changes: Vec<Change>,
    version: Version,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Survey {
    First,
    Following(Version),
}

impl<W: World> Desk<W> {
    pub async fn align(&self, range: &KeyRange, splits: Vec<Bytes>) -> Result<SplitPoints, Fault> {
        let database = self.world.database();
        database.discard_unbound(Dialect::Native);
        match self.knobs.truncated_elements {
            0 => Ok(SplitPoints::plain(splits)),
            omitted => {
                let transaction = database.begin(Dialect::Native);
                let mut tenant = self.tenants.of(range).await?;
                while self.tenants.source() == Source::Tenant && tenant.is_none() {
                    self.world
                        .pause(TENANT_REST, Priority::DEFAULT_DELAY)
                        .await?;
                    tenant = self.tenants.of(range).await?;
                }
                let prefix = tenant.map_or_else(Bytes::new, |tenant| tenant.listing.prefix.clone());
                let mut points = SplitPoints::plain(splits.first().cloned().into_iter().collect());
                for ends in splits.get(1..).unwrap_or_default().windows(2) {
                    let selection = Selection {
                        begin: KeySelector::first_at_or_after(ends[0].clone()),
                        end: KeySelector::last_before(ends[1].clone()),
                        rows: Some(1),
                        ..Selection::from(range)
                    };
                    let next = persevere(&transaction, PATIENT_READER, async |transaction| {
                        transaction.select(&selection).await
                    })
                    .await?;
                    if let Some(row) = next.every().first() {
                        self.add_aligned(&mut points, &row.key, &prefix, omitted)?;
                    }
                }
                points.keys.extend(splits.last().cloned());
                Ok(points)
            }
        }
    }

    fn add_aligned(
        &self,
        points: &mut SplitPoints,
        key: &Bytes,
        prefix: &Bytes,
        omitted: usize,
    ) -> Result<(), Fault> {
        let own = match key.starts_with(prefix) {
            true => Ok(key.slice(prefix.len()..)),
            false => Err(Fault::violated("a tenant's key has its prefix")),
        }?;
        let aligned = placed(prefix, &without_last_elements(own, omitted));
        let advances = points.keys.last().is_none_or(|last| aligned > *last);
        match (advances, self.knobs.splitting_truncated) {
            (true, _) => points.keys.push(aligned),
            (false, Switch::On) => {
                points.buddies.insert(key.clone());
                points.keys.push(key.clone());
            }
            (false, Switch::Off) => {}
        }
        Ok(())
    }

    async fn divide(&self, range: &KeyRange, occasioned: Occasioned) -> Result<SplitPoints, Fault> {
        let estimated = self.world.load(range).await?;
        let Occasioned { heat, occasion } = occasioned;
        match estimated.bytes > threshold(self.knobs.snapshot_bytes, heat, occasion) {
            false => Ok(SplitPoints::plain(vec![
                range.begin().clone(),
                range.end().clone(),
            ])),
            true => {
                let usual = self.knobs.written_per_ksec;
                let limit = Limit {
                    bytes: self.knobs.snapshot_bytes,
                    written_per_ksec: match heat {
                        Heat::Normal => usual,
                        Heat::WriteHot => usual
                            .min(estimated.written_per_ksec / 2)
                            .max(self.knobs.least_written_per_ksec),
                    },
                };
                let points = self.world.split_points(range, limit);
                let mut keys = Vec::new();
                let mut latest = points.next().await;
                while let Ok(key) = latest {
                    keys.push(key);
                    latest = points.next().await;
                }
                match latest {
                    Err(fault) if fault.code != ErrorCode::END_OF_STREAM => Err(fault),
                    _ => Ok(()),
                }?;
                let divided = match keys.len() > 2 {
                    true => self.align(range, keys).await?,
                    false => SplitPoints::plain(keys),
                };
                divided.dividing(range)
            }
        }
    }

    pub async fn split(
        &self,
        range: &KeyRange,
        occasioned: Occasioned,
    ) -> Result<SplitPoints, Fault> {
        match self.divide(range, occasioned).await {
            Ok(points) => Ok(points),
            Err(Fault::CANCELLED) => Err(Fault::CANCELLED),
            Err(fault) => {
                let kind = c"BlobManagerUnexpectedErrorSplitRange";
                Err(self.unexpected(self.alarm(Severity::Error, kind), fault))
            }
        }
    }

    async fn record_split(&self, points: &SplitPoints) -> Result<(), Fault> {
        let transaction = self.world.database().begin(Dialect::ReadsItsWrites);
        let chunk = match self.stumbles(3, Odds::Usual) {
            true => self.world.between(2..5) as usize,
            false => USUAL_CHUNK,
        };
        let owner = encoded_owner(Uid::default());
        let buddy = encoded_buddy();
        let starts = &points.keys[..points.pieces()];
        for (index, keys) in starts.chunks(chunk).enumerate() {
            let first = index * chunk;
            let end = points.keys[first + keys.len()].clone();
            let covered = KeyRange::new(keys[0].clone(), end).map_err(Fault::genuine)?;
            transaction.reset()?;
            persevere(&transaction, SYSTEM_WRITER, async |transaction| {
                self.check_lock(transaction).await?;
                let covered = covered.clone();
                assign(transaction.clone(), MAPPING, covered, owner.clone()).await?;
                keys.iter().try_for_each(|key| {
                    if points.buddies.contains(key) {
                        transaction.set(&placed(MERGE_BOUNDARIES, key), &buddy)?;
                    }
                    transaction.set(&placed(MAPPING, key), &owner)
                })?;
                transaction.commit().await
            })
            .await?;
            self.soften(keys.iter().filter(|key| points.buddies.contains(*key)));
        }
        self.risk_restart(4).await
    }

    pub fn soften<'a>(&self, keys: impl Iterator<Item = &'a Bytes>) {
        keys.for_each(|key| self.tell(|manager| manager.mergers.soften(key.clone())));
    }

    async fn overflow(&self, event: Event) -> Fault {
        let violated = Fault::violated("a cluster has a bounded count of blob ranges");
        match self.world.setting() {
            Setting::Simulated => violated,
            Setting::Real => {
                self.world.report(event);
                let rested = self.world.pause(OVERFLOW_REST, Priority::DEFAULT_DELAY);
                match rested.await {
                    Ok(()) => self.fail(Fault::INTERNAL),
                    Err(fault) => fault,
                }
            }
        }
    }

    async fn survey_everything(
        &self,
        transaction: &Work<W>,
        coalescing: Switch,
    ) -> Result<Vec<Change>, Fault> {
        let many = self.knobs.many;
        let portion = Portion {
            rows: many as i32,
            bytes: None,
        };
        let regions = Regions::read(transaction, RANGES, &user_keys(), portion).await?;
        let count = regions.boundaries.len();
        if regions.remainder == Remainder::More || count >= many {
            let event = self.alarm(Severity::Error, c"BlobManagerTooManyClientRanges");
            let event = event.detail(c"ClientRanges", count as i64 - 1);
            Err(self.overflow(event).await)?;
        }
        let listings: Vec<Listing> = regions
            .boundaries
            .iter()
            .map(|boundary| Listing {
                begin: boundary.key.clone(),
                standing: standing(&boundary.value),
            })
            .collect();
        let change = self.tell(|manager| manager.list(&listings));
        self.scrutinize_ranges()?;
        if coalescing == Switch::On {
            for pair in listings.windows(2) {
                let range = KeyRange::new(pair[0].begin.clone(), pair[1].begin.clone())
                    .map_err(Fault::genuine)?;
                self.tell(|manager| manager.territory.note(&range, pair[0].standing));
            }
        }
        Ok(vec![change])
    }

    fn scrutinize_ranges(&self) -> Result<(), Fault> {
        let doubled = self.world.scrutinizes()
            && self.ask(|manager| {
                let segments = manager.territory.segments();
                let mut pairs = segments.windows(2);
                pairs.any(|pair| pair[0].standing == pair[1].standing)
            });
        match doubled {
            true => Err(Fault::violated("neighbouring blob ranges differ")),
            false => Ok(()),
        }
    }

    async fn survey_changes(
        &self,
        transaction: &Work<W>,
        since: Version,
    ) -> Result<Vec<Change>, Fault> {
        let many = self.knobs.many;
        let log = range_log_since(Version(since.0 + 1))?;
        let rows = transaction.scan(&log, many).await?;
        let limited = rows.clone().complete().is_err();
        let rows = rows.every();
        if limited || rows.len() >= many {
            let event = self.alarm(Severity::Error, c"BlobManagerTooManyClientRangeChanges");
            let event = event.detail(c"ClientRangeChanges", rows.len());
            Err(self.overflow(event).await)?;
        }
        let mut changes = Vec::with_capacity(rows.len());
        for row in rows {
            let RangeChange { range, value } = stored(&row.value)?;
            let range = range.until(user_keys().end());
            changes.push(self.tell(|manager| manager.relist(&range, standing(&value))));
            if let Some(rest) = self.world.give_way(Priority::DEFAULT_YIELD) {
                rest.await?;
            }
        }
        Ok(changes)
    }

    async fn read_ranges(&self, transaction: &Work<W>, survey: Survey) -> Result<Reading, Fault> {
        persevere(transaction, SYSTEM_WRITER, async |transaction| {
            let marker = transaction.get(RANGES_CHANGED).await?;
            let changes = match (survey, self.knobs.range_log) {
                (Survey::First, _) => {
                    let coalescing = match self.epoch.get() > 1 {
                        true => Switch::On,
                        false => Switch::Off,
                    };
                    self.survey_everything(transaction, coalescing).await?
                }
                (Survey::Following(_), Switch::Off) => {
                    self.survey_everything(transaction, Switch::Off).await?
                }
                (Survey::Following(since), Switch::On) => {
                    self.survey_changes(transaction, since).await?
                }
            };
            let version = match self.knobs.range_log {
                Switch::On => transaction.read_version().await?,
                Switch::Off => NEVER,
            };
            Ok(Reading {
                marker,
                changes,
                version,
            })
        })
        .await
    }

    fn adopt_ranges(
        self: &Rc<Self>,
        changes: &[Change],
    ) -> Result<Vec<Eventual<Rc<SplitPoints>>>, Fault> {
        let mut splitting = Vec::new();
        for range in changes.iter().flat_map(|change| &change.added) {
            self.world
                .report(Event::info(c"ClientBlobRangeAdded").detail(c"Range", range));
            self.tell(|manager| manager.found(range))
                .map_err(Fault::genuine)?;
            let (desk, range) = (self.clone(), range.clone());
            splitting.push(Eventual::launch(async move {
                desk.split(&range, Occasioned::FIRST).await.map(Rc::new)
            }));
        }
        for range in changes.iter().flat_map(|change| &change.removed) {
            self.world
                .report(Event::info(c"ClientBlobRangeRemoved").detail(c"Range", range));
            self.revoke(range, Keeping::Disposed)?;
        }
        Ok(splitting)
    }

    async fn wait_for_changes(
        &self,
        transaction: &Work<W>,
        reading: &Reading,
    ) -> Result<(), Fault> {
        let watch: RefCell<Option<Eventual<()>>> = RefCell::default();
        persevere(transaction, &[], async |transaction| {
            transaction.reset()?;
            SYSTEM_WRITER
                .iter()
                .try_for_each(|privilege| transaction.claim(*privilege))?;
            let marker = transaction.get(RANGES_CHANGED).await?;
            let version = transaction.read_version().await?;
            let outlived = Version(version.0 - 2 * self.knobs.life_versions);
            let cleaned = reading.version.min(outlived).max(Version(0));
            let cleaned = range_log_until(cleaned)?;
            match marker == reading.marker {
                true => {
                    let changed = Eventual::launch(transaction.watch(RANGES_CHANGED));
                    drop(watch.replace(Some(changed.clone())));
                    transaction.clear(&cleaned)?;
                    self.check_lock(transaction).await?;
                    transaction.commit().await?;
                    changed.await
                }
                false => {
                    if self.world.uniform() < CLEANING_ODDS {
                        transaction.clear(&cleaned)?;
                        self.check_lock(transaction).await?;
                        transaction.commit().await?;
                    }
                    drop(watch.replace(None));
                    Ok(())
                }
            }
        })
        .await
    }
}

pub async fn watch_ranges<W: World>(desk: Rc<Desk<W>>) -> Result<(), Fault> {
    let mut survey = Survey::First;
    let mut watching = Ok(());
    let mut current = None;
    while watching.is_ok() {
        let transaction = desk.world.database().begin(Dialect::ReadsItsWrites);
        drop(current.replace(transaction.clone()));
        let reading = desk.read_ranges(&transaction, survey).await?;
        let splitting = desk.adopt_ranges(&reading.changes)?;
        if survey == Survey::First {
            desk.ranges_loaded.settle(Ok(()));
        }
        survey = Survey::Following(reading.version);
        for split in &splitting {
            let points = split.clone().await?;
            desk.record_split(&points).await?;
            points
                .ranges()?
                .iter()
                .try_for_each(|range| desk.assign(range, None))?;
        }
        watching = desk.wait_for_changes(&transaction, &reading).await;
    }
    watching
}
