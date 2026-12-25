use std::{collections::BTreeMap, rc::Rc};

use bytes::Bytes;
use crustacean_core::{
    error::ErrorCode,
    key::{KeyRange, successor},
    tag::{Locality, Tag},
    version::Version,
};
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Odds, Operation, Setting, Site},
};
use crustacean_storage::{
    location::Location,
    table::{Limits, Row},
};
use futures::{
    FutureExt,
    future::{ready, try_join_all, try_join3},
};

use crate::{
    edition::{Recognition, Records, Retention, Wording},
    generation::{Generation, SpillType},
    identity::LogId,
    keys::{ENCRYPTION_MODE, FORMAT, Field, RECOVERY_LOCATION},
    replay::Replay,
    shared::Shared,
    station::Milestone,
};

const SMALL_PAGES: u32 = 16;
const PAGE_BYTES: i64 = 1 << 20;
const EVERYTHING: Limits = Limits {
    rows: 1 << 30,
    bytes: 1 << 30,
};
const EMPTY: Fault = Fault::genuine(ErrorCode::WORKER_REMOVED);
const UNREADABLE: Fault = Fault::genuine(ErrorCode::WORKER_RECOVERY_FAILED);
const SUCCEEDED: Fault = Fault::genuine(ErrorCode::END_OF_STREAM);

pub struct Remnant {
    pub id: LogId,
    pub version: Version,
    pub known_committed: Version,
    pub locality: Locality,
    pub router_tags: i32,
    pub state_tags: i32,
    pub recovery_count: u64,
    pub protocol: u64,
    pub spill_type: SpillType,
}

pub trait Heir {
    fn adopt_encryption(&self, mode: &[u8]);
    fn quit_simulation(&self);
    fn pass_on(&self) -> Operation<()>;
    fn revive(&self, remnant: &Remnant);
    fn rejoin(&self, id: LogId);
    fn abandoned(&self) -> Operation<()>;
    fn resume(&self, id: LogId);
    fn register(&self);
}

struct Column(BTreeMap<LogId, Bytes>);

impl From<Vec<Row>> for Column {
    fn from(rows: Vec<Row>) -> Self {
        Self(
            rows.into_iter()
                .filter_map(|row| Some((LogId::from(*row.key.last_chunk()?), row.value)))
                .collect(),
        )
    }
}

impl Column {
    fn get<const SIZE: usize>(&self, id: LogId) -> Option<[u8; SIZE]> {
        self.0.get(&id)?.first_chunk().copied()
    }

    fn get_or_zero<const SIZE: usize>(&self, id: LogId) -> Option<[u8; SIZE]> {
        self.0
            .get(&id)
            .map_or(Some([0; SIZE]), |value| value.first_chunk().copied())
    }
}

struct Table([Vec<Row>; 8]);

impl Table {
    fn remnants(self, records: Records) -> Option<Vec<Remnant>> {
        let [versions, others @ ..] = self.0;
        let [
            known_committed,
            localities,
            router_tags,
            state_tags,
            recovery_counts,
            protocols,
            spill_types,
        ] = others.map(Column::from);
        (versions.len() == recovery_counts.0.len()).then_some(())?;
        versions
            .into_iter()
            .map(|row| {
                let id = LogId::from(*row.key.last_chunk()?);
                let version = Version(i64::from_le_bytes(*row.value.first_chunk()?));
                let spill_type = match records {
                    Records::Assumed(spill_type) => spill_type,
                    Records::Described => {
                        SpillType::try_from(u32::from_le_bytes(spill_types.get(id)?)).ok()?
                    }
                };
                (version >= Version(0)).then_some(Remnant {
                    id,
                    version,
                    known_committed: Version(i64::from_le_bytes(known_committed.get_or_zero(id)?)),
                    locality: Locality(i8::from_le_bytes(localities.get_or_zero(id)?)),
                    router_tags: i32::from_le_bytes(router_tags.get_or_zero(id)?),
                    state_tags: i32::from_le_bytes(state_tags.get_or_zero(id)?),
                    recovery_count: u64::from_le_bytes(recovery_counts.get(id)?),
                    protocol: match records.include(Field::Protocol) {
                        true => u64::from_le_bytes(protocols.get(id)?),
                        false => 0,
                    },
                    spill_type,
                })
            })
            .collect()
    }
}

struct Findings {
    format: Option<Bytes>,
    encryption_mode: Option<Bytes>,
    recover_at: Option<Bytes>,
    table: Table,
}

fn location(recorded: Option<Bytes>) -> Result<Location, Fault> {
    let low = recorded.map_or(Some([0; 8]), |location| {
        location.get(8..)?.first_chunk().copied()
    });
    low.map(|low| Location(i64::from_le_bytes(low)))
        .ok_or_else(|| Fault::violated("a recovery location has two parts"))
}

pub struct Restoration<H: Host> {
    pub shared: Rc<Shared<H>>,
    pub heir: Box<dyn Heir>,
}

impl<H: Host> Restoration<H> {
    pub async fn run(self) -> Result<(), Fault> {
        let host = &self.shared.host;
        let started = host.now();
        host.report(Event::info(c"TLogRestorePersistentState"));
        let findings = self.survey().await?;
        if let Some(mode) = &findings.encryption_mode {
            self.heir.adopt_encryption(mode);
        }
        self.check_format(findings.format).await?;
        let recover_at = location(findings.recover_at)?;
        let remnants = findings
            .table
            .remnants(self.shared.edition.records)
            .ok_or_else(|| Fault::violated("every persisted log has all of its fields"))?;
        for remnant in &remnants {
            self.revive(remnant).await?;
        }
        self.order_pops(remnants);
        let replay = Replay {
            shared: self.shared.clone(),
            recover_at,
            abandoned: self.heir.abandoned(),
        };
        replay.run().await?;
        host.report(
            Event::info(c"TLogRestorePersistentStateDone").detail(c"Took", host.now() - started),
        );
        self.resume();
        Ok(())
    }

    async fn survey(&self) -> Result<Findings, Fault> {
        let storage = &self.shared.storage;
        let single = try_join3(
            storage.read(FORMAT),
            self.read_recovery_location(),
            self.read_encryption_mode(),
        );
        let columns = try_join_all(Field::ALL.map(|field| self.scan_field(field)));
        let (format, recover_at, encryption_mode) = single.await?;
        let columns: [Vec<Row>; 8] = columns
            .await?
            .try_into()
            .map_err(|_: Vec<Vec<Row>>| Fault::violated("every field is scanned"))?;
        Ok(Findings {
            format,
            encryption_mode,
            recover_at,
            table: Table(columns),
        })
    }

    fn read_recovery_location(&self) -> Operation<Option<Bytes>> {
        match self.shared.edition.records.retention() {
            Retention::Referenced => self.shared.storage.read(RECOVERY_LOCATION),
            Retention::Spilled => ready(Ok(None)).boxed_local(),
        }
    }

    fn read_encryption_mode(&self) -> Operation<Option<Bytes>> {
        match self.shared.edition.records {
            Records::Described => self.shared.storage.read(ENCRYPTION_MODE),
            Records::Assumed(_) => ready(Ok(None)).boxed_local(),
        }
    }

    fn scan_field(&self, field: Field) -> Operation<Vec<Row>> {
        match self.shared.edition.records.include(field) {
            true => self.shared.storage.scan(&field.everywhere(), EVERYTHING),
            false => ready(Ok(Vec::new())).boxed_local(),
        }
    }

    async fn check_format(&self, format: Option<Bytes>) -> Result<(), Fault> {
        match format {
            None => Err(self.explain_missing_format().await?),
            Some(format) => match self.shared.edition.records.recognize(&format) {
                Recognition::Readable => Ok(()),
                Recognition::Unexpected => {
                    Err(Fault::violated("the persisted format is the current one"))
                }
                Recognition::Foreign => Err(self.refuse_format(&format)),
                Recognition::Succeeded => {
                    self.heir.pass_on().await?;
                    Err(Fault::violated("the earlier log server never returns"))
                }
            },
        }
    }

    fn refuse_format(&self, format: &Bytes) -> Fault {
        if self.shared.host.setting() == Setting::Simulated {
            self.heir.quit_simulation();
        }
        self.shared.host.report(
            Event::new(Severity::Error, c"UnsupportedDBFormat")
                .detail(c"Format", format)
                .detail(
                    c"Expected",
                    Bytes::from_static(self.shared.edition.records.format()),
                ),
        );
        UNREADABLE
    }

    async fn explain_missing_format(&self) -> Result<Fault, Fault> {
        let one = Limits {
            rows: 1,
            bytes: 1 << 30,
        };
        let anything = KeyRange::until_key(Bytes::from_static(b"\xff"));
        let rows = self.shared.storage.scan(&anything, one).await?;
        Ok(match rows.first() {
            None => EMPTY,
            Some(row) => {
                self.shared.host.report(
                    Event::new(Severity::Error, c"NoDBFormatKey").detail(c"FirstKey", &row.key),
                );
                Fault::violated("a store without a format is empty")
            }
        })
    }

    async fn revive(&self, remnant: &Remnant) -> Result<(), Fault> {
        self.heir.revive(remnant);
        let generation = self
            .shared
            .registry
            .get(remnant.id)
            .ok_or_else(|| Fault::violated("a restored log was started"))?;
        let marks = &generation.marks;
        marks.locality.set(remnant.locality);
        generation.stop();
        generation.release_arrivals();
        marks.known_committed.set(remnant.known_committed);
        [
            Milestone::Spilled,
            Milestone::DurablySpilled,
            Milestone::Version,
        ]
        .into_iter()
        .for_each(|milestone| generation.reach(milestone, remnant.version));
        marks.recovery_count.set(remnant.recovery_count);
        self.heir.rejoin(remnant.id);
        match self.shared.edition.wording {
            Wording::Brief => generation.host.report(
                Event::info(c"TLogRestorePersistentStateVer").detail(c"Ver", remnant.version.0),
            ),
            Wording::Full => self.shared.host.report(
                Event::info(c"TLogPersistentStateRestore")
                    .detail(c"LogId", remnant.id)
                    .detail(c"Ver", remnant.version.0)
                    .detail(c"RecoveryCount", remnant.recovery_count as i64),
            ),
        }
        self.restore_pops(&generation).await
    }

    async fn restore_pops(&self, generation: &Generation<H>) -> Result<(), Fault> {
        let mut range = generation.keys().all_popped();
        let mut page = self.next_page(generation, &range).await?;
        while let Some(last) = page.last() {
            range = range.since(&successor(&last.key));
            for row in &page {
                Self::restore_pop(generation, row)?;
            }
            page = self.next_page(generation, &range).await?;
        }
        Ok(())
    }

    async fn next_page(
        &self,
        generation: &Generation<H>,
        range: &KeyRange,
    ) -> Result<Vec<Row>, Fault> {
        match generation.station.is_removed() {
            true => Ok(Vec::new()),
            false => {
                let site = Site {
                    component: self.shared.edition.component,
                    number: SMALL_PAGES,
                };
                let rows = match self.shared.host.misbehaves(site, Odds::Usual) {
                    true => 3,
                    false => EVERYTHING.rows,
                };
                let limits = Limits {
                    rows,
                    bytes: PAGE_BYTES,
                };
                self.shared.storage.scan(range, limits).await
            }
        }
    }

    fn restore_pop(generation: &Generation<H>, row: &Row) -> Result<(), Fault> {
        let tag = Tag::from(
            *row.key
                .last_chunk()
                .ok_or_else(|| Fault::violated("a popped row names a tag"))?,
        );
        let popped = row
            .value
            .first_chunk()
            .ok_or_else(|| Fault::violated("a popped row holds a version"))?;
        let popped = Version(i64::from_le_bytes(*popped));
        generation.host.report(
            Event::info(c"TLogRestorePopped")
                .detail(c"Tag", tag.to_string())
                .detail(c"To", popped.0),
        );
        generation.restore_tag(tag, popped)
    }

    fn order_pops(&self, mut remnants: Vec<Remnant>) {
        if self.shared.edition.records.retention() == Retention::Referenced {
            remnants.sort_by_key(|remnant| (remnant.version, remnant.id));
            remnants
                .into_iter()
                .for_each(|remnant| self.shared.registry.append_to_pop(remnant.id));
        }
    }

    fn resume(&self) {
        self.shared
            .registry
            .all()
            .into_iter()
            .for_each(|generation| {
                let id = generation.settings.id;
                if generation.queue_committed.get() == Version(0) {
                    self.shared
                        .host
                        .report(Event::info(c"TLogZeroVersion").detail(c"LogId", id));
                    generation.reach(Milestone::QueueCommitted, generation.version.get());
                }
                generation.recovery.complete.settle(Err(SUCCEEDED));
                self.heir.resume(id);
            });
        self.heir.register();
    }
}
