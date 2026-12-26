use std::ptr::NonNull;

use bytes::Bytes;
use crustacean_core::key::KeyRange;
use crustacean_exported::exported;
use crustacean_runtime::{codec::Coded, coded, fault::Fault};
use crustacean_shard_movement::{
    database::Direction,
    identity::Id,
    region_map::Portion,
    scrub::{
        archive::{Archive, Listing, or_missing},
        deeds::Deeds,
        office::{Census, Extent, Holding, Property},
        record::{Kind, Stretch},
        stored::Stored,
        subject::{Sphere, Subject},
    },
};
use crustacean_wire::greeting::ProtocolVersion;

use crate::{
    flow::RawCompletion,
    host::FlowHost,
    memory::{Items, Span},
    move_database::{FlowDatabase, FlowTransaction, RawDatabase, RawTransaction},
};

const EVERY: i32 = -1;
const HOST: FlowHost = FlowHost { id: [0; 2] };

#[derive(Clone, Copy)]
#[repr(C)]
pub struct RawArchive {
    database: NonNull<RawDatabase>,
    release: u64,
    rows: i32,
    bytes: i32,
}

#[derive(Clone, Copy)]
#[repr(C)]
pub struct RawSubject {
    kind: i32,
    id: Id,
}

#[derive(Clone, Copy)]
#[repr(C)]
pub struct RawListing {
    kind: i32,
    direction: Direction,
    most: i32,
    phase: i32,
}

#[derive(Clone, Copy)]
#[repr(C)]
pub struct RawPortion {
    rows: i32,
    bytes: i32,
}

struct Shelf {
    database: FlowDatabase,
    release: ProtocolVersion,
    portion: Portion,
}

struct Boundaries {
    begin: Bytes,
    end: Bytes,
}

coded!(Boundaries { begin, end });

struct Progress {
    keys: Boundaries,
    phase: i32,
    error: Bytes,
}

coded!(Progress { keys, phase, error });

struct Owned {
    first: u64,
    second: u64,
    keys: Vec<Boundaries>,
}

coded!(Owned {
    first,
    second,
    keys
});

struct Estate {
    keys: Boundaries,
    version: i64,
    bytes: i64,
    owned: Vec<Owned>,
}

coded!(Estate {
    keys,
    version,
    bytes,
    owned
});

impl From<&KeyRange> for Boundaries {
    fn from(keys: &KeyRange) -> Self {
        Self {
            begin: keys.begin().clone(),
            end: keys.end().clone(),
        }
    }
}

impl From<&Stretch> for Progress {
    fn from(stretch: &Stretch) -> Self {
        Self {
            keys: Boundaries::from(&stretch.keys),
            phase: stretch.phase.into(),
            error: stretch.error.clone(),
        }
    }
}

impl From<&Holding> for Owned {
    fn from(holding: &Holding) -> Self {
        let Id([first, second]) = holding.server;
        Self {
            first,
            second,
            keys: holding.keys.iter().map(Boundaries::from).collect(),
        }
    }
}

impl Estate {
    fn of(extent: &Extent, holdings: &[Holding]) -> Self {
        Self {
            keys: Boundaries::from(&extent.keys),
            version: extent.version.0,
            bytes: extent.bytes,
            owned: holdings.iter().map(Owned::from).collect(),
        }
    }
}

impl TryFrom<RawSubject> for Subject {
    type Error = Fault;

    fn try_from(raw: RawSubject) -> Result<Self, Fault> {
        let kind = Kind::try_from(raw.kind).map_err(Fault::genuine)?;
        Ok(Self { kind, id: raw.id })
    }
}

impl From<RawListing> for Listing {
    fn from(raw: RawListing) -> Self {
        let given = |number| Some(number).filter(|number| *number != EVERY);
        Self {
            direction: raw.direction,
            most: given(raw.most),
            phase: given(raw.phase).map(Into::into),
        }
    }
}

impl From<RawPortion> for Portion {
    fn from(raw: RawPortion) -> Self {
        Self {
            rows: raw.rows,
            bytes: raw.bytes,
        }
    }
}

impl Shelf {
    unsafe fn found(raw: &RawArchive) -> Self {
        Self {
            database: unsafe { FlowDatabase::retained(raw.database) },
            release: ProtocolVersion(raw.release),
            portion: Portion {
                rows: raw.rows,
                bytes: raw.bytes,
            },
        }
    }

    fn archive(&self) -> Archive<'_, FlowHost, FlowDatabase> {
        Archive {
            host: &HOST,
            database: &self.database,
            portion: self.portion,
            release: self.release,
        }
    }
}

fn sent(message: &impl Coded) -> Bytes {
    message.encoded().into()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_audit_record(
    archive: &RawArchive,
    subject: RawSubject,
    completion: RawCompletion,
) -> u64 {
    let shelf = unsafe { Shelf::found(archive) };
    completion.run(async move {
        let record = shelf.archive().record(subject.try_into()?).await?;
        Ok(or_missing(record)?.encoded(shelf.release))
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_audit_records(
    archive: &RawArchive,
    listing: RawListing,
    completion: RawCompletion,
) -> u64 {
    let shelf = unsafe { Shelf::found(archive) };
    completion.run(async move {
        let kind = Kind::try_from(listing.kind).map_err(Fault::genuine)?;
        let records = shelf.archive().records(kind, listing.into()).await?;
        let records = records.iter().map(|stored| stored.encoded(shelf.release));
        Ok(sent(&records.collect::<Vec<Bytes>>()))
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_audit_progress(
    archive: &RawArchive,
    subject: RawSubject,
    keys: Span,
    completion: RawCompletion,
) -> u64 {
    let (shelf, keys) = unsafe { (Shelf::found(archive), keys.to_range()) };
    completion.run(async move {
        let archive = shelf.archive();
        let stretches = archive.progress(subject.try_into()?, Sphere::Everywhere, &keys);
        let stretches = stretches.await?;
        Ok(sent(
            &stretches.iter().map(Progress::from).collect::<Vec<_>>(),
        ))
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_audit_note(
    archive: &RawArchive,
    stored: Items<u8>,
    server: Option<&Id>,
    completion: RawCompletion,
) -> u64 {
    let (shelf, stored) = unsafe { (Shelf::found(archive), stored.to_bytes()) };
    let sphere = server.map_or(Sphere::Everywhere, |server| Sphere::On(*server));
    completion.run(async move {
        let stored = Stored::decoded(&stored)?;
        shelf.archive().note(&stored, sphere).await
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_audit_property(
    transaction: *mut RawTransaction,
    portion: RawPortion,
    server: Id,
    keys: Span,
    completion: RawCompletion,
) -> u64 {
    let (transaction, keys) = (FlowTransaction::received(transaction), unsafe {
        keys.to_range()
    });
    completion.run(async move {
        let deeds = Deeds {
            host: &HOST,
            transaction: &transaction,
            portion: portion.into(),
        };
        let Property { extent, holding } = deeds.property(server, &keys).await?;
        Ok(sent(&Estate::of(&extent, &[holding])))
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_audit_census(
    transaction: *mut RawTransaction,
    portion: RawPortion,
    observer: Id,
    keys: Span,
    completion: RawCompletion,
) -> u64 {
    let (transaction, keys) = (FlowTransaction::received(transaction), unsafe {
        keys.to_range()
    });
    completion.run(async move {
        let deeds = Deeds {
            host: &HOST,
            transaction: &transaction,
            portion: portion.into(),
        };
        let Census { extent, holdings } = deeds.census(observer, &keys).await?;
        Ok(sent(&Estate::of(&extent, &holdings)))
    })
}
