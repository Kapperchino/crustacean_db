use bytes::Bytes;
use crustacean_core::{error::ErrorCode, key::KeyRange, selector::KeySelector, tuple};
use crustacean_runtime::fault::Fault;

use crate::{
    database::{Database, Dialect, Direction, Isolation, Selection, Transaction},
    identity::Id,
    keyspace::{SERVER_LIST, TWINS, all_under, owned_by},
    mover::Mover,
    region_map::Boundary,
};

const MALFORMED: Fault = Fault::genuine(ErrorCode::INVALID_TUPLE_TYPE);

pub enum Twins {
    Unknown,
    Loaded,
}

impl Twins {
    pub async fn load<M: Mover>(
        &mut self,
        mover: &M,
        transaction: &<M::Database as Database>::Transaction,
        dialect: Dialect,
    ) -> Result<(), Fault> {
        match self {
            Self::Loaded => {}
            Self::Unknown => load_twins(mover, transaction, dialect).await?,
        }
        *self = Self::Loaded;
        Ok(())
    }
}

fn packed(id: Id) -> Bytes {
    tuple::bytes(&id.encoded())
}

fn unpacked(packed: &Bytes) -> Result<Id, Fault> {
    tuple::parsed(packed)
        .and_then(|elements| tuple::text(elements.first()?))
        .and_then(|text| text.first_chunk().map(Id::decoded))
        .ok_or(MALFORMED)
}

fn over(range: &KeyRange) -> Selection {
    Selection {
        begin: KeySelector::first_at_or_after(range.begin().clone()),
        end: KeySelector::first_at_or_after(range.end().clone()),
        rows: None,
        bytes: None,
        isolation: Isolation::Serializable,
        direction: Direction::Forward,
    }
}

pub fn twin_entry(server: Id, twin: Id) -> Boundary {
    Boundary {
        key: [TWINS, &packed(server)].concat().into(),
        value: packed(twin),
    }
}

async fn load_twins<M: Mover>(
    mover: &M,
    transaction: &<M::Database as Database>::Transaction,
    dialect: Dialect,
) -> Result<(), Fault> {
    let range = all_under(TWINS);
    let rows = match dialect {
        Dialect::Native => transaction.select(&over(&range)).await?,
        Dialect::ReadsItsWrites => {
            let first = twin_entry(Id::NONE, Id::NONE).key;
            transaction.properties(&over(&range.since(&first))).await?
        }
    };
    for row in rows.complete() {
        let server = unpacked(&row.key.slice(TWINS.len()..))?;
        let twin = unpacked(&row.value)?;
        let listing = transaction.get(&owned_by(SERVER_LIST, twin)).await?;
        let listing = listing.ok_or_else(|| Fault::violated("a twin is listed"))?;
        mover.adopt_twin(server, &listing)?;
    }
    Ok(())
}
