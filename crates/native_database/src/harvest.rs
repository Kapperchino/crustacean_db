use bytes::Bytes;
use crustacean_core::{
    protocol::{Continuation, Row},
    selector::KeySelector,
};
use crustacean_native_client::{
    journey::{Ask, Ending, Opening, Reply, Rest as Left},
    limits::{Amount, Quota},
};
use crustacean_read_your_writes::{
    page::{Page, Rest},
    selector::Extremes,
};
use crustacean_runtime::fault::Fault;
use crustacean_wire::{
    domain::Flag,
    interface::{
        common::RangeResult,
        storage::{GetKeyValuesRequest, GetMappedKeyValuesRequest, Mapped, MappedRow},
    },
};

use crate::{
    atlas::{Keepers, channel},
    circle::Council,
    message::NO_COMMITS,
    vantage::Vantage,
};

const ROW_OVERHEAD: usize = 8;
const KEPT_ROW: usize = 24;

pub trait Sheaf: Clone {
    fn row(&self) -> &Row;
    fn bytes(&self) -> usize;
}

impl Sheaf for Row {
    fn row(&self) -> &Row {
        self
    }

    fn bytes(&self) -> usize {
        KEPT_ROW + self.payload()
    }
}

impl Sheaf for MappedRow {
    fn row(&self) -> &Row {
        &self.row
    }

    fn bytes(&self) -> usize {
        bytes_of(self)
    }
}

pub struct Load<S> {
    pub sheaves: Vec<S>,
    pub more: Continuation,
}

impl<S: Sheaf> Load<S> {
    pub fn summary(&self) -> Reply {
        let rows = self.sheaves.iter().map(Sheaf::row);
        let bytes: usize = rows.map(|row| ROW_OVERHEAD + row.payload()).sum();
        let key = |sheaf: Option<&S>| sheaf.map(|sheaf| sheaf.row().key.clone());
        Reply {
            amount: Amount {
                rows: self.sheaves.len() as i32,
                bytes: bytes as i32,
            },
            first: key(self.sheaves.first()).unwrap_or_default(),
            last: key(self.sheaves.last()).unwrap_or_default(),
            more: self.more == Continuation::More,
        }
    }
}

pub trait Harvest {
    type Sheaf: Sheaf;

    fn gather(
        &self,
        vantage: &Vantage,
        keepers: Keepers,
        ask: Ask,
    ) -> impl Future<Output = Result<Load<Self::Sheaf>, Fault>>;
}

#[derive(Clone, Copy, Debug)]
pub struct Plain;

impl Harvest for Plain {
    type Sheaf = Row;

    async fn gather(
        &self,
        vantage: &Vantage,
        Keepers(circle): Keepers,
        ask: Ask,
    ) -> Result<Load<Row>, Fault> {
        let Vantage {
            version,
            options,
            domain,
            span,
            ..
        } = vantage.clone();
        let [begin, end] = [ask.begin, ask.end].map(KeySelector::from);
        let (Quota { rows, bytes }, tags) = (ask.quota, vantage.sampled_tags());
        let council = Council::new(circle, channel::RANGE, move |reply| GetKeyValuesRequest {
            begin: begin.clone(),
            end: end.clone(),
            version,
            limit: rows,
            byte_limit: bytes,
            tags: tags.clone(),
            reply,
            span: span.clone(),
            tenant: domain.info(),
            options: options.clone(),
            commit_versions: NO_COMMITS,
        });
        let reply = council.balanced(Some(vantage.database.model())).await?;
        Ok(Load {
            sheaves: reply.rows.0.clone(),
            more: reply.more,
        })
    }
}

#[derive(Clone, Debug)]
pub struct Through {
    pub mapper: Bytes,
}

impl Harvest for Through {
    type Sheaf = MappedRow;

    async fn gather(
        &self,
        vantage: &Vantage,
        Keepers(circle): Keepers,
        ask: Ask,
    ) -> Result<Load<MappedRow>, Fault> {
        let Vantage {
            version,
            options,
            domain,
            span,
            ..
        } = vantage.clone();
        let mapper = self.mapper.clone();
        let [begin, end] = [ask.begin, ask.end].map(KeySelector::from);
        let (Quota { rows, bytes }, tags) = (ask.quota, vantage.sampled_tags());
        let channel = channel::MAPPED_RANGE;
        let council = Council::new(circle, channel, move |reply| GetMappedKeyValuesRequest {
            begin: begin.clone(),
            end: end.clone(),
            mapper: mapper.clone(),
            version,
            limit: rows,
            byte_limit: bytes,
            tags: tags.clone(),
            reply,
            span: span.clone(),
            tenant: domain.info(),
            options: options.clone(),
            commit_versions: NO_COMMITS,
        });
        let reply = council.balanced(Some(vantage.database.model())).await?;
        Ok(Load {
            sheaves: reply.rows.clone(),
            more: reply.more,
        })
    }
}

#[derive(Clone, Debug)]
pub struct Yield<S> {
    pub sheaves: Vec<S>,
    pub rest: Rest,
    pub extremes: Extremes,
    pub through: Option<Bytes>,
}

pub type MappedPage = Yield<MappedRow>;

impl<S> Yield<S> {
    pub fn starting(opening: Opening) -> Self {
        Self {
            sheaves: Vec::new(),
            rest: Rest::Nothing,
            extremes: Extremes {
                begin: opening == Opening::Start,
                end: false,
            },
            through: None,
        }
    }

    pub fn finish(self, ending: Ending) -> Self {
        Self {
            rest: remainder(ending.rest),
            through: ending.through,
            ..self
        }
    }
}

pub fn remainder(rest: Left) -> Rest {
    match rest {
        Left::More => Rest::More,
        Left::Nothing => Rest::Nothing,
    }
}

impl<S: Sheaf> Yield<S> {
    pub fn bytes(&self) -> usize {
        self.sheaves.iter().map(Sheaf::bytes).sum()
    }

    pub fn page(&self) -> Page {
        let rows = self.sheaves.iter().map(|sheaf| sheaf.row().clone());
        Page {
            rows: rows.collect::<Vec<_>>().into(),
            rest: self.rest,
            extremes: self.extremes,
            through: self.through.clone(),
        }
    }
}

pub fn bytes_of(row: &MappedRow) -> usize {
    let found = match &row.mapped {
        Mapped::Value(value) => value.key.len() + value.result.as_ref().map_or(0, Bytes::len),
        Mapped::Range(range) => range.result.rows.iter().map(Row::weight).sum(),
    };
    row.row.payload() + found
}

pub fn page_of(found: &RangeResult) -> Page {
    Page {
        rows: found.rows.clone().into(),
        rest: Rest::from(found.more == Continuation::More),
        extremes: Extremes {
            begin: found.read_to_begin == Flag::On,
            end: found.read_through_end == Flag::On,
        },
        through: found.read_through.clone(),
    }
}
