use bytes::Bytes;
use crustacean_core::key::{KeyRange, successor};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Odds, Operation, Site},
    priority::Priority,
};
use futures::{TryFutureExt, future::try_join_all};

use crate::{choice::choose, scan::Stored};

const SLOW_END: Site = Site {
    component: "sample recovery",
    number: 1,
};
const PREFIX: &[u8] = b"\xff\xffBS/";
const END: &[u8] = b"\xff\xffBS0";
const LARGEST_WEIGHT_PREFIX: &[u8] = b"\xff\xffBS/\xff\xffBS/";
const BEYOND_EVERY_KEY: &[u8] = b"\xff\xff\xff";

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Tuning {
    pub page_bytes: i64,
    pub pieces: u64,
    pub page_pause: f64,
    pub start_pause: f64,
}

pub trait Page {
    type Row: Stored;
    fn rows(&self) -> &[Self::Row];
    fn bytes(&self) -> i64;
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Loaded {
    pub pages: i32,
    pub rows: i32,
    pub bytes: i32,
}

impl Loaded {
    fn with(self, page: &impl Page) -> Self {
        Self {
            pages: self.pages + 1,
            rows: self.rows.wrapping_add(page.rows().len() as i32),
            bytes: self.bytes.wrapping_add(page.bytes() as i32),
        }
    }
}

pub trait SampleStore {
    type Host: Host;
    type Page: Page;
    fn host(&self) -> &Self::Host;
    fn tuning(&self) -> Tuning;
    fn read(&self, range: &KeyRange) -> Operation<Self::Page>;
    fn count(&self, page: &Self::Page);
    fn is_settled(&self, key: &[u8]) -> bool;
    fn restore(&self, key: &[u8], amount: i64);
    fn settle(&self, range: &KeyRange);
    fn report_range(&self, range: &KeyRange, loaded: Loaded);
    fn announce_outline(&self);
    fn admitted(&self) -> Operation<()>;
    fn report_pieces(&self, pieces: usize);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Purpose {
    Outline,
    Piece,
}

fn sampled(key: &[u8]) -> Bytes {
    Bytes::copy_from_slice(key.get(PREFIX.len()..).unwrap_or_default())
}

fn weight(row: &impl Stored) -> Result<i32, Fault> {
    row.value()
        .first_chunk()
        .map(|low| i32::from_le_bytes(*low))
        .ok_or_else(|| Fault::violated("a sampled size has at least four bytes"))
}

fn settled(begin: &Bytes, end: &Bytes) -> Result<KeyRange, Fault> {
    let end = match &end[..] == END {
        true => Bytes::from_static(BEYOND_EVERY_KEY),
        false => sampled(end),
    };
    KeyRange::new(sampled(begin), end).map_err(Fault::genuine)
}

async fn load<S: SampleStore>(
    store: &S,
    range: KeyRange,
    purpose: Purpose,
) -> Result<Vec<S::Page>, Fault> {
    let tuning = store.tuning();
    let end = range.end().clone();
    let mut begin = range.begin().clone();
    let mut left = Some(range);
    let mut loaded = Loaded::default();
    let mut outline = Vec::new();
    while let Some(range) = left.take() {
        let page = store.read(&range).await?;
        if purpose == Purpose::Outline {
            store.count(&page);
        }
        loaded = loaded.with(&page);
        page.rows().iter().try_for_each(|row| {
            let key = &row.key()[PREFIX.len()..];
            weight(row).map(|weight| {
                if !store.is_settled(key) {
                    store.restore(key, i64::from(weight));
                }
            })
        })?;
        let next = (page.bytes() >= tuning.page_bytes)
            .then(|| page.rows().last().map(|row| successor(row.key())))
            .flatten();
        match next {
            None => store.settle(&settled(&begin, &end)?),
            Some(next) => {
                store.settle(
                    &KeyRange::new(sampled(&begin), sampled(&next)).map_err(Fault::genuine)?,
                );
                left = KeyRange::new(next.clone(), end.clone())
                    .ok()
                    .filter(|rest| !rest.is_empty());
                begin = next;
            }
        }
        match purpose {
            Purpose::Outline => outline.push(page),
            Purpose::Piece if left.is_some() => {
                store
                    .host()
                    .pause(tuning.page_pause, Priority::DEFAULT_DELAY)
                    .await?;
            }
            Purpose::Piece => {}
        }
    }
    let rest = KeyRange::new(begin, end).map_err(Fault::genuine)?;
    store.report_range(&rest, loaded);
    Ok(outline)
}

fn bounds<P: Page>(outline: &[P], pieces: u64) -> Result<Vec<Bytes>, Fault> {
    let weights = outline
        .iter()
        .flat_map(|page| page.rows())
        .map(|row| weight(row).map(|weight| (row, weight)))
        .collect::<Result<Vec<_>, _>>()?;
    let total = weights.iter().fold(0u64, |total, (_, weight)| {
        total.wrapping_add(*weight as u64)
    });
    let most = total / pieces + 1;
    let first = Bytes::from_static(PREFIX);
    let (mut bounds, _) = weights.iter().fold(
        (vec![first], 0i32),
        |(mut bounds, gathered), (row, weight)| match gathered as u64 >= most {
            true => {
                bounds.push(sampled(row.key()));
                (bounds, *weight)
            }
            false => (bounds, gathered.wrapping_add(*weight)),
        },
    );
    bounds.push(Bytes::from_static(END));
    Ok(bounds)
}

pub async fn recover_sample(store: impl SampleStore) -> Result<(), Fault> {
    let outlined = KeyRange::starting_with(Bytes::from_static(LARGEST_WEIGHT_PREFIX));
    let outline = load(&store, outlined, Purpose::Outline).await?;
    store.announce_outline();
    store.admitted().await?;
    let tuning = store.tuning();
    let host = store.host();
    host.pause(tuning.start_pause, Priority::DEFAULT_DELAY)
        .await?;
    let pieces = bounds(&outline, tuning.pieces)?
        .windows(2)
        .map(|ends| KeyRange::new(ends[0].clone(), ends[1].clone()).map_err(Fault::genuine))
        .collect::<Result<Vec<_>, _>>()?;
    let count = pieces.len();
    try_join_all(
        pieces
            .into_iter()
            .map(|piece| load(&store, piece, Purpose::Piece)),
    )
    .await?;
    store.report_pieces(count);
    if host.misbehaves(SLOW_END, Odds::Usual) {
        host.pause(host.uniform() * 10.0, Priority::DEFAULT_DELAY)
            .await?;
    }
    Ok(())
}

pub trait SampleVigil {
    type Host: Host;
    fn host(&self) -> &Self::Host;
    fn recovered(&self) -> Operation<()>;
    fn patience(&self) -> f64;
    fn report_slowness(&self);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Watched {
    Recovered,
    Slow,
}

pub async fn watch_recovery(vigil: impl SampleVigil) -> Result<(), Fault> {
    let watched = choose([Watched::Recovered, Watched::Slow].into_iter().map(
        |watched| -> Operation<Watched> {
            let event = match watched {
                Watched::Recovered => vigil.recovered(),
                Watched::Slow => vigil
                    .host()
                    .pause(vigil.patience(), Priority::DEFAULT_DELAY),
            };
            Box::pin(event.map_ok(move |()| watched))
        },
    ))
    .await?;
    if watched == Watched::Slow {
        vigil.report_slowness();
    }
    Ok(())
}
