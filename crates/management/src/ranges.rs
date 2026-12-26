use bytes::Bytes;
use crustacean_backup::database::{Privilege, Row, Rows, Selection, Transaction, persevere};
use crustacean_core::{key::KeyRange, protocol::Direction, tuple};
use crustacean_runtime::{fault::Fault, host::Host};

const SECTION: &[u8] = b"\xff\x02/ddconfig/";
const MAP: &[u8] = b"userRangeConfig";
const TRIGGER: &[u8] = b"_changeTrigger";
const UNSTAMPED: &[u8] = &[0; 14];
const FIRST_KEY: &[u8] = b"";
const LAST_KEY: &[u8] = b"\xff\xff";
const PAGE: usize = 100_000;
const OPERATOR: &[Privilege] = &[
    Privilege::SystemKeys,
    Privilege::FirstInLine,
    Privilege::LockAware,
];

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Settings {
    pub replication: Option<i32>,
    pub team: Option<i32>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Boundary {
    pub key: Bytes,
    pub settings: Settings,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Change {
    Update(Settings),
    Replace(Settings),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Edit {
    Set(Boundary),
    Erase(Bytes),
}

pub trait Planner: Host {
    fn settings(&self, stored: &[u8]) -> Result<Settings, Fault>;
    fn settings_record(&self, settings: Settings) -> Result<Bytes, Fault>;
}

impl Change {
    fn given(self) -> Settings {
        match self {
            Self::Update(settings) | Self::Replace(settings) => settings,
        }
    }

    fn over(self, former: Settings) -> Settings {
        match self {
            Self::Update(settings) => Settings {
                replication: settings.replication.or(former.replication),
                team: settings.team.or(former.team),
            },
            Self::Replace(settings) => settings,
        }
    }

    pub fn edits(self, range: &KeyRange, boundaries: &[Boundary]) -> Vec<Edit> {
        let (begin, end) = (range.begin(), range.end());
        let first = boundaries.partition_point(|boundary| boundary.key < *begin);
        let past = boundaries.partition_point(|boundary| boundary.key < *end);
        let (inside, before) = (&boundaries[first..past], boundaries[..first].last());
        let before = before.map(|boundary| boundary.settings);
        let begun = self.over(before.unwrap_or_default());
        let has_begin = inside.first().is_some_and(|first| first.key == *begin);
        let stored = match boundaries.get(first) {
            Some(_) => begun,
            None => self.given(),
        };
        let opening = (!has_begin && before != Some(begun)).then(|| {
            Edit::Set(Boundary {
                key: begin.clone(),
                settings: stored,
            })
        });
        let start = match has_begin {
            true => before,
            false => Some(begun),
        };
        let changed = inside.iter().map(|boundary| self.over(boundary.settings));
        let former = std::iter::once(start).chain(changed.clone().map(Some));
        let within = inside.iter().zip(changed.clone()).zip(former);
        let within = within.map(
            |((boundary, settings), former)| match former == Some(settings) {
                true => Edit::Erase(boundary.key.clone()),
                false => Edit::Set(Boundary {
                    key: boundary.key.clone(),
                    settings,
                }),
            },
        );
        let last = changed.last().unwrap_or(begun);
        let original = boundaries[..past].last();
        let original = original.map_or(Settings::default(), |boundary| boundary.settings);
        let at_end = boundaries.get(past).filter(|next| next.key == *end);
        let ending = match at_end {
            Some(boundary) => (boundary.settings == last).then(|| Edit::Erase(end.clone())),
            None => (original != last).then(|| {
                Edit::Set(Boundary {
                    key: end.clone(),
                    settings: original,
                })
            }),
        };
        opening.into_iter().chain(within).chain(ending).collect()
    }
}

fn section(name: &[u8]) -> Bytes {
    [SECTION, &tuple::bytes(name)].concat().into()
}

fn packed(key: &[u8]) -> Bytes {
    [&section(MAP)[..], &tuple::bytes(key)].concat().into()
}

fn after(key: &[u8]) -> Bytes {
    [key, b"\0"].concat().into()
}

fn boundary(planner: &impl Planner, row: &Row) -> Result<Boundary, Fault> {
    let key = tuple::text(&row.key.slice(section(MAP).len()..));
    Ok(Boundary {
        key: key
            .ok_or_else(|| Fault::violated("a range boundary is a key"))?
            .into(),
        settings: planner.settings(&row.value)?,
    })
}

async fn boundaries(
    planner: &impl Planner,
    transaction: &impl Transaction,
    sought: Bytes,
    range: &KeyRange,
) -> Result<Vec<Boundary>, Fault> {
    let earlier = KeyRange::new(section(MAP), sought).map_err(Fault::genuine)?;
    let closest = Selection {
        rows: Some(1),
        direction: Direction::Reverse,
        ..Selection::from(&earlier)
    };
    let closest = transaction.select(&closest).await?.every();
    let begin = closest.into_iter().next().map(|row| row.key);
    let end = after(&packed(range.end()));
    let mut found = Vec::new();
    let mut next = Some(begin.unwrap_or_else(|| packed(range.begin())));
    while let Some(begin) = next {
        let page = KeyRange::new(begin, end.clone()).map_err(Fault::genuine)?;
        let page = transaction.scan(&page, PAGE).await?;
        next = match &page {
            Rows::Complete(_) => None,
            Rows::Limited(rows) => rows.last().map(|row| after(&row.key)),
        };
        let read = page.every().into_iter().map(|row| boundary(planner, &row));
        found.extend(read.collect::<Result<Vec<_>, Fault>>()?);
    }
    Ok(found)
}

fn apply(planner: &impl Planner, transaction: &impl Transaction, edit: &Edit) -> Result<(), Fault> {
    match edit {
        Edit::Set(Boundary { key, settings }) => {
            transaction.set(&packed(key), &planner.settings_record(*settings)?)?;
        }
        Edit::Erase(key) => transaction.clear(&KeyRange::single(packed(key)))?,
    }
    transaction.stamp(&section(TRIGGER), UNSTAMPED)
}

pub async fn change(
    planner: &impl Planner,
    transaction: &impl Transaction,
    range: &KeyRange,
    change: Change,
) -> Result<(), Fault> {
    persevere(transaction, OPERATOR, async |transaction| {
        let found = boundaries(planner, transaction, packed(range.begin()), range).await?;
        let edits = change.edits(range, &found);
        edits
            .iter()
            .try_for_each(|edit| apply(planner, transaction, edit))?;
        transaction.commit().await
    })
    .await
}

pub async fn every(
    planner: &impl Planner,
    transaction: &impl Transaction,
) -> Result<Vec<Boundary>, Fault> {
    let everything = KeyRange::new(Bytes::from_static(FIRST_KEY), Bytes::from_static(LAST_KEY));
    let everything = everything.map_err(Fault::genuine)?;
    persevere(transaction, OPERATOR, async |transaction| {
        let sought = after(&packed(FIRST_KEY));
        let found = boundaries(planner, transaction, sought, &everything).await?;
        transaction.commit().await?;
        let unset = |key: &Bytes| Boundary {
            key: key.clone(),
            settings: Settings::default(),
        };
        let is_open = found.first().is_none_or(|first| !first.key.is_empty());
        let is_unclosed = found.last().is_none_or(|last| last.key < *everything.end());
        let first = is_open.then(|| unset(everything.begin()));
        let last = is_unclosed.then(|| unset(everything.end()));
        Ok(first.into_iter().chain(found).chain(last).collect())
    })
    .await
}
