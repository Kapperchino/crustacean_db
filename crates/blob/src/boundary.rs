use crustacean_core::{interval::Interval, version::Version};

use crate::packed::{Unpacker, put_count, put_text, put_version};

pub const BOUNDARY_BYTES: usize = 48;
pub const UPDATE_BYTES: usize = 24;

const SET: u8 = 0;
const CLEAR: u8 = 1;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Window {
    pub since: Version,
    pub until: Version,
}

impl Window {
    pub fn contains(&self, version: Version) -> bool {
        (self.since..=self.until).contains(&version)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Change<'a> {
    Set { key: &'a [u8], value: &'a [u8] },
    ClearKey(&'a [u8]),
    ClearRange(Interval<'a>),
}

impl<'a> Change<'a> {
    pub fn clear(range: Interval<'a>) -> Self {
        match range.end().split_last() {
            Some((0, key)) if key == range.begin() => Self::ClearKey(key),
            Some(_) | None => Self::ClearRange(range),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Mutation<'a> {
    pub version: Version,
    pub change: Change<'a>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Action<'a> {
    Set(&'a [u8]),
    Clear,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Update<'a> {
    pub version: Version,
    pub action: Action<'a>,
}

impl<'a> Update<'a> {
    fn value(&self) -> &'a [u8] {
        match self.action {
            Action::Set(value) => value,
            Action::Clear => &[],
        }
    }

    fn pack(&self, target: &mut Vec<u8>) {
        put_version(target, self.version);
        target.push(match self.action {
            Action::Set(_) => SET,
            Action::Clear => CLEAR,
        });
        put_text(target, self.value());
    }

    fn unpack(source: &mut Unpacker<'a>) -> Option<Self> {
        let version = source.version()?;
        let kind = source.byte()?;
        let value = source.text()?;
        match kind {
            SET => Some(Action::Set(value)),
            CLEAR => Some(Action::Clear),
            _ => None,
        }
        .map(|action| Self { version, action })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Gap {
    Kept,
    Cleared,
}

impl Gap {
    fn seen(cleared: Option<Version>, window: Window) -> Self {
        match cleared.is_some_and(|version| window.contains(version)) {
            true => Self::Cleared,
            false => Self::Kept,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Step<'a> {
    pub key: &'a [u8],
    pub action: Option<Action<'a>>,
    pub gap: Gap,
}

impl<'a> Step<'a> {
    pub fn unpack(source: &mut Unpacker<'a>, window: Window) -> Option<Self> {
        let key = source.text()?;
        let count = source.count()?;
        let latest = (0..count).try_fold(None, |latest, _| {
            let update = Update::unpack(source)?;
            Some(
                Some(update)
                    .filter(|it| it.version <= window.until)
                    .or(latest),
            )
        })?;
        let cleared = unpack_cleared(source)?;
        Some(Self::seen(key, latest, cleared, window))
    }

    fn seen(
        key: &'a [u8],
        latest: Option<Update<'a>>,
        cleared: Option<Version>,
        window: Window,
    ) -> Self {
        Self {
            key,
            action: latest
                .filter(|update| update.version >= window.since)
                .map(|update| update.action),
            gap: Gap::seen(cleared, window),
        }
    }
}

fn unpack_cleared(source: &mut Unpacker) -> Option<Option<Version>> {
    match source.byte()? {
        0 => Some(None),
        _ => source.version().map(Some),
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Boundary<'a> {
    pub key: &'a [u8],
    pub updates: Vec<Update<'a>>,
    pub cleared: Option<Version>,
}

impl<'a> Boundary<'a> {
    pub fn new(key: &'a [u8]) -> Self {
        Self {
            key,
            updates: Vec::new(),
            cleared: None,
        }
    }

    pub fn is_clear(&self) -> bool {
        matches!(
            self.updates.last(),
            Some(Update {
                action: Action::Clear,
                ..
            })
        )
    }

    pub fn apply(&mut self, update: Update<'a>) {
        match (self.updates.as_mut_slice(), update.action) {
            ([.., last], Action::Set(_)) if last.version == update.version => *last = update,
            (
                [
                    ..,
                    Update {
                        action: Action::Clear,
                        ..
                    },
                ],
                Action::Clear,
            ) => {}
            (
                [
                    ..,
                    Update {
                        action: Action::Clear,
                        ..
                    },
                    last,
                ],
                Action::Clear,
            ) if last.version == update.version => {
                self.updates.pop();
            }
            ([.., last], Action::Clear) if last.version == update.version => *last = update,
            _ => self.updates.push(update),
        }
    }

    pub fn within(&self, window: Window) -> Step<'a> {
        let latest = self
            .updates
            .iter()
            .rev()
            .find(|update| update.version <= window.until)
            .copied();
        Step::seen(self.key, latest, self.cleared, window)
    }

    pub fn bytes(&self) -> usize {
        let values: usize = self
            .updates
            .iter()
            .map(|update| UPDATE_BYTES + update.value().len())
            .sum();
        BOUNDARY_BYTES + self.key.len() + values
    }

    pub fn pack(&self, target: &mut Vec<u8>) {
        put_text(target, self.key);
        put_count(target, self.updates.len());
        self.updates.iter().for_each(|update| update.pack(target));
        match self.cleared {
            Some(version) => {
                target.push(1);
                put_version(target, version);
            }
            None => target.push(0),
        }
    }

    pub fn unpack(source: &mut Unpacker<'a>) -> Option<Self> {
        let key = source.text()?;
        let count = source.count()?;
        let updates = (0..count)
            .map(|_| Update::unpack(source))
            .collect::<Option<_>>()?;
        Some(Self {
            key,
            updates,
            cleared: unpack_cleared(source)?,
        })
    }
}
