use std::str::FromStr;

use bytes::Bytes;
use crustacean_backup::{database::Row, local_time::LocalTime};
use crustacean_core::{address::Address, key::KeyRange};
use crustacean_runtime::fault::Fault;

use crate::{packed::described, refusal::Refusal, session::Session};

const LINEAGE: &[u8] = b"\xff\xff/actor_lineage/";
const BY_STATE: &[u8] = b"state/";
const BY_TIME: &[u8] = b"time/";
const COMMAND: &str = "read actor_lineage";
const MOMENT: &std::ffi::CStr = c"%FT%T%z";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum WaitState {
    Disk,
    Network,
    Running,
}

impl WaitState {
    const ALL: [Self; 3] = [Self::Disk, Self::Network, Self::Running];

    pub fn of_number(number: i32) -> Option<Self> {
        Self::ALL.into_iter().find(|state| *state as i32 == number)
    }

    fn name(self) -> &'static str {
        match self {
            Self::Disk => "Disk",
            Self::Network => "Network",
            Self::Running => "Running",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Unreadable;

impl FromStr for WaitState {
    type Err = Unreadable;

    fn from_str(text: &str) -> Result<Self, Unreadable> {
        let known = Self::ALL.into_iter().find(|state| {
            let name = state.name();
            text == name || text == name.to_ascii_lowercase()
        });
        known.ok_or(Unreadable)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Question {
    pub host: Address,
    pub states: [WaitState; 2],
    pub moments: [i64; 2],
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Portion {
    pub state: WaitState,
    pub packed: Bytes,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Sample {
    pub moment: f64,
    pub portions: Vec<Portion>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Index {
    State,
    Time,
}

impl Index {
    fn of(range: &KeyRange) -> Option<Self> {
        [Self::State, Self::Time].into_iter().find(|index| {
            let covered = KeyRange::starting_with(index.prefix());
            covered.begin() <= range.begin() && range.end() <= covered.end()
        })
    }

    fn prefix(self) -> Bytes {
        let place = match self {
            Self::State => BY_STATE,
            Self::Time => BY_TIME,
        };
        [LINEAGE, place].concat().into()
    }

    fn key(self, host: Address, state: WaitState, date: &str, number: i32) -> Bytes {
        let state = state.name();
        let place = match self {
            Self::State => format!("{host}/{state}/{date}/{number}"),
            Self::Time => format!("{host}/{date}/{state}/{number}"),
        };
        [&self.prefix(), place.as_bytes()].concat().into()
    }
}

#[derive(Clone, Copy)]
struct Bound {
    host: Option<Address>,
    state: WaitState,
    moment: i64,
    number: i32,
}

impl Bound {
    const FIRST: Self = Self {
        host: None,
        state: WaitState::Disk,
        moment: 0,
        number: 0,
    };
    const LAST: Self = Self {
        host: None,
        state: WaitState::Running,
        moment: i64::MAX,
        number: i32::MAX,
    };

    fn read(
        self,
        index: Index,
        fields: &[&str],
        session: &impl Session,
    ) -> Result<Self, Unreadable> {
        fields
            .iter()
            .skip(1)
            .enumerate()
            .try_fold(self, |bound, (place, field)| match (place, index) {
                (0, _) => {
                    let host = session.address(field.as_bytes()).map_err(|_| Unreadable)?;
                    Ok(Self {
                        host: Some(host),
                        ..bound
                    })
                }
                (1, Index::State) | (2, Index::Time) => Ok(Self {
                    state: field.parse()?,
                    ..bound
                }),
                (1, Index::Time) | (2, Index::State) => Ok(Self {
                    moment: moment(field)?,
                    ..bound
                }),
                (3, _) => Ok(Self {
                    number: whole(field)?,
                    ..bound
                }),
                _ => Ok(bound),
            })
    }
}

fn whole(text: &str) -> Result<i32, Unreadable> {
    let text = text.trim_start_matches([' ', '\t', '\n', '\x0b', '\x0c', '\r']);
    let digits = text.strip_prefix(['+', '-']).unwrap_or(text);
    let length = digits.bytes().take_while(u8::is_ascii_digit).count();
    let length = text.len() - digits.len() + length;
    text[..length].parse().map_err(|_| Unreadable)
}

fn moment(text: &str) -> Result<i64, Unreadable> {
    let LocalTime(moment) = LocalTime::with_zone(text, MOMENT).ok_or(Unreadable)?;
    Ok(moment)
}

struct Wanted {
    index: Index,
    question: Question,
    numbers: std::ops::Range<i32>,
}

fn wanted(session: &impl Session, range: &KeyRange) -> Result<Wanted, &'static str> {
    let fields = |key: &Bytes| -> Vec<String> {
        let place = key.get(LINEAGE.len()..).unwrap_or_default();
        let place = String::from_utf8_lossy(place).into_owned();
        place.split_terminator('/').map(ToOwned::to_owned).collect()
    };
    let bounds = [range.begin(), range.end()].map(fields);
    let [first, last] = bounds
        .each_ref()
        .map(|fields| -> Vec<&str> { fields.iter().map(String::as_str).collect() });
    (first.len() >= 2 && last.len() >= 2)
        .then_some(())
        .ok_or("missing required parameters (index, host)")?;
    let index = Index::of(range).ok_or("invalid index in actor_lineage")?;
    let unreadable = |_| "failed to parse key";
    let begin = Bound::FIRST
        .read(index, &first, session)
        .map_err(unreadable)?;
    let end = match range.begin() == range.end() {
        true => Bound {
            host: begin.host,
            ..Bound::LAST
        },
        false => Bound::LAST
            .read(index, &last, session)
            .map_err(unreadable)?,
    };
    let host = begin.host.filter(|_| begin.host == end.host);
    let host = host.ok_or("the host must remain the same on both ends of the range")?;
    Ok(Wanted {
        index,
        question: Question {
            host,
            states: [begin.state, end.state],
            moments: [begin.moment, end.moment],
        },
        numbers: begin.number..end.number,
    })
}

struct Tally {
    moment: i64,
    number: i32,
}

impl Wanted {
    fn rows(&self, samples: &[Sample]) -> Result<Vec<Row>, Fault> {
        let mut rows = Vec::new();
        let mut tally = Tally {
            moment: 0,
            number: -1,
        };
        for sample in samples {
            let moment = sample.moment as i64;
            tally = Tally {
                moment,
                number: match tally.moment == moment {
                    true => tally.number + 1,
                    false => 0,
                },
            };
            let date = LocalTime(moment).formatted(MOMENT).unwrap_or_default();
            let key = |state| {
                self.index
                    .key(self.question.host, state, &date, tally.number)
            };
            let portions = sample.portions.iter();
            for portion in portions.filter(|_| self.numbers.contains(&tally.number)) {
                let value = described(&portion.packed)
                    .map_err(|_| Fault::violated("a lineage sample is readable"))?;
                rows.push(Row {
                    key: key(portion.state),
                    value: value.into(),
                });
            }
            if sample.portions.is_empty() {
                rows.push(Row {
                    key: key(WaitState::Running),
                    value: Bytes::from_static(b"{}"),
                });
            }
        }
        Ok(rows)
    }
}

pub async fn read(session: &impl Session, range: &KeyRange) -> Result<Vec<Row>, Fault> {
    let wanted = wanted(session, range)
        .map_err(|complaint| Refusal::of(COMMAND, complaint).raise(session))?;
    let samples = session.lineage(wanted.question).await?;
    wanted.rows(&samples)
}
