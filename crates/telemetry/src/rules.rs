use bytes::Bytes;
use crustacean_core::{error::ErrorCode, tuple};
use crustacean_runtime::fault::Fault;

const UNREADABLE: Fault = Fault::genuine(ErrorCode::INVALID_TUPLE_TYPE);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Recording {
    Off,
    From(i32),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Identity {
    pub name: Bytes,
    pub kind: Bytes,
    pub id: Bytes,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Pattern(Bytes);

impl Pattern {
    fn matches(&self, subject: &[u8]) -> bool {
        self.0.is_empty()
            || subject
                .windows(self.0.len())
                .any(|window| window == self.0.as_ref())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Rule {
    name: Pattern,
    kind: Pattern,
    address: Pattern,
    id: Pattern,
    recording: Recording,
}

impl Rule {
    pub fn parsed(number: &Bytes, packed: &Bytes) -> Result<Self, Fault> {
        tuple::parsed(number)
            .and_then(|elements| tuple::integer(elements.first()?))
            .ok_or(UNREADABLE)?;
        let elements = tuple::parsed(packed).ok_or(UNREADABLE)?;
        let pattern = |index: usize| {
            elements
                .get(index)
                .map_or(Some(Pattern::default()), |element| {
                    tuple::text(element).map(|text| Pattern(text.into()))
                })
                .ok_or(UNREADABLE)
        };
        let number = |index: usize| {
            elements
                .get(index)
                .map_or(Some(0), |element| tuple::integer(element))
                .ok_or(UNREADABLE)
        };
        let least_level = number(5)? as i32;
        Ok(Self {
            name: pattern(0)?,
            kind: pattern(1)?,
            address: pattern(2)?,
            id: pattern(3)?,
            recording: match number(4)? {
                0 => Recording::Off,
                _ => Recording::From(least_level),
            },
        })
    }

    fn covers(&self, meter: &Identity, address: &[u8]) -> bool {
        self.address.matches(address)
            && self.name.matches(&meter.name)
            && self.kind.matches(&meter.kind)
            && self.id.matches(&meter.id)
    }
}

pub struct Rulebook(Vec<Rule>);

impl From<Vec<Rule>> for Rulebook {
    fn from(rules: Vec<Rule>) -> Self {
        Self(rules)
    }
}

impl Rulebook {
    pub fn ruling(&self, meter: &Identity, address: &[u8]) -> Recording {
        self.0
            .iter()
            .rev()
            .find(|rule| rule.covers(meter, address))
            .map_or(Recording::Off, |rule| rule.recording)
    }
}
