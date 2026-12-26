use std::mem;

use crustacean_encryption::json::{Json, Member, Spelling};

const SIGIL: u8 = b'$';
const LATEST: &str = "$latest";
const LAST: &str = "$last";
const EXPIRES: &str = "$expires";
const COUNT_KEYS: &str = "$count_keys";
const FAILURE: &str = "ERROR";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Horizon(pub u64);

impl Horizon {
    pub const NEVER: Self = Self(u64::MAX);

    fn admits(self, operand: &Json) -> bool {
        let version = operand.member("version").and_then(Json::as_integer::<i128>);
        let version = version.map_or(0, |version| version as u64);
        version == 0 || version > self.0
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i64)]
enum Variety {
    Object,
    Array,
    Text,
    Boolean,
    Integer,
    Real,
    Null,
}

impl From<&Json> for Variety {
    fn from(value: &Json) -> Self {
        match value {
            Json::Object(_) => Self::Object,
            Json::Array(_) => Self::Array,
            Json::Text(_) => Self::Text,
            Json::Boolean(_) => Self::Boolean,
            Json::Integer(_) => Self::Integer,
            Json::Real(_) => Self::Real,
            Json::Null => Self::Null,
        }
    }
}

enum Outcome {
    Value(Json),
    Unchanged,
    Incompatible,
    Unsupported,
}

fn text(words: &str) -> Json {
    Json::Text(words.as_bytes().to_vec())
}

fn failure(reason: &str, first: Json, second: &Json) -> Json {
    Json::object([(FAILURE, text(reason)), ("a", first), ("b", second.clone())])
}

fn real(value: &Json) -> Option<f64> {
    match value {
        Json::Integer(number) => Some(*number as f64),
        Json::Real(number) => Some(*number),
        _ => None,
    }
}

fn moment(operand: &Json) -> f64 {
    operand.member("timestamp").and_then(real).unwrap_or(0.0)
}

fn operator_of(members: &[Member]) -> Option<String> {
    let operator = members
        .iter()
        .find(|member| member.name.first() == Some(&SIGIL))?;
    Some(String::from_utf8_lossy(&operator.name).into_owned())
}

pub fn members_of(document: &[u8]) -> Option<Vec<Member>> {
    match Json::read(document, Spelling::Bytes).map(ordered) {
        Ok(Json::Object(members)) => Some(members),
        _ => None,
    }
}

fn ordered(value: Json) -> Json {
    match value {
        Json::Object(members) => {
            let mut known = Vec::new();
            members.into_iter().for_each(|Member { name, value }| {
                *slot(&mut known, &name) = ordered(value);
            });
            Json::Object(known)
        }
        Json::Array(items) => Json::Array(items.into_iter().map(ordered).collect()),
        value => value,
    }
}

pub fn slot<'a>(members: &'a mut Vec<Member>, name: &[u8]) -> &'a mut Json {
    let place = members.binary_search_by(|member| member.name.as_slice().cmp(name));
    let index = place.unwrap_or_else(|index| {
        let name = name.to_vec();
        let value = Json::Null;
        members.insert(index, Member { name, value });
        index
    });
    &mut members[index].value
}

pub fn absorb(target: &mut Vec<Member>, source: &[Member], horizon: Horizon) {
    source.iter().for_each(|member| {
        let known = slot(target, &member.name);
        *known = merged(mem::replace(known, Json::Null), &member.value, horizon);
    });
}

pub fn merged(target: Json, source: &Json, horizon: Horizon) -> Json {
    match (target, source) {
        (target, Json::Null) => target,
        (Json::Null, source) => source.clone(),
        (target, _) if target.member(FAILURE).is_some() => target,
        (Json::Object(first), Json::Object(second)) => merged_objects(first, second, horizon),
        (Json::Array(mut first), Json::Array(second)) => {
            first.extend_from_slice(second);
            Json::Array(first)
        }
        (target, source) if Variety::from(&target) != Variety::from(source) => {
            failure("Incompatible types.", target, source)
        }
        (target, source) if target == *source => target,
        (target, source) => failure("Values do not match.", target, source),
    }
}

fn merged_objects(mut first: Vec<Member>, second: &[Member], horizon: Horizon) -> Json {
    match (operator_of(&first), operator_of(second)) {
        (None, None) => {
            absorb(&mut first, second, horizon);
            Json::Object(first)
        }
        (Some(first_operator), Some(second_operator)) if first_operator == second_operator => {
            let second = Json::Object(second.to_vec());
            operated(&first_operator, Json::Object(first), &second, horizon)
        }
        _ => {
            let second = Json::Object(second.to_vec());
            failure("Operators do not match", Json::Object(first), &second)
        }
    }
}

fn operand(operation: &Json, operator: &str) -> Json {
    operation.member(operator).cloned().unwrap_or(Json::Null)
}

fn operated(operator: &str, first: Json, second: &Json, horizon: Horizon) -> Json {
    let (a, b) = (operand(&first, operator), operand(second, operator));
    match operator {
        LATEST => {
            let (value, moment) = match (moment(&first), moment(second)) {
                (earlier, later) if earlier > later => (a, earlier),
                (_, later) => (b, later),
            };
            Json::object([(operator, value), ("timestamp", Json::Real(moment))])
        }
        LAST => Json::object([(operator, b)]),
        EXPIRES => {
            let kept = Some(a).filter(|_| horizon.admits(&first));
            let kept = kept.unwrap_or(Json::Null);
            let value = match horizon.admits(second) {
                true => merged(kept, &b, horizon),
                false => kept,
            };
            Json::object([(operator, value)])
        }
        _ => computed(operator, first, second, (a, b)),
    }
}

fn computed(operator: &str, first: Json, second: &Json, operands: (Json, Json)) -> Json {
    let variety = match (&operands.0, &operands.1) {
        (Json::Integer(_), Json::Real(_)) => Variety::Real,
        (operand, _) => Variety::from(operand),
    };
    let value = match operands {
        (Json::Null, Json::Null) => Outcome::Unchanged,
        (Json::Boolean(a), Json::Boolean(b)) => decided(operator, a, b),
        (Json::Integer(a), Json::Integer(b)) => {
            chosen(operator, a as i64, b as i64, |a, b| a.wrapping_add(b))
                .map_or(Outcome::Unsupported, |number| {
                    Outcome::Value(Json::Integer(number.into()))
                })
        }
        (Json::Text(a), Json::Text(b)) => chosen(operator, a, b, |a, b| [a, b].concat())
            .map(Json::Text)
            .map_or(Outcome::Unsupported, Outcome::Value),
        (Json::Object(a), Json::Object(b)) => counted(operator, a, b),
        (Json::Array(_), Json::Array(_)) => Outcome::Unsupported,
        (a, b) => match (real(&a), real(&b)) {
            (Some(a), Some(b)) => chosen(operator, a, b, |a, b| a + b)
                .map(Json::Real)
                .map_or(Outcome::Unsupported, Outcome::Value),
            _ => Outcome::Incompatible,
        },
    };
    match value {
        Outcome::Unchanged => first,
        Outcome::Value(value) => Json::object([(operator, value)]),
        Outcome::Incompatible => failure("Incompatible operator value types", first, second),
        Outcome::Unsupported => Json::object([
            (
                FAILURE,
                text("Unsupported operator / value type combination."),
            ),
            ("operator", text(operator)),
            ("type", Json::Integer(variety as i128)),
        ]),
    }
}

fn decided(operator: &str, a: bool, b: bool) -> Outcome {
    match operator {
        "$and" => Outcome::Value(Json::Boolean(a && b)),
        "$or" => Outcome::Value(Json::Boolean(a || b)),
        _ => Outcome::Unsupported,
    }
}

fn chosen<T: PartialOrd>(operator: &str, a: T, b: T, sum: impl FnOnce(T, T) -> T) -> Option<T> {
    match operator {
        "$max" if a < b => Some(b),
        "$min" if b < a => Some(b),
        "$max" | "$min" => Some(a),
        "$sum" => Some(sum(a, b)),
        _ => None,
    }
}

fn counted(operator: &str, a: Vec<Member>, b: Vec<Member>) -> Outcome {
    match operator {
        COUNT_KEYS => {
            let mut combined = Vec::new();
            a.iter().chain(&b).for_each(|member| {
                slot(&mut combined, &member.name);
            });
            Outcome::Value(Json::Object(combined))
        }
        _ => Outcome::Unsupported,
    }
}

pub fn cleaned(members: Vec<Member>, horizon: Horizon) -> Vec<Member> {
    members
        .into_iter()
        .filter_map(|Member { name, value }| {
            evaluated(value, horizon).map(|value| Member { name, value })
        })
        .collect()
}

fn evaluated(value: Json, horizon: Horizon) -> Option<Json> {
    match value {
        Json::Object(members) => match operator_of(&members) {
            None => Some(Json::Object(cleaned(members, horizon))),
            Some(operator) => {
                let operation = Json::Object(members);
                let value = operand(&operation, &operator);
                reduced(&operator, &operation, value, horizon)
            }
        },
        value => Some(value),
    }
}

fn reduced(operator: &str, operation: &Json, value: Json, horizon: Horizon) -> Option<Json> {
    match (operator, value) {
        (COUNT_KEYS, Json::Object(keys)) => Some(Json::Integer(keys.len() as i128)),
        (COUNT_KEYS, _) => Some(Json::Integer(1)),
        (EXPIRES, value) => {
            let value = Some(value).filter(|_| horizon.admits(operation))?;
            evaluated(value, horizon)
        }
        (_, value) => evaluated(value, horizon),
    }
}
