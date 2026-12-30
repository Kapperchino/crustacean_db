use std::collections::BTreeMap;

use bytes::Bytes;
use crustacean_runtime::{codec::Coded, coded, fault::Fault};

use crate::json::{Array, Body, Composed, Object, Written};

const ERROR: Bytes = Bytes::from_static(b"ERROR");
const LEFT: Bytes = Bytes::from_static(b"a");
const RIGHT: Bytes = Bytes::from_static(b"b");
const TIMESTAMP: Bytes = Bytes::from_static(b"timestamp");
const VERSION: Bytes = Bytes::from_static(b"version");

pub type Tree = BTreeMap<Bytes, Value>;

#[derive(Clone, Debug, Default, PartialEq)]
pub enum Value {
    Tree(Tree),
    List(Vec<Value>),
    Text(Bytes),
    Flag(bool),
    Whole(i64),
    Unsigned(u64),
    Real(f64),
    #[default]
    Null,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Tree,
    List,
    Text,
    Flag,
    Whole,
    Real,
    Null,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Entry {
    pub name: Bytes,
    pub value: Value,
}

coded!(Entry { name, value });

impl Value {
    pub fn into_tree(self) -> Option<Tree> {
        match self {
            Self::Tree(tree) => Some(tree),
            _ => None,
        }
    }
}

impl Written for Value {
    fn write_to(&self, body: &mut Body) {
        match self {
            Self::Tree(tree) => Object::from(tree).write_to(body),
            Self::List(values) => values.iter().collect::<Array>().write_to(body),
            Self::Text(text) => text.write_to(body),
            Self::Flag(flag) => flag.write_to(body),
            Self::Whole(number) => number.write_to(body),
            Self::Unsigned(number) => number.write_to(body),
            Self::Real(number) => number.write_to(body),
            Self::Null => Composed(b"null").write_to(body),
        }
    }
}

impl Coded for Value {
    fn write(&self, output: &mut Vec<u8>) {
        match self {
            Self::Tree(tree) => {
                0_i32.write(output);
                (tree.len() as i32).write(output);
                tree.iter().for_each(|(name, value)| {
                    name.write(output);
                    value.write(output);
                });
            }
            Self::List(items) => {
                1_i32.write(output);
                items.write(output);
            }
            Self::Text(text) => {
                2_i32.write(output);
                text.write(output);
            }
            Self::Flag(flag) => {
                3_i32.write(output);
                flag.write(output);
            }
            Self::Whole(number) => {
                4_i32.write(output);
                number.write(output);
            }
            Self::Real(number) => {
                5_i32.write(output);
                number.write(output);
            }
            Self::Null => 6_i32.write(output),
            Self::Unsigned(number) => {
                7_i32.write(output);
                number.write(output);
            }
        }
    }

    fn read(input: &mut Bytes) -> Result<Self, Fault> {
        match i32::read(input)? {
            0 => Vec::<Entry>::read(input).map(|entries| {
                let entries = entries.into_iter();
                Self::Tree(entries.map(|entry| (entry.name, entry.value)).collect())
            }),
            1 => Vec::read(input).map(Self::List),
            2 => Bytes::read(input).map(Self::Text),
            3 => bool::read(input).map(Self::Flag),
            4 => i64::read(input).map(Self::Whole),
            5 => f64::read(input).map(Self::Real),
            6 => Ok(Self::Null),
            7 => u64::read(input).map(Self::Unsigned),
            _ => Err(Fault::violated("the kind of a value is known")),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Operator {
    Latest,
    Last,
    Expires,
    CountKeys,
    Max,
    Min,
    Sum,
    And,
    Or,
    Unknown,
}

impl From<&Bytes> for Operator {
    fn from(name: &Bytes) -> Self {
        match name.as_ref() {
            b"$latest" => Self::Latest,
            b"$last" => Self::Last,
            b"$expires" => Self::Expires,
            b"$count_keys" => Self::CountKeys,
            b"$max" => Self::Max,
            b"$min" => Self::Min,
            b"$sum" => Self::Sum,
            b"$and" => Self::And,
            b"$or" => Self::Or,
            _ => Self::Unknown,
        }
    }
}

fn operator_of(tree: &Tree) -> Option<&Bytes> {
    tree.keys().find(|name| name.first() == Some(&b'$'))
}

fn larger<T: PartialOrd>(left: T, right: T) -> T {
    match left < right {
        true => right,
        false => left,
    }
}

fn smaller<T: PartialOrd>(left: T, right: T) -> T {
    match right < left {
        true => right,
        false => left,
    }
}

enum Pair {
    Whole(i64, i64),
    Real(f64, f64),
    Text(Bytes, Bytes),
    Flag(bool, bool),
    Tree(Tree, Tree),
    Null,
    List,
    Unlike,
}

impl Pair {
    fn of(left: Value, right: Value) -> Self {
        match (left.kind(), right.kind()) {
            (Kind::Whole, Kind::Real) | (Kind::Real, Kind::Whole) | (Kind::Real, Kind::Real) => {
                Self::Real(left.real(), right.real())
            }
            (Kind::Whole, Kind::Whole) => Self::Whole(left.whole() as i64, right.whole() as i64),
            _ => match (left, right) {
                (Value::Text(left), Value::Text(right)) => Self::Text(left, right),
                (Value::Flag(left), Value::Flag(right)) => Self::Flag(left, right),
                (Value::Tree(left), Value::Tree(right)) => Self::Tree(left, right),
                (Value::List(_), Value::List(_)) => Self::List,
                (Value::Null, Value::Null) => Self::Null,
                _ => Self::Unlike,
            },
        }
    }

    fn kind(&self) -> Kind {
        match self {
            Self::Whole(..) => Kind::Whole,
            Self::Real(..) => Kind::Real,
            Self::Text(..) => Kind::Text,
            Self::Flag(..) => Kind::Flag,
            Self::Tree(..) => Kind::Tree,
            Self::List => Kind::List,
            Self::Null | Self::Unlike => Kind::Null,
        }
    }

    fn combined(self, operator: Operator) -> Option<Value> {
        match (operator, self) {
            (Operator::Max, Self::Whole(left, right)) => Some(Value::Whole(larger(left, right))),
            (Operator::Min, Self::Whole(left, right)) => Some(Value::Whole(smaller(left, right))),
            (Operator::Sum, Self::Whole(left, right)) => {
                Some(Value::Whole(left.wrapping_add(right)))
            }
            (Operator::Max, Self::Real(left, right)) => Some(Value::Real(larger(left, right))),
            (Operator::Min, Self::Real(left, right)) => Some(Value::Real(smaller(left, right))),
            (Operator::Sum, Self::Real(left, right)) => Some(Value::Real(left + right)),
            (Operator::Max, Self::Text(left, right)) => Some(Value::Text(larger(left, right))),
            (Operator::Min, Self::Text(left, right)) => Some(Value::Text(smaller(left, right))),
            (Operator::Sum, Self::Text(left, right)) => {
                Some(Value::Text(Bytes::from([left, right].concat())))
            }
            (Operator::And, Self::Flag(left, right)) => Some(Value::Flag(left && right)),
            (Operator::Or, Self::Flag(left, right)) => Some(Value::Flag(left || right)),
            (Operator::CountKeys, Self::Tree(left, right)) => {
                let names = left.into_keys().chain(right.into_keys());
                Some(Value::Tree(names.map(|name| (name, Value::Null)).collect()))
            }
            _ => None,
        }
    }
}

fn number_at(tree: &Tree, name: &Bytes) -> f64 {
    match tree.get(name) {
        Some(value) if matches!(value.kind(), Kind::Whole | Kind::Real) => value.real(),
        _ => 0.0,
    }
}

fn version_of(tree: &Tree) -> u64 {
    match tree.get(&VERSION) {
        Some(value) if value.kind() == Kind::Whole => value.whole(),
        _ => 0,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Horizon(pub u64);

impl Horizon {
    fn passed(self, tree: &Tree) -> bool {
        (1..=self.0).contains(&version_of(tree))
    }

    pub fn merge(self, tree: &mut Tree, other: Tree) {
        other.into_iter().for_each(|(name, value)| {
            let place = tree.entry(name).or_default();
            *place = self.merged(std::mem::take(place), value);
        });
    }

    fn merged(self, left: Value, right: Value) -> Value {
        match (left, right) {
            (left, Value::Null) => left,
            (Value::Null, right) => right,
            (Value::Tree(left), _) if left.contains_key(&ERROR) => Value::Tree(left),
            (left, right) if left.kind() != right.kind() => {
                Value::conflict("Incompatible types.", left, right)
            }
            (Value::Tree(left), Value::Tree(right)) => self.merged_trees(left, right),
            (Value::List(left), Value::List(right)) => Value::List([left, right].concat()),
            (left, right) if left == right => left,
            (left, right) => Value::conflict("Values do not match.", left, right),
        }
    }

    fn merged_trees(self, mut left: Tree, right: Tree) -> Value {
        match (operator_of(&left).cloned(), operator_of(&right).cloned()) {
            (None, None) => {
                self.merge(&mut left, right);
                Value::Tree(left)
            }
            (Some(name), Some(other)) if name == other => self.operated(name, left, right),
            _ => Value::conflict(
                "Operators do not match",
                Value::Tree(left),
                Value::Tree(right),
            ),
        }
    }

    fn operated(self, name: Bytes, left: Tree, right: Tree) -> Value {
        let first = left.get(&name).cloned().unwrap_or_default();
        let second = right.get(&name).cloned().unwrap_or_default();
        match Operator::from(&name) {
            Operator::Latest => {
                let ours = number_at(&left, &TIMESTAMP);
                let theirs = number_at(&right, &TIMESTAMP);
                let (value, timestamp) = match ours > theirs {
                    true => (first, ours),
                    false => (second, theirs),
                };
                Value::Tree(Tree::from([
                    (name, value),
                    (TIMESTAMP, Value::Real(timestamp)),
                ]))
            }
            Operator::Last => Value::Tree(Tree::from([(name, second)])),
            Operator::Expires => {
                let kept = |tree: &Tree, value| match self.passed(tree) {
                    true => Value::Null,
                    false => value,
                };
                let value = self.merged(kept(&left, first), kept(&right, second));
                Value::Tree(Tree::from([(name, value)]))
            }
            operator => match Pair::of(first, second) {
                Pair::Null => Value::Tree(left),
                Pair::Unlike => Value::conflict(
                    "Incompatible operator value types",
                    Value::Tree(left),
                    Value::Tree(right),
                ),
                pair => {
                    let kind = pair.kind();
                    Value::Tree(match pair.combined(operator) {
                        Some(value) => Tree::from([(name, value)]),
                        None => Tree::from([
                            (
                                ERROR,
                                Value::text("Unsupported operator / value type combination."),
                            ),
                            (Bytes::from_static(b"operator"), Value::Text(name)),
                            (Bytes::from_static(b"type"), Value::Whole(kind as i64)),
                        ]),
                    })
                }
            },
        }
    }

    pub fn clean(self, tree: Tree) -> Tree {
        tree.into_iter()
            .filter_map(|(name, value)| self.settled(value).map(|value| (name, value)))
            .collect()
    }

    fn settled(self, value: Value) -> Option<Value> {
        match value {
            Value::Tree(mut tree) => match operator_of(&tree).cloned() {
                None => Some(Value::Tree(self.clean(tree))),
                Some(name) => {
                    let has_passed = self.passed(&tree);
                    let value = tree.remove(&name).unwrap_or_default();
                    match Operator::from(&name) {
                        Operator::CountKeys => Some(Value::Whole(value.breadth())),
                        Operator::Expires if has_passed => None,
                        _ => self.settled(value),
                    }
                }
            },
            value => Some(value),
        }
    }
}

impl Value {
    fn kind(&self) -> Kind {
        match self {
            Self::Tree(_) => Kind::Tree,
            Self::List(_) => Kind::List,
            Self::Text(_) => Kind::Text,
            Self::Flag(_) => Kind::Flag,
            Self::Whole(_) | Self::Unsigned(_) => Kind::Whole,
            Self::Real(_) => Kind::Real,
            Self::Null => Kind::Null,
        }
    }

    fn text(text: &'static str) -> Self {
        Self::Text(Bytes::from_static(text.as_bytes()))
    }

    fn conflict(reason: &'static str, left: Self, right: Self) -> Self {
        Self::Tree(Tree::from([
            (ERROR, Self::text(reason)),
            (LEFT, left),
            (RIGHT, right),
        ]))
    }

    fn real(&self) -> f64 {
        match self {
            Self::Whole(number) => *number as f64,
            Self::Unsigned(number) => *number as f64,
            Self::Real(number) => *number,
            _ => 0.0,
        }
    }

    fn whole(&self) -> u64 {
        match self {
            Self::Whole(number) => *number as u64,
            Self::Unsigned(number) => *number,
            _ => 0,
        }
    }

    fn breadth(&self) -> i64 {
        match self {
            Self::Tree(tree) => tree.len() as i64,
            _ => 1,
        }
    }
}
