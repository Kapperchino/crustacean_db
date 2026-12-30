use crate::book::Knobs;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Double,
    Int,
    Long,
    Bool,
    Text,
}

#[derive(Clone, Debug, PartialEq)]
pub enum Value {
    Real(f64),
    Whole(i64),
    Switch(bool),
    Text(String),
}

fn whole(text: &str) -> Option<i128> {
    let (sign, digits) = match text.strip_prefix('-') {
        Some(digits) => (-1, digits),
        None => (1, text.strip_prefix('+').unwrap_or(text)),
    };
    let hexadecimal = digits
        .strip_prefix("0x")
        .or_else(|| digits.strip_prefix("0X"));
    let number = match (hexadecimal, digits.strip_prefix('0')) {
        (Some(digits), _) => i128::from_str_radix(digits, 16),
        (None, Some(digits)) if !digits.is_empty() => i128::from_str_radix(digits, 8),
        (None, _) => digits.parse(),
    };
    number.ok().map(|number| sign * number)
}

fn small(text: &str) -> Option<i64> {
    let number = i32::try_from(whole(text)?).ok()?;
    Some(number.into())
}

impl Kind {
    pub fn read(self, text: &str) -> Option<Value> {
        match self {
            Self::Double => text.parse().ok().map(Value::Real),
            Self::Int => small(text).map(Value::Whole),
            Self::Long => i64::try_from(whole(text)?).ok().map(Value::Whole),
            Self::Bool => match text.to_ascii_lowercase().as_str() {
                "true" => Some(Value::Switch(true)),
                "false" => Some(Value::Switch(false)),
                text => small(text).map(|number| Value::Switch(number != 0)),
            },
            Self::Text => Some(Value::Text(text.to_owned())),
        }
    }
}

pub trait Shape: Copy + 'static {
    fn of(value: &Value) -> Option<Self>;
}

impl Shape for f64 {
    fn of(value: &Value) -> Option<Self> {
        match value {
            Value::Real(number) => Some(*number),
            _ => None,
        }
    }
}

impl Shape for i64 {
    fn of(value: &Value) -> Option<Self> {
        match value {
            Value::Whole(number) => Some(*number),
            _ => None,
        }
    }
}

impl Shape for bool {
    fn of(value: &Value) -> Option<Self> {
        match value {
            Value::Switch(switch) => Some(*switch),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reach {
    Settable,
    Fixed,
}

pub struct Knob<T: 'static> {
    pub name: &'static str,
    pub usual: T,
    pub derivation: Option<fn(&Knobs) -> T>,
    pub reach: Reach,
}

impl<T: Copy + 'static> Knob<T> {
    pub const fn usual(name: &'static str, usual: T) -> Self {
        Self {
            name,
            usual,
            derivation: None,
            reach: Reach::Settable,
        }
    }

    pub const fn derived(name: &'static str, usual: T, derivation: fn(&Knobs) -> T) -> Self {
        Self {
            name,
            usual,
            derivation: Some(derivation),
            reach: Reach::Settable,
        }
    }

    pub const fn fixed(self) -> Self {
        Self {
            reach: Reach::Fixed,
            ..self
        }
    }
}

pub enum Reading {
    Real(&'static Knob<f64>),
    Whole(&'static Knob<i64>),
    Switch(&'static Knob<bool>),
}
