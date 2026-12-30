use std::{
    cell::RefCell,
    collections::{BTreeMap, BTreeSet},
    fmt::{self, Display, Formatter},
};

use bytes::Bytes;
use crustacean_backup::tool::settings::Named;
use crustacean_core::error::ErrorCode;
use crustacean_native_database::configuring::knob_value;
use crustacean_wire::{domain::Flag, interface::configuration::KnobValue};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Remark {
    Unknown(String),
    Misformed { name: String, value: String },
    Idle(String),
}

impl Display for Remark {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unknown(name) => write!(formatter, "WARNING: Invalid knob option '{name}'"),
            Self::Misformed { name, value } => write!(
                formatter,
                "WARNING: Invalid value '{value}' for knob option '{name}'"
            ),
            Self::Idle(name) => write!(
                formatter,
                "WARNING: knob option '{name}' has no effect in this program"
            ),
        }
    }
}

#[derive(Default)]
pub struct Chosen {
    values: BTreeMap<String, KnobValue>,
    asked: RefCell<BTreeSet<String>>,
    pub refused: Vec<Remark>,
}

impl Chosen {
    pub fn read(knobs: &[Named]) -> Self {
        knobs
            .iter()
            .fold(Self::default(), |mut chosen, Named { name, value }| {
                let name = name.to_ascii_lowercase().replace('-', "_");
                match knob_value(name.as_bytes(), &Bytes::copy_from_slice(value.as_bytes())) {
                    Ok(value) => drop(chosen.values.insert(name, value)),
                    Err(fault) if fault.code == ErrorCode::INVALID_OPTION => {
                        chosen.refused.push(Remark::Unknown(name));
                    }
                    Err(_) => chosen.refused.push(Remark::Misformed {
                        value: value.clone(),
                        name,
                    }),
                }
                chosen
            })
    }

    fn value(&self, name: &str) -> Option<&KnobValue> {
        self.asked.borrow_mut().insert(name.to_owned());
        self.values.get(name)
    }

    pub fn whole(&self, name: &str, usual: i64) -> i64 {
        match self.value(name) {
            Some(KnobValue::Int(number)) => (*number).into(),
            Some(KnobValue::Long(number)) => *number,
            Some(KnobValue::Bool(flag)) => i64::from(*flag == Flag::On),
            Some(KnobValue::Double(_) | KnobValue::Text(_)) | None => usual,
        }
    }

    pub fn real(&self, name: &str, usual: f64) -> f64 {
        match self.value(name) {
            Some(KnobValue::Double(number)) => *number,
            _ => usual,
        }
    }

    pub fn text(&self, name: &str) -> Bytes {
        match self.value(name) {
            Some(KnobValue::Text(text)) => text.clone(),
            _ => Bytes::new(),
        }
    }

    pub fn idle(&self) -> Vec<Remark> {
        let asked = self.asked.borrow();
        let idle = self.values.keys().filter(|name| !asked.contains(*name));
        idle.cloned().map(Remark::Idle).collect()
    }
}
