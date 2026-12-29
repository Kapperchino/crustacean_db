use crustacean_runtime::event::Value;

use crate::number::general;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Field {
    pub name: String,
    pub value: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Fields(Vec<Field>);

fn hexadecimal(byte: u8) -> String {
    format!("\\x{byte:02x}")
}

pub fn printable(text: &[u8]) -> String {
    text.iter()
        .map(|byte| match byte {
            b'\\' => "\\\\".to_owned(),
            b' '..=b'~' => char::from(*byte).to_string(),
            byte => hexadecimal(*byte),
        })
        .collect()
}

pub fn spelled(value: &Value) -> String {
    match value {
        Value::Number(number) => number.to_string(),
        Value::Real(number) => general(*number),
        Value::Text(text) => printable(text),
    }
}

impl Fields {
    pub fn add(&mut self, name: impl Into<String>, value: impl Into<String>) {
        self.0.push(Field {
            name: name.into(),
            value: value.into(),
        });
    }

    pub fn bytes(&self) -> usize {
        let field = |field: &Field| field.name.len() + field.value.len();
        self.0.iter().map(field).sum()
    }

    pub fn iter(&self) -> impl Iterator<Item = &Field> {
        self.0.iter()
    }

    pub fn get(&self, name: &str) -> Option<&str> {
        let field = self.0.iter().find(|field| field.name == name);
        field.map(|field| field.value.as_str())
    }
}

impl FromIterator<Field> for Fields {
    fn from_iter<I: IntoIterator<Item = Field>>(fields: I) -> Self {
        Self(fields.into_iter().collect())
    }
}

impl std::fmt::Display for Fields {
    fn fmt(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
        self.0.iter().enumerate().try_for_each(|(place, field)| {
            let gap = if place == 0 { "" } else { ", " };
            write!(formatter, "{gap}\"{}\"=\"{}\"", field.name, field.value)
        })
    }
}
