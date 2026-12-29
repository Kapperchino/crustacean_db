use std::str::FromStr;

use crate::fields::Fields;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Format {
    Xml,
    Json,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct UnknownFormat;

impl FromStr for Format {
    type Err = UnknownFormat;

    fn from_str(name: &str) -> Result<Self, UnknownFormat> {
        match name.to_ascii_lowercase().as_str() {
            "xml" => Ok(Self::Xml),
            "json" => Ok(Self::Json),
            _ => Err(UnknownFormat),
        }
    }
}

fn xml_escaped(text: &str) -> String {
    text.chars()
        .map(|letter| match letter {
            '&' => "&amp;".to_owned(),
            '"' => "&quot;".to_owned(),
            '<' => "&lt;".to_owned(),
            '>' => "&gt;".to_owned(),
            '\n' | '\r' | '\0' => " ".to_owned(),
            letter => letter.to_string(),
        })
        .collect()
}

fn json_escaped(text: &str) -> String {
    text.bytes()
        .map(|byte| match byte {
            b'"' => "\\\"".to_owned(),
            b'\\' => "\\\\".to_owned(),
            b'\n' => "\\n".to_owned(),
            b'\r' => "\\r".to_owned(),
            b' '..=b'~' => char::from(byte).to_string(),
            byte => format!("\\x{byte:02x}"),
        })
        .collect()
}

impl Format {
    pub fn extension(self) -> &'static str {
        match self {
            Self::Xml => "xml",
            Self::Json => "json",
        }
    }

    pub fn header(self) -> &'static str {
        match self {
            Self::Xml => "<?xml version=\"1.0\"?>\r\n<Trace>\r\n",
            Self::Json => "",
        }
    }

    pub fn footer(self) -> &'static str {
        match self {
            Self::Xml => "</Trace>\r\n",
            Self::Json => "",
        }
    }

    pub fn line(self, fields: &Fields) -> String {
        match self {
            Self::Xml => {
                let field =
                    |name, value| format!("{}=\"{}\" ", xml_escaped(name), xml_escaped(value));
                let body: String = fields
                    .iter()
                    .map(|entry| field(&entry.name, &entry.value))
                    .collect();
                format!("<Event {body}/>\n")
            }
            Self::Json => {
                let field = |name, value| {
                    format!("\"{}\": \"{}\"", json_escaped(name), json_escaped(value))
                };
                let body: Vec<String> = fields
                    .iter()
                    .map(|entry| field(&entry.name, &entry.value))
                    .collect();
                format!("{{  {} }}\n", body.join(", "))
            }
        }
    }
}
