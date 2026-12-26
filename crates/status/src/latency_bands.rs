use std::{cell::RefCell, collections::BTreeMap};

use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use crustacean_encryption::json::{Json, Kind as Shape, Member as Entry, Spelling};
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::Host,
};

use crate::schema::{self, Kind, Member, Verdict, Witness, inspect};

const SCHEMA: &[u8] = br#"{
    "get_read_version": {"bands": [0.0]},
    "read": {"bands": [0.0], "max_key_selector_offset": 0, "max_read_bytes": 0},
    "commit": {"bands": [0.0], "max_commit_bytes": 0}
}"#;
const UNEXPECTED: Fault = Fault::genuine(ErrorCode::UNKNOWN_ERROR);

#[derive(Clone, Debug, Default, PartialEq)]
pub struct LatencyBands {
    pub grv: Vec<f64>,
    pub read: Vec<f64>,
    pub commit: Vec<f64>,
    pub most_read_bytes: Option<i32>,
    pub most_selector_offset: Option<i32>,
    pub most_commit_bytes: Option<i32>,
}

impl schema::Json for Json {
    fn kind(&self) -> Kind {
        match (Self::kind(self), self) {
            (Shape::Object, _) => Kind::Object,
            (Shape::Array, _) => Kind::Array,
            (Shape::Text, _) => Kind::Text,
            (Shape::True | Shape::False, _) => Kind::Truth,
            (Shape::Null, _) => Kind::Null,
            (Shape::Number, Self::Integer(_)) => Kind::Integer,
            (Shape::Number, _) => Kind::Real,
        }
    }

    fn members(&self) -> Vec<Member<Self>> {
        let entries: &[Entry] = match self {
            Self::Object(entries) => entries,
            _ => &[],
        };
        let latest: BTreeMap<_, _> = entries
            .iter()
            .map(|entry| (&entry.name, &entry.value))
            .collect();
        latest
            .into_iter()
            .map(|(name, value)| Member {
                name: name.clone().into(),
                value: value.clone(),
            })
            .collect()
    }

    fn member(&self, name: &[u8]) -> Option<Self> {
        let members = schema::Json::members(self).into_iter();
        members
            .filter(|member| member.name == name)
            .map(|member| member.value)
            .last()
    }

    fn items(&self) -> Result<Vec<Self>, Fault> {
        self.as_array().map(<[Self]>::to_vec).ok_or(UNEXPECTED)
    }

    fn text(&self) -> Result<Bytes, Fault> {
        let text = self.as_text().ok_or(UNEXPECTED)?;
        Ok(Bytes::copy_from_slice(text))
    }

    fn equals(&self, other: &Self) -> bool {
        self == other
    }

    fn written(&self) -> Bytes {
        self.spelled(Spelling::Bytes).into()
    }
}

struct Clerk<'a, H> {
    host: &'a H,
    complaints: RefCell<Vec<u8>>,
}

impl<H: Host> Witness for Clerk<'_, H> {
    fn cover(&self, _path: &[u8]) {}

    fn complain(&self, text: &[u8]) {
        self.complaints.borrow_mut().extend_from_slice(text);
    }

    fn report(&self, event: Event) {
        self.host.report(event);
    }
}

fn refusal(reason: &'static str, configuration: &[u8]) -> Event {
    Event::new(Severity::Alarm, c"InvalidLatencyBandConfiguration")
        .unnamed()
        .detail(c"Reason", reason)
        .detail(c"Configuration", configuration)
}

fn limit(section: &Json, name: &str) -> Result<Option<i32>, Fault> {
    match schema::Json::member(section, name.as_bytes()) {
        None => Ok(None),
        Some(Json::Integer(number)) => Ok(Some(number as i32)),
        Some(_) => Err(UNEXPECTED),
    }
}

fn bands(section: &Json) -> Vec<f64> {
    let bands = schema::Json::member(section, b"bands");
    let bands = bands.as_ref().and_then(Json::as_array).unwrap_or_default();
    bands
        .iter()
        .filter_map(|band| match band {
            Json::Integer(number) => Some(*number as f64),
            Json::Real(number) => Some(*number),
            _ => None,
        })
        .collect()
}

impl LatencyBands {
    pub fn parsed(host: &impl Host, configuration: &[u8]) -> Result<Option<Self>, Fault> {
        match configuration.is_empty() {
            true => Ok(None),
            false => match Json::read(configuration, Spelling::Bytes) {
                Ok(json) => Self::checked(host, configuration, &json),
                Err(_) => {
                    host.report(refusal("InvalidJSON", configuration));
                    Ok(None)
                }
            },
        }
    }

    fn checked(host: &impl Host, configuration: &[u8], json: &Json) -> Result<Option<Self>, Fault> {
        let clerk = Clerk {
            host,
            complaints: RefCell::default(),
        };
        let schema = Json::read(SCHEMA, Spelling::Bytes).map_err(|_| UNEXPECTED)?;
        let verdict = match Json::kind(json) {
            Shape::Object => inspect(&clerk, Severity::Error, &schema, json, b"", b""),
            _ => Err(UNEXPECTED),
        }?;
        match verdict {
            Verdict::Permitted => Self::read(json).map(Some),
            Verdict::Refused => {
                let complaints = clerk.complaints.take();
                let event = refusal("SchemaMismatch", configuration);
                host.report(event.detail(c"Error", complaints.as_slice()));
                Ok(None)
            }
        }
    }

    fn read(json: &Json) -> Result<Self, Fault> {
        let [grv, read, commit] = ["get_read_version", "read", "commit"]
            .map(|name| schema::Json::member(json, name.as_bytes()).unwrap_or(Json::Null));
        Ok(Self {
            grv: bands(&grv),
            read: bands(&read),
            commit: bands(&commit),
            most_read_bytes: limit(&read, "max_read_bytes")?,
            most_selector_offset: limit(&read, "max_key_selector_offset")?,
            most_commit_bytes: limit(&commit, "max_commit_bytes")?,
        })
    }
}
