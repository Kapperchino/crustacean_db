use std::{cell::RefCell, collections::BTreeMap};

use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
};
use crustacean_status::schema::{Json, Kind, Member, Verdict, Witness, inspect};

#[derive(Clone, Debug, PartialEq)]
enum Sample {
    Object(BTreeMap<&'static str, Sample>),
    Array(Vec<Sample>),
    Text(&'static str),
    Integer(i64),
    Real(f64),
}

impl Json for Sample {
    fn kind(&self) -> Kind {
        match self {
            Self::Object(_) => Kind::Object,
            Self::Array(_) => Kind::Array,
            Self::Text(_) => Kind::Text,
            Self::Integer(_) => Kind::Integer,
            Self::Real(_) => Kind::Real,
        }
    }
    fn members(&self) -> Vec<Member<Self>> {
        match self {
            Self::Object(members) => members
                .iter()
                .map(|(name, value)| Member {
                    name: Bytes::from_static(name.as_bytes()),
                    value: value.clone(),
                })
                .collect(),
            _ => Vec::new(),
        }
    }
    fn member(&self, name: &[u8]) -> Option<Self> {
        let mut members = self.members().into_iter();
        members
            .find(|member| member.name == name)
            .map(|member| member.value)
    }
    fn items(&self) -> Result<Vec<Self>, Fault> {
        match self {
            Self::Array(items) => Ok(items.clone()),
            _ => Err(Fault::genuine(ErrorCode::UNKNOWN_ERROR)),
        }
    }
    fn text(&self) -> Result<Bytes, Fault> {
        match self {
            Self::Text(text) => Ok(Bytes::from_static(text.as_bytes())),
            _ => Err(Fault::genuine(ErrorCode::UNKNOWN_ERROR)),
        }
    }
    fn equals(&self, other: &Self) -> bool {
        self == other
    }
    fn written(&self) -> Bytes {
        match self {
            Self::Text(text) => format!("\"{text}\"").into(),
            other => format!("{other:?}").into(),
        }
    }
}

#[derive(Default)]
struct Notes {
    covered: RefCell<Vec<String>>,
    complaints: RefCell<Vec<String>>,
}

fn lossy(text: &[u8]) -> String {
    String::from_utf8_lossy(text).into_owned()
}

impl Witness for Notes {
    fn cover(&self, path: &[u8]) {
        self.covered.borrow_mut().push(lossy(path));
    }
    fn complain(&self, text: &[u8]) {
        self.complaints.borrow_mut().push(lossy(text));
    }
    fn report(&self, _event: Event) {}
}

fn object(members: impl IntoIterator<Item = (&'static str, Sample)>) -> Sample {
    Sample::Object(members.into_iter().collect())
}

fn schema() -> Sample {
    let states = ["healthy", "lost"].map(Sample::Text).to_vec();
    let role = object([("id", Sample::Text("a"))]);
    object([
        ("count", Sample::Integer(1)),
        ("state", object([("$enum", Sample::Array(states))])),
        ("roles", object([("$map", role.clone())])),
        ("list", Sample::Array(vec![role])),
        ("none", Sample::Array(Vec::new())),
    ])
}

fn inspected(value: Sample) -> (Result<Verdict, Fault>, Notes) {
    let notes = Notes::default();
    let verdict = inspect(&notes, Severity::Error, &schema(), &value, b"", b"");
    (verdict, notes)
}

#[test]
fn a_fitting_value_covers_its_paths_in_order() {
    let role = object([("id", Sample::Text("b"))]);
    let (verdict, notes) = inspected(object([
        ("count", Sample::Real(0.5)),
        ("state", Sample::Text("lost")),
        ("roles", object([("one", role.clone())])),
        ("list", Sample::Array(vec![role.clone(), role])),
        ("none", Sample::Array(Vec::new())),
    ]));
    assert_eq!(verdict, Ok(Verdict::Permitted));
    let expected = [
        ".count",
        ".list",
        ".list[0].id",
        ".list[0].id",
        ".none",
        ".roles",
        ".roles.$map",
        ".roles.$map.id",
        ".state",
        ".state.$enum.lost",
    ];
    assert_eq!(notes.covered.take(), expected);
}

#[test]
fn every_mismatch_is_explained_and_the_rest_is_still_read() {
    let (verdict, notes) = inspected(object([
        ("count", Sample::Text("many")),
        ("extra", Sample::Integer(1)),
        ("list", Sample::Array(vec![Sample::Integer(3)])),
        ("none", Sample::Array(vec![Sample::Integer(3)])),
        ("roles", object([("one", Sample::Integer(3))])),
        ("state", Sample::Text("odd")),
    ]));
    assert_eq!(verdict, Ok(Verdict::Refused));
    let expected = [
        "ERROR: Incorrect value type for key `.count'\n",
        "ERROR: Unknown key `.extra'\n",
        "ERROR: Incorrect value type for key `.list[0]'\n",
        "ERROR: Expected an empty array for key `.none'\n",
        "ERROR: Expected an object for `.roles[one]'\n",
        "ERROR: Unknown value `\"odd\"' for key `.state'\n",
    ];
    assert_eq!(notes.complaints.take(), expected);
}
