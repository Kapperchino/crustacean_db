use bytes::Bytes;
use crustacean_exported::exported;
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::Host,
};
use crustacean_status::schema::{Json, Kind, Member, Verdict, Witness, inspect};

use crate::{
    flow::Outcome,
    host::FlowHost,
    memory::{Collector, Items, collected},
};

#[repr(C)]
pub struct RawJson {
    _opaque: [u8; 0],
}

#[repr(C)]
pub struct RawWitness {
    _opaque: [u8; 0],
}

#[repr(C)]
struct RawMember {
    name: Items<u8>,
    value: *const RawJson,
}

impl From<RawMember> for Member<FlowJson> {
    fn from(raw: RawMember) -> Self {
        Self {
            name: unsafe { raw.name.to_bytes() },
            value: FlowJson(raw.value),
        }
    }
}

struct Text(Bytes);

impl From<Items<u8>> for Text {
    fn from(raw: Items<u8>) -> Self {
        Self(unsafe { raw.to_bytes() })
    }
}

unsafe extern "C-unwind" {
    fn crustacean_json_kind(value: *const RawJson) -> Kind;
    fn crustacean_json_members(value: *const RawJson, found: Collector<RawMember>);
    fn crustacean_json_member(value: *const RawJson, name: Items<u8>) -> *const RawJson;
    fn crustacean_json_items(value: *const RawJson, found: Collector<*const RawJson>) -> Outcome;
    fn crustacean_json_text(value: *const RawJson, found: Collector<Items<u8>>) -> Outcome;
    fn crustacean_json_equals(value: *const RawJson, other: *const RawJson) -> i32;
    fn crustacean_json_written(value: *const RawJson, found: Collector<Items<u8>>);
    fn crustacean_schema_cover(witness: *const RawWitness, path: Items<u8>);
    fn crustacean_schema_complain(witness: *const RawWitness, text: Items<u8>);
}

#[derive(Clone)]
struct FlowJson(*const RawJson);

impl From<*const RawJson> for FlowJson {
    fn from(raw: *const RawJson) -> Self {
        Self(raw)
    }
}

fn joined(texts: Vec<Text>) -> Bytes {
    texts
        .into_iter()
        .next()
        .map(|text| text.0)
        .unwrap_or_default()
}

impl Json for FlowJson {
    fn kind(&self) -> Kind {
        unsafe { crustacean_json_kind(self.0) }
    }
    fn members(&self) -> Vec<Member<Self>> {
        collected(|found| unsafe { crustacean_json_members(self.0, found) })
    }
    fn member(&self, name: &[u8]) -> Option<Self> {
        let member = unsafe { crustacean_json_member(self.0, name.into()) };
        (!member.is_null()).then_some(Self(member))
    }
    fn items(&self) -> Result<Vec<Self>, Fault> {
        let mut outcome = Outcome::NONE;
        let items = collected(|found| outcome = unsafe { crustacean_json_items(self.0, found) });
        outcome.finished().map(|()| items)
    }
    fn text(&self) -> Result<Bytes, Fault> {
        let mut outcome = Outcome::NONE;
        let texts = collected(|found| outcome = unsafe { crustacean_json_text(self.0, found) });
        outcome.finished().map(|()| joined(texts))
    }
    fn equals(&self, other: &Self) -> bool {
        unsafe { crustacean_json_equals(self.0, other.0) != 0 }
    }
    fn written(&self) -> Bytes {
        joined(collected(|found| unsafe {
            crustacean_json_written(self.0, found);
        }))
    }
}

struct FlowWitness(*const RawWitness);

impl Witness for FlowWitness {
    fn cover(&self, path: &[u8]) {
        unsafe { crustacean_schema_cover(self.0, path.into()) };
    }
    fn complain(&self, text: &[u8]) {
        unsafe { crustacean_schema_complain(self.0, text.into()) };
    }
    fn report(&self, event: Event) {
        FlowHost { id: [0; 2] }.report(event);
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_schema_inspect(
    witness: *const RawWitness,
    severity: i32,
    schema: *const RawJson,
    value: *const RawJson,
    path: Items<u8>,
    schema_path: Items<u8>,
) -> Outcome {
    let (path, schema_path) = unsafe { (path.as_slice(), schema_path.as_slice()) };
    inspect(
        &FlowWitness(witness),
        Severity::from(severity),
        &FlowJson(schema),
        &FlowJson(value),
        path,
        schema_path,
    )
    .map(|verdict| u64::from(verdict == Verdict::Permitted))
    .into()
}
