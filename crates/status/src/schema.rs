use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Kind {
    Object,
    Array,
    Text,
    Truth,
    Integer,
    Real,
    Null,
}

impl Kind {
    fn normal(self) -> Self {
        match self {
            Self::Integer => Self::Real,
            kind => kind,
        }
    }

    fn number(self) -> i64 {
        i64::from(self as i32)
    }
}

#[derive(Clone, Debug)]
pub struct Member<V> {
    pub name: Bytes,
    pub value: V,
}

pub trait Json: Clone {
    fn kind(&self) -> Kind;
    fn members(&self) -> Vec<Member<Self>>;
    fn member(&self, name: &[u8]) -> Option<Self>;
    fn items(&self) -> Result<Vec<Self>, Fault>;
    fn text(&self) -> Result<Bytes, Fault>;
    fn equals(&self, other: &Self) -> bool;
    fn written(&self) -> Bytes;
}

pub trait Witness {
    fn cover(&self, path: &[u8]);
    fn complain(&self, text: &[u8]);
    fn report(&self, event: Event);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
    Permitted,
    Refused,
}

impl Verdict {
    fn and(self, other: Self) -> Self {
        match self {
            Self::Permitted => other,
            Self::Refused => Self::Refused,
        }
    }
}

#[derive(Clone, Debug)]
struct Place {
    path: Vec<u8>,
    schema: Vec<u8>,
}

impl Place {
    fn below(&self, path: &[&[u8]], schema: &[&[u8]]) -> Self {
        let longer = |start: &[u8], rest: &[&[u8]]| [start, &rest.concat()].concat();
        Self {
            path: longer(&self.path, path),
            schema: longer(&self.schema, schema),
        }
    }

    fn deeper(&self, rest: &[&[u8]]) -> Vec<u8> {
        [&self.schema[..], &rest.concat()].concat()
    }
}

enum Rule<V> {
    Unknown,
    Choice(V),
    Map(V),
    Plain(V),
}

impl<V: Json> Rule<V> {
    fn of(schema: &V, name: &[u8]) -> Self {
        let inside = |rule: &V, name: &[u8]| match rule.kind() {
            Kind::Object => rule.member(name),
            _ => None,
        };
        match schema.member(name) {
            None => Self::Unknown,
            Some(rule) => match (inside(&rule, b"$enum"), inside(&rule, b"$map")) {
                (Some(choices), _) => Self::Choice(choices),
                (None, Some(values)) => Self::Map(values),
                (None, None) => Self::Plain(rule),
            },
        }
    }
}

pub struct Inspection<'a, W> {
    witness: &'a W,
    severity: Severity,
}

pub fn inspect<V: Json>(
    witness: &impl Witness,
    severity: Severity,
    schema: &V,
    value: &V,
    path: &[u8],
    schema_path: &[u8],
) -> Result<Verdict, Fault> {
    let place = Place {
        path: path.into(),
        schema: schema_path.into(),
    };
    Inspection { witness, severity }.value(schema, value, &place)
}

impl<W: Witness> Inspection<'_, W> {
    fn mismatch(&self, path: &[u8]) -> Event {
        Event::new(self.severity, c"SchemaMismatch")
            .unnamed()
            .detail(c"Path", path)
    }

    fn refuse(&self, text: &[&[u8]], event: Event) -> Verdict {
        self.witness
            .complain(&[b"ERROR: ", &text.concat()[..], b"'\n"].concat());
        self.witness.report(event);
        Verdict::Refused
    }

    fn sound<T>(&self, read: Result<T, Fault>, place: &Place) -> Result<T, Fault> {
        read.map_err(|_| {
            self.witness.report(
                Event::error(c"SchemaMatchException")
                    .unnamed()
                    .detail(c"What", "the schema holds a value of another type")
                    .detail(c"Path", &place.path[..])
                    .detail(c"SchemaPath", &place.schema[..]),
            );
            Fault::genuine(ErrorCode::UNKNOWN_ERROR)
        })
    }

    fn value<V: Json>(&self, schema: &V, value: &V, place: &Place) -> Result<Verdict, Fault> {
        let (wanted, found) = (schema.kind(), value.kind());
        match (wanted.normal() == found.normal(), found) {
            (false, _) => Ok(self.refuse(
                &[b"Incorrect value type for key `", &place.path],
                self.mismatch(&place.path)
                    .detail(c"SchemaType", wanted.number())
                    .detail(c"ValueType", found.number()),
            )),
            (true, Kind::Object) => {
                value
                    .members()
                    .iter()
                    .try_fold(Verdict::Permitted, |verdict, member| {
                        self.member(schema, member, place)
                            .map(|other| verdict.and(other))
                    })
            }
            (true, Kind::Array) => self.array(
                &self.sound(schema.items(), place)?,
                &self.sound(value.items(), place)?,
                place,
            ),
            (true, _) => Ok(Verdict::Permitted),
        }
    }

    fn member<V: Json>(
        &self,
        schema: &V,
        member: &Member<V>,
        parent: &Place,
    ) -> Result<Verdict, Fault> {
        let step: [&[u8]; 2] = [b".", &member.name];
        let place = parent.below(&step, &step);
        self.witness.cover(&place.schema);
        match Rule::of(schema, &member.name) {
            Rule::Unknown => Ok(self.refuse(
                &[b"Unknown key `", &place.path],
                self.mismatch(&place.path)
                    .detail(c"SchemaPath", &place.schema[..]),
            )),
            Rule::Choice(choices) => {
                let choices = self.sound(choices.items(), parent)?;
                self.choice(&choices, &member.value, parent, &place)
            }
            Rule::Map(values) => self.map(&values, &member.value, &place),
            Rule::Plain(rule) => self.value(&rule, &member.value, &place),
        }
    }

    fn choice<V: Json>(
        &self,
        choices: &[V],
        value: &V,
        parent: &Place,
        place: &Place,
    ) -> Result<Verdict, Fault> {
        match choices.iter().find(|choice| choice.equals(value)) {
            Some(choice) => {
                let name = self.sound(choice.text(), parent)?;
                self.witness.cover(&place.deeper(&[b".$enum.", &name]));
                Ok(Verdict::Permitted)
            }
            None => {
                let written = value.written();
                let verdict = self.refuse(
                    &[b"Unknown value `", &written, b"' for key `", &place.path],
                    self.mismatch(&place.path)
                        .detail(c"SchemaEnumItems", choices.len())
                        .detail(c"Value", &written[..]),
                );
                self.witness.cover(&place.deeper(&[b".$enum.", &written]));
                Ok(verdict)
            }
        }
    }

    fn map<V: Json>(&self, rule: &V, value: &V, place: &Place) -> Result<Verdict, Fault> {
        match (value.kind(), rule.kind()) {
            (Kind::Object, Kind::Object) => {
                self.witness.cover(&place.deeper(&[b".$map"]));
                value
                    .members()
                    .iter()
                    .try_fold(Verdict::Permitted, |verdict, entry| {
                        self.entry(rule, entry, place)
                            .map(|other| verdict.and(other))
                    })
            }
            (Kind::Object, _) => Ok(Verdict::Permitted),
            (found, _) => Ok(self.refuse(
                &[b"Expected an object as the value for key `", &place.path],
                self.mismatch(&place.path)
                    .detail(c"SchemaType", Kind::Object.number())
                    .detail(c"ValueType", found.number()),
            )),
        }
    }

    fn entry<V: Json>(
        &self,
        rule: &V,
        entry: &Member<V>,
        parent: &Place,
    ) -> Result<Verdict, Fault> {
        let place = parent.below(&[b"[", &entry.name, b"]"], &[b".$map"]);
        match entry.value.kind() {
            Kind::Object => self.value(rule, &entry.value, &place),
            found => Ok(self.refuse(
                &[b"Expected an object for `", &place.path],
                self.mismatch(&place.path)
                    .detail(c"ValueType", found.number()),
            )),
        }
    }

    fn array<V: Json>(&self, schema: &[V], values: &[V], place: &Place) -> Result<Verdict, Fault> {
        match (schema, values.len()) {
            ([], 0) => Ok(Verdict::Permitted),
            ([], count) => Ok(self.refuse(
                &[b"Expected an empty array for key `", &place.path],
                self.mismatch(&place.path)
                    .detail(c"SchemaSize", 0usize)
                    .detail(c"ValueSize", count),
            )),
            ([rule], _) => {
                values
                    .iter()
                    .enumerate()
                    .try_fold(Verdict::Permitted, |verdict, (index, value)| {
                        let index = format!("[{index}]");
                        let place = place.below(&[index.as_bytes()], &[b"[0]"]);
                        self.value(rule, value, &place)
                            .map(|other| verdict.and(other))
                    })
            }
            _ => Err(Fault::violated("a schema array holds at most one value")),
        }
    }
}
