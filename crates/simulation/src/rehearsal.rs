use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use crustacean_exported::exported;
use crustacean_runtime::{codec::Coded, coded, fault::Fault};
use crustacean_status::{
    counter::Counter,
    json::{Array, Object, Verbatim, Written},
    scan::Numeric,
};

use crate::{
    memory::{Collector, Items},
    status::{Section, asked},
};

enum Act {
    Text(Bytes),
    Int(i32),
    Whole(i64),
    Unsigned(u64),
    Real(f64),
    Flag(bool),
    Verbatim(Bytes),
    Tally(Vec<Bytes>),
    ReadInt(Bytes),
    ReadWhole(Bytes),
    ReadReal(Bytes),
    OpenObject,
    OpenArray,
    Close,
    Absorb,
}

impl Coded for Act {
    fn write(&self, _output: &mut Vec<u8>) {
        unreachable!("a script is only read")
    }

    fn read(input: &mut Bytes) -> Result<Self, Fault> {
        match i32::read(input)? {
            0 => Bytes::read(input).map(Self::Text),
            1 => i32::read(input).map(Self::Int),
            2 => i64::read(input).map(Self::Whole),
            3 => u64::read(input).map(Self::Unsigned),
            4 => f64::read(input).map(Self::Real),
            5 => bool::read(input).map(Self::Flag),
            6 => Bytes::read(input).map(Self::Verbatim),
            7 => Vec::read(input).map(Self::Tally),
            8 => Bytes::read(input).map(Self::ReadInt),
            9 => Bytes::read(input).map(Self::ReadWhole),
            10 => Bytes::read(input).map(Self::ReadReal),
            11 => Ok(Self::OpenObject),
            12 => Ok(Self::OpenArray),
            13 => Ok(Self::Close),
            14 => Ok(Self::Absorb),
            _ => Err(Fault::violated("the act of a rehearsal is known")),
        }
    }
}

struct Step {
    name: Bytes,
    act: Act,
}

coded!(Step { name, act });

enum Draft {
    Object(Object),
    Array(Array),
}

impl Draft {
    fn add(&mut self, name: &Bytes, value: impl Written) {
        match self {
            Self::Object(object) => object.put(name, value),
            Self::Array(array) => array.push(value),
        }
    }

    fn add_read<T: Numeric + Written>(&mut self, name: &Bytes, text: &Bytes) {
        match T::parse(text) {
            Ok(number) => self.add(name, number),
            Err(ErrorCode(code)) => self.add(name, code),
        }
    }

    fn enclose(&mut self, name: &Bytes, nested: &Self) {
        match nested {
            Self::Object(object) => self.add(name, object),
            Self::Array(array) => self.add(name, array),
        }
    }

    fn absorb(&mut self, name: &Bytes, other: &Self) {
        match (self, other) {
            (Self::Object(object), Self::Object(other)) => object.absorb(other),
            (Self::Array(array), Self::Array(other)) => array.absorb(other),
            (draft, other) => draft.enclose(name, other),
        }
    }
}

struct Stage {
    outer: Vec<Draft>,
    current: Draft,
}

impl Stage {
    fn open(self, draft: Draft) -> Self {
        let Self { mut outer, current } = self;
        outer.push(current);
        Self {
            outer,
            current: draft,
        }
    }

    fn leave(self, merge: impl FnOnce(&mut Draft, &Draft)) -> Self {
        let Self { mut outer, current } = self;
        match outer.pop() {
            Some(mut parent) => {
                merge(&mut parent, &current);
                Self {
                    outer,
                    current: parent,
                }
            }
            None => Self { outer, current },
        }
    }

    fn play(mut self, Step { name, act }: Step) -> Self {
        match act {
            Act::Text(text) => self.current.add(&name, text),
            Act::Int(number) => self.current.add(&name, number),
            Act::Whole(number) => self.current.add(&name, number),
            Act::Unsigned(number) => self.current.add(&name, number),
            Act::Real(number) => self.current.add(&name, number),
            Act::Flag(flag) => self.current.add(&name, flag),
            Act::Verbatim(text) => self.current.add(&name, Verbatim(&text)),
            Act::Tally(texts) => {
                let total: Counter = texts.iter().map(|text| Counter::from(&text[..])).sum();
                self.current.add(&name, total.to_object());
            }
            Act::ReadInt(text) => self.current.add_read::<i32>(&name, &text),
            Act::ReadWhole(text) => self.current.add_read::<i64>(&name, &text),
            Act::ReadReal(text) => self.current.add_read::<f64>(&name, &text),
            Act::OpenObject => self = self.open(Draft::Object(Object::default())),
            Act::OpenArray => self = self.open(Draft::Array(Array::default())),
            Act::Close => self = self.leave(|parent, nested| parent.enclose(&name, nested)),
            Act::Absorb => self = self.leave(|parent, nested| parent.absorb(&name, nested)),
        }
        self
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_status_rehearse(
    script: Items<u8>,
    receiver: Collector<Items<u8>>,
) {
    let steps: Vec<Step> = unsafe { asked(&script) };
    let stage = Stage {
        outer: Vec::new(),
        current: Draft::Object(Object::default()),
    };
    let Stage { current, .. } = steps.into_iter().fold(stage, Stage::play);
    match &current {
        Draft::Object(object) => Section::from(object.body()),
        Draft::Array(array) => Section::from(array.body()),
    }
    .deliver(&receiver);
}
