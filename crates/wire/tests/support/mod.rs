#![allow(dead_code)]

use std::{
    collections::BTreeMap,
    fmt::Debug,
    fs,
    net::{Ipv4Addr, SocketAddr},
    path::{Path, PathBuf},
};

use bytes::Bytes;
use crustacean_core::{error::ErrorCode, key::KeyRange};
use crustacean_wire::{
    address::RequestStream,
    identity::Identified,
    interface::{common::*, proxy::MutationRecord},
    packet::{decode, encode},
    reply::ReplyPromise,
    streaming::Streamed,
    uid::Uid,
    value::Member,
};

const SIZES: [usize; 3] = [0, 1, 3];

pub struct Golden {
    area: String,
    output: PathBuf,
    recorded: BTreeMap<String, Bytes>,
    encoded: Vec<String>,
}

fn unhex(text: &str) -> Bytes {
    (0..text.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&text[at..at + 2], 16).unwrap())
        .collect()
}

struct Image<'a>(&'a [u8]);

const WORD: usize = 4;

impl<'a> Image<'a> {
    fn word(&self, at: usize) -> [u8; WORD] {
        *self.0[at..].first_chunk().unwrap()
    }

    fn objects(&self) -> usize {
        u32::from_le_bytes(self.word(0)) as usize
    }

    fn vtable(&self, table: usize) -> Option<&'a [u8]> {
        let distance = i32::from_le_bytes(self.word(table)) as isize;
        let rest = self.0.get(table.checked_add_signed(-distance)?..)?;
        rest.get(..usize::from(u16::from_le_bytes(*rest.first_chunk()?)))
    }

    fn matches(&self, at: usize, other: &Self, other_at: usize) -> bool {
        let same_table = || {
            self.vtable(at)
                .is_some_and(|vtable| other.vtable(other_at) == Some(vtable))
        };
        self.word(at) == other.word(other_at) || same_table()
    }

    fn assert_laid_out_like(&self, other: &Self, name: &str) {
        let [objects, others] = [self.objects(), other.objects()];
        assert_eq!(self.word(4), other.word(4), "{name} identifier");
        assert_eq!(self.0.len() - objects, other.0.len() - others, "{name}");
        (0..self.0.len() - objects).step_by(WORD).for_each(|at| {
            assert!(
                self.matches(objects + at, other, others + at),
                "{name} differs {at} bytes into its objects"
            );
        });
    }
}

const DAMAGED_BYTES: usize = 400;

fn assert_damage_is_survived<M: Identified + Member>(recorded: &Bytes) {
    (0..recorded.len().min(DAMAGED_BYTES)).for_each(|at| {
        let _ = decode::<M>(recorded.slice(..at));
        [0x00, 0x7f, 0xff].iter().for_each(|byte| {
            let mut damaged = recorded.to_vec();
            damaged[at] = *byte;
            let _ = decode::<M>(damaged.into());
        });
    });
}

impl Golden {
    pub fn load(area: &str, output: &str, recorded: &str) -> Self {
        Self {
            area: area.to_owned(),
            output: Path::new(env!("CARGO_TARGET_TMPDIR")).join(output),
            recorded: recorded
                .lines()
                .map(|line| {
                    let (name, bytes) = line.split_once(' ').unwrap();
                    (name.to_owned(), unhex(bytes))
                })
                .collect(),
            encoded: Vec::new(),
        }
    }

    pub fn message<M: Identified + Member + PartialEq + Debug>(&mut self, name: &str, expected: M) {
        let recorded = self
            .recorded
            .remove(name)
            .unwrap_or_else(|| panic!("{name} was not recorded"));
        let decoded = decode::<M>(recorded.clone());
        assert_eq!(decoded.unwrap(), expected, "{name} from C++");
        assert_damage_is_survived::<M>(&recorded);
        let encoded = encode(&expected).finish();
        Image(&encoded).assert_laid_out_like(&Image(&recorded), name);
        self.keep(name, &encoded);
        assert_eq!(decode::<M>(encoded).unwrap(), expected, "{name} from Rust");
    }

    pub fn answer<M>(&mut self, name: &str, expected: M)
    where
        Result<M, ErrorCode>: Identified + Member + PartialEq + Debug,
    {
        self.message::<Result<M, ErrorCode>>(name, Ok(expected));
    }

    pub fn each<M: Identified + Member + PartialEq + Debug>(
        &mut self,
        name: &str,
        build: impl Fn(usize) -> M,
    ) {
        SIZES
            .iter()
            .for_each(|size| self.message(&format!("{name}/{size}"), build(*size)));
    }

    pub fn each_answer<M>(&mut self, name: &str, build: impl Fn(usize) -> M)
    where
        Result<M, ErrorCode>: Identified + Member + PartialEq + Debug,
    {
        self.each::<Result<M, ErrorCode>>(name, |size| Ok(build(size)));
    }

    pub fn streamed<T: Streamed + PartialEq + Debug>(&mut self, name: &str, expected: T) {
        let recorded = self.recorded.remove(name).unwrap();
        assert_eq!(T::parse(recorded.clone()).unwrap(), expected, "{name}");
        (0..recorded.len()).for_each(|at| assert!(T::parse(recorded.slice(..at)).is_err()));
        let encoded = expected.streamed();
        assert_eq!(encoded, recorded, "{name} from Rust");
        self.keep(name, &encoded);
    }

    pub fn each_streamed<T: Streamed + PartialEq + Debug>(
        &mut self,
        name: &str,
        build: impl Fn(usize) -> T,
    ) {
        SIZES
            .iter()
            .for_each(|size| self.streamed(&format!("{name}/{size}"), build(*size)));
    }

    fn keep(&mut self, name: &str, encoded: &Bytes) {
        let hex: String = encoded.iter().map(|byte| format!("{byte:02x}")).collect();
        self.encoded.push(format!("{}{name} {hex}\n", self.area));
    }

    pub fn finish(self) {
        assert!(self.recorded.is_empty(), "{:?}", self.recorded.keys());
        fs::create_dir_all(self.output.parent().unwrap()).unwrap();
        fs::write(self.output, self.encoded.concat()).unwrap();
    }
}

pub fn text(text: &'static str) -> Bytes {
    Bytes::from_static(text.as_bytes())
}

pub fn numbered(name: &str, index: usize) -> Bytes {
    format!("{name}{index}").into()
}

pub fn many<T>(size: usize, make: impl FnMut(usize) -> T) -> Vec<T> {
    (0..size).map(make).collect()
}

pub fn hashed<T>(size: usize, make: impl FnMut(usize) -> T) -> Vec<T> {
    (0..size).rev().map(make).collect()
}

pub fn maybe<T>(size: usize, value: T) -> Option<T> {
    Some(value).filter(|_| size > 0)
}

pub fn uid(base: u64) -> Uid {
    Uid {
        first: base.wrapping_mul(0x0101_0101_0101_0101),
        second: base.wrapping_mul(0x1010_1010_1010_1010).wrapping_add(7),
    }
}

pub fn reply<T>(base: u64) -> ReplyPromise<T> {
    let Uid { first, second } = uid(base);
    ReplyPromise::to(Uid {
        first: first & !1,
        second,
    })
}

pub fn stream_token(base: u64) -> Uid {
    let Uid { first, second } = uid(base);
    Uid {
        first: first | 1,
        second,
    }
}

pub fn stream(base: u64) -> RequestStream {
    let address = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 4500 + base as u16);
    RequestStream::at(address, stream_token(base))
}

pub fn range(begin: &'static str, end: &'static str) -> KeyRange {
    KeyRange::new(text(begin), text(end)).unwrap()
}

pub fn mutation(kind: u8, first: &'static str, second: &'static str) -> MutationRecord {
    MutationRecord {
        kind,
        first: text(first),
        second: text(second),
    }
}

pub fn span() -> SpanContext {
    SpanContext {
        trace: uid(9),
        span: 77,
        flags: 1,
    }
}
