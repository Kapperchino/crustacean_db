use bytes::Bytes;

use crustacean_core::number::General;

use crate::layers::Tree;

const UNKNOWN: &[u8] = b"-999";
const HUGE: &[u8] = b"1e99";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Body {
    text: Vec<u8>,
    elements: usize,
    measured: usize,
}

impl Body {
    fn opened(bracket: u8) -> Self {
        Self {
            text: vec![bracket],
            elements: 0,
            measured: 1,
        }
    }

    pub fn text(&self) -> &[u8] {
        &self.text
    }

    pub fn elements(&self) -> usize {
        self.elements
    }

    pub fn measured(&self) -> usize {
        self.measured
    }

    pub(crate) fn write(&mut self, text: &[u8]) {
        self.measured += text.len();
        self.write_unmeasured(text);
    }

    fn write_unmeasured(&mut self, text: &[u8]) {
        self.text.extend_from_slice(text);
    }

    fn separate(&mut self) {
        if self.elements > 0 {
            self.write(b",");
        }
    }

    fn begin_element(&mut self) {
        self.separate();
        self.elements += 1;
    }

    fn write_nested(&mut self, nested: &Self, end: &[u8]) {
        self.write_unmeasured(&nested.text);
        self.measured += nested.measured;
        self.write(end);
    }

    fn extend(&mut self, other: &Self) {
        if other.elements > 0 {
            self.separate();
            self.write_unmeasured(&other.text[1..]);
            self.measured += other.measured - 1;
            self.elements += other.elements;
        }
    }

    fn closed(&self, end: &[u8]) -> Vec<u8> {
        [&self.text, end].concat()
    }
}

pub trait Written {
    fn write_to(&self, body: &mut Body);
}

impl<T: Written + ?Sized> Written for &T {
    fn write_to(&self, body: &mut Body) {
        (**self).write_to(body);
    }
}

impl Written for bool {
    fn write_to(&self, body: &mut Body) {
        body.write(self.to_string().as_bytes());
    }
}

impl Written for i32 {
    fn write_to(&self, body: &mut Body) {
        body.write_unmeasured(self.to_string().as_bytes());
    }
}

impl Written for i64 {
    fn write_to(&self, body: &mut Body) {
        body.write_unmeasured(self.to_string().as_bytes());
    }
}

impl Written for u64 {
    fn write_to(&self, body: &mut Body) {
        body.write_unmeasured(self.to_string().as_bytes());
    }
}

impl Written for f64 {
    fn write_to(&self, body: &mut Body) {
        match self {
            number if number.is_finite() => {
                body.write_unmeasured(General::brief(*number).to_string().as_bytes());
            }
            number if number.is_nan() => body.write(UNKNOWN),
            _ => body.write(HUGE),
        }
    }
}

fn is_escaped(byte: u8) -> bool {
    matches!(byte, b'"' | b'\\' | 0x08 | 0x0c | b'\n' | b'\r' | b'\t')
}

impl Written for [u8] {
    fn write_to(&self, body: &mut Body) {
        body.write(b"\"");
        self.iter().for_each(|byte| match is_escaped(*byte) {
            true => body.write(&[b'\\', *byte]),
            false => body.write_unmeasured(&[*byte]),
        });
        body.write(b"\"");
    }
}

impl Written for str {
    fn write_to(&self, body: &mut Body) {
        self.as_bytes().write_to(body);
    }
}

impl Written for String {
    fn write_to(&self, body: &mut Body) {
        self.as_bytes().write_to(body);
    }
}

impl Written for Bytes {
    fn write_to(&self, body: &mut Body) {
        self.as_ref().write_to(body);
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Composed<'a>(pub &'a [u8]);

impl Written for Composed<'_> {
    fn write_to(&self, body: &mut Body) {
        body.write(self.0);
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Verbatim<'a>(pub &'a [u8]);

struct Rewriting<'a> {
    rest: &'a [u8],
    number: Vec<u8>,
}

impl Rewriting<'_> {
    fn copy(&mut self, count: usize) {
        let (copied, rest) = self.rest.split_at(count);
        self.number.extend_from_slice(copied);
        self.rest = rest;
    }

    fn copy_if(&mut self, expected: impl Fn(u8) -> bool) -> usize {
        let count = usize::from(self.rest.first().is_some_and(|byte| expected(*byte)));
        self.copy(count);
        count
    }

    fn copy_digits(&mut self) -> usize {
        let count = self
            .rest
            .iter()
            .take_while(|byte| byte.is_ascii_digit())
            .count();
        self.copy(count);
        count
    }

    fn copy_digits_or_zero(&mut self) {
        if self.copy_digits() == 0 {
            self.number.push(b'0');
        }
    }

    fn copy_fraction(&mut self) {
        if self.copy_if(|byte| byte == b'.') > 0 {
            self.copy_digits_or_zero();
        }
    }

    fn copy_exponent(&mut self) {
        if self.copy_if(|byte| matches!(byte, b'e' | b'E')) > 0 {
            self.copy_if(|byte| matches!(byte, b'+' | b'-'));
            self.copy_digits_or_zero();
        }
    }
}

fn without_padding(text: &[u8]) -> &[u8] {
    &text[text.iter().take_while(|byte| **byte == b'0').count()..]
}

fn rewritten(sign: &[u8], magnitude: &[u8]) -> Vec<u8> {
    let mut rewriting = Rewriting {
        rest: magnitude,
        number: sign.to_vec(),
    };
    match magnitude.first() {
        None | Some(b'.') => rewriting.number.push(b'0'),
        Some(_) => rewriting.copy(0),
    }
    rewriting.copy_digits();
    rewriting.copy_fraction();
    rewriting.copy_exponent();
    rewriting.number
}

impl Verbatim<'_> {
    fn number(&self) -> Option<Vec<u8>> {
        let (sign, magnitude) = self.0.split_at(usize::from(self.0.first() == Some(&b'-')));
        let number = match magnitude {
            [] => Vec::new(),
            [b'i', b'n', b'f', ..] => [sign, HUGE].concat(),
            [b'i', ..] => Vec::new(),
            _ => rewritten(sign, without_padding(magnitude)),
        };
        (!number.is_empty()).then_some(number)
    }
}

impl Written for Verbatim<'_> {
    fn write_to(&self, body: &mut Body) {
        match self.number() {
            Some(number) => body.write_unmeasured(&number),
            None => body.write(UNKNOWN),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Object(Body);

impl Default for Object {
    fn default() -> Self {
        Self(Body::opened(b'{'))
    }
}

impl From<&Tree> for Object {
    fn from(tree: &Tree) -> Self {
        let entries = tree.iter();
        entries.fold(Self::default(), |document, (name, value)| {
            document.with(name, value)
        })
    }
}

impl Object {
    pub fn message(name: &str, description: &str) -> Self {
        Self::default()
            .with("name", name)
            .with("description", description)
    }

    pub fn put(&mut self, name: impl AsRef<[u8]>, value: impl Written) {
        self.0.begin_element();
        self.0.write(b"\"");
        self.0.write(name.as_ref());
        self.0.write(b"\":");
        value.write_to(&mut self.0);
    }

    pub fn with(mut self, name: impl AsRef<[u8]>, value: impl Written) -> Self {
        self.put(name, value);
        self
    }

    pub fn with_some(self, name: impl AsRef<[u8]>, value: Option<impl Written>) -> Self {
        match value {
            Some(value) => self.with(name, value),
            None => self,
        }
    }

    pub fn absorb(&mut self, other: &Self) {
        self.0.extend(&other.0);
    }

    pub fn is_empty(&self) -> bool {
        self.0.elements == 0
    }

    pub fn body(&self) -> &Body {
        &self.0
    }

    pub fn to_text(&self) -> Vec<u8> {
        self.0.closed(b"}")
    }
}

impl Written for Object {
    fn write_to(&self, body: &mut Body) {
        body.write_nested(&self.0, b"}");
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Array(Body);

impl Default for Array {
    fn default() -> Self {
        Self(Body::opened(b'['))
    }
}

impl Array {
    pub fn push(&mut self, value: impl Written) {
        self.0.begin_element();
        value.write_to(&mut self.0);
    }

    pub fn absorb(&mut self, other: &Self) {
        self.0.extend(&other.0);
    }

    pub fn is_empty(&self) -> bool {
        self.0.elements == 0
    }

    pub fn body(&self) -> &Body {
        &self.0
    }

    pub fn to_text(&self) -> Vec<u8> {
        self.0.closed(b"]")
    }
}

impl<T: Written> FromIterator<T> for Array {
    fn from_iter<I: IntoIterator<Item = T>>(values: I) -> Self {
        let mut array = Self::default();
        values.into_iter().for_each(|value| array.push(value));
        array
    }
}

impl Written for Array {
    fn write_to(&self, body: &mut Body) {
        body.write_nested(&self.0, b"]");
    }
}
