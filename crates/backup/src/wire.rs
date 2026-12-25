use bytes::Bytes;
use crustacean_core::{key::KeyRange, tag::Tag, version::Version};
use crustacean_runtime::fault::Fault;

#[derive(Clone, Copy, Debug)]
pub struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    pub fn new(contents: &'a [u8]) -> Self {
        Self(contents)
    }

    pub fn versioned(contents: &'a [u8]) -> Result<Self, Fault> {
        let mut reader = Self(contents);
        reader.u64()?;
        Ok(reader)
    }

    pub fn rest(&self) -> &'a [u8] {
        self.0
    }

    pub fn bytes(&mut self, length: usize) -> Result<&'a [u8], Fault> {
        let (taken, rest) = self
            .0
            .split_at_checked(length)
            .ok_or_else(|| Fault::violated("a read ends within its input"))?;
        self.0 = rest;
        Ok(taken)
    }

    pub fn u64(&mut self) -> Result<u64, Fault> {
        self.array().map(u64::from_le_bytes)
    }

    pub fn i32(&mut self) -> Result<i32, Fault> {
        self.array().map(i32::from_le_bytes)
    }

    pub fn version(&mut self) -> Result<Version, Fault> {
        self.array().map(i64::from_le_bytes).map(Version)
    }

    pub fn tag(&mut self) -> Result<Tag, Fault> {
        self.array::<{ Tag::ENCODED_SIZE }>().map(Tag::from)
    }

    pub fn text(&mut self) -> Result<&'a [u8], Fault> {
        let length = self.i32()?;
        self.bytes(length as usize)
    }

    pub fn range(&mut self) -> Result<KeyRange, Fault> {
        let (begin, end) = match (self.text()?, self.text()?) {
            (successor @ [key @ .., 0], []) => (key, successor),
            ends => ends,
        };
        let [begin, end] = [begin, end].map(Bytes::copy_from_slice);
        KeyRange::new(begin, end).map_err(Fault::genuine)
    }

    pub fn array<const N: usize>(&mut self) -> Result<[u8; N], Fault> {
        self.bytes(N)
            .map(|taken| std::array::from_fn(|index| taken[index]))
    }
}

#[derive(Default)]
pub struct Writer(Vec<u8>);

impl Writer {
    pub fn starting_with(prefix: &[u8]) -> Self {
        Self(prefix.to_vec())
    }

    pub fn bytes(mut self, contents: &[u8]) -> Self {
        self.0.extend_from_slice(contents);
        self
    }

    pub fn u64(self, number: u64) -> Self {
        self.bytes(&number.to_le_bytes())
    }

    pub fn i32(self, number: i32) -> Self {
        self.bytes(&number.to_le_bytes())
    }

    pub fn version(self, version: Version) -> Self {
        self.bytes(&version.0.to_le_bytes())
    }

    pub fn tag(self, tag: Tag) -> Self {
        self.bytes(&tag.encoded())
    }

    pub fn text(self, contents: &[u8]) -> Self {
        self.i32(contents.len() as i32).bytes(contents)
    }

    pub fn range(self, range: &KeyRange) -> Self {
        let (begin, end) = (range.begin(), range.end());
        match end.strip_suffix(b"\0") == Some(begin.as_ref()) {
            true => self.text(end).text(b""),
            false => self.text(begin).text(end),
        }
    }

    pub fn finish(self) -> Bytes {
        self.0.into()
    }
}
