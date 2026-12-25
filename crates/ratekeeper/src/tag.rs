use std::hash::{Hash, Hasher};

use bytes::Bytes;

use crate::table::Key;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Tag {
    text: Bytes,
    hash: u64,
}

impl Tag {
    pub fn new(text: Bytes, hash: u64) -> Self {
        Self { text, hash }
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.text
    }

    pub fn text(&self) -> &Bytes {
        &self.text
    }
}

impl Key for Tag {
    fn digest(&self) -> u64 {
        self.hash
    }
}

impl Hash for Tag {
    fn hash<H: Hasher>(&self, state: &mut H) {
        state.write_u64(self.hash);
    }
}

#[derive(Clone, Copy, Debug)]
pub struct TagName<'a> {
    pub text: &'a [u8],
    pub hash: u64,
}

impl<'a> From<&'a Tag> for TagName<'a> {
    fn from(tag: &'a Tag) -> Self {
        Self {
            text: &tag.text,
            hash: tag.hash,
        }
    }
}

impl TagName<'_> {
    pub fn to_tag(self) -> Tag {
        Tag::new(Bytes::copy_from_slice(self.text), self.hash)
    }
}
