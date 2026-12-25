use std::ops::Range;

use crustacean_core::{tag::Tag, version::Version};

const VERSION_HEADER: i32 = -1;
const LENGTH_BYTES: usize = 4;
const SUB_BYTES: usize = 4;
const TAG_COUNT_BYTES: usize = 2;
const VERSION_BYTES: usize = 8;
const FIXED_HEADER_BYTES: usize = LENGTH_BYTES + SUB_BYTES + TAG_COUNT_BYTES;

pub trait Page: Clone + 'static {
    fn compose(contents: &[u8]) -> Self;
    fn bytes(&self) -> &[u8];
}

#[derive(Clone, Copy, Debug)]
pub struct Frame {
    pub start: usize,
    pub header: usize,
    pub length: usize,
}

impl Frame {
    fn raw(self) -> Range<usize> {
        self.start..self.start + self.length
    }

    fn body(self) -> Range<usize> {
        self.start + self.header..self.start + self.length
    }

    fn tags(self) -> Range<usize> {
        self.start + FIXED_HEADER_BYTES..self.start + self.header
    }
}

#[derive(Clone)]
pub struct Message<P> {
    page: P,
    frame: Frame,
}

impl<P: Page> Message<P> {
    pub fn new(page: P, frame: Frame) -> Self {
        Self { page, frame }
    }

    pub fn compose(sub: u32, tags: &[Tag], body: &[u8]) -> Self {
        let header = FIXED_HEADER_BYTES + tags.len() * Tag::ENCODED_SIZE;
        let length = header + body.len();
        let mut contents = Vec::with_capacity(length);
        contents.extend(((length - LENGTH_BYTES) as u32).to_le_bytes());
        contents.extend(sub.to_le_bytes());
        contents.extend((tags.len() as u16).to_le_bytes());
        contents.extend(tags.iter().flat_map(|tag| tag.encoded()));
        contents.extend(body);
        let frame = Frame {
            start: 0,
            header,
            length,
        };
        Self::new(P::compose(&contents), frame)
    }

    pub fn page(&self) -> &P {
        &self.page
    }

    pub fn frame(&self) -> Frame {
        self.frame
    }

    pub fn raw(&self) -> &[u8] {
        &self.page.bytes()[self.frame.raw()]
    }

    pub fn body(&self) -> &[u8] {
        &self.page.bytes()[self.frame.body()]
    }

    pub fn encoded_tags(&self) -> &[[u8; Tag::ENCODED_SIZE]] {
        let (tags, _) = self.page.bytes()[self.frame.tags()].as_chunks();
        tags
    }

    pub fn tags(&self) -> impl Iterator<Item = Tag> {
        self.encoded_tags().iter().copied().map(Tag::from)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Opening {
    Nothing,
    Version(Version),
    Message,
}

pub struct Entry {
    pub sub: u32,
    pub frame: Frame,
}

#[derive(Clone)]
pub struct Scroll<P> {
    page: P,
    offset: usize,
}

impl<P: Page> Scroll<P> {
    pub fn unrolled(page: P) -> Self {
        Self { page, offset: 0 }
    }

    pub fn page(&self) -> &P {
        &self.page
    }

    pub fn open(&mut self) -> Opening {
        let bytes = self.page.bytes();
        let marker =
            (self.offset < bytes.len()).then(|| i32::from_le_bytes(array_at(bytes, self.offset)));
        match marker {
            None => Opening::Nothing,
            Some(VERSION_HEADER) => {
                let version = i64::from_le_bytes(array_at(bytes, self.offset + LENGTH_BYTES));
                self.offset += LENGTH_BYTES + VERSION_BYTES;
                Opening::Version(Version(version))
            }
            Some(_) => Opening::Message,
        }
    }

    pub fn next_entry(&mut self) -> Entry {
        let bytes = self.page.bytes();
        let frame = Self::frame_at(bytes, self.offset);
        let sub = u32::from_le_bytes(array_at(bytes, self.offset + LENGTH_BYTES));
        self.offset = frame.raw().end;
        Entry { sub, frame }
    }

    fn frame_at(bytes: &[u8], start: usize) -> Frame {
        let length = u32::from_le_bytes(array_at(bytes, start)) as usize + LENGTH_BYTES;
        let tags = u16::from_le_bytes(array_at(bytes, start + LENGTH_BYTES + SUB_BYTES));
        let header = FIXED_HEADER_BYTES + usize::from(tags) * Tag::ENCODED_SIZE;
        assert!(
            header <= length && start + length <= bytes.len(),
            "a log message lies within its reply"
        );
        Frame {
            start,
            header,
            length,
        }
    }
}

fn array_at<const LENGTH: usize>(bytes: &[u8], start: usize) -> [u8; LENGTH] {
    *bytes
        .get(start..)
        .and_then(<[u8]>::first_chunk)
        .expect("a log message header lies within its reply")
}
