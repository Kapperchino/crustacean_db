use crustacean_core::version::Version;

pub fn put_text(target: &mut Vec<u8>, text: &[u8]) {
    put_count(target, text.len());
    target.extend_from_slice(text);
}

pub fn put_count(target: &mut Vec<u8>, count: usize) {
    target.extend_from_slice(&(count as u32).to_le_bytes());
}

pub fn put_version(target: &mut Vec<u8>, version: Version) {
    target.extend_from_slice(&version.0.to_le_bytes());
}

#[derive(Clone, Copy)]
pub struct Unpacker<'a>(pub &'a [u8]);

impl<'a> Unpacker<'a> {
    pub fn byte(&mut self) -> Option<u8> {
        self.array().map(u8::from_le_bytes)
    }

    pub fn word(&mut self) -> Option<u64> {
        self.array().map(u64::from_le_bytes)
    }

    pub fn count(&mut self) -> Option<usize> {
        self.array().map(|count| u32::from_le_bytes(count) as usize)
    }

    pub fn version(&mut self) -> Option<Version> {
        self.array()
            .map(|version| Version(i64::from_le_bytes(version)))
    }

    pub fn text(&mut self) -> Option<&'a [u8]> {
        let length = self.count()?;
        let (text, rest) = self.0.split_at_checked(length)?;
        self.0 = rest;
        Some(text)
    }

    fn array<const N: usize>(&mut self) -> Option<[u8; N]> {
        let (array, rest) = self.0.split_first_chunk()?;
        self.0 = rest;
        Some(*array)
    }
}
