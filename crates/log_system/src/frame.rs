use crustacean_core::tag::Tag;

const SUBSEQUENCE: usize = size_of::<u32>();
const TAG_COUNT: usize = size_of::<u16>();

#[derive(Clone, Copy, Debug)]
pub struct Frame<'a> {
    pub subsequence: u32,
    pub tags: &'a [Tag],
    pub message_length: usize,
}

impl Frame<'_> {
    pub fn header(&self) -> Vec<u8> {
        let tags = self.tags.len() * Tag::ENCODED_SIZE;
        let length = SUBSEQUENCE + TAG_COUNT + tags + self.message_length;
        let mut header = Vec::with_capacity(size_of::<u32>() + SUBSEQUENCE + TAG_COUNT + tags);
        header.extend((length as u32).to_le_bytes());
        header.extend(self.subsequence.to_le_bytes());
        header.extend((self.tags.len() as u16).to_le_bytes());
        header.extend(self.tags.iter().flat_map(|tag| tag.encoded()));
        header
    }
}
