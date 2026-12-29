#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Element<'a> {
    pub tag: u8,
    pub body: &'a [u8],
}

impl<'a> Element<'a> {
    pub fn parts(self) -> Elements<'a> {
        Elements(self.body)
    }

    pub fn text(self) -> Option<Vec<u8>> {
        const UTF8: u8 = 0x0C;
        const UNIVERSAL: u8 = 0x1C;
        const BASIC: u8 = 0x1E;
        let wide = |size: usize| {
            let characters = self.body.chunks(size).map(|bytes| {
                let code = bytes
                    .iter()
                    .fold(0, |code, byte| code << 8 | u32::from(*byte));
                char::from_u32(code).filter(|_| bytes.len() == size)
            });
            characters.collect::<Option<String>>()
        };
        let text = match self.tag {
            UTF8 => String::from_utf8(self.body.to_vec()).ok(),
            0x12..=0x14 | 0x16..=0x18 | 0x1A => wide(1),
            BASIC => wide(2),
            UNIVERSAL => wide(4),
            _ => None,
        };
        text.filter(|text| !text.is_empty()).map(String::into_bytes)
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Elements<'a>(pub &'a [u8]);

impl<'a> Iterator for Elements<'a> {
    type Item = Element<'a>;

    fn next(&mut self) -> Option<Element<'a>> {
        let (tag, rest) = self.0.split_first()?;
        let (first, rest) = rest.split_first()?;
        let (len, rest) = match first {
            0x00..=0x7F => Some((usize::from(*first), rest)),
            0x81..=0x84 => {
                let digits = rest.split_at_checked(usize::from(first & 0x7F));
                digits.map(|(digits, rest)| {
                    let len = digits
                        .iter()
                        .fold(0, |len, digit| len << 8 | usize::from(*digit));
                    (len, rest)
                })
            }
            _ => None,
        }?;
        let (body, rest) = rest.split_at_checked(len)?;
        self.0 = rest;
        Some(Element { tag: *tag, body })
    }
}
