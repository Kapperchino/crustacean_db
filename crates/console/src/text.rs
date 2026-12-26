use crustacean_core::key::KeyRange;

pub const COLUMNS: usize = 80;

pub fn visible(text: &[u8]) -> String {
    text.iter().map(|byte| shown(*byte)).collect()
}

pub fn escaped(text: &[u8]) -> String {
    let letters = text.iter().map(|byte| match byte {
        b'\\' => "\\\\".into(),
        b'"' => "\\\"".into(),
        b' ' => "\\x20".into(),
        byte => shown(*byte),
    });
    letters.collect()
}

pub fn printable(text: &[u8]) -> String {
    let letters = text.iter().map(|byte| match byte {
        b'\\' => "\\\\".into(),
        byte => shown(*byte),
    });
    letters.collect()
}

pub fn printable_range(range: &KeyRange) -> String {
    format!("{} - {}", printable(range.begin()), printable(range.end()))
}

fn shown(byte: u8) -> String {
    match byte {
        b' '..=b'~' => char::from(byte).into(),
        _ => format!("\\x{byte:02x}"),
    }
}

pub fn before_nul(text: &[u8]) -> &[u8] {
    let end = text.iter().position(|byte| *byte == 0);
    &text[..end.unwrap_or(text.len())]
}

#[derive(Default)]
struct Wrapping {
    start: usize,
    space: Option<usize>,
    lines: String,
}

impl Wrapping {
    fn advance(mut self, text: &str, at: usize) -> Self {
        let letter = text.as_bytes().get(at);
        let is_end = matches!(letter, None | Some(b'\n'));
        if is_end || letter == Some(&b' ') {
            self.space = Some(at);
        }
        match is_end || at - self.start == COLUMNS {
            true => self.turn(text, at),
            false => self,
        }
    }

    fn turn(mut self, text: &str, at: usize) -> Self {
        let end = self.space.take().unwrap_or(at);
        self.lines.push_str(&text[self.start..end]);
        self.lines.push('\n');
        let is_blank = matches!(text.as_bytes().get(end), Some(b' ' | b'\n'));
        self.start = end + usize::from(is_blank);
        self
    }
}

pub fn wrapped(text: &str) -> String {
    let ends = 1..=text.len();
    ends.fold(Wrapping::default(), |wrapping, at| {
        wrapping.advance(text, at)
    })
    .lines
}
