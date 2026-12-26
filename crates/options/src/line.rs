use bytes::Bytes;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Dialect {
    Backup,
    Shell,
}

impl Dialect {
    fn separates(self, letter: u8) -> bool {
        match self {
            Self::Backup => letter == b' ',
            Self::Shell => matches!(letter, b' ' | b'\n' | b'\t' | b'\r'),
        }
    }

    fn unescape(self, rest: &[u8]) -> Option<Unescaped> {
        match (self, rest) {
            (_, [_, letter @ (b'"' | b'\\' | b' ' | b';'), ..]) => Some(Unescaped {
                letter: *letter,
                length: 2,
            }),
            (_, [_, b'x', first, second, ..]) => Unescaped::hexadecimal(&[*first, *second]),
            (Self::Shell, [_, b'u', digits @ ..]) => {
                digits.get(..4).and_then(Unescaped::hexadecimal)
            }
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Unescaped {
    letter: u8,
    length: usize,
}

impl Unescaped {
    fn hexadecimal(digits: &[u8]) -> Option<Self> {
        let text = std::str::from_utf8(digits).ok()?.trim_ascii_start();
        let (sign, text) = match text.strip_prefix('-') {
            Some(text) => (-1, text),
            None => (1, text.strip_prefix('+').unwrap_or(text)),
        };
        let text = text.strip_prefix("0x").unwrap_or(text);
        let text = text.strip_prefix("0X").unwrap_or(text);
        let is_plain = text.bytes().all(|digit| digit.is_ascii_hexdigit());
        let value = i64::from_str_radix(text, 16).ok().filter(|_| is_plain)?;
        let is_byte = digits.len() == 2 || (0..=255).contains(&(sign * value));
        is_byte.then_some(Self {
            letter: (sign * value) as u8,
            length: digits.len() + 2,
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ending {
    Whole,
    Unclosed,
    Malformed,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Line {
    pub statements: Vec<Vec<Bytes>>,
    pub text: Bytes,
    pub ending: Ending,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Token {
    Absent,
    Quoted,
    Written,
}

struct Reader {
    dialect: Dialect,
    statements: Vec<Vec<Bytes>>,
    words: Vec<Bytes>,
    word: Vec<u8>,
    text: Vec<u8>,
    token: Token,
    ending: Ending,
}

impl Reader {
    fn new(dialect: Dialect) -> Self {
        Self {
            dialect,
            statements: Vec::new(),
            words: Vec::new(),
            word: Vec::new(),
            text: Vec::new(),
            token: Token::Absent,
            ending: Ending::Whole,
        }
    }

    fn write(&mut self, letter: u8) {
        self.word.push(letter);
        self.text.push(letter);
        self.token = Token::Written;
    }

    fn close_word(&mut self) {
        let word = std::mem::take(&mut self.word);
        if std::mem::replace(&mut self.token, Token::Absent) != Token::Absent {
            self.words.push(Bytes::from(word));
        }
    }

    fn close_statement(&mut self) {
        if (self.dialect, self.token) == (Dialect::Backup, Token::Quoted) {
            self.token = Token::Absent;
        }
        self.close_word();
        self.statements.push(std::mem::take(&mut self.words));
    }

    fn quote(&mut self) {
        self.ending = match self.ending {
            Ending::Unclosed => Ending::Whole,
            _ => Ending::Unclosed,
        };
        if self.token == Token::Absent {
            self.token = Token::Quoted;
        }
    }

    fn take(&mut self, rest: &[u8]) -> usize {
        match (rest[0], self.ending) {
            (b';', Ending::Whole) => {
                self.close_statement();
                self.text.push(b';');
                1
            }
            (b'"', _) => {
                self.quote();
                1
            }
            (letter, Ending::Whole) if self.dialect.separates(letter) => {
                self.close_word();
                self.text.push(letter);
                1
            }
            (b'\\', _) => match self.dialect.unescape(rest) {
                Some(Unescaped { letter, length }) => {
                    self.write(letter);
                    length
                }
                None => {
                    self.ending = Ending::Malformed;
                    0
                }
            },
            (letter, _) => {
                self.write(letter);
                1
            }
        }
    }

    fn finish(mut self) -> Line {
        if self.ending != Ending::Malformed {
            self.close_word();
        }
        self.statements.push(self.words);
        Line {
            statements: self.statements,
            text: self.text.into(),
            ending: self.ending,
        }
    }
}

impl Line {
    pub fn parse(dialect: Dialect, text: &[u8]) -> Self {
        let mut reader = Reader::new(dialect);
        let mut rest = text;
        while !rest.is_empty() && reader.ending != Ending::Malformed {
            rest = &rest[reader.take(rest)..];
        }
        reader.text.extend(rest);
        reader.finish()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MalformedKey {
    pub position: usize,
}

pub fn unescaped_key(text: &[u8]) -> Result<Bytes, MalformedKey> {
    let mut key = Vec::new();
    let mut rest = text;
    while let Some(first) = rest.first() {
        let Unescaped { letter, length } = match first {
            b'\\' => Dialect::Backup.unescape(rest).ok_or(MalformedKey {
                position: key.len(),
            })?,
            letter => Unescaped {
                letter: *letter,
                length: 1,
            },
        };
        key.push(letter);
        rest = &rest[length..];
    }
    Ok(Bytes::from(key))
}
