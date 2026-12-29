use crustacean_core::tuple::printable;

use crate::selector::Selector;

const LONGEST_SHOWN: usize = 12;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Verdict {
    Different,
    Alike,
}

impl From<bool> for Verdict {
    fn from(is_alike: bool) -> Self {
        match is_alike {
            true => Self::Alike,
            false => Self::Different,
        }
    }
}

fn stopped_right_after(found: &Selector, stopped: &Selector) -> bool {
    found.is_last_at_or_before() && stopped.is_first_at_or_after()
}

pub fn compare(storage: &Selector, test: &Selector) -> Verdict {
    let has_same_shape = (storage.past_key, storage.offset) == (test.past_key, test.offset);
    let has_same_key = storage.key == test.key;
    let is_alike = match (has_same_shape, has_same_key) {
        (true, _) => !storage.is_last_at_or_before() || has_same_key,
        (false, true) => stopped_right_after(storage, test) || stopped_right_after(test, storage),
        (false, false) => {
            let has_larger_offset = match storage.offset == test.offset {
                true => test.past_key,
                false => storage.offset < test.offset,
            };
            (storage.key < test.key) != has_larger_offset
        }
    };
    is_alike.into()
}

pub fn described(selector: &Selector) -> String {
    let mark = match selector.past_key {
        true => "=",
        false => "",
    };
    format!("{mark}{}:{}", printable(&selector.key), selector.offset)
}

pub fn shown(value: &[u8]) -> Vec<u8> {
    match value.len() > LONGEST_SHOWN {
        true => format!("({}){:08x}", value.len(), crc32c::crc32c(value)).into_bytes(),
        false => value.to_vec(),
    }
}

fn hexadecimal(text: &[u8]) -> Vec<u8> {
    text.iter()
        .flat_map(|byte| format!("{byte:02x}").into_bytes())
        .collect()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Row<'a> {
    pub key: &'a [u8],
    pub value: &'a [u8],
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Spelling {
    Plain,
    Escaped,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Detail {
    pub name: &'static str,
    pub text: Vec<u8>,
    pub spelling: Spelling,
}

impl Detail {
    fn plain(name: &'static str, text: impl Into<Vec<u8>>) -> Self {
        Self {
            name,
            text: text.into(),
            spelling: Spelling::Plain,
        }
    }

    fn escaped(name: &'static str, text: &[u8]) -> Self {
        Self {
            name,
            text: text.to_vec(),
            spelling: Spelling::Escaped,
        }
    }
}

struct Mismatch<'a> {
    position: usize,
    storage: Option<Row<'a>>,
    test: Option<Row<'a>>,
}

impl Mismatch<'_> {
    fn of_values(&self, storage: &[u8], test: &[u8], key: &[u8]) -> Vec<Detail> {
        let [storage, test] = [storage, test].map(shown);
        let [storage_digits, test_digits] = [&storage, &test].map(|value| hexadecimal(value));
        vec![
            Detail::escaped("MismatchKey", key),
            Detail::plain("MismatchSSValue", storage),
            Detail::plain("MismatchSSValueHex", storage_digits),
            Detail::plain("MismatchTSSValue", test),
            Detail::plain("MismatchTSSValueHex", test_digits),
        ]
    }

    fn of_keys(&self) -> Vec<Detail> {
        let [storage, test] =
            [self.storage, self.test].map(|row| row.map_or(&b"missing"[..], |row| row.key));
        let digits = |row: Option<Row>| row.map_or(b"missing".to_vec(), |row| hexadecimal(row.key));
        vec![
            Detail::escaped("MismatchSSKey", storage),
            Detail::plain("MismatchSSKeyHex", digits(self.storage)),
            Detail::escaped("MismatchTSSKey", test),
            Detail::plain("MismatchTSSKeyHex", digits(self.test)),
        ]
    }

    fn details(&self) -> Vec<Detail> {
        let index = Detail::plain("MismatchIndex", self.position.to_string());
        let details = match (self.storage, self.test) {
            (Some(storage), Some(test)) if storage.key == test.key => {
                self.of_values(storage.value, test.value, storage.key)
            }
            _ => self.of_keys(),
        };
        std::iter::once(index).chain(details).collect()
    }
}

pub fn first_difference(storage: &[Row], test: &[Row]) -> Option<Vec<Detail>> {
    (0..storage.len().max(test.len()))
        .map(|position| Mismatch {
            position,
            storage: storage.get(position).copied(),
            test: test.get(position).copied(),
        })
        .find(|pair| pair.storage != pair.test)
        .map(|pair| pair.details())
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;

    fn selector(key: &'static str, past_key: bool, offset: i32) -> Selector {
        Selector {
            key: Bytes::from_static(key.as_bytes()),
            past_key,
            offset,
        }
    }

    fn found(key: &'static str) -> Selector {
        selector(key, true, 0)
    }

    #[test]
    fn finished_answers_must_name_the_same_key() {
        assert_eq!(compare(&found("a"), &found("a")), Verdict::Alike);
        assert_eq!(compare(&found("a"), &found("b")), Verdict::Different);
        let unfinished = |key| selector(key, false, 3);
        assert_eq!(compare(&unfinished("a"), &unfinished("b")), Verdict::Alike);
    }

    #[test]
    fn an_answer_that_stopped_at_the_same_key_agrees_only_one_step_before() {
        let stopped = selector("a", false, 1);
        assert_eq!(compare(&found("a"), &stopped), Verdict::Alike);
        assert_eq!(compare(&stopped, &found("a")), Verdict::Alike);
        let far = selector("a", false, 2);
        assert_eq!(compare(&found("a"), &far), Verdict::Different);
    }

    #[test]
    fn answers_apart_must_be_ordered_against_their_offsets() {
        let near = selector("b", false, 1);
        let far = selector("a", false, 2);
        assert_eq!(compare(&near, &far), Verdict::Alike);
        assert_eq!(
            compare(&selector("a", false, 1), &selector("b", false, 2)),
            Verdict::Different
        );
        assert_eq!(
            compare(&selector("b", false, 0), &found("a")),
            Verdict::Alike
        );
        assert_eq!(
            compare(&selector("a", false, 0), &found("b")),
            Verdict::Different
        );
    }

    #[test]
    fn the_first_difference_is_told_by_key_or_by_value() {
        let row = |key: &'static str, value: &'static str| Row {
            key: key.as_bytes(),
            value: value.as_bytes(),
        };
        let told = |storage: &[Row], test: &[Row]| {
            first_difference(storage, test).map(|details| {
                let texts = details.iter().map(|detail| {
                    let text = String::from_utf8_lossy(&detail.text);
                    format!("{}={text}", detail.name)
                });
                texts.collect::<Vec<_>>().join(" ")
            })
        };
        let rows = [row("a", "1"), row("b", "2")];
        assert_eq!(told(&rows, &rows), None);
        assert_eq!(
            told(&rows, &rows[..1]).unwrap(),
            "MismatchIndex=1 MismatchSSKey=b MismatchSSKeyHex=62 \
             MismatchTSSKey=missing MismatchTSSKeyHex=missing"
        );
        assert_eq!(
            told(&rows, &[row("a", "1"), row("b", "3")]).unwrap(),
            "MismatchIndex=1 MismatchKey=b MismatchSSValue=2 MismatchSSValueHex=32 \
             MismatchTSSValue=3 MismatchTSSValueHex=33"
        );
        assert_eq!(shown(b"123456789"), b"123456789");
        assert_eq!(shown(b"1234567890123").len(), 12);
        assert_eq!(described(&found("k")), "=k:0");
    }
}
