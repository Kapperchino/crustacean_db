use std::collections::BTreeMap;

use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
    witness::witnessed,
};

use crate::commit::Operands;

const SET: u8 = 0;
const CLEAR: u8 = 1;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Content<'a> {
    Value(&'a [u8]),
    Nothing,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Boundary<'a> {
    Known(&'a [u8]),
    After(&'a [u8]),
}

impl Boundary<'_> {
    fn bytes(&self) -> Vec<u8> {
        match self {
            Self::Known(key) => key.to_vec(),
            Self::After(key) => [key, &[0][..]].concat(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Expected<'a> {
    pub begin: Vec<u8>,
    pub end: Vec<u8>,
    pub content: Content<'a>,
}

#[derive(Default)]
struct Outcome<'a>(BTreeMap<Vec<u8>, Option<Content<'a>>>);

impl<'a> Outcome<'a> {
    fn assign(mut self, begin: Boundary, end: Boundary, content: Content<'a>) -> Self {
        let (begin, end) = (begin.bytes(), end.bytes());
        if begin < end {
            let following = self.0.range(..=end.clone()).next_back();
            let following = following.and_then(|(_, content)| *content);
            let covered = self.0.range(begin.clone()..end.clone());
            let covered = covered.map(|(key, _)| key.clone()).collect::<Vec<_>>();
            for key in covered {
                self.0.remove(&key);
            }
            self.0.entry(end).or_insert(following);
            self.0.insert(begin, Some(content));
        }
        self
    }

    fn after(self, mutation: Operands<'a>) -> Self {
        let Operands {
            kind,
            first,
            second,
        } = mutation;
        match kind {
            SET => self.assign(
                Boundary::Known(first),
                Boundary::After(first),
                Content::Value(second),
            ),
            CLEAR => self.assign(
                Boundary::Known(first),
                Boundary::Known(second),
                Content::Nothing,
            ),
            _ => self,
        }
    }
}

pub fn expected<'a>(mutations: impl IntoIterator<Item = Operands<'a>>) -> Vec<Expected<'a>> {
    let outcome = mutations
        .into_iter()
        .fold(Outcome::default(), Outcome::after)
        .0;
    let ends = outcome.keys().skip(1).cloned().collect::<Vec<_>>();
    outcome
        .into_iter()
        .zip(ends)
        .filter_map(|((begin, content), end)| {
            content.map(|content| Expected {
                begin,
                end,
                content,
            })
        })
        .collect()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Judgment {
    Wrong,
    Right,
}

pub trait WriteCheck: Host {
    fn committed(&self) -> Operation<()>;
    fn tell(&self, outcome: Result<(), Fault>);
    fn expect(&self) -> Result<usize, Fault>;
    fn read(&self, position: usize) -> Operation<()>;
    fn judge(&self, position: usize) -> Judgment;
    fn praise(&self);
    fn lament(&self, fault: Fault);
}

async fn compare_all(check: &impl WriteCheck) -> Result<(), Fault> {
    let mut positions = 0..check.expect()?;
    let mut judgment = Judgment::Right;
    while judgment == Judgment::Right
        && let Some(position) = positions.next()
    {
        check.read(position).await?;
        judgment = check.judge(position);
    }
    if judgment == Judgment::Right {
        check.praise();
    }
    Ok(())
}

pub async fn check_writes(check: impl WriteCheck) -> Result<(), Fault> {
    let outcome = check.committed().await;
    check.tell(outcome);
    match outcome {
        Err(_) => Ok(()),
        Ok(()) => {
            let rest = check.uniform();
            check.pause(rest, Priority::DEFAULT_DELAY).await?;
            witnessed(|fault| check.lament(fault), compare_all(&check)).await
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn set<'a>(first: &'a [u8], second: &'a [u8]) -> Operands<'a> {
        Operands {
            kind: SET,
            first,
            second,
        }
    }

    fn clear<'a>(first: &'a [u8], second: &'a [u8]) -> Operands<'a> {
        Operands {
            kind: CLEAR,
            first,
            second,
        }
    }

    fn piece<'a>(begin: &[u8], end: &[u8], content: Content<'a>) -> Expected<'a> {
        Expected {
            begin: begin.to_vec(),
            end: end.to_vec(),
            content,
        }
    }

    #[test]
    fn a_set_splits_an_earlier_clear() {
        let pieces = expected([clear(b"a", b"d"), set(b"b", b"1")]);
        assert_eq!(
            pieces,
            [
                piece(b"a", b"b", Content::Nothing),
                piece(b"b", b"b\0", Content::Value(b"1")),
                piece(b"b\0", b"d", Content::Nothing),
            ]
        );
    }

    #[test]
    fn neighbouring_clears_stay_apart() {
        let pieces = expected([clear(b"a", b"b"), clear(b"b", b"c"), clear(b"x", b"x")]);
        assert_eq!(
            pieces,
            [
                piece(b"a", b"b", Content::Nothing),
                piece(b"b", b"c", Content::Nothing),
            ]
        );
    }

    #[test]
    fn atomic_operations_are_not_checked() {
        let add = Operands {
            kind: 2,
            first: b"a",
            second: b"1",
        };
        assert_eq!(expected([set(b"a", b"0"), add]).len(), 1);
    }
}
