pub mod amount;
pub mod ini;
pub mod line;
pub mod number;

use std::collections::VecDeque;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Argument {
    None,
    Separate,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Spelling<C> {
    pub choice: C,
    pub text: &'static str,
    pub argument: Argument,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Matching {
    Exact,
    Shortened,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Strangers {
    Refused,
    Kept,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Complaint {
    UnknownOption,
    AmbiguousOption,
    UnwantedArgument,
    MissingArgument,
    InvalidArgument,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Found<C> {
    pub written: String,
    pub text: String,
    pub choice: Option<C>,
    pub given: Result<Option<String>, Complaint>,
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Likeness {
    Unlike,
    Begins(usize),
    Same,
}

impl Likeness {
    fn between(known: &str, given: &str) -> Self {
        let hyphens = |text: &str| text.len() - text.trim_start_matches('-').len();
        let (known_hyphens, given_hyphens) = (hyphens(known), hyphens(given));
        let (known, given) = (&known[known_hyphens..], &given[given_hyphens..]);
        let folded = |letter: char| match letter {
            '-' => '_',
            letter => letter,
        };
        let shared = known.chars().zip(given.chars());
        let shared = shared
            .take_while(|(left, right)| folded(*left) == folded(*right))
            .count();
        let is_wildcard = known.ends_with(['-', '_']);
        let (known, given) = (known.chars().count(), given.chars().count());
        match (
            known_hyphens == given_hyphens,
            shared == known,
            shared == given,
        ) {
            (true, true, true) => Self::Same,
            (true, true, false) if is_wildcard => Self::Same,
            (true, false, true) if shared > 0 => Self::Begins(shared),
            _ => Self::Unlike,
        }
    }
}

pub struct Options<C> {
    table: Vec<Spelling<C>>,
    matching: Matching,
    strangers: Strangers,
    waiting: VecDeque<String>,
    kept: Vec<String>,
}

impl<C: Copy> Options<C> {
    pub fn new(
        table: impl IntoIterator<Item = Spelling<C>>,
        matching: Matching,
        strangers: Strangers,
        words: impl IntoIterator<Item = String>,
    ) -> Self {
        Self {
            table: table.into_iter().collect(),
            matching,
            strangers,
            waiting: words.into_iter().collect(),
            kept: Vec::new(),
        }
    }

    pub fn into_rest(self) -> Vec<String> {
        self.waiting.into_iter().chain(self.kept).collect()
    }

    fn look_up(&self, given: &str) -> Result<Spelling<C>, Complaint> {
        let likeness = |spelling: &Spelling<C>| Likeness::between(spelling.text, given);
        let same = self
            .table
            .iter()
            .find(|spelling| likeness(spelling) == Likeness::Same);
        same.map_or_else(|| self.find_shortened(given), |known| Ok(*known))
    }

    fn find_shortened(&self, given: &str) -> Result<Spelling<C>, Complaint> {
        let likeness = |spelling: &&Spelling<C>| Likeness::between(spelling.text, given);
        let best = self.table.iter().map(|known| likeness(&known)).max();
        let best =
            best.filter(|best| *best != Likeness::Unlike && self.matching == Matching::Shortened);
        let mut matches = self
            .table
            .iter()
            .filter(|known| Some(likeness(known)) == best);
        match (matches.next(), matches.next()) {
            (None, _) => Err(Complaint::UnknownOption),
            (Some(known), None) => Ok(*known),
            (Some(_), Some(_)) => Err(Complaint::AmbiguousOption),
        }
    }

    fn argument(&mut self, combined: Option<String>) -> Result<Option<String>, Complaint> {
        let is_hyphenated = |next: &String| next.starts_with('-');
        match (combined, self.waiting.front(), self.strangers) {
            (Some(combined), _, _) => Ok(Some(combined)),
            (None, None, _) => Err(Complaint::MissingArgument),
            (None, Some(next), Strangers::Refused) if is_hyphenated(next) => {
                Err(Complaint::InvalidArgument)
            }
            (None, Some(_), _) => Ok(self.waiting.pop_front()),
        }
    }

    fn examine(&mut self, word: String) -> Option<Found<C>> {
        let (name, combined) = match word.split_once('=').filter(|_| word.starts_with('-')) {
            Some((name, combined)) => (name.to_string(), Some(combined.to_string())),
            None => (word.clone(), None),
        };
        match (self.look_up(&name), self.strangers) {
            (Err(_), Strangers::Kept) => {
                self.kept.push(word);
                None
            }
            (Err(complaint), Strangers::Refused) => Some(Found {
                written: name.clone(),
                text: name,
                choice: None,
                given: Err(complaint),
            }),
            (Ok(known), _) => Some(Found {
                written: name,
                text: known.text.into(),
                choice: Some(known.choice),
                given: match (known.argument, combined) {
                    (Argument::None, None) => Ok(None),
                    (Argument::None, Some(_)) => Err(Complaint::UnwantedArgument),
                    (Argument::Separate, combined) => self.argument(combined),
                },
            }),
        }
    }
}

impl<C: Copy> Iterator for Options<C> {
    type Item = Found<C>;

    fn next(&mut self) -> Option<Found<C>> {
        let mut found = None;
        while found.is_none() && !self.waiting.is_empty() {
            let word = self.waiting.pop_front();
            found = word.and_then(|word| self.examine(word));
        }
        found
    }
}
